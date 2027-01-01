use std::sync::Mutex;
use std::time::Duration;

use anyhow::{Context, Result};
use reqwest::{Client, StatusCode, redirect};
use semver::Version;
use serde::Deserialize;

const GITHUB_API_BASE: &str = "https://api.github.com";
const GITHUB_WEB_BASE: &str = "https://github.com";

/// Time limits for the two lookups. One `fetch_latest` can use both, so their
/// sum must stay below `LatestRetryPolicy::max_elapsed` (16s): otherwise an API
/// that hangs would leave no time for the redirect.
const API_TIMEOUT: Duration = Duration::from_secs(10);
const REDIRECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Marker error returned when GitHub indicates the unauthenticated API rate
/// limit is exhausted (`X-RateLimit-Remaining: 0` on HTTP 403/429) and the
/// release page redirect gave no answer either. Callers fail fast on this error
/// rather than burning further quota on retries.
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

/// Live source backed by `GET /repos/{repo}/releases/latest` on the API, or,
/// when that fails, by where `https://github.com/{repo}/releases/latest`
/// redirects. The page does not count against the API's hourly allowance, which
/// every program on the gateway's IP address shares.
///
/// The API comes first because it names a new release sooner. For v0.2.180 it
/// did so within 16s of publication, while the redirect needed 102s to settle,
/// and the push arrives about 30s after publication.
///
/// The API lookup uses conditional `If-None-Match` with the last observed
/// `ETag` alongside `Cache-Control: no-cache`: GitHub's `304 Not Modified`
/// responses do not count against the 60 req/hr unauthenticated IP rate limit,
/// while still bypassing stale edge caches when a new release publishes.
///
/// **Caveat**: GitHub's `/releases/latest` endpoint excludes pre-releases
/// (releases marked with `prerelease=true`). A request for an `-rc1` /
/// `-beta` tag will be refused by `update_handler` even if such a release
/// exists, because it will never equal `latest`. This is intentional — the
/// release agent is for stable rollouts only.
pub struct GitHubLatest {
    pub client: Client,
    pub repo: String,
    api_base: String,
    web_base: String,
    /// Client for the release page. It must not follow redirects, because the
    /// redirect is the answer.
    no_redirect_client: Client,
    /// Cached `(etag, version)` from the last 200 OK response so conditional
    /// `If-None-Match` polls return `304 Not Modified` without burning quota.
    etag_cache: Mutex<Option<(String, Version)>>,
}

impl GitHubLatest {
    pub fn new(client: Client, repo: String) -> Result<Self> {
        Self::with_bases(client, repo, GITHUB_API_BASE, GITHUB_WEB_BASE)
    }

    /// Like [`Self::new`], but sends both lookups to a mock server at `base`.
    #[doc(hidden)]
    pub fn with_mock_base(client: Client, repo: String, base: &str) -> Result<Self> {
        Self::with_bases(client, repo, base, base)
    }

    fn with_bases(client: Client, repo: String, api_base: &str, web_base: &str) -> Result<Self> {
        let no_redirect_client = Client::builder()
            .redirect(redirect::Policy::none())
            .timeout(REDIRECT_TIMEOUT)
            .build()
            .context("build no-redirect reqwest client")?;
        Ok(Self {
            client,
            repo,
            api_base: api_base.to_owned(),
            web_base: web_base.to_owned(),
            no_redirect_client,
            etag_cache: Mutex::new(None),
        })
    }
}

/// The version in a release page URL of `repo`, such as
/// `https://github.com/freenet/freenet-core/releases/tag/v1.0.2`.
///
/// Strict on purpose: this version decides what a pushed update may install, so
/// a login page, another repository or an odd tag must give `None`. Counterpart of
/// `version_from_release_url` in `scripts/gateway-auto-update.sh`.
fn version_from_release_url(repo: &str, location: &str) -> Option<Version> {
    let version = location
        .strip_prefix(GITHUB_WEB_BASE)?
        .strip_prefix('/')?
        .strip_prefix(repo)?
        .strip_prefix("/releases/tag/v")?;
    Version::parse(version).ok()
}

#[derive(Deserialize)]
struct ReleaseInfo {
    tag_name: String,
}

#[async_trait::async_trait]
impl LatestSource for GitHubLatest {
    async fn fetch_latest(&self) -> Result<Version> {
        let api_error = match self.fetch_from_api().await {
            Ok(version) => return Ok(version),
            Err(e) => e,
        };
        match self.fetch_from_redirect().await {
            Ok(version) => {
                tracing::warn!(
                    error = %format!("{api_error:#}"),
                    %version,
                    "GitHub API lookup failed; using the release page redirect"
                );
                Ok(version)
            }
            Err(e) => {
                // Return the API error: the caller stops retrying when it is
                // `GitHubRateLimited`.
                tracing::warn!(
                    error = %format!("{e:#}"),
                    "GitHub release page redirect lookup failed too"
                );
                Err(api_error)
            }
        }
    }
}

impl GitHubLatest {
    async fn fetch_from_redirect(&self) -> Result<Version> {
        let url = format!("{}/{}/releases/latest", self.web_base, self.repo);
        let resp = self
            .no_redirect_client
            .get(&url)
            .header("User-Agent", "freenet-release-agent")
            .header("Cache-Control", "no-cache")
            .send()
            .await
            .with_context(|| format!("GET {url}"))?;

        let status = resp.status();
        anyhow::ensure!(
            status.is_redirection(),
            "expected a redirect from {url}, got {status}"
        );
        let location = resp
            .headers()
            .get(reqwest::header::LOCATION)
            .and_then(|v| v.to_str().ok())
            .with_context(|| format!("{status} from {url} without a readable Location"))?;
        version_from_release_url(&self.repo, location)
            .with_context(|| format!("{url} redirects to {location:?}, not to a release"))
    }

    async fn fetch_from_api(&self) -> Result<Version> {
        let url = format!("{}/repos/{}/releases/latest", self.api_base, self.repo);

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
            .timeout(API_TIMEOUT);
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

        let src = GitHubLatest::with_mock_base(
            Client::new(),
            "freenet/freenet-core".to_string(),
            &format!("http://{addr}"),
        )
        .unwrap();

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

    const TAG_URL: &str = "https://github.com/freenet/freenet-core/releases/tag/";

    /// A mock GitHub whose API and release page give fixed replies. Returns the
    /// source pointed at it and the number of requests for the release page.
    async fn mock_github(
        api: (StatusCode, &'static str),
        page: (StatusCode, Option<String>),
    ) -> (GitHubLatest, Arc<AtomicUsize>) {
        let page_hits = Arc::new(AtomicUsize::new(0));
        let hits = page_hits.clone();
        let app = Router::new()
            .route(
                "/repos/freenet/freenet-core/releases/latest",
                get(move || async move { (api.0, [("x-ratelimit-remaining", "0")], api.1) }),
            )
            .route(
                "/freenet/freenet-core/releases/latest",
                get(move |request: HeaderMap| async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    assert_eq!(request["user-agent"], "freenet-release-agent");
                    assert_eq!(request["cache-control"], "no-cache");
                    let mut headers = HeaderMap::new();
                    if let Some(location) = page.1 {
                        headers.insert("location", location.parse().unwrap());
                    }
                    (page.0, headers)
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let src = GitHubLatest::with_mock_base(
            Client::new(),
            "freenet/freenet-core".to_string(),
            &format!("http://{addr}"),
        )
        .unwrap();
        (src, page_hits)
    }

    #[tokio::test]
    async fn redirect_answers_when_api_fails() {
        for status in [
            StatusCode::FORBIDDEN,
            StatusCode::TOO_MANY_REQUESTS,
            StatusCode::INTERNAL_SERVER_ERROR,
        ] {
            let page = (StatusCode::FOUND, Some(format!("{TAG_URL}v1.0.2")));
            let (src, page_hits) = mock_github((status, ""), page).await;
            let version = src.fetch_latest().await.expect("redirect must answer");
            assert_eq!(version, Version::new(1, 0, 2), "API status {status}");
            assert_eq!(page_hits.load(Ordering::SeqCst), 1);
        }
    }

    #[tokio::test]
    async fn working_api_wins_without_asking_the_redirect() {
        // The redirect can lag behind the API after a release is published.
        let (src, page_hits) = mock_github(
            (StatusCode::OK, r#"{"tag_name":"v1.0.2"}"#),
            (StatusCode::FOUND, Some(format!("{TAG_URL}v1.0.1"))),
        )
        .await;
        assert_eq!(src.fetch_latest().await.unwrap(), Version::new(1, 0, 2));
        assert_eq!(page_hits.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn unusable_redirect_keeps_the_rate_limit_error() {
        let release = format!("{TAG_URL}v1.0.2");
        for page in [
            (StatusCode::INTERNAL_SERVER_ERROR, None),
            (StatusCode::FOUND, None),
            // Only a redirect counts, whatever headers another reply carries.
            (StatusCode::OK, Some(release)),
            (
                StatusCode::FOUND,
                Some("https://github.com/login".to_string()),
            ),
        ] {
            let (src, page_hits) = mock_github((StatusCode::FORBIDDEN, ""), page.clone()).await;
            let err = src.fetch_latest().await.expect_err("both lookups failed");
            assert!(
                err.downcast_ref::<GitHubRateLimited>().is_some(),
                "page {page:?}: expected GitHubRateLimited, got {err:#}"
            );
            assert_eq!(page_hits.load(Ordering::SeqCst), 1);
        }
    }

    #[tokio::test]
    async fn other_api_errors_are_not_reported_as_rate_limited() {
        // The handler retries these, but gives up on `GitHubRateLimited`.
        let (src, page_hits) = mock_github(
            (StatusCode::INTERNAL_SERVER_ERROR, ""),
            (StatusCode::INTERNAL_SERVER_ERROR, None),
        )
        .await;
        let err = src.fetch_latest().await.expect_err("both lookups failed");
        assert!(err.downcast_ref::<GitHubRateLimited>().is_none(), "{err:#}");
        assert_eq!(page_hits.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn a_hanging_api_leaves_time_for_the_redirect() {
        let budget = crate::server::LatestRetryPolicy::default().max_elapsed;
        assert!(API_TIMEOUT + REDIRECT_TIMEOUT < budget);
    }

    #[test]
    fn only_a_release_url_of_the_repo_names_a_version() {
        let parse = |url: &str| version_from_release_url("freenet/freenet-core", url);
        assert_eq!(
            parse(&format!("{TAG_URL}v1.0.2")),
            Some(Version::new(1, 0, 2))
        );

        for url in [
            "https://github.com/freenet/river/releases/tag/v1.0.2",
            "https://github.com/freenet/freenet-core-x/releases/tag/v1.0.2",
            "http://github.com/freenet/freenet-core/releases/tag/v1.0.2",
            "https://github.com.evil.example/freenet/freenet-core/releases/tag/v1.0.2",
            "https://evil.example/https://github.com/freenet/freenet-core/releases/tag/v1.0.2",
            "/freenet/freenet-core/releases/tag/v1.0.2",
            "https://github.com/login?return_to=/freenet/freenet-core/releases/tag/v1.0.2",
            "https://github.com/freenet/freenet-core/releases",
            "",
        ] {
            assert_eq!(parse(url), None, "{url}");
        }
        for tag in [
            "v",
            "1.0.2",
            "vv1.0.2",
            "v1.0",
            "v1.0.2/",
            "v1.0.2?a=b",
            "v1.0.2#a",
            "v1.0.2 ",
            "v1.0.2/../v9.9.9",
            "vnext",
        ] {
            assert_eq!(parse(&format!("{TAG_URL}{tag}")), None, "{tag}");
        }
    }
}
