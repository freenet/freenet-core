//! Live upload bandwidth cap HTTP endpoint (`POST /v{1,2}/config/bandwidth-limit`, #6375).
//!
//! Security boundary:
//! 1. Refused on hosted nodes (`hosted_import::refuse_on_hosted_node`).
//! 2. Requires loopback `ConnectInfo`, trusted dashboard `Origin` (rejecting
//!    missing `Origin`, `Origin: null`, and cross-site origins), and no
//!    per-contract `AuthToken` (`hosted_import::import_gate_or_reject`).
//! 3. Enforces exact same-origin (`permission_prompts::origin_is_exactly_same_origin`)
//!    so another local server on a different localhost port cannot mutate the
//!    node's upload cap.
//! 4. Requires `Content-Type: application/json` (415 otherwise), blocking
//!    CORS-preflightless simple `POST` requests.
//! 5. Writes through the per-node `ExportOpManagerHandle` extension so
//!    concurrent in-process nodes never clobber each other.

use std::net::SocketAddr;

use axum::extract::{ConnectInfo, DefaultBodyLimit};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use serde::{Deserialize, Deserializer, Serialize};

use super::hosted_export::ExportOpManagerHandle;
use super::hosted_import::{import_gate_or_reject, refuse_on_hosted_node};
use super::permission_prompts::origin_is_exactly_same_origin;
use super::{ApiVersion, OriginContractMap};
use crate::server::{AllowedHosts, AllowedSourceCidrs};
use crate::transport::live_bandwidth::LiveBandwidthError;

/// Small upper bound on the JSON request body (4 KiB).
const MAX_REQUEST_BYTES: usize = 4096;

/// Distinguishes an explicitly provided `null` (remove cap) from a missing
/// field (client error 400) so `{}` or typos never silently uncap the node.
#[derive(Debug, Default)]
enum RequiredCap {
    #[default]
    Missing,
    Present(Option<u64>),
}

fn deserialize_required_cap<'de, D>(deserializer: D) -> Result<RequiredCap, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(RequiredCap::Present(Option::<u64>::deserialize(
        deserializer,
    )?))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct BandwidthLimitRequest {
    /// New upload cap in bytes/sec, or `null` / `0` for unlimited.
    #[serde(default, deserialize_with = "deserialize_required_cap")]
    upload_cap_bytes_per_sec: RequiredCap,
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
struct BandwidthLimitResponse {
    upload_cap_bytes_per_sec: Option<u64>,
    recommended_min_bytes_per_sec: usize,
}

pub(super) fn routes(version: ApiVersion) -> Router {
    let path = format!("/{}/config/bandwidth-limit", version.prefix());
    Router::new()
        .route(&path, post(set_bandwidth_limit_handler))
        .layer(DefaultBodyLimit::max(MAX_REQUEST_BYTES))
}

fn is_json_content_type(headers: &HeaderMap) -> bool {
    headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .is_some_and(|media| media.trim().eq_ignore_ascii_case("application/json"))
}

async fn set_bandwidth_limit_handler(req: axum::extract::Request) -> Response {
    if refuse_on_hosted_node(req.extensions()).is_some() {
        return (
            StatusCode::FORBIDDEN,
            "bandwidth limit controls are not available on a hosted node",
        )
            .into_response();
    }

    let (parts, body) = req.into_parts();
    let headers = &parts.headers;

    let source_ip = parts
        .extensions
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ci| ci.0.ip());
    let allowed_hosts = parts.extensions.get::<AllowedHosts>();
    let allowed_source_cidrs = parts.extensions.get::<AllowedSourceCidrs>();
    let empty_origin_contracts: OriginContractMap = std::sync::Arc::new(dashmap::DashMap::new());
    let origin_contracts = parts
        .extensions
        .get::<OriginContractMap>()
        .unwrap_or(&empty_origin_contracts);

    if let Err((status, reason)) = import_gate_or_reject(
        headers,
        source_ip,
        allowed_hosts,
        allowed_source_cidrs,
        parts.uri.query(),
        origin_contracts,
    ) {
        tracing::warn!(
            source_ip = ?source_ip,
            reason,
            "Rejected live bandwidth-limit request"
        );
        return (
            status,
            "bandwidth limit changes require a loopback request from the local dashboard",
        )
            .into_response();
    }

    // Unlike `hosted_import` (which requires a bundle AEAD key), this endpoint
    // has no second factor; enforce exact Origin == Host (including port) so
    // another local server on a different localhost port cannot CSRF it.
    if !origin_is_exactly_same_origin(headers) {
        tracing::warn!(
            source_ip = ?source_ip,
            "Rejected live bandwidth-limit request: cross-port or mismatched Origin"
        );
        return (
            StatusCode::FORBIDDEN,
            "bandwidth limit changes must come from the exact dashboard origin",
        )
            .into_response();
    }

    if !is_json_content_type(headers) {
        return (
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "Content-Type must be application/json",
        )
            .into_response();
    }

    let op_manager = parts
        .extensions
        .get::<ExportOpManagerHandle>()
        .and_then(ExportOpManagerHandle::current);
    let control = op_manager.and_then(|om| om.live_bandwidth());
    #[cfg(test)]
    let control = control.or_else(|| {
        parts
            .extensions
            .get::<std::sync::Arc<crate::transport::live_bandwidth::LiveBandwidthControl>>()
            .cloned()
    });
    let Some(control) = control else {
        tracing::warn!("Live bandwidth limit requested but no live controller is registered");
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "node is not ready to update bandwidth limits",
        )
            .into_response();
    };

    let bytes = match axum::body::to_bytes(body, MAX_REQUEST_BYTES).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return (
                StatusCode::PAYLOAD_TOO_LARGE,
                "request body exceeds maximum size",
            )
                .into_response();
        }
    };

    let payload: BandwidthLimitRequest = match serde_json::from_slice(&bytes) {
        Ok(p) => p,
        Err(e) => {
            return (StatusCode::BAD_REQUEST, format!("invalid JSON body: {e}")).into_response();
        }
    };

    let requested = match payload.upload_cap_bytes_per_sec {
        RequiredCap::Missing => {
            return (
                StatusCode::BAD_REQUEST,
                "missing required field 'upload_cap_bytes_per_sec'",
            )
                .into_response();
        }
        RequiredCap::Present(cap) => cap,
    };

    let outcome = tokio::task::spawn_blocking(move || control.set_limit(requested)).await;
    match outcome {
        Ok(Ok(state)) => (
            StatusCode::OK,
            Json(BandwidthLimitResponse {
                upload_cap_bytes_per_sec: state.upload_cap_bytes_per_sec,
                recommended_min_bytes_per_sec: state.recommended_min_bytes_per_sec,
            }),
        )
            .into_response(),
        Ok(Err(err @ LiveBandwidthError::OutOfBounds { .. })) => {
            (StatusCode::BAD_REQUEST, err.to_string()).into_response()
        }
        Ok(Err(err @ LiveBandwidthError::PersistFailed(_))) => {
            tracing::error!(error = %err, "Failed to persist live bandwidth limit");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "failed to save bandwidth limit to config.toml",
            )
                .into_response()
        }
        Err(join_err) => {
            tracing::error!(error = %join_err, "Live bandwidth update task panicked");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "failed to apply bandwidth limit",
            )
                .into_response()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr};
    use std::sync::Arc;

    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    use crate::server::{AuthToken, HostedMode};
    use crate::simulation::VirtualTime;
    use crate::transport::egress_cap::EgressCap;
    use crate::transport::global_bandwidth::GlobalBandwidthManager;
    use crate::transport::live_bandwidth::LiveBandwidthControl;

    fn test_router(hosted: bool) -> Router {
        let mut router = routes(ApiVersion::V1).merge(routes(ApiVersion::V2));
        if hosted {
            router = router.layer(axum::Extension(HostedMode(true)));
        }
        router
    }

    fn loopback_post(path: &str, origin: Option<&str>, body: &str) -> Request<Body> {
        let mut builder = Request::builder()
            .method("POST")
            .uri(path)
            .header("host", "127.0.0.1:7509")
            .header("content-type", "application/json");
        if let Some(origin) = origin {
            builder = builder.header("origin", origin);
        }
        let mut req = builder.body(Body::from(body.to_owned())).unwrap();
        req.extensions_mut().insert(ConnectInfo(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            54321,
        )));
        req
    }

    fn wired_control(
        config_path: Option<std::path::PathBuf>,
    ) -> (
        Arc<LiveBandwidthControl>,
        Arc<GlobalBandwidthManager>,
        Arc<EgressCap>,
    ) {
        let vt = VirtualTime::new();
        let gbm = Arc::new(GlobalBandwidthManager::new(0, Some(1_000_000)));
        let cap = Arc::new(EgressCap::new_live(0, vt));
        let ctrl = Arc::new(LiveBandwidthControl::new(
            Arc::clone(&gbm),
            config_path,
            64,
            1_000_000,
        ));
        ctrl.attach_egress_cap(Arc::clone(&cap));
        (ctrl, gbm, cap)
    }

    #[tokio::test]
    async fn rejects_hosted_node() {
        let app = test_router(true);
        let req = loopback_post(
            "/v1/config/bandwidth-limit",
            Some("http://127.0.0.1:7509"),
            r#"{"upload_cap_bytes_per_sec":500000}"#,
        );
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
        let text = String::from_utf8(
            axum::body::to_bytes(resp.into_body(), 4096)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap();
        assert!(
            !text.contains("import"),
            "error text should not mention import: {text}"
        );
    }

    #[tokio::test]
    async fn rejects_missing_null_cross_site_and_cross_port_localhost_origin() {
        for origin in [
            None,
            Some("null"),
            Some("https://evil.example"),
            Some("http://127.0.0.1:3000"),
            Some("http://localhost:7509"),
        ] {
            let app = test_router(false);
            let req = loopback_post(
                "/v1/config/bandwidth-limit",
                origin,
                r#"{"upload_cap_bytes_per_sec":500000}"#,
            );
            let resp = app.oneshot(req).await.unwrap();
            assert_eq!(
                resp.status(),
                StatusCode::FORBIDDEN,
                "origin {origin:?} must be rejected"
            );
        }
    }

    #[tokio::test]
    async fn rejects_non_json_content_type() {
        let (ctrl, _, _) = wired_control(None);
        let app = test_router(false).layer(axum::Extension(ctrl));
        let mut req = Request::builder()
            .method("POST")
            .uri("/v1/config/bandwidth-limit")
            .header("host", "127.0.0.1:7509")
            .header("origin", "http://127.0.0.1:7509")
            .header("content-type", "text/plain")
            .body(Body::from(r#"{"upload_cap_bytes_per_sec":500000}"#))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            54321,
        )));
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }

    #[tokio::test]
    async fn rejects_non_loopback_source_and_missing_connect_info() {
        // Non-loopback source IP.
        let app = test_router(false);
        let mut req = Request::builder()
            .method("POST")
            .uri("/v1/config/bandwidth-limit")
            .header("host", "127.0.0.1:7509")
            .header("origin", "http://127.0.0.1:7509")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"upload_cap_bytes_per_sec":500000}"#))
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::new(192, 168, 1, 50)),
            54321,
        )));
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);

        // Missing ConnectInfo (fail closed).
        let app = test_router(false);
        let req = Request::builder()
            .method("POST")
            .uri("/v2/config/bandwidth-limit")
            .header("host", "127.0.0.1:7509")
            .header("origin", "http://127.0.0.1:7509")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"upload_cap_bytes_per_sec":500000}"#))
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn rejects_contract_auth_token() {
        let origin_contracts: OriginContractMap = Arc::new(dashmap::DashMap::new());
        let token = AuthToken::from("contract-secret-token".to_string());
        origin_contracts.insert(
            token,
            super::super::OriginContract {
                contract_id: freenet_stdlib::prelude::ContractInstanceId::new([7u8; 32]),
                client_id: crate::client_events::ClientId::FIRST,
                last_accessed: tokio::time::Instant::now(),
            },
        );

        let app = test_router(false).layer(axum::Extension(origin_contracts));
        let mut req = loopback_post(
            "/v1/config/bandwidth-limit",
            Some("http://127.0.0.1:7509"),
            r#"{"upload_cap_bytes_per_sec":500000}"#,
        );
        req.headers_mut().insert(
            axum::http::header::AUTHORIZATION,
            "Bearer contract-secret-token".parse().unwrap(),
        );
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn returns_503_when_node_not_wired() {
        let app = test_router(false);
        let req = loopback_post(
            "/v1/config/bandwidth-limit",
            Some("http://127.0.0.1:7509"),
            r#"{"upload_cap_bytes_per_sec":500000}"#,
        );
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn end_to_end_live_update_validation_and_persistence() {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("config.toml");
        std::fs::write(&config_path, "mode = \"network\"\nmax_connections = 64\n").unwrap();

        let (ctrl, gbm, cap) = wired_control(Some(config_path.clone()));
        let app = test_router(false).layer(axum::Extension(ctrl));

        // 1. V1 set cap to 500 KB/s.
        let resp = app
            .clone()
            .oneshot(loopback_post(
                "/v1/config/bandwidth-limit",
                Some("http://127.0.0.1:7509"),
                r#"{"upload_cap_bytes_per_sec":500000}"#,
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body: BandwidthLimitResponse =
            serde_json::from_slice(&axum::body::to_bytes(resp.into_body(), 4096).await.unwrap())
                .unwrap();
        assert_eq!(body.upload_cap_bytes_per_sec, Some(500_000));
        assert_eq!(gbm.total_limit(), 500_000);
        assert_eq!(cap.rate_bytes_per_sec(), 500_000);

        // 2. Empty object `{}` and unknown fields must return 400 (not silently uncap).
        for bad_json in [
            "{}",
            r#"{"upload_cap":250000}"#,
            r#"{"upload_cap_bytes_per_sec":250000,"extra":1}"#,
            r#"{"upload_cap_bytes_per_sec":9999}"#,
            r#"{"upload_cap_bytes_per_sec":10000000001}"#,
            "not json",
        ] {
            let resp = app
                .clone()
                .oneshot(loopback_post(
                    "/v1/config/bandwidth-limit",
                    Some("http://127.0.0.1:7509"),
                    bad_json,
                ))
                .await
                .unwrap();
            assert_eq!(
                resp.status(),
                StatusCode::BAD_REQUEST,
                "body {bad_json} must be 400"
            );
            assert_eq!(gbm.total_limit(), 500_000, "cap must remain unchanged");
        }

        // 3. Oversized body (> 4096 B) returns 413.
        let big = format!(
            r#"{{"upload_cap_bytes_per_sec":500000,"pad":"{}"}}"#,
            "x".repeat(5000)
        );
        let resp = app
            .clone()
            .oneshot(loopback_post(
                "/v1/config/bandwidth-limit",
                Some("http://127.0.0.1:7509"),
                &big,
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);

        // 4. V2 clear cap via explicit `null`.
        let resp = app
            .clone()
            .oneshot(loopback_post(
                "/v2/config/bandwidth-limit",
                Some("http://127.0.0.1:7509"),
                r#"{"upload_cap_bytes_per_sec":null}"#,
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body: BandwidthLimitResponse =
            serde_json::from_slice(&axum::body::to_bytes(resp.into_body(), 4096).await.unwrap())
                .unwrap();
        assert_eq!(body.upload_cap_bytes_per_sec, None);
        assert_eq!(gbm.total_limit(), 0);
        assert!(!cap.is_enabled());
        let disk = std::fs::read_to_string(&config_path).unwrap();
        let parsed: toml::Table = toml::from_str(&disk).unwrap();
        assert_eq!(
            parsed["total_bandwidth_limit"].as_integer(),
            Some(0),
            "HTTP null cap must persist total_bandwidth_limit = 0 so Unlimited survives restart"
        );

        // 5. Persist failure returns 500 with generic message and leaves cap unchanged.
        std::fs::remove_file(&config_path).unwrap();
        let resp = app
            .oneshot(loopback_post(
                "/v1/config/bandwidth-limit",
                Some("http://127.0.0.1:7509"),
                r#"{"upload_cap_bytes_per_sec":250000}"#,
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let msg = String::from_utf8(
            axum::body::to_bytes(resp.into_body(), 4096)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap();
        assert_eq!(msg, "failed to save bandwidth limit to config.toml");
        assert_eq!(gbm.total_limit(), 0);
    }
}
