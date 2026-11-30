//! Live upload bandwidth cap HTTP endpoint (`POST /v{1,2}/config/bandwidth-limit`, #6375).
//!
//! Security boundary: reuses `hosted_import::refuse_on_hosted_node` and
//! `hosted_import::import_gate_or_reject` (fail-closed loopback `ConnectInfo`,
//! trusted dashboard `Origin` rejecting `Origin: null` and cross-site origins,
//! and rejection of per-contract `AuthToken`s). Writes through the per-node
//! `ExportOpManagerHandle` extension so concurrent in-process nodes never
//! clobber each other.

use std::net::SocketAddr;

use axum::extract::{ConnectInfo, DefaultBodyLimit};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use serde::{Deserialize, Serialize};

use super::hosted_export::ExportOpManagerHandle;
use super::hosted_import::{import_gate_or_reject, refuse_on_hosted_node};
use super::{ApiVersion, OriginContractMap};
use crate::server::{AllowedHosts, AllowedSourceCidrs};
use crate::transport::live_bandwidth::LiveBandwidthError;

/// Small upper bound on the JSON request body (4 KiB).
const MAX_REQUEST_BYTES: usize = 4096;

#[derive(Debug, Deserialize)]
struct BandwidthLimitRequest {
    /// New upload cap in bytes/sec, or `null` / `0` for unlimited.
    upload_cap_bytes_per_sec: Option<u64>,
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

async fn set_bandwidth_limit_handler(req: axum::extract::Request) -> Response {
    if let Some(refused) = refuse_on_hosted_node(req.extensions()) {
        return refused;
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
        return (status, reason).into_response();
    }

    let op_manager = parts
        .extensions
        .get::<ExportOpManagerHandle>()
        .and_then(ExportOpManagerHandle::current);
    let Some(control) = op_manager.and_then(|om| om.live_bandwidth()) else {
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

    let requested = payload.upload_cap_bytes_per_sec;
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
            (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response()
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
    }

    #[tokio::test]
    async fn rejects_missing_null_and_cross_site_origin() {
        for origin in [None, Some("null"), Some("https://evil.example")] {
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
    async fn rejects_non_loopback_source_and_missing_connect_info() {
        // Non-loopback source IP.
        let app = test_router(false);
        let mut req = Request::builder()
            .method("POST")
            .uri("/v1/config/bandwidth-limit")
            .header("host", "127.0.0.1:7509")
            .header("origin", "http://127.0.0.1:7509")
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
}
