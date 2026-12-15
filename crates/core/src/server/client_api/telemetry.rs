//! Local dashboard telemetry opt-in/opt-out HTTP endpoint (`POST /v{1,2}/config/telemetry`, #6516).
//!
//! Security boundary (identical to `bandwidth_limit.rs`):
//! 1. Refused on hosted nodes (`hosted_import::refuse_on_hosted_node`).
//! 2. Requires loopback `ConnectInfo`, trusted dashboard `Origin` (rejecting
//!    missing `Origin`, `Origin: null`, and cross-site origins), and no
//!    per-contract `AuthToken` (`hosted_import::import_gate_or_reject`).
//! 3. Enforces exact same-origin (`permission_prompts::origin_is_exactly_same_origin`)
//!    so another local server on a different localhost port cannot mutate the
//!    node's telemetry preference.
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
use serde::{Deserialize, Serialize};

use super::hosted_export::ExportOpManagerHandle;
use super::hosted_import::{import_gate_or_reject, refuse_on_hosted_node};
use super::permission_prompts::origin_is_exactly_same_origin;
use super::{ApiVersion, OriginContractMap};
use crate::server::{AllowedHosts, AllowedSourceCidrs};

/// Small upper bound on the JSON request body (4 KiB).
const MAX_REQUEST_BYTES: usize = 4096;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TelemetryPreferenceRequest {
    /// Desired persisted `telemetry-enabled` setting.
    enabled: bool,
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
struct TelemetryPreferenceResponse {
    running_enabled: bool,
    saved_enabled: bool,
    prompted: bool,
    restart_required: bool,
}

pub(super) fn routes(version: ApiVersion) -> Router {
    let path = format!("/{}/config/telemetry", version.prefix());
    Router::new()
        .route(&path, post(set_telemetry_preference_handler))
        .layer(DefaultBodyLimit::max(MAX_REQUEST_BYTES))
}

fn is_json_content_type(headers: &HeaderMap) -> bool {
    headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .is_some_and(|media| media.trim().eq_ignore_ascii_case("application/json"))
}

async fn set_telemetry_preference_handler(req: axum::extract::Request) -> Response {
    if refuse_on_hosted_node(req.extensions()).is_some() {
        return (
            StatusCode::FORBIDDEN,
            "telemetry controls are not available on a hosted node",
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
    let origin_contracts = parts.extensions.get::<OriginContractMap>();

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
            "Rejected telemetry preference request"
        );
        return (
            status,
            "telemetry changes require a loopback request from the local dashboard",
        )
            .into_response();
    }

    if !origin_is_exactly_same_origin(headers) {
        tracing::warn!(
            source_ip = ?source_ip,
            "Rejected telemetry preference request: cross-port or mismatched Origin"
        );
        return (
            StatusCode::FORBIDDEN,
            "telemetry changes must come from the exact dashboard origin",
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
    let control = op_manager.and_then(|om| om.telemetry_control());
    #[cfg(test)]
    let control = control.or_else(|| {
        parts
            .extensions
            .get::<std::sync::Arc<crate::tracing::telemetry::TelemetryControl>>()
            .cloned()
    });
    let Some(control) = control else {
        tracing::warn!("Telemetry preference requested but no telemetry controller is registered");
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "node is not ready to update telemetry settings",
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

    let payload: TelemetryPreferenceRequest = match serde_json::from_slice(&bytes) {
        Ok(p) => p,
        Err(e) => {
            return (StatusCode::BAD_REQUEST, format!("invalid JSON body: {e}")).into_response();
        }
    };

    let enabled = payload.enabled;
    let outcome = tokio::task::spawn_blocking(move || control.set_preference(enabled)).await;
    match outcome {
        Ok(Ok(state)) => (
            StatusCode::OK,
            Json(TelemetryPreferenceResponse {
                running_enabled: state.running_enabled,
                saved_enabled: state.saved_enabled,
                prompted: state.prompted,
                restart_required: state.restart_required,
            }),
        )
            .into_response(),
        Ok(Err(err)) => {
            tracing::error!(error = %err, "Failed to persist telemetry preference");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "failed to save telemetry preference to config.toml",
            )
                .into_response()
        }
        Err(join_err) => {
            tracing::error!(error = %join_err, "Telemetry preference task panicked");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "failed to save telemetry preference",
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

    use axum::Extension;
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    use crate::server::HostedMode;
    use crate::tracing::telemetry::TelemetryControl;

    fn test_router(control: Arc<TelemetryControl>, hosted: bool) -> Router {
        Router::new()
            .merge(routes(ApiVersion::V1))
            .merge(routes(ApiVersion::V2))
            .layer(Extension(control))
            .layer(Extension(HostedMode(hosted)))
            .layer(Extension(ConnectInfo(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                54321,
            ))))
    }

    fn json_request(uri: &str, host: &str, origin: Option<&str>, body: &str) -> Request<Body> {
        let mut builder = Request::builder()
            .method("POST")
            .uri(uri)
            .header("host", host)
            .header("content-type", "application/json");
        if let Some(o) = origin {
            builder = builder.header("origin", o);
        }
        builder.body(Body::from(body.to_string())).unwrap()
    }

    #[tokio::test]
    async fn hosted_node_refuses_telemetry_toggle() {
        let dir = tempfile::tempdir().unwrap();
        let ctrl = Arc::new(TelemetryControl::new(
            false,
            false,
            Some(dir.path().to_path_buf()),
        ));
        let app = test_router(ctrl, true);
        let req = json_request(
            "/v1/config/telemetry",
            "127.0.0.1:7509",
            Some("http://127.0.0.1:7509"),
            r#"{"enabled":true}"#,
        );
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn rejects_missing_cross_site_and_cross_port_origins() {
        let dir = tempfile::tempdir().unwrap();
        let ctrl = Arc::new(TelemetryControl::new(
            false,
            false,
            Some(dir.path().to_path_buf()),
        ));
        for origin in [
            None,
            Some("null"),
            Some("https://evil.example"),
            Some("http://127.0.0.1:8080"),
        ] {
            let app = test_router(Arc::clone(&ctrl), false);
            let req = json_request(
                "/v1/config/telemetry",
                "127.0.0.1:7509",
                origin,
                r#"{"enabled":true}"#,
            );
            let resp = app.oneshot(req).await.unwrap();
            assert_eq!(
                resp.status(),
                StatusCode::FORBIDDEN,
                "origin={origin:?} must be rejected"
            );
        }
    }

    #[tokio::test]
    async fn rejects_non_json_content_type_and_bad_payloads() {
        let dir = tempfile::tempdir().unwrap();
        let ctrl = Arc::new(TelemetryControl::new(
            false,
            false,
            Some(dir.path().to_path_buf()),
        ));

        let app = test_router(Arc::clone(&ctrl), false);
        let req = Request::builder()
            .method("POST")
            .uri("/v1/config/telemetry")
            .header("host", "127.0.0.1:7509")
            .header("origin", "http://127.0.0.1:7509")
            .header("content-type", "text/plain")
            .body(Body::from(r#"{"enabled":true}"#))
            .unwrap();
        assert_eq!(
            app.oneshot(req).await.unwrap().status(),
            StatusCode::UNSUPPORTED_MEDIA_TYPE
        );

        for bad in [
            r#"{}"#,
            r#"{"enabled":true,"extra":1}"#,
            r#"{"enabled":"yes"}"#,
        ] {
            let app = test_router(Arc::clone(&ctrl), false);
            let req = json_request(
                "/v1/config/telemetry",
                "127.0.0.1:7509",
                Some("http://127.0.0.1:7509"),
                bad,
            );
            assert_eq!(
                app.oneshot(req).await.unwrap().status(),
                StatusCode::BAD_REQUEST,
                "bad payload {bad} must return 400"
            );
        }
    }

    #[tokio::test]
    async fn persists_preference_and_marks_prompted_on_v1_and_v2() {
        let dir = tempfile::tempdir().unwrap();
        let cfg_path = dir.path().join("config.toml");
        std::fs::write(&cfg_path, "config-format = 3\ntelemetry-enabled = false\n").unwrap();

        let ctrl = Arc::new(TelemetryControl::new(
            false,
            false,
            Some(dir.path().to_path_buf()),
        ));

        // Enable via /v1
        let app = test_router(Arc::clone(&ctrl), false);
        let req = json_request(
            "/v1/config/telemetry",
            "127.0.0.1:7509",
            Some("http://127.0.0.1:7509"),
            r#"{"enabled":true}"#,
        );
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 4096).await.unwrap();
        let parsed: TelemetryPreferenceResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            parsed,
            TelemetryPreferenceResponse {
                running_enabled: false,
                saved_enabled: true,
                prompted: true,
                restart_required: true,
            }
        );

        let disk: toml::Table =
            toml::from_str(&std::fs::read_to_string(&cfg_path).unwrap()).unwrap();
        assert_eq!(
            disk.get("telemetry-enabled"),
            Some(&toml::Value::Boolean(true))
        );
        assert_eq!(
            disk.get("telemetry-prompted"),
            Some(&toml::Value::Boolean(true))
        );

        // Disable via /v2 -> matches running state (false), so restart_required clears
        let app = test_router(Arc::clone(&ctrl), false);
        let req = json_request(
            "/v2/config/telemetry",
            "127.0.0.1:7509",
            Some("http://127.0.0.1:7509"),
            r#"{"enabled":false}"#,
        );
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 4096).await.unwrap();
        let parsed: TelemetryPreferenceResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            parsed,
            TelemetryPreferenceResponse {
                running_enabled: false,
                saved_enabled: false,
                prompted: true,
                restart_required: false,
            }
        );
    }
}
