use axum::{
    Extension, Router,
    extract::{Path, RawQuery},
    response::IntoResponse,
    routing::get,
};

use super::*;

/// Registers V2-specific HTTP client API routes.
///
/// Currently identical in behavior to V1; exists as a routing seam for
/// future V2-specific protocol changes.
pub(super) fn routes(config: Config) -> Router {
    Router::new()
        .route("/v2", get(home))
        // No-trailing-slash redirect — see v1.rs for the rationale.
        .route("/v2/contract/web/{key}", get(web_root_redirect_v2))
        // Everything under the key serves contract content; its HTML documents
        // must not be cached (#5323). The redirect above stays outside.
        .merge(no_store_html(
            Router::new()
                .route("/v2/contract/web/{key}/", get(web_home_v2))
                .route("/v2/contract/web/{key}/{*path}", get(web_subpages_v2)),
        ))
        .with_state(config)
}

async fn web_home_v2(
    key: Path<String>,
    rs: Extension<HttpClientApiRequest>,
    // Tolerant: see `hosted_mode_or_default` — absent ⇒ hosted-off, so the
    // standalone `as_router` composition (no HostedMode layer) doesn't 500.
    hosted_mode: Option<Extension<crate::server::HostedMode>>,
    config: axum::extract::State<Config>,
    headers: axum::http::HeaderMap,
    axum::extract::RawQuery(query): axum::extract::RawQuery,
    // Peer address for the token-issuance audit log, read out of the request
    // extensions rather than as a `ConnectInfo` extractor: a router composed
    // without `into_make_service_with_connect_info` (standalone tests) has no
    // `ConnectInfo`, and a required extractor there would 500 the whole route.
    // Same tolerance as `hosted_mode` above.
    extensions: axum::http::Extensions,
) -> Result<axum::response::Response, WebSocketApiError> {
    let host_trusted = request_host_trusted(&headers, &extensions);
    let hosted = hosted_mode_or_default(hosted_mode);
    let handoff_sources =
        crate::server::identity_handoff::receiver_sources(&headers, &extensions, hosted);
    let origin_contracts = extensions.get::<OriginContractMap>();
    web_home(
        key,
        rs,
        config,
        headers,
        ApiVersion::V2,
        query,
        hosted,
        extensions
            .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
            .map(|ci| ci.0),
        host_trusted,
        origin_contracts,
        extensions.get::<crate::server::custom_domains::CustomDomainRequest>(),
        handoff_sources,
        extensions.get::<super::hosted_admission::HostedAdmission>(),
    )
    .await
}

async fn web_subpages_v2(
    Path((key, last_path)): Path<(String, String)>,
    axum::extract::RawQuery(query): axum::extract::RawQuery,
    // Tolerant: see `hosted_mode_or_default`.
    hosted_mode: Option<Extension<crate::server::HostedMode>>,
    headers: axum::http::HeaderMap,
    axum::extract::State(config): axum::extract::State<Config>,
    Extension(rs): Extension<HttpClientApiRequest>,
    // See `web_home_*`: read from extensions so standalone routers do not 500.
    extensions: axum::http::Extensions,
) -> Result<axum::response::Response, WebSocketApiError> {
    let host_trusted = request_host_trusted(&headers, &extensions);
    let hosted = hosted_mode_or_default(hosted_mode);
    let handoff_sources =
        crate::server::identity_handoff::receiver_sources(&headers, &extensions, hosted);
    let origin_contracts = extensions.get::<OriginContractMap>();
    web_subpages(
        key,
        last_path,
        ApiVersion::V2,
        query,
        headers,
        &config,
        rs,
        hosted,
        extensions
            .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
            .map(|ci| ci.0),
        host_trusted,
        origin_contracts,
        extensions.get::<crate::server::custom_domains::CustomDomainRequest>(),
        handoff_sources,
        extensions.get::<super::hosted_admission::HostedAdmission>(),
    )
    .await
}

/// Redirect `/v2/contract/web/{key}` (no trailing slash) to
/// `/v2/contract/web/{key}/` — see v1.rs for the rationale.
async fn web_root_redirect_v2(
    Path(key): Path<String>,
    RawQuery(query): RawQuery,
) -> Result<axum::response::Response, WebSocketApiError> {
    let canonical = build_canonical_shell_url(&key, ApiVersion::V2, None, query.as_deref())?;
    Ok(axum::response::Redirect::permanent(&canonical).into_response())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::{StatusCode, header::LOCATION};

    fn valid_key() -> &'static str {
        "EqJ5YpEEV3XLqEvKWLQHFhGAac2qXzSUoE6k2zbdnXBr"
    }

    /// Smoke test pinning that the v2 redirect carries the v2 prefix
    /// and applies the same validation + filtering that v1 does. The
    /// behaviour is otherwise identical, so the v1 tests cover the
    /// detailed cases — but a copy-paste mistake in v2.rs (e.g.
    /// `ApiVersion::V1` left over from copy) is exactly the kind of
    /// regression a one-shot smoke test catches.
    #[tokio::test]
    async fn no_trailing_slash_redirect_uses_v2_prefix_and_validates_v2() {
        // Happy path: v2 prefix + query preservation + sensitive-param stripping.
        let response = web_root_redirect_v2(
            Path(valid_key().to_string()),
            RawQuery(Some("invite=abc&authToken=evil".into())),
        )
        .await
        .unwrap();
        assert_eq!(response.status(), StatusCode::PERMANENT_REDIRECT);
        let location = response.headers().get(LOCATION).unwrap().to_str().unwrap();
        assert!(
            location.starts_with("/v2/contract/web/"),
            "v2 handler must produce a /v2/ prefix, not /v1/: {location}"
        );
        assert!(location.contains("invite=abc"), "query lost: {location}");
        assert!(
            !location.contains("authToken"),
            "authToken kept: {location}"
        );

        // Invalid-key path: same validation as v1.
        assert!(matches!(
            web_root_redirect_v2(Path("AAAA\r\nInjected: x".into()), RawQuery(None)).await,
            Err(WebSocketApiError::InvalidParam { .. })
        ));
    }
}
