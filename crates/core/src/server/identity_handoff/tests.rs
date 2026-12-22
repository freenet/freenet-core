use std::sync::Arc;

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Request, StatusCode, header};
use tower::ServiceExt;

use super::*;

const SOURCE: &str = "https://try.example.org";
const WEB: &str = "https://web.example.org";
const RIVER: &str = "https://river.example.org";

fn handoff() -> IdentityHandoff {
    IdentityHandoff::from_config(Some(SOURCE), &[WEB.to_string(), RIVER.to_string()], true)
        .expect("valid")
        .expect("configured")
}

fn host(h: &str) -> HeaderMap {
    let mut m = HeaderMap::new();
    m.insert(header::HOST, HeaderValue::from_str(h).unwrap());
    m
}

#[test]
fn origins_are_parsed_strictly() {
    let ok = |raw: &str| parse_origin(raw).expect(raw);
    assert_eq!(
        ok("https://try.freenet.org").origin,
        "https://try.freenet.org"
    );
    assert_eq!(ok("https://try.freenet.org").authority, "try.freenet.org");
    assert_eq!(
        ok(" HTTPS://Try.Freenet.Org/ ").origin,
        "https://try.freenet.org"
    );
    assert_eq!(
        ok("https://try.freenet.org:443").origin,
        "https://try.freenet.org"
    );
    let port = ok("https://try.freenet.org:8443");
    assert_eq!(port.origin, "https://try.freenet.org:8443");
    assert_eq!(port.authority, "try.freenet.org:8443");

    for bad in [
        "",
        "try.freenet.org",
        "http://try.freenet.org",
        "https://",
        "https://try.freenet.org/path",
        "https://try.freenet.org?x=1",
        "https://try.freenet.org#f",
        "https://user@try.freenet.org",
        "https://try.freenet.org:0",
        "https://try.freenet.org:99999",
        "https://try.freenet.org:abc",
        "https://localhost",
        "https://127.0.0.1",
        "https://single",
        "https://bad host.org",
        "https://try.freenet.org:443:8443",
        "https://[::1]:443",
        "https://try.freenet.org;frame-ancestors *",
    ] {
        assert!(parse_origin(bad).is_err(), "{bad:?} must be refused");
    }
}

#[test]
fn configuration_needs_both_halves_and_hosted_mode() {
    let web = [WEB.to_string()];
    assert!(matches!(
        IdentityHandoff::from_config(None, &[], true),
        Ok(None)
    ));
    // Blank source counts as unset.
    assert!(matches!(
        IdentityHandoff::from_config(Some("  "), &[], true),
        Ok(None)
    ));
    assert!(IdentityHandoff::from_config(None, &web, true).is_err());
    assert!(IdentityHandoff::from_config(Some(SOURCE), &[], true).is_err());
    assert!(
        IdentityHandoff::from_config(Some(SOURCE), &web, false).is_err(),
        "hosted mode is required"
    );
    assert!(
        IdentityHandoff::from_config(Some(SOURCE), &[SOURCE.to_string()], true).is_err(),
        "the source cannot be a receiver"
    );
    assert!(
        IdentityHandoff::from_config(Some(SOURCE), &["http://web.example.org".into()], true)
            .is_err(),
        "one invalid receiver refuses the whole configuration"
    );
    let dup = IdentityHandoff::from_config(
        Some(SOURCE),
        &[WEB.to_string(), "https://WEB.example.org/".to_string()],
        true,
    )
    .unwrap()
    .unwrap();
    assert_eq!(dup.receiver_origins().collect::<Vec<_>>(), vec![WEB]);
    // Disabled configurations produce no state at all.
    assert!(build(Some(SOURCE), &web, false).is_none());
    assert!(build(Some(SOURCE), &web, true).is_some());
}

#[test]
fn receivers_are_matched_on_the_exact_host() {
    let h = handoff();
    for yes in [
        "web.example.org",
        "WEB.example.org",
        "web.example.org:443",
        "web.example.org.",
        "river.example.org",
    ] {
        assert_eq!(h.source_for_receiver(&host(yes)), Some(SOURCE), "{yes}");
    }
    for no in [
        "try.example.org",
        "evil.example.org",
        "web.example.org.evil.com",
        "xweb.example.org",
        "web.example.org:8443",
        "127.0.0.1:7509",
        "[::1]:7509",
        "localhost",
    ] {
        assert_eq!(h.source_for_receiver(&host(no)), None, "{no}");
    }
    assert_eq!(h.source_for_receiver(&HeaderMap::new()), None);
    assert!(h.is_source_request(&host("try.example.org")));
    assert!(h.is_source_request(&host("TRY.example.org:443")));
    assert!(!h.is_source_request(&host("web.example.org")));
    assert!(!h.is_source_request(&HeaderMap::new()));
}

#[test]
fn receiver_source_is_off_without_hosted_mode_or_configuration() {
    let mut ext = axum::http::Extensions::new();
    let web = host("web.example.org");
    assert_eq!(receiver_source(&web, &ext, true), None, "not configured");
    ext.insert(Arc::new(handoff()));
    assert_eq!(receiver_source(&web, &ext, true), Some(SOURCE));
    assert_eq!(receiver_source(&web, &ext, false), None, "hosted mode off");
    assert_eq!(
        receiver_source(&host("evil.example.org"), &ext, true),
        None,
        "not a receiver"
    );
}

/// The handoff route as the server mounts it, with the given layers.
fn router(handoff: Option<IdentityHandoff>, hosted: bool) -> axum::Router {
    let r = axum::Router::new()
        .route(HANDOFF_PATH, axum::routing::get(handoff_page))
        .layer(axum::Extension(crate::server::HostedMode(hosted)));
    match handoff {
        Some(h) => r.layer(axum::Extension(Arc::new(h))),
        None => r,
    }
}

async fn get(router: axum::Router, host: &str, custom_domain: bool) -> axum::response::Response {
    let mut req = Request::builder()
        .uri(HANDOFF_PATH)
        .header(header::HOST, host)
        .body(Body::empty())
        .unwrap();
    if custom_domain {
        req.extensions_mut()
            .insert(crate::server::custom_domains::CustomDomainRequest {
                host: host.to_string(),
                contract: freenet_stdlib::prelude::ContractInstanceId::new([7; 32]),
                public_origin: Arc::from(SOURCE),
            });
    }
    router.oneshot(req).await.unwrap()
}

#[tokio::test]
async fn source_page_is_served_only_on_the_source_host() {
    let resp = get(router(Some(handoff()), true), "try.example.org", false).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let hv = |name| {
        resp.headers()
            .get(name)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string()
    };
    let csp = hv(header::CONTENT_SECURITY_POLICY);
    assert!(
        csp.ends_with(&format!("frame-ancestors {WEB} {RIVER}")),
        "frame-ancestors must be exactly the receivers: {csp}"
    );
    assert!(csp.contains("default-src 'none'"), "{csp}");
    assert_eq!(hv(header::CACHE_CONTROL), "no-store");
    assert_eq!(hv(header::REFERRER_POLICY), "no-referrer");
    assert_eq!(hv(header::X_CONTENT_TYPE_OPTIONS), "nosniff");
    assert!(hv(header::CONTENT_TYPE).starts_with("text/html"));
    assert!(
        resp.headers().get(header::X_FRAME_OPTIONS).is_none(),
        "X-Frame-Options would forbid the receivers from framing the page"
    );
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let body = String::from_utf8(body.to_vec()).unwrap();
    assert!(body.contains("function freenetIdentityHandoffSource("));
    assert!(
        body.contains(&format!(
            "freenetIdentityHandoffSource.apply(null, [\"{SOURCE}\",[\"{WEB}\",\"{RIVER}\"]]);"
        )),
        "{body}"
    );
}

#[tokio::test]
async fn source_page_is_refused_everywhere_else() {
    let cases: [(&str, Option<IdentityHandoff>, bool, &str, bool); 6] = [
        (
            "receiver host",
            Some(handoff()),
            true,
            "web.example.org",
            false,
        ),
        (
            "other host",
            Some(handoff()),
            true,
            "evil.example.org",
            false,
        ),
        (
            "loopback host",
            Some(handoff()),
            true,
            "127.0.0.1:7509",
            false,
        ),
        ("not configured", None, true, "try.example.org", false),
        (
            "hosted mode off",
            Some(handoff()),
            false,
            "try.example.org",
            false,
        ),
        (
            "custom-domain request",
            Some(handoff()),
            true,
            "try.example.org",
            true,
        ),
    ];
    for (what, h, hosted, req_host, custom) in cases {
        let resp = get(router(h, hosted), req_host, custom).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND, "{what}");
        assert!(
            resp.headers()
                .get(header::CONTENT_SECURITY_POLICY)
                .is_none(),
            "{what}: no page"
        );
    }
}

#[test]
fn shell_csp_frames_the_source_only_on_a_receiver() {
    use super::super::client_api::shell_page_csp;
    let plain = shell_page_csp(None);
    assert!(
        plain.to_str().unwrap().contains("frame-src 'self' blob:;"),
        "{plain:?}"
    );
    let with = shell_page_csp(Some(SOURCE));
    let with = with.to_str().unwrap();
    assert!(
        with.contains(&format!("frame-src 'self' blob: {SOURCE};")),
        "{with}"
    );
    assert!(with.contains("frame-ancestors 'none'"), "{with}");
    assert_eq!(
        with.replace(&format!(" {SOURCE}"), ""),
        plain.to_str().unwrap(),
        "only frame-src changes"
    );
}

#[tokio::test]
async fn shell_runs_the_token_snippet_after_the_handoff_on_a_receiver() {
    let html = crate::server::path_handlers::shell_html_for_handoff_test(true, Some(SOURCE)).await;
    assert!(html.contains("function freenetIdentityHandoff("), "{html}");
    let call = html
        .find(&format!(
            "freenetIdentityHandoff(\"{SOURCE}\", function () {{"
        ))
        .expect("the shell calls the handoff with the source origin");
    let mint = html
        .find("var __freenet_user_token = (function")
        .expect("token snippet present");
    let publish = html
        .find("window.__freenet_user_token = __freenet_user_token;")
        .expect("the global is set for the hosted bar");
    let bridge = html.rfind("freenetBridge(\"").expect("bridge call present");
    assert!(
        call < mint && mint < publish && publish < bridge,
        "the key must be loaded or minted inside the handoff callback, then the bridge started"
    );
    // The snippet appears exactly once: never also at top level, where it
    // would mint before the handoff.
    assert_eq!(
        html.matches("var __freenet_user_token = (function").count(),
        1
    );
}

#[tokio::test]
async fn shell_is_unchanged_off_a_receiver_or_without_hosted_mode() {
    let plain = crate::server::path_handlers::shell_html_for_handoff_test(true, None).await;
    assert!(!plain.contains("freenetIdentityHandoff"));
    assert!(plain.contains("var __freenet_user_token = (function"));
    let not_hosted =
        crate::server::path_handlers::shell_html_for_handoff_test(false, Some(SOURCE)).await;
    assert!(!not_hosted.contains("freenetIdentityHandoff"));
    assert!(!not_hosted.contains("__freenet_user_token = (function"));
}
