//! The domain verification page (`/v{1,2}/hosted/domains`) and its JSON check
//! endpoint (`/v{1,2}/hosted/domains/check?domain=`).
//!
//! Served only while custom domains are enabled, and only on one of the node's
//! own static hosts (try.freenet.org, localhost, its bind address). On a custom
//! domain these paths are contract space like any other path; the middleware
//! never calls in here for one.
//!
//! Nothing from the request is put into the HTML. The page renders every
//! result client-side with `textContent`, from the JSON the check endpoint
//! returns. The check validates the name before any lookup, and its lookups go
//! through [`CustomDomains::diagnose`], so they share the cache's in-flight
//! coalescing and its semaphore (a full semaphore answers "busy", it does not
//! queue).

use std::sync::Arc;

use axum::http::{HeaderValue, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};

use super::{CustomDomains, DomainDiagnosis};

/// Public documentation for setting up a custom domain.
pub(crate) const DOCS_URL: &str = "https://freenet.org/build/manual/custom-domains/";

/// The longest `domain` value echoed back in the JSON. A valid hostname is at
/// most 253 bytes; anything longer is refused by validation anyway.
const MAX_ECHO: usize = 256;

/// `connect-src https:` is what the "Activate HTTPS" button needs: it fetches
/// `https://<domain>/` (mode `no-cors`) so the TLS front end provisions the
/// certificate. Everything else is inline or same-origin.
const PAGE_CSP: &str = "default-src 'none'; script-src 'unsafe-inline'; \
     style-src 'unsafe-inline'; img-src data:; connect-src 'self' https:; \
     base-uri 'none'; form-action 'none'; frame-ancestors 'none'";

const PAGE_HTML: &str = include_str!("assets/domains_page.html");
const PAGE_CSS: &str = include_str!("assets/domains_page.css");
const PAGE_JS: &str = include_str!("assets/domains_page.js");

/// Which of the two endpoints a path names, if either.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Endpoint {
    Page,
    Check,
}

pub(super) fn endpoint_for(path: &str) -> Option<Endpoint> {
    match path {
        "/v1/hosted/domains" | "/v2/hosted/domains" => Some(Endpoint::Page),
        "/v1/hosted/domains/check" | "/v2/hosted/domains/check" => Some(Endpoint::Check),
        _ => None,
    }
}

/// Answer `endpoint`. The caller has already established that the request is
/// on one of the node's own static hosts.
pub(super) async fn serve(
    domains: &Arc<CustomDomains>,
    endpoint: Endpoint,
    method: &Method,
    uri: &axum::http::Uri,
) -> Response {
    if method != Method::GET && method != Method::HEAD {
        let mut resp = StatusCode::METHOD_NOT_ALLOWED.into_response();
        resp.headers_mut()
            .insert(header::ALLOW, HeaderValue::from_static("GET, HEAD"));
        return resp;
    }
    match endpoint {
        Endpoint::Page => page(domains),
        Endpoint::Check => check(domains, uri).await,
    }
}

fn page(domains: &CustomDomains) -> Response {
    // Every target is a validated LDH hostname (`CustomDomains::new`), so it
    // cannot carry markup; escape anyway so that stays true if that changes.
    let target = escape_html(&domains.targets[0]);
    // Fill the template's own placeholders before inserting the CSS and JS,
    // so text inside those assets is never mistaken for a placeholder.
    let html = PAGE_HTML
        .replace("{target}", &target)
        .replace("{docs}", DOCS_URL)
        .replace("{style}", PAGE_CSS)
        .replace("{script}", PAGE_JS);
    let mut resp = axum::response::Html(html).into_response();
    let h = resp.headers_mut();
    h.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(PAGE_CSP),
    );
    h.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    h.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    resp
}

#[derive(serde::Deserialize)]
struct CheckQuery {
    domain: Option<String>,
}

#[derive(serde::Serialize)]
struct CheckError {
    error: &'static str,
}

async fn check(domains: &Arc<CustomDomains>, uri: &axum::http::Uri) -> Response {
    let domain = axum::extract::Query::<CheckQuery>::try_from_uri(uri)
        .ok()
        .and_then(|q| q.0.domain)
        .map(|d| d.trim().to_string())
        .unwrap_or_default();
    if domain.is_empty() {
        return json(
            StatusCode::BAD_REQUEST,
            &CheckError {
                error: "missing ?domain=",
            },
        );
    }
    let mut diagnosis = domains.diagnose(&domain).await;
    truncate_echo(&mut diagnosis);
    // An invalid name is refused before any lookup.
    let status = if diagnosis.hostname_valid {
        StatusCode::OK
    } else {
        StatusCode::BAD_REQUEST
    };
    json(status, &diagnosis)
}

fn truncate_echo(d: &mut DomainDiagnosis) {
    if d.domain.len() > MAX_ECHO {
        let mut end = MAX_ECHO;
        while !d.domain.is_char_boundary(end) {
            end -= 1;
        }
        d.domain.truncate(end);
    }
}

fn json<T: serde::Serialize>(status: StatusCode, body: &T) -> Response {
    let mut resp = (status, axum::Json(body)).into_response();
    let h = resp.headers_mut();
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    resp
}

fn escape_html(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            c => out.push(c),
        }
    }
    out
}

#[cfg(test)]
pub(super) fn escape_html_for_test(s: &str) -> String {
    escape_html(s)
}
