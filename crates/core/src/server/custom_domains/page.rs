//! The domain verification page (`/v{1,2}/hosted/domains`) and its JSON check
//! endpoint (`/v{1,2}/hosted/domains/check?domain=`).
//!
//! Served only while custom domains are enabled, and only on the node's own
//! hosts: a static allowed host (try.freenet.org, localhost, its bind address)
//! or a custom-domain target. On a custom domain these paths are contract
//! space like any other path; the middleware never calls in here for one.
//!
//! Nothing from the request is put into the HTML. The page renders every
//! result client-side with `textContent`, from the JSON the check endpoint
//! returns. The check validates the name before any lookup, and its lookups go
//! through [`CustomDomains::diagnose`]: a pool of their own (a full pool
//! answers "busy", it does not queue), coalesced only with other checks, and
//! never cached, so a check cannot change what serving sees.

use std::net::IpAddr;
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
/// on one of the node's own hosts (a static allowed host or a custom-domain
/// target).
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
    withhold_non_public(&mut diagnosis);
    // An invalid name is refused before any lookup.
    let status = if diagnosis.hostname_valid {
        StatusCode::OK
    } else {
        StatusCode::BAD_REQUEST
    };
    json(status, &diagnosis)
}

/// Remove every address that is not public unicast from the JSON: anyone can
/// ask, and a domain pointed at an internal address must not turn this page
/// into a way to read the operator's internal addressing (or anyone's DNS
/// for private ranges). The overlap result is unaffected.
fn withhold_non_public(d: &mut DomainDiagnosis) {
    fn keep_public(addrs: &mut Vec<IpAddr>) -> usize {
        let before = addrs.len();
        addrs.retain(|a| is_public_unicast(*a));
        before - addrs.len()
    }
    d.host_addresses_withheld = keep_public(&mut d.host_addresses);
    d.target_addresses_withheld = keep_public(&mut d.target_addresses);
}

/// Globally routable unicast. Conservative: anything special-purpose
/// (private, loopback, link-local, shared, documentation, benchmarking,
/// reserved, multicast, unique-local, ...) is not public.
pub(super) fn is_public_unicast(addr: IpAddr) -> bool {
    match addr.to_canonical() {
        IpAddr::V4(v4) => {
            let o = v4.octets();
            !(v4.is_private()
                || v4.is_loopback()
                || v4.is_link_local()
                || v4.is_broadcast()
                || v4.is_documentation()
                || v4.is_unspecified()
                || v4.is_multicast()
                || o[0] == 0
                || (o[0] == 100 && (o[1] & 0xc0) == 64) // 100.64.0.0/10
                || (o[0] == 192 && o[1] == 0 && o[2] == 0) // 192.0.0.0/24
                || (o[0] == 198 && (o[1] & 0xfe) == 18) // 198.18.0.0/15
                || o[0] >= 240)
        }
        IpAddr::V6(v6) => {
            let seg = v6.segments();
            // Global unicast is 2000::/3; within it, exclude documentation
            // (2001:db8::/32), the 2001::/23 special-purpose block and 6to4
            // (2002::/16, which embeds an IPv4 address that may be private).
            (seg[0] & 0xe000) == 0x2000
                && !(seg[0] == 0x2001 && seg[1] == 0x0db8)
                && !(seg[0] == 0x2001 && seg[1] < 0x0200)
                && seg[0] != 0x2002
        }
    }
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
