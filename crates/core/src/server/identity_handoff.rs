//! Hosted identity handoff: lets a hosted-mode user keep their data when the
//! service moves to another hostname of the same node.
//!
//! # Why
//!
//! In hosted mode each browser's identity is a random access key that the
//! shell page keeps in `localStorage` (`shell_user_token.js`). Storage is per
//! origin, so a user who used `https://try.freenet.org` has no key on
//! `https://web.freenet.org`, and the shell there would mint a new, empty
//! identity. Both hostnames are served by the same node, so moving the user
//! only means putting the same key string into the new origin's storage. No
//! data moves.
//!
//! # How
//!
//! * **Source.** `GET /v1/hosted/handoff` on a source origin serves a small
//!   page (`identity_handoff_source.js`). Loaded in an iframe by a shell on an
//!   allowed origin, it answers that shell's request with the key in its own
//!   `localStorage`, or with `null`. It never mints one.
//! * **Receiver.** A shell page served on an allowed origin, when it has no key
//!   yet, loads that page from each source, at the same time, in hidden
//!   iframes and waits for the answers
//!   (`identity_handoff_receiver.js`): up to 5 s for the frame to load, then up
//!   to 1 s for the reply once it has (a failed load shows an error page and
//!   counts as loaded, so it too ends after that 1 s). If several sources have
//!   a key, the one listed first wins. It then
//!   loads or mints the key as on any other origin. A key already stored is
//!   never overwritten, and a shell that has one is not delayed. The handoff
//!   runs once per receiving origin whatever its outcome, so if that attempt
//!   fails or is too slow the browser gets a fresh identity there, which the
//!   user can replace with the old one through Restore.
//!
//! `identity-handoff-source` may list several origins, in order of preference.
//! An origin may be both a source and a receiver: it never asks itself. The
//! public node lists `web.` then `try.`: new visitors get their key on `web.`
//! (visits to `try.` are redirected there), and `river.` must find it, while
//! some older visitors have a key only on `try.`.
//!
//! The iframe sees the source origin's own (unpartitioned) storage only because
//! the receiving origin is the same site (`freenet.org`) in every engine's
//! storage partitioning. A receiving origin on another site would get an empty,
//! partitioned storage and so a fresh key; it would not leak anything, but it
//! would not work either.
//!
//! # Security
//!
//! The key unlocks every app's delegate secrets for that user, so it must
//! never reach an origin the operator does not control.
//!
//! * The receiving origins are an explicit operator allowlist
//!   (`identity-handoff-origins`). They are never derived from custom-domain
//!   verification: a custom domain's DNS owner can repoint it and run their own
//!   code on that origin at any time. List only origins the operator owns.
//! * The source page is served only when the request's `Host` is a source
//!   host, never on a custom-domain request, and with
//!   `Content-Security-Policy: frame-ancestors <allowlist>`, where the
//!   allowlist is the receiving origins other than that source itself.
//! * The page answers only its own parent window, only when that parent's
//!   origin (the browser-supplied `event.origin`) is allowlisted, and posts the
//!   reply with that exact origin as the target.
//! * The receiver accepts a source's reply only from that source's origin AND
//!   from the iframe it created for it.
//! * Hosted mode is required, as for custom domains.

use std::sync::Arc;

use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};

/// Path of the source page. On the public host's reverse proxy it must be in
/// the path allowlist (see `docs/custom-domains.md`).
pub(crate) const HANDOFF_PATH: &str = "/v1/hosted/handoff";

/// The receiving shell's script. Defines `freenetIdentityHandoff`.
pub(crate) const RECEIVER_JS: &str =
    include_str!("path_handlers/assets/identity_handoff_receiver.js");

/// The source page's script. Defines `freenetIdentityHandoffSource`.
const SOURCE_JS: &str = include_str!("path_handlers/assets/identity_handoff_source.js");

/// A validated `https` origin.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Origin {
    /// `https://host` or `https://host:port` (port omitted when 443).
    origin: String,
    /// What a browser sends as `Host` for it: `host` or `host:port`.
    authority: String,
}

/// Parse an operator-supplied origin: `https://` plus a hostname and an
/// optional port, nothing else (an optional trailing `/` is accepted).
/// Lowercased; `:443` is dropped.
fn parse_origin(raw: &str) -> Result<Origin, String> {
    let trimmed = raw.trim();
    let lower = trimmed.to_ascii_lowercase();
    let rest = lower
        .strip_prefix("https://")
        .ok_or_else(|| format!("{trimmed:?}: must start with https://"))?;
    let rest = rest.strip_suffix('/').unwrap_or(rest);
    if rest.is_empty() || rest.contains(['/', '?', '#', '@', '\\']) || rest.matches(':').count() > 1
    {
        return Err(format!(
            "{trimmed:?}: must be https://host or https://host:port, with no path"
        ));
    }
    let (host, port) = match rest.rsplit_once(':') {
        Some((host, port)) => {
            let port: u16 = port
                .parse()
                .ok()
                .filter(|p| *p != 0)
                .ok_or_else(|| format!("{trimmed:?}: invalid port"))?;
            (host, (port != 443).then_some(port))
        }
        None => (rest, None),
    };
    let host =
        super::custom_domains::normalize_hostname(host).map_err(|e| format!("{trimmed:?}: {e}"))?;
    let authority = match port {
        Some(p) => format!("{host}:{p}"),
        None => host,
    };
    Ok(Origin {
        origin: format!("https://{authority}"),
        authority,
    })
}

/// Parse a list of origins, dropping repeats. One invalid origin refuses the
/// whole list.
fn parse_origins<'a>(raw: impl Iterator<Item = &'a str>) -> Result<Vec<Origin>, String> {
    let mut parsed: Vec<Origin> = Vec::new();
    for raw in raw {
        let origin = parse_origin(raw)?;
        if !parsed.contains(&origin) {
            parsed.push(origin);
        }
    }
    Ok(parsed)
}

/// The request's `Host` as an authority comparable with [`Origin::authority`]:
/// lowercased, a trailing dot on the name and a `:443` port removed.
fn request_authority(headers: &HeaderMap) -> Option<String> {
    let raw = headers.get(header::HOST)?.to_str().ok()?.trim();
    let lower = raw.to_ascii_lowercase();
    // An IP-literal Host can never equal a configured origin (those are
    // hostnames), so it needs no port parsing.
    if lower.starts_with('[') {
        return Some(lower);
    }
    let (name, port) = match lower.rsplit_once(':') {
        Some((name, port)) => (name, Some(port)),
        None => (lower.as_str(), None),
    };
    let name = name.strip_suffix('.').unwrap_or(name);
    Some(match port {
        Some("443") | None => name.to_string(),
        Some(p) => format!("{name}:{p}"),
    })
}

/// A receiving origin and the source origins its shell asks, in order of
/// preference. Never empty, and never contains the receiving origin itself.
#[derive(Debug)]
struct Receiver {
    origin: Origin,
    sources: Vec<String>,
}

/// The validated handoff configuration. Present (as a request `Extension`)
/// only when the feature is on.
#[derive(Debug)]
pub(crate) struct IdentityHandoff {
    /// In order of preference.
    sources: Vec<Origin>,
    receivers: Vec<Receiver>,
}

impl IdentityHandoff {
    /// Validate the configuration. `source` is one origin or several separated
    /// by commas, in order of preference. `Ok(None)` when the feature is not
    /// configured at all.
    pub(crate) fn from_config(
        source: Option<&str>,
        receivers: &[String],
        hosted_mode: bool,
    ) -> Result<Option<Self>, String> {
        let source = source.map(str::trim).filter(|s| !s.is_empty());
        let source = match (source, receivers.is_empty()) {
            (None, true) => return Ok(None),
            (None, false) => {
                return Err(
                    "identity-handoff-origins is set but identity-handoff-source is not".into(),
                );
            }
            (Some(_), true) => {
                return Err(
                    "identity-handoff-source is set but identity-handoff-origins is empty".into(),
                );
            }
            (Some(source), false) => source,
        };
        if !hosted_mode {
            return Err("the identity handoff requires hosted mode".into());
        }
        let sources = parse_origins(source.split(','))?;
        let receivers = parse_origins(receivers.iter().map(String::as_str))?
            .into_iter()
            .map(|origin| {
                let asks: Vec<String> = sources
                    .iter()
                    .filter(|s| **s != origin)
                    .map(|s| s.origin.clone())
                    .collect();
                if asks.is_empty() {
                    return Err(format!(
                        "{}: the only handoff source cannot also receive",
                        origin.origin
                    ));
                }
                Ok(Receiver {
                    origin,
                    sources: asks,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let handoff = Self { sources, receivers };
        // Also keeps every source page's frame-ancestors list non-empty.
        if let Some(unused) = handoff
            .sources
            .iter()
            .find(|s| handoff.receivers_of(s).is_empty())
        {
            return Err(format!(
                "{}: no other origin receives from this handoff source",
                unused.origin
            ));
        }
        Ok(Some(handoff))
    }

    /// The source origins, in order of preference.
    pub(crate) fn source_origins(&self) -> impl Iterator<Item = &str> {
        self.sources.iter().map(|o| o.origin.as_str())
    }

    /// The allowed receiving origins.
    pub(crate) fn receiver_origins(&self) -> impl Iterator<Item = &str> {
        self.receivers.iter().map(|r| r.origin.origin.as_str())
    }

    /// The origins `source` may hand a key to: every receiver but itself.
    fn receivers_of(&self, source: &Origin) -> Vec<&str> {
        self.receiver_origins()
            .filter(|r| *r != source.origin)
            .collect()
    }

    /// When `headers` name one of the receiving origins' hosts, the source
    /// origins the shell should ask, in order of preference; otherwise empty.
    /// Matching is on `Host`, which the reverse proxy passes through unchanged
    /// (custom domains rely on the same).
    fn sources_for_receiver(&self, headers: &HeaderMap) -> &[String] {
        let Some(authority) = request_authority(headers) else {
            return &[];
        };
        self.receivers
            .iter()
            .find(|r| r.origin.authority == authority)
            .map_or(&[], |r| r.sources.as_slice())
    }

    /// The source whose host `headers` name, if any.
    fn requested_source(&self, headers: &HeaderMap) -> Option<&Origin> {
        let authority = request_authority(headers)?;
        self.sources.iter().find(|s| s.authority == authority)
    }

    /// `Content-Security-Policy` of `source`'s page.
    fn source_page_csp(&self, source: &Origin) -> String {
        format!(
            "default-src 'none'; script-src 'unsafe-inline'; base-uri 'none'; \
             form-action 'none'; frame-ancestors {}",
            self.receivers_of(source).join(" ")
        )
    }

    /// The page served on `source`.
    fn source_page(&self, source: &Origin) -> Response {
        // Origins are validated (`https://` + LDH host + port), so they need no
        // escaping; JSON-encode and escape `<` anyway so no value can close the
        // `<script>`.
        let args = serde_json::to_string(&(&source.origin, self.receivers_of(source)))
            .unwrap_or_else(|_| "[\"\",[]]".to_string())
            .replace('<', "\\u003c");
        let body = format!(
            "<!DOCTYPE html>\n<html lang=\"en\"><head><meta charset=\"utf-8\">\
             <title>Freenet</title></head><body>\n<script>\n{SOURCE_JS}\n\
             freenetIdentityHandoffSource.apply(null, {args});\n</script>\n</body></html>\n"
        );
        let mut resp = (StatusCode::OK, body).into_response();
        let h = resp.headers_mut();
        h.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/html; charset=utf-8"),
        );
        h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        h.insert(
            header::REFERRER_POLICY,
            HeaderValue::from_static("no-referrer"),
        );
        h.insert(
            header::X_CONTENT_TYPE_OPTIONS,
            HeaderValue::from_static("nosniff"),
        );
        match HeaderValue::from_str(&self.source_page_csp(source)) {
            Ok(csp) => {
                h.insert(header::CONTENT_SECURITY_POLICY, csp);
            }
            // Unreachable for validated origins; never serve the page without
            // its frame-ancestors restriction.
            Err(_) => return not_found(),
        }
        resp
    }
}

/// Build the handoff state for the server, logging why it is off when the
/// configuration is present but unusable.
pub(crate) fn build(
    source: Option<&str>,
    receivers: &[String],
    hosted_mode: bool,
) -> Option<Arc<IdentityHandoff>> {
    match IdentityHandoff::from_config(source, receivers, hosted_mode) {
        Ok(None) => None,
        Ok(Some(handoff)) => {
            tracing::warn!(
                sources = ?handoff.source_origins().collect::<Vec<_>>(),
                receivers = ?handoff.receiver_origins().collect::<Vec<_>>(),
                "Identity handoff ENABLED: shells on the receiving origins ask the \
                 source origins for the visitor's access key. List only origins you control."
            );
            Some(Arc::new(handoff))
        }
        Err(e) => {
            tracing::error!(error = %e, "Identity handoff DISABLED: invalid configuration");
            None
        }
    }
}

/// For the shell route: the source origins to ask, in order of preference, when
/// this request is for a receiving origin on a hosted node with the handoff on.
/// Empty otherwise.
pub(crate) fn receiver_sources<'a>(
    headers: &HeaderMap,
    extensions: &'a axum::http::Extensions,
    hosted_mode: bool,
) -> &'a [String] {
    if !hosted_mode {
        return &[];
    }
    extensions
        .get::<Arc<IdentityHandoff>>()
        .map_or(&[], |h| h.sources_for_receiver(headers))
}

fn not_found() -> Response {
    let mut resp = (StatusCode::NOT_FOUND, "Not found").into_response();
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

/// `GET /v1/hosted/handoff`. 404 unless the handoff is on, the node is in
/// hosted mode, the request is for a source host and it did not arrive on a
/// custom domain.
pub(crate) async fn handoff_page(
    headers: HeaderMap,
    extensions: axum::http::Extensions,
) -> Response {
    let hosted = extensions
        .get::<crate::server::HostedMode>()
        .is_some_and(|h| h.0);
    let Some(handoff) = extensions.get::<Arc<IdentityHandoff>>() else {
        return not_found();
    };
    if !hosted
        || extensions
            .get::<super::custom_domains::CustomDomainRequest>()
            .is_some()
    {
        return not_found();
    }
    let Some(source) = handoff.requested_source(&headers) else {
        return not_found();
    };
    // Debug level because anyone can request it. No key or address is logged.
    tracing::debug!("Served the identity-handoff source page");
    handoff.source_page(source)
}

#[cfg(test)]
mod tests;
