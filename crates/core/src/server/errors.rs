use axum::http::StatusCode;
use axum::response::{Html, IntoResponse, Response};
use freenet_stdlib::client_api::{ErrorKind, RequestError};
use freenet_stdlib::prelude::ContractInstanceId;
use std::fmt::{Display, Formatter};

#[derive(Debug, Clone)]
pub(super) enum WebSocketApiError {
    /// Something went wrong when calling the user repo.
    InvalidParam {
        error_cause: String,
    },
    NodeError {
        error_cause: String,
    },
    AxumError {
        error: ErrorKind,
    },
    MissingContract {
        instance_id: ContractInstanceId,
    },
    /// The network GET for this contract exhausted its retries without locating
    /// it — `ContractResponse::NotFound`.
    ///
    /// Its own variant rather than reusing `AxumError(RequestError(Timeout))`,
    /// for two reasons. It is not a timeout, and saying so in the one type the
    /// HTTP layer logs and renders from would mislead the next person reading a
    /// trace. And it must NOT inherit `retry_loading_page`: that page refreshes
    /// every `RETRY_REFRESH_SECS` forever, which is defensible for a timeout
    /// (the node has peers and is making progress on THIS get) but not here,
    /// where the identical reply is produced for a contract that is merely slow
    /// to propagate AND for a key that will never resolve. A typo'd URL left
    /// open in a tab would otherwise re-issue a network GET every minute for as
    /// long as the tab lives — see `.claude/rules/browser-assets.md`, "assume
    /// every open tab pays the cost".
    ///
    /// So: the transient STATUS and headers (503 + `Retry-After`), which is what
    /// a programmatic client needs in order to come back later instead of
    /// writing the contract off, with a page that states the situation and lets
    /// a human retry deliberately.
    ContractNotFound {
        instance_id: ContractInstanceId,
    },
    /// A peer offered the contract, but its download broke off and no retry
    /// delivered it. `cause` is the node's own error text, for the log only.
    ///
    /// The node reports this as `ErrorKind::OperationError`, the same kind as a
    /// terminal failure, so the gateway recognises it by the fetch's progress
    /// cell (`util::get_progress`), not by the kind or the text.
    ///
    /// It gets the auto-refreshing retry page, like a fetch that stalled, and
    /// at the same cost: a tab open on a contract that never finishes
    /// downloading tries again every `RETRY_REFRESH_SECS`. The objection to
    /// that page on `ContractNotFound` does not apply: a mistyped key has no
    /// peer that offers it.
    DownloadInterrupted {
        cause: String,
    },
}

impl WebSocketApiError {
    // `status_code()` lived here and was used only by `From<_> for Response`,
    // which now delegates to `IntoResponse`. It had also drifted: it answered
    // 500 for a `NodeError` that `into_response` renders as 404 ("Contract not
    // found"), and knew nothing of the 503 retry/connecting pages. Deleted
    // rather than kept in sync — one status decision, in `into_response`.

    pub fn error_message(&self) -> String {
        match self {
            WebSocketApiError::InvalidParam { error_cause } => {
                format!("Invalid request params: {error_cause}")
            }
            WebSocketApiError::NodeError { error_cause } => format!("Node error: {error_cause}"),
            WebSocketApiError::AxumError { error } => format!("Server error: {error}"),
            WebSocketApiError::MissingContract { instance_id } => {
                format!("Missing contract {}", instance_id.encode())
            }
            WebSocketApiError::ContractNotFound { instance_id } => {
                format!(
                    "Contract not found on the network yet: {}",
                    instance_id.encode()
                )
            }
            WebSocketApiError::DownloadInterrupted { cause } => {
                format!("Contract download interrupted: {cause}")
            }
        }
    }
}

impl Display for WebSocketApiError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.error_message())
    }
}

impl From<WebSocketApiError> for Response {
    /// Delegates to `IntoResponse` rather than rendering its own body.
    ///
    /// It used to build `Html(error.error_message())` directly, which is a
    /// SECOND rendering path for the same type that skipped the escaping in
    /// `into_response` — so a future handler returning `Result<_, Response>`
    /// and reaching this `impl` via `?` would have silently reintroduced the
    /// injection that escaping closes. It also skipped the retry/connecting
    /// pages and the no-store headers. No caller uses it today; keeping the two
    /// paths in sync by construction is cheaper than remembering to.
    fn from(error: WebSocketApiError) -> Self {
        error.into_response()
    }
}

impl IntoResponse for WebSocketApiError {
    fn into_response(self) -> Response {
        // Check for errors that indicate the peer is still connecting to the network
        if let WebSocketApiError::AxumError { ref error } = self {
            if matches!(error, ErrorKind::EmptyRing | ErrorKind::PeerNotJoined) {
                let mut response =
                    (StatusCode::SERVICE_UNAVAILABLE, Html(connecting_page())).into_response();
                set_retry_headers(&mut response);
                return response;
            }
        }

        // Transient errors during contract fetch: the node has peers but the
        // GET hasn't completed yet (fresh node, sparse ring, etc.).  Show a
        // retry page that auto-refreshes the SAME URL so the user doesn't
        // have to manually reload (#3472).
        //
        // Note: `ErrorKind` is `#[non_exhaustive]` so new stdlib variants
        // will NOT match here.  Each new release must explicitly decide
        // whether the new variant is transient.  The wildcard `_` at the
        // bottom of the `match` falls through to 500.
        // NOTE: `ErrorKind::OperationError` is deliberately NOT listed here.
        // It is dual-use: the web GET path synthesizes it for transient
        // timeouts AND the node emits it for terminal failures (e.g. a locally
        // banned contract, exhausted GET). Treating it as transient would
        // serve an infinite auto-refresh page for those terminal errors. The
        // transient GET cases now use RequestError(Timeout) / ChannelClosed /
        // DownloadInterrupted (see handle_get_response and run_contract_fetch
        // in path_handlers.rs), which are caught below.
        let is_transient = matches!(
            &self,
            WebSocketApiError::AxumError {
                error:
                    // Dead in current core (no raisers), but stdlib can emit
                    // it; defensive include so a stdlib bump doesn't silently
                    // lose retry behaviour.
                    ErrorKind::FailedOperation
                    // Node-recovery races: channel teardown, cold-start.
                    | ErrorKind::ChannelClosed
                    | ErrorKind::TransportProtocolDisconnect
                    | ErrorKind::NodeUnavailable
                    // The GET fetch stalled or hit its ceiling — the canonical #3472
                    // transient case. Synthesized by handle_get_response.
                    | ErrorKind::RequestError(RequestError::Timeout)
            } | WebSocketApiError::DownloadInterrupted { .. }
        );

        // `true` when the body below is node-authored MARKUP (the retry page)
        // rather than a message built from request-derived text. Only the
        // latter is escaped — escaping the retry page would render its
        // meta-refresh tag as visible text and break the auto-reload.
        // Transient for STATUS and headers, but never auto-refreshing — see the
        // variant's own doc for why this one does not inherit the retry page.
        let is_not_found_yet = matches!(&self, WebSocketApiError::ContractNotFound { .. });

        let mut body_is_trusted_markup = false;
        let (status, error_message) = if is_not_found_yet {
            body_is_trusted_markup = true;
            (StatusCode::SERVICE_UNAVAILABLE, not_found_yet_page())
        } else if is_transient {
            // Log the cause so operators can distinguish a fast op error
            // from a slow-loading contract without changing the user-facing
            // retry page.
            tracing::info!(error = %self, "serving retry page for transient contract-fetch error");
            body_is_trusted_markup = true;
            (StatusCode::SERVICE_UNAVAILABLE, retry_loading_page())
        } else {
            match self {
                WebSocketApiError::InvalidParam { error_cause } => {
                    (StatusCode::BAD_REQUEST, error_cause)
                }
                WebSocketApiError::NodeError { error_cause }
                    if error_cause.starts_with("Contract not found") =>
                {
                    (StatusCode::NOT_FOUND, error_cause)
                }
                WebSocketApiError::NodeError { error_cause } => {
                    (StatusCode::INTERNAL_SERVER_ERROR, error_cause)
                }
                err @ WebSocketApiError::MissingContract { .. } => {
                    (StatusCode::NOT_FOUND, err.error_message())
                }
                // Handled by the `is_not_found_yet` and `is_transient` branches
                // above; this arm only keeps the match exhaustive. If it ever
                // renders, that branch was edited out and its page went with it.
                err @ (WebSocketApiError::ContractNotFound { .. }
                | WebSocketApiError::DownloadInterrupted { .. }) => {
                    (StatusCode::SERVICE_UNAVAILABLE, err.error_message())
                }
                WebSocketApiError::AxumError { error } => {
                    // Already handled transient cases above; remaining
                    // AxumErrors are infrastructure failures.
                    (StatusCode::INTERNAL_SERVER_ERROR, format!("{error}"))
                }
            }
        };

        // These bodies are served as text/html at the NODE's own origin, and
        // several carry request-derived text: `web_subpages`' "Page not found:
        // {page}" reflects the requested sub-path verbatim, and an
        // `AxumError`'s `Display` can surface a rejected byte. Escape before
        // wrapping in `Html`, so a crafted URL cannot become markup on a
        // node-origin page — this is the one response class on the contract-web
        // routes that carries no CSP, no `nosniff` and no `X-Frame-Options`,
        // i.e. exactly where an injection would be worth the most.
        let body = if body_is_trusted_markup {
            Html(error_message)
        } else {
            Html(html_escape(&error_message))
        };

        let mut response = (status, body).into_response();
        if is_transient || is_not_found_yet {
            set_retry_headers(&mut response);
        }

        response
    }
}

/// Prevent intermediaries/service-workers from pinning a stale retry page, and
/// signal the client when it may retry.
fn set_retry_headers(response: &mut Response) {
    response.headers_mut().insert(
        axum::http::header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-store"),
    );
    response.headers_mut().insert(
        axum::http::header::RETRY_AFTER,
        axum::http::HeaderValue::from_str(&RETRY_REFRESH_SECS.to_string())
            .unwrap_or(axum::http::HeaderValue::from_static("60")),
    );
}

/// Returns a short HTML page that retries its own URL while the peer connects.
///
/// The retries stop after two minutes. A top-level page under `/vN/contract/web/`
/// then goes to the homepage at `/`, which shows full connection diagnostics. A
/// framed page, or one at a custom domain's clean URL (where `/` is the app itself),
/// asks the user to reload the tab instead. The 503 status code (set by the caller)
/// tells programmatic clients the node is not yet ready.
///
/// The logo is put into the page itself. At a custom domain the path the asset
/// refers to belongs to the app, so a request for it would not reach the node's
/// logo.
fn connecting_page() -> String {
    let mut logo = include_str!("home_page/assets/static/freenet-logo.svg").to_string();
    // `%` first, so the escapes themselves are not escaped again.
    for (raw, escaped) in [
        ("%", "%25"),
        ("#", "%23"),
        ("\"", "%22"),
        ("<", "%3C"),
        (">", "%3E"),
        ("\n", "%0A"),
    ] {
        logo = logo.replace(raw, escaped);
    }
    include_str!("errors/assets/connecting.html").replace(
        "/dashboard-assets/freenet-logo.svg",
        &format!("data:image/svg+xml,{logo}"),
    )
}

/// How often the retry page reloads (seconds).  Long enough for a
/// cold GET to resolve on a sparse ring, short enough that the user
/// doesn't assume the page is dead.
const RETRY_REFRESH_SECS: u64 = 60;

/// Returns an HTML page that auto-refreshes the current URL every
/// [`RETRY_REFRESH_SECS`] seconds.
///
/// Used when a contract-fetch operation timed out — the node has peers and
/// is making progress, but the specific GET hasn't resolved yet.  Rather
/// than showing a dead error, the page reloads itself.  Once the contract
/// is cached, `contract_home` serves normally and the refresh loop stops
/// (the success response carries no `<meta http-equiv="refresh">`).
fn retry_loading_page() -> String {
    format!(
        r##"<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta http-equiv="refresh" content="{refresh}">
    <title>Loading contract…</title>
    <style>
        body {{ font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
               display: flex; justify-content: center; align-items: center; min-height: 100vh;
               margin: 0; background: #0c0d0f; color: #edeeef; }}
        .container {{ text-align: center; padding: 2rem; }}
        h1 {{ font-size: 1.2rem; font-weight: 500; margin-bottom: 0.5rem; }}
        p {{ color: #94969a; font-size: 0.85rem; margin-bottom: 0.3rem; }}
    </style>
</head>
<body>
    <div class="container">
        <h1>Fetching contract from the network…</h1>
        <p>This page will reload automatically.</p>
        <p style="font-size:0.7rem;color:#585a5e">If this persists, check the <a href="/" style="color:#0abab5">dashboard</a>.</p>
    </div>
</body>
</html>"##,
        refresh = RETRY_REFRESH_SECS,
    )
}

/// A 503 page for a contract the network could not locate yet.
///
/// Deliberately carries NO `<meta http-equiv="refresh">`. The reply this renders
/// is produced both for a contract that has not propagated to this node yet and
/// for one that does not exist at all, and nothing available here tells the two
/// apart — so an automatic reload would re-issue a network GET every minute, for
/// the life of the tab, on every mistyped or dead URL. The reload is offered as
/// a deliberate action instead, and the `Retry-After` header carries the same
/// advice to programmatic clients, which is where it can be acted on safely.
fn not_found_yet_page() -> String {
    r##"<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <title>Contract not found</title>
    <style>
        body { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
               display: flex; justify-content: center; align-items: center; min-height: 100vh;
               margin: 0; background: #0c0d0f; color: #edeeef; }
        .container { text-align: center; padding: 2rem; max-width: 32rem; }
        h1 { font-size: 1.2rem; font-weight: 500; margin-bottom: 0.5rem; }
        p { color: #94969a; font-size: 0.85rem; margin-bottom: 0.6rem; line-height: 1.5; }
        a { color: #0abab5; }
    </style>
</head>
<body>
    <div class="container">
        <h1>Couldn't find this contract on the network</h1>
        <p>It may not have reached this peer yet — a contract published moments ago
           can take a while to propagate. It may also not exist.</p>
        <p><a href="">Try again</a> &middot; <a href="/">Dashboard</a></p>
    </div>
</body>
</html>"##
        .to_string()
}

/// Minimal HTML entity escaping for error bodies rendered at the node origin.
///
/// Deliberately duplicated from `permission_prompts::html_escape` rather than
/// shared: this module is on the error path of every route and must not depend
/// on a sibling that may itself fail to build.
fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#x27;")
}

#[cfg(test)]
mod tests {

    /// Regression test for the reflected-HTML gap the escaped-popup review
    /// found: these bodies are served as `text/html` at the NODE's own origin,
    /// and several carry request-derived text — `web_subpages` renders
    /// "Page not found: {page}" with the requested sub-path verbatim.
    #[tokio::test]
    async fn error_bodies_escape_request_derived_text() {
        for error in [
            WebSocketApiError::InvalidParam {
                error_cause: "Page not found: <script>alert(1)</script>".to_string(),
            },
            WebSocketApiError::NodeError {
                error_cause: "<img src=x onerror=alert(1)>".to_string(),
            },
        ] {
            let raw = axum::body::to_bytes(error.into_response().into_body(), usize::MAX)
                .await
                .unwrap();
            let body = String::from_utf8_lossy(&raw).to_string();
            assert!(
                !body.contains("<script>") && !body.contains("<img "),
                "error bodies must not render request-derived text as markup; got: {body}"
            );
            assert!(
                body.contains("&lt;") && body.contains("&gt;"),
                "the payload must survive, escaped, so the message is still \
                 readable; got: {body}"
            );
        }
    }

    /// `From<WebSocketApiError> for Response` must go through the same
    /// rendering as `IntoResponse`, or it is a second path that skips the
    /// escaping above.
    #[tokio::test]
    async fn from_impl_renders_identically_to_into_response() {
        let payload = "<script>alert(1)</script>";
        let via_from: axum::response::Response = WebSocketApiError::InvalidParam {
            error_cause: payload.to_string(),
        }
        .into();
        let raw = axum::body::to_bytes(via_from.into_body(), usize::MAX)
            .await
            .unwrap();
        let body = String::from_utf8_lossy(&raw).to_string();
        assert!(
            !body.contains("<script>"),
            "the `From` conversion must escape too; got: {body}"
        );
    }

    use super::*;

    #[test]
    fn empty_ring_returns_service_unavailable() {
        let err = WebSocketApiError::AxumError {
            error: ErrorKind::EmptyRing,
        };
        let response = err.into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        // Like the not-found-yet page a cut-off node used to serve (#4166).
        for header in [
            axum::http::header::CACHE_CONTROL,
            axum::http::header::RETRY_AFTER,
        ] {
            assert!(response.headers().contains_key(&header), "{header}");
        }
    }

    /// On a custom domain every path but a few reserved ones is the app's, so
    /// `/dashboard-assets/freenet-logo.svg` is looked up in the app there and
    /// the page showed a broken image. The page must bring its logo with it.
    #[tokio::test]
    async fn connecting_page_carries_its_logo_inline() {
        let response = WebSocketApiError::AxumError {
            error: ErrorKind::EmptyRing,
        }
        .into_response();
        let raw = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let page = String::from_utf8(raw.to_vec()).unwrap();
        assert!(
            !page.contains("/dashboard-assets/"),
            "the connecting page must not load anything from the node's own paths"
        );

        let uris: Vec<&str> = page
            .split('"')
            .filter_map(|attr| attr.strip_prefix("data:image/svg+xml,"))
            .collect();
        assert_eq!(uris.len(), 2, "the icon and the logo image");
        for uri in uris {
            // A URL ends at `#`, and browsers drop raw newlines from it.
            assert!(!uri.contains(['#', '<', '>', '\n']), "{uri}");
            let mut pieces = uri.split('%');
            let mut svg = pieces.next().unwrap().to_string();
            for piece in pieces {
                svg.push(char::from(u8::from_str_radix(&piece[..2], 16).unwrap()));
                svg.push_str(&piece[2..]);
            }
            assert_eq!(
                svg,
                include_str!("home_page/assets/static/freenet-logo.svg")
            );
        }
    }

    #[test]
    fn connecting_page_redirects_to_root_only_at_top_level() {
        // Regression (peer-restart breaks a framed webapp): the connecting page
        // is served (503, EmptyRing/PeerNotJoined) while the peer rejoins the
        // ring, and it can render INSIDE a webapp's sandboxed shell iframe as
        // well as top-level. It must NOT unconditionally navigate to the node
        // root `/`: doing so inside the iframe yanks the running webapp to a
        // page that denies framing on hardened deployments ("Refused to
        // display ... X-Frame-Options: deny" -> broken tab, exactly the River
        // peer-restart symptom). The redirect to `/` must be conditioned on
        // being the top document; a framed instance reloads its OWN url in
        // place. See the head comment in connecting.html.
        let page = connecting_page();
        assert!(
            page.contains("window.top === window.self"),
            "connecting page must condition the /-redirect on being the top document"
        );
        assert!(
            page.contains("window.location.reload()"),
            "a framed connecting page must reload its own url instead of navigating to /"
        );
        // The only meta-refresh to `/` must be the <noscript> no-JS fallback,
        // never an unconditional redirect that also fires in a sandboxed frame.
        let noscript_fallback =
            r#"<noscript><meta http-equiv="refresh" content="3;url=/" /></noscript>"#;
        assert!(
            page.contains(noscript_fallback),
            "url=/ meta-refresh must be wrapped in <noscript> as the no-JS fallback"
        );
        assert!(
            !page.replace(noscript_fallback, "").contains("url=/"),
            "connecting page must not contain an unconditional top-level url=/ redirect"
        );
        // MAJOR #1 (PR #4781 review): a TOP-LEVEL connecting page that carries
        // the shell's `_freload` recovery marker is a recovery reload that
        // momentarily landed here during ring rejoin. It must NOT go to `/`
        // (that abandons the app for the dashboard — the app-loss this recovery
        // exists to prevent); it must retry the contract URL in place. The
        // decision is centralised in the pure `connectingRecoveryDecision`.
        assert!(
            page.contains("_freload"),
            "connecting page must recognize the shell's _freload recovery reload"
        );
        assert!(
            page.contains("function connectingRecoveryDecision("),
            "the redirect decision must be a pure, testable function of (_freload, atTop, now, pathname)"
        );
        // MAJOR #3 (PR #4781 review): the retry-in-place must be BOUNDED, not a
        // 3s-forever loop. `_freload` carries a start timestamp; after the window
        // the page stops looping (top-level contract path -> `/`; framed, or a
        // custom domain's clean URL -> a stop message).
        assert!(
            page.contains("RECOVERY_MAX_MS"),
            "the recovery retry must be time-bounded, not an unconditional forever loop"
        );
        assert!(
            page.contains("window.location.replace('/')"),
            "top-level recovery must fall back to the dashboard once the window elapses"
        );
    }

    #[test]
    fn peer_not_joined_returns_service_unavailable() {
        let err = WebSocketApiError::AxumError {
            error: ErrorKind::PeerNotJoined,
        };
        let response = err.into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn failed_operation_returns_retry_page() {
        let err = WebSocketApiError::AxumError {
            error: ErrorKind::FailedOperation,
        };
        let response = err.into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            response
                .headers()
                .get(axum::http::header::CACHE_CONTROL)
                .map(|v| v.as_bytes()),
            Some(&b"no-store"[..]),
        );
        assert!(
            response
                .headers()
                .get(axum::http::header::RETRY_AFTER)
                .is_some(),
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let text = String::from_utf8_lossy(&body);
        assert!(
            text.contains(r#"<meta http-equiv="refresh" content="60"#),
            "retry page must contain meta-refresh tag"
        );
        // The CSS must use single braces — a `format!` brace-escaping bug
        // ({{{{ instead of {{) would emit `body {{ … }}`, invalid CSS that
        // strips the page's styling.
        assert!(
            text.contains("body {") && !text.contains("body {{"),
            "retry page CSS must emit single braces, got: {text}"
        );
    }

    #[test]
    fn operation_error_returns_internal_server_error() {
        // OperationError is dual-use: the node emits it for TERMINAL failures
        // (banned contract, exhausted GET) as well as transient ones, so it
        // must NOT be classified transient — otherwise a banned contract would
        // infinite-reload instead of showing an error. The transient GET cases
        // use RequestError(Timeout)/ChannelClosed instead (#3472).
        let err = WebSocketApiError::AxumError {
            error: ErrorKind::OperationError {
                cause: "contract banned".into(),
            },
        };
        let response = err.into_response();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        // And it must NOT carry the retry-page caching headers.
        assert!(
            response
                .headers()
                .get(axum::http::header::RETRY_AFTER)
                .is_none(),
        );
    }

    #[test]
    fn channel_closed_returns_retry_page() {
        let err = WebSocketApiError::AxumError {
            error: ErrorKind::ChannelClosed,
        };
        let response = err.into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[test]
    fn transport_disconnect_returns_retry_page() {
        let err = WebSocketApiError::AxumError {
            error: ErrorKind::TransportProtocolDisconnect,
        };
        let response = err.into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[test]
    fn node_unavailable_returns_retry_page() {
        let err = WebSocketApiError::AxumError {
            error: ErrorKind::NodeUnavailable,
        };
        let response = err.into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[test]
    fn request_error_timeout_returns_retry_page() {
        // A RequestError(Timeout) is the same class of transient GET-fetch
        // failure as OperationError("…timed out…") and must serve the 503
        // auto-refresh page rather than a dead error (#3472).
        let err = WebSocketApiError::AxumError {
            error: ErrorKind::RequestError(RequestError::Timeout),
        };
        let response = err.into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[test]
    fn other_axum_error_returns_internal_server_error() {
        let err = WebSocketApiError::AxumError {
            error: ErrorKind::Unhandled {
                cause: "something broke".into(),
            },
        };
        let response = err.into_response();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }
}
