use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::time::Instant;

use dashmap::DashMap;

use axum::extract::Path;
use axum::response::IntoResponse;
use axum::{Extension, Router};
use freenet_stdlib::client_api::{ClientError, ErrorKind, HostResponse};
use freenet_stdlib::prelude::ContractInstanceId;
use futures::FutureExt;
use futures::future::BoxFuture;
use tokio::sync::mpsc;
use tracing::instrument;

use crate::client_events::client_peer::ClientPeer;
use crate::client_events::{ClientEventsProxy, ClientId, OpenRequest};
use crate::server::HostCallbackResult;

use super::{
    ApiVersion, AuthToken, ClientConnection, errors::WebSocketApiError, home_page, path_handlers,
};

/// Content-Security-Policy served with the shell (outer) page of any Freenet
/// webapp. The shell runs an inline postMessage bridge and embeds the real
/// webapp in a sandboxed iframe.
///
/// `connect-src` must include BOTH of:
///   - `'self'`: same-origin HTTP fetches (e.g. the `/permission/pending`
///     poller injected by `path_handlers`). Missing this was
///     freenet/freenet-core#3842 — every webapp logged a repeating CSP
///     violation every few seconds and permission prompts never surfaced.
///   - `ws:` / `wss:`: the bridge opens the real WebSocket on behalf of the
///     sandboxed iframe.
///
/// `worker-src 'self'` allows the shell to register the same-origin
/// notification service worker (`/freenet-notify-sw.js`). Without an explicit
/// `worker-src`, the worker source falls back through `child-src` (absent here)
/// to `script-src 'unsafe-inline'` — which permits inline scripts but NOT an
/// external script URL — so `navigator.serviceWorker.register` is CSP-blocked
/// and notifications can never show on mobile (where the page-level
/// `Notification` constructor is unsupported). `worker-src 'self'` is the
/// minimal directive that permits the same-origin worker.
///
/// `frame-src` lists `blob:` because Firefox and WebKit check a
/// `<a download href="blob:...">` clicked inside the app frame against THIS
/// directive and drop it silently otherwise (#6629). It also lets the app frame
/// navigate itself to a `blob:` document, which gains nothing: the iframe's
/// `sandbox` attribute still applies, so the origin stays opaque. Do not add
/// `data:` or any remote source.
const SHELL_PAGE_CSP: &str = "default-src 'none'; script-src 'unsafe-inline'; frame-src 'self' blob:; style-src 'unsafe-inline'; img-src data:; connect-src 'self' ws: wss:; worker-src 'self'; frame-ancestors 'none'";

/// [`SHELL_PAGE_CSP`], with the identity-handoff source origins added to
/// `frame-src` when the shell may load the handoff pages. The origins are
/// validated (`https://` + hostname + optional port), so they cannot add a
/// directive; if they ever failed to form a header value the plain policy is
/// served, and the handoff iframes are then refused (a fresh key is minted).
pub(super) fn shell_page_csp(handoff_sources: &[String]) -> axum::http::HeaderValue {
    if handoff_sources.is_empty() {
        return axum::http::HeaderValue::from_static(SHELL_PAGE_CSP);
    }
    let sources = handoff_sources.join(" ");
    let csp = SHELL_PAGE_CSP.replacen(
        "frame-src 'self' blob:;",
        &format!("frame-src 'self' blob: {sources};"),
        1,
    );
    axum::http::HeaderValue::from_str(&csp)
        .unwrap_or_else(|_| axum::http::HeaderValue::from_static(SHELL_PAGE_CSP))
}

/// The notification service worker, served at `/freenet-notify-sw.js`. See the
/// file header for why a service worker is required: mobile browsers reject the
/// page-level `new Notification()` constructor, so the shell must show
/// notifications via `ServiceWorkerRegistration.showNotification()` instead.
const NOTIFY_SW_JS: &str = include_str!("path_handlers/assets/notify_sw.js");

/// The `sandbox` CSP directive served with EVERY response that carries
/// contract-authored bytes, so their opaque origin is decided here rather than
/// by whichever browsing context happens to embed them.
///
/// # Why this is not redundant with the iframe `sandbox` attribute
///
/// The attribute only constrains the frame *the shell creates*. Since the shell
/// iframe carries `allow-popups-to-escape-sandbox` (needed so `target="_blank"`
/// opens a real tab in every browser — see `navigation_interceptor.js`), a
/// contract can obtain a browsing context that the attribute does not reach:
///
/// 1. from a click, `window.open('about:blank')` — the popup escapes the
///    sandbox, so it is a top-level context with NO sandboxing flags, and its
///    `about:blank` document inherits the opener's origin, so the contract can
///    script it;
/// 2. in that popup, `document.write` an `<iframe src="…/contract/web/KEY/…">`.
///    That is a *nested* navigable, not a top-level document, so it carries
///    `Sec-Fetch-Dest: iframe` — and because its parent has no sandboxing
///    flags, it inherits none;
/// 3. the contract's own bytes therefore execute at the node's REAL origin:
///    `localStorage` (the hosted per-user access key), same-origin `fetch` of
///    any node route including another app's shell page and its auth token.
///
/// Confirmed reproducible in chromium, firefox and webkit before this header
/// existed; blocked in all three after. Step 2 works with any contract asset —
/// a scriptable `image/svg+xml`, or plain HTML the contract wrote — so gating
/// on `Sec-Fetch-Dest: document` alone does not close it. That is exactly the
/// escape #3818 removed `allow-popups-to-escape-sandbox` to prevent, and this
/// header is what allows the flag back.
///
/// The token list mirrors the iframe's `sandbox` attribute so in-frame
/// behaviour is unchanged: the effective policy is the intersection of the two,
/// and an app that works framed keeps working. Keep them in sync — the pin is
/// `shell_page_iframe_sandbox_matches_contract_content_csp` in
/// `path_handlers.rs`.
pub(super) const CONTRACT_CONTENT_SANDBOX_CSP: &str = "sandbox allow-scripts allow-forms allow-popups \
     allow-popups-to-escape-sandbox allow-downloads allow-modals";

/// The stricter variant for a contract asset loaded as a TOP-LEVEL document.
///
/// Nothing legitimate lands there — HTML sub-paths are routed to the shell and
/// `?__sandbox=1` top-level loads are redirected, so what remains is a URL a
/// contract navigated a tab to. An opaque origin alone would already deny it
/// the node's data; withholding `allow-scripts` additionally denies it a
/// scripted full-page UI displayed under the node's own address.
const CONTRACT_DOCUMENT_SANDBOX_CSP: &str = "sandbox";

/// Content-Security-Policy served with the sandboxed iframe that actually
/// runs a webapp. The iframe has an opaque (null) origin because the
/// sandbox attribute omits `allow-same-origin`, and WebKit does not match CSP
/// `'self'` against the local API server there. We therefore interpolate the
/// concrete origin derived from the request Host header.
///
/// Prefixed with `CONTRACT_CONTENT_SANDBOX_CSP` so the opaque origin survives
/// being embedded somewhere other than the shell's own iframe — see that
/// constant for the attack it closes.
fn sandbox_csp_for_origin(origin: &str) -> String {
    format!(
        "{CONTRACT_CONTENT_SANDBOX_CSP}; default-src {origin} 'unsafe-inline' 'unsafe-eval' blob: data:; connect-src {origin} blob: data:"
    )
}

/// Derive the browser-facing origin to interpolate into the sandbox CSP from
/// the request headers, honoring a TLS-terminating reverse proxy's forwarded
/// scheme and host.
///
/// The CSP origin MUST match the origin the *browser* actually used, or the
/// CSP blocks the webapp's own assets. Behind a TLS proxy (the supported
/// hosted-mode deployment) the browser's origin is `https://<public-host>`,
/// while the node itself is reached over loopback `http`. We therefore:
///
/// - use `https` when `X-Forwarded-Proto: https` is present (set by the
///   trusted proxy — same forwarded-header trust model as the hosted-mode
///   token gate, which already requires the operator's proxy to set/strip
///   `X-Forwarded-*`); otherwise `http`.
/// - prefer `X-Forwarded-Host` over `Host` for the host:port, since a proxy
///   may rewrite the upstream `Host` to its loopback target (nginx does this
///   by default) while preserving the original in `X-Forwarded-Host`.
///
/// A direct connection carries neither forwarded header and falls back to the
/// previous behavior: `http://<Host>`. `'self'` is returned when no host is
/// available or when the host is a bracketed IPv6 literal (e.g. `[::1]:7509`),
/// which browsers reject in CSP source expressions. `'self'` then lets Chromium
/// and Firefox load contract subresources. WebKit (Safari) does not match
/// `'self'` in the opaque-origin iframe, so apps stay broken there on `[::1]`;
/// the sources WebKit accepts would widen CSP to other hosts.
///
/// Note: the forwarded headers are client-spoofable through a careless proxy,
/// but the CSP is defence-in-depth, not a trust boundary — a mismatched origin
/// only *breaks* the sandboxed app (too-strict CSP), it cannot widen what the
/// opaque-origin iframe may reach. So honoring them here is safe.
fn sandbox_origin_from_headers(headers: &axum::http::HeaderMap) -> String {
    let scheme = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .map(|v| v.split(',').next().unwrap_or(v).trim())
        .filter(|v| v.eq_ignore_ascii_case("https"))
        .map(|_| "https")
        .unwrap_or("http");
    headers
        .get("x-forwarded-host")
        .or_else(|| headers.get(axum::http::header::HOST))
        .and_then(|h| h.to_str().ok())
        // `X-Forwarded-Host`, like `X-Forwarded-Proto`, may be a comma-separated
        // list when the request traverses multiple proxies (or a proxy appends
        // rather than overwrites). The first entry is the original client-facing
        // host; using the whole list would yield an invalid CSP origin like
        // `https://public.example, proxy.internal` and re-break the app.
        .map(|host| host.split(',').next().unwrap_or(host).trim())
        .filter(|host| !host.is_empty() && !host.starts_with('['))
        .map(|host| format!("{scheme}://{host}"))
        .unwrap_or_else(|| "'self'".to_string())
}

pub(crate) mod app_grants;
pub(crate) mod bandwidth_limit;
pub(crate) mod hosted_admission;
pub(crate) mod hosted_export;
pub(crate) mod hosted_import;
pub(crate) mod hosted_migrate;
mod permission_prompts;
pub(crate) mod telemetry;
mod v1;
pub use v1::{FREENET_INSTANCE_HEADER, FREENET_NODE_HEADER};
mod v2;

pub(crate) use permission_prompts::is_origin_trusted;

#[derive(Clone)]
pub(super) struct HttpClientApiRequest(mpsc::Sender<ClientConnection>);

impl std::ops::Deref for HttpClientApiRequest {
    type Target = mpsc::Sender<ClientConnection>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl HttpClientApiRequest {
    /// Constructs a request wrapper around an existing sender. Used by
    /// sibling-module tests that need to feed in a mocked channel.
    #[cfg(test)]
    pub(super) fn from_sender(sender: mpsc::Sender<ClientConnection>) -> Self {
        Self(sender)
    }
}

/// Represents an origin contract entry with metadata for token expiration.
#[derive(Clone, Debug)]
pub struct OriginContract {
    /// The contract instance ID
    pub contract_id: ContractInstanceId,
    /// The client ID associated with this token
    pub client_id: ClientId,
    /// Timestamp of when the token was last accessed (for expiration tracking)
    pub last_accessed: Instant,
}

impl OriginContract {
    /// Create a new origin contract entry
    pub fn new(contract_id: ContractInstanceId, client_id: ClientId) -> Self {
        Self {
            contract_id,
            client_id,
            last_accessed: Instant::now(),
        }
    }
}

/// Maps authentication tokens to origin contract metadata.
pub type OriginContractMap = Arc<DashMap<AuthToken, OriginContract>>;

/// Hard ceiling on entries retained in [`OriginContractMap`]. Prevents
/// unbounded memory growth over the 24-hour token TTL if a client repeatedly
/// requests contract shell pages.
pub(crate) const MAX_ORIGIN_CONTRACTS: usize = 10_000;

/// Striped per-map admission locks (keyed by `Arc::as_ptr` of the
/// [`OriginContractMap`]) so concurrent shell loads against the same node
/// enforce [`MAX_ORIGIN_CONTRACTS`] without a `len()` TOCTOU overshoot, while
/// independent nodes/tests do not contend on a single global mutex.
const ORIGIN_CONTRACT_LOCK_STRIPES: usize = 16;
static ORIGIN_CONTRACT_INSERT_LOCKS: [std::sync::Mutex<()>; ORIGIN_CONTRACT_LOCK_STRIPES] =
    [const { std::sync::Mutex::new(()) }; ORIGIN_CONTRACT_LOCK_STRIPES];

fn origin_contract_stripe(map: &OriginContractMap) -> &'static std::sync::Mutex<()> {
    // Mix pointer bits (Arc allocations are aligned) to spread across stripes.
    let addr = Arc::as_ptr(map) as usize;
    let idx = (addr ^ (addr >> 6) ^ (addr >> 12)) % ORIGIN_CONTRACT_LOCK_STRIPES;
    &ORIGIN_CONTRACT_INSERT_LOCKS[idx]
}

/// Insert an entry into `origin_contracts`, evicting the least-recently-accessed
/// entries down to a 90% low-water mark whenever the map reaches
/// [`MAX_ORIGIN_CONTRACTS`].
pub(crate) fn insert_origin_contract(
    origin_contracts: &OriginContractMap,
    token: AuthToken,
    origin: OriginContract,
) {
    insert_origin_contract_with_cap(origin_contracts, token, origin, MAX_ORIGIN_CONTRACTS);
}

fn insert_origin_contract_with_cap(
    origin_contracts: &OriginContractMap,
    token: AuthToken,
    origin: OriginContract,
    max_entries: usize,
) {
    let cap = max_entries.max(1);
    let _guard = origin_contract_stripe(origin_contracts)
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let len = origin_contracts.len();
    if len >= cap && !origin_contracts.contains_key(&token) {
        let lwm = cap.saturating_sub((cap / 10).max(1));
        let target_removals = len - lwm;
        let mut entries: Vec<(AuthToken, Instant)> = origin_contracts
            .iter()
            .map(|entry| (entry.key().clone(), entry.value().last_accessed))
            .collect();
        entries.sort_by_key(|(_, last_accessed)| *last_accessed);
        let mut evicted = 0usize;
        for (oldest_token, _) in entries.into_iter().take(target_removals) {
            if origin_contracts.remove(&oldest_token).is_some() {
                evicted += 1;
            }
        }
        tracing::warn!(
            evicted,
            remaining = origin_contracts.len(),
            cap,
            "origin_contracts reached capacity; evicted least-recently-accessed shell auth tokens"
        );
    }
    origin_contracts.insert(token, origin);
    debug_assert!(
        origin_contracts.len() <= cap,
        "origin_contracts exceeded cap {cap} under stripe lock"
    );
}

/// Handles HTTP client requests for contract access and interaction.
pub struct HttpClientApi {
    pub(crate) origin_contracts: OriginContractMap,
    proxy_server_request: mpsc::Receiver<ClientConnection>,
    response_channels: HashMap<ClientId, mpsc::Sender<HostCallbackResult>>,
    /// Per-node route to the executor for the hosted-mode export endpoint
    /// (P3-live of #4381). Shared (same `Arc`) with the router's `Extension`;
    /// the node fills it at startup via `set_op_manager`.
    export_op_manager: hosted_export::ExportOpManagerHandle,
    /// Native app grants (#5264): pending approvals and the live connections
    /// opened with each grant. Shared (same `Arc`) with the router's
    /// `Extension`; the WebSocket router gets it from `server.rs`.
    app_grants: app_grants::AppGrantState,
    /// The webapp cache's node identity, filled by `set_op_manager` so the
    /// gateway's fetches and the node's GET driver name the same node when they
    /// share a progress cell (`util::get_progress`).
    webapp_node_key: Arc<std::sync::OnceLock<crate::util::get_progress::NodeKey>>,
    /// The cache the router's handlers use, for the test that checks the node
    /// and the gateway name the same node.
    #[cfg(test)]
    webapp_cache: path_handlers::WebappCache,
}

/// Set `HostedMode(false)` on a request that has no `HostedMode`; keep one set
/// by an outer layer.
async fn default_not_hosted(mut req: axum::extract::Request) -> axum::extract::Request {
    if req
        .extensions()
        .get::<crate::server::HostedMode>()
        .is_none()
    {
        req.extensions_mut()
            .insert(crate::server::HostedMode(false));
    }
    req
}

impl HttpClientApi {
    /// Returns the uninitialized axum router to compose with other routing handling or websockets.
    ///
    /// This standalone composition is not a hosted node unless a caller says
    /// so: it sets `HostedMode(false)` on a request that carries no
    /// `HostedMode`, because the permission routes refuse a request without
    /// one, and it leaves a flag set by an outer layer as it is.
    pub fn as_router(socket: &SocketAddr) -> (Self, Router) {
        let origin_contracts = Arc::new(crate::util::compact_dashmap());
        let (api, router) = Self::as_router_with_origin_contracts(
            socket,
            origin_contracts,
            crate::contract::user_input::pending_prompts(),
            // Standalone composition with no node config behind it (local-node
            // mode, tests). Falls back to the same directory `build()` would
            // have derived.
            crate::config::default_webapp_cache_dir(),
        );
        (
            api,
            router.layer(axum::middleware::map_request(default_not_hosted)),
        )
    }

    /// Returns the uninitialized axum router with a provided origin_contracts map.
    ///
    /// Merges V1 and V2 HTTP routes; both currently share the same handler logic.
    pub(crate) fn as_router_with_origin_contracts(
        socket: &SocketAddr,
        origin_contracts: OriginContractMap,
        pending_prompts: crate::contract::user_input::PendingPrompts,
        webapp_cache_dir: std::path::PathBuf,
    ) -> (Self, Router) {
        // Controls the cookie Secure flag: when true, cookies are sent over HTTP
        // (no HTTPS required). Includes is_unspecified() so that 0.0.0.0 bindings
        // (network mode) allow HTTP cookies — most home users lack TLS.
        let localhost = socket.ip().is_loopback() || socket.ip().is_unspecified();

        // NOTE: do NOT re-add a `create_dir_all` here. Until #5291 this function
        // created `$TMPDIR/freenet/webs` and PANICKED the node if it could not —
        // a directory that stopped being read in April 2025 when the real
        // webapp cache moved to `webapp_cache` (and later to the XDG cache dir).
        // The only surviving effect was aborting startup: it took down the
        // v0.2.124 release canary, which stages its binary at `$TMPDIR/freenet`,
        // so the mkdir hit ENOTDIR. Unpacked web contracts live under the
        // config-driven `webapp_cache_dir` below, and `WebappCache::with_root`
        // creates it — warning rather than aborting, which is the right
        // response to a directory the node can serve everything else without.
        let (proxy_request_sender, request_to_server) = mpsc::channel(1);

        let config = Config::new(localhost, webapp_cache_dir);
        let webapp_node_key = config.webapp_cache.node_key_handle();
        #[cfg(test)]
        let webapp_cache_for_test = config.webapp_cache.clone();

        // Per-node route to the executor for the hosted-mode export endpoint.
        // The SAME handle is injected as a request `Extension` (read by the
        // export handler) and stored in the returned `HttpClientApi` (filled by
        // the node via `set_op_manager`).
        let export_op_manager = hosted_export::ExportOpManagerHandle::default();

        // Per-node store of one-time migration pull tokens (#4592 magic-link
        // path). Injected as an Extension below; the hosted mint fills it and
        // the public pull drains it.
        let migrate_store = hosted_migrate::MigratePullStore::default();

        // Native app grants (#5264). Reaches the grant store through the same
        // per-node op_manager handle.
        let app_grants = app_grants::AppGrantState::new(export_op_manager.clone());

        let router = Router::new()
            .route("/", axum::routing::get(home_page::homepage))
            .route(
                "/peer/{address}",
                axum::routing::get(home_page::peer_detail),
            )
            .route("/routing", axum::routing::get(home_page::routing))
            .route(
                "/contract/{key}",
                axum::routing::get(home_page::contract_detail),
            )
            // Applies to the dashboard routes above only.
            .route_layer(axum::middleware::from_fn(require_trusted_host))
            // The dashboard's fonts and logo: public static files with no node
            // data in them, so they sit outside the Host check. The connecting
            // page (errors/assets/connecting.html) uses the logo and is served
            // on contract requests, which can arrive on a hosted custom domain
            // that the check would refuse.
            .route(
                "/dashboard-assets/{file}",
                axum::routing::get(home_page::dashboard_asset),
            )
            // Notification service worker, served at the origin root so its
            // default scope (`/`) covers every contract shell page. The shell
            // registers it to show notifications via showNotification() — the
            // only path that works on mobile browsers (see notify_sw.js).
            .route(
                "/freenet-notify-sw.js",
                axum::routing::get(notify_service_worker),
            )
            // Local peer's migration confirmation page (#4592). First-party
            // origin so its POST to `pull-import` passes the import gate; it
            // never auto-pulls (an explicit click is required).
            .route(
                "/hosted/import",
                axum::routing::get(hosted_migrate::import_page),
            )
            // Hosted identity handoff source page. 404 unless the handoff is
            // configured and the request is for its source host.
            .route(
                crate::server::identity_handoff::HANDOFF_PATH,
                axum::routing::get(crate::server::identity_handoff::handoff_page),
            )
            .merge(v1::routes(config.clone()))
            .merge(v2::routes(config))
            // Hosted-mode "export my data" endpoint (P3-live of #4381). Gated
            // by the same refuse-plaintext-token check as the WS userToken; see
            // `hosted_export`. Reaches the node via the per-node
            // `ExportOpManagerHandle` Extension below.
            .merge(hosted_export::routes(ApiVersion::V1))
            .merge(hosted_export::routes(ApiVersion::V2))
            // Live "import my data" endpoint (P3-live of #4592). Writes secrets,
            // so it is gated to the node's own dashboard origin over loopback
            // (see `hosted_import`). Reuses the SAME per-node
            // `ExportOpManagerHandle` Extension below to reach the executor.
            .merge(hosted_import::routes(ApiVersion::V1))
            .merge(hosted_import::routes(ApiVersion::V2))
            // Zero-friction magic-link migration (#4592): hosted mint + public
            // pull + local pull-import. Reuses the export/import gates and the
            // per-node `ExportOpManagerHandle`; the pull-token store below.
            .merge(hosted_migrate::routes(ApiVersion::V1))
            .merge(hosted_migrate::routes(ApiVersion::V2))
            // Live upload bandwidth cap control from the local dashboard (#6375).
            .merge(bandwidth_limit::routes(ApiVersion::V1))
            .merge(bandwidth_limit::routes(ApiVersion::V2))
            // Local dashboard telemetry opt-in/opt-out control (#6516).
            .merge(telemetry::routes(ApiVersion::V1))
            .merge(telemetry::routes(ApiVersion::V2))
            .merge(permission_prompts::routes())
            // User-approved app grants for native clients (#5264).
            .merge(app_grants::routes())
            .layer(Extension(app_grants.clone()))
            .layer(Extension(origin_contracts.clone()))
            .layer(Extension(pending_prompts))
            .layer(Extension(export_op_manager.clone()))
            .layer(Extension(migrate_store))
            .layer(Extension(HttpClientApiRequest(proxy_request_sender)));

        (
            Self {
                proxy_server_request: request_to_server,
                origin_contracts,
                response_channels: HashMap::new(),
                export_op_manager,
                app_grants,
                webapp_node_key,
                #[cfg(test)]
                webapp_cache: webapp_cache_for_test,
            },
            router,
        )
    }

    /// Returns a reference to the origin contracts map (for integration testing).
    /// This allows tests to verify token expiration behavior.
    pub fn origin_contracts(&self) -> &OriginContractMap {
        &self.origin_contracts
    }

    /// The native-app-grant state, for the WebSocket router's on-upgrade
    /// lookup (see `server::serve_client_api_in_impl`).
    pub(crate) fn app_grants(&self) -> app_grants::AppGrantState {
        self.app_grants.clone()
    }
}

#[derive(Clone, Debug)]
struct Config {
    localhost: bool,
    /// This node's unpacked-webapp cache. Built once per server from
    /// `WebsocketApiConfig::webapp_cache_dir` and shared by every request, so
    /// the LRU sweep's debounce and in-progress flag are per-node rather than
    /// per-request. Threaded rather than read from a global because the sweep
    /// DELETES — see [`path_handlers::WebappCache`].
    webapp_cache: path_handlers::WebappCache,
}

impl Config {
    fn new(localhost: bool, webapp_cache_dir: std::path::PathBuf) -> Self {
        Self {
            localhost,
            webapp_cache: path_handlers::WebappCache::with_root(webapp_cache_dir),
        }
    }

    #[cfg(test)]
    fn webapp_cache_root(&self) -> &std::path::Path {
        self.webapp_cache.root()
    }
}

/// Wraps the routes that serve contract content so every HTML document they
/// return is `Cache-Control: no-store`. Other responses are left as they are.
///
/// A contract's bundle is mutable at a stable URL: `fdev website update`
/// changes what `/v{1,2}/contract/web/<key>/…` returns while every URL beneath
/// the key stays the same, so a cached document pins an open tab to the old
/// build, and the app cannot fix that itself because the stale document is the
/// one that would have carried the fix (#5323). The HTML is what names the
/// assets to load, so keeping it fresh is enough for any app whose asset names
/// are content-hashed.
///
/// Assets are deliberately not touched. Hashed assets are safe to cache, and
/// the reverse proxy in front of web.freenet.org (its `@assets` matcher) adds
/// `Cache-Control: public, max-age=31536000, immutable` to files directly under
/// `assets/`. It passes the node's own `Cache-Control` through
/// alongside, so a `no-store` from here would cancel that in the browser.
/// Unhashed assets served by `ServeFile` therefore stay heuristically cacheable
/// through its `Last-Modified`. Fixing those needs conditional requests plus
/// `no-cache`, not `no-store` (#5888).
///
/// Keyed on the response `Content-Type` and applied to the routes rather than
/// at each response site, because HTML leaves through several unrelated
/// pipelines (shell page, sandboxed HTML, raw HTML through `ServeFile`), and a
/// header wired into only some of them reproduces the bug. `overriding` so no
/// handler can leave a cacheable document behind it.
///
/// The layer only wraps routes added BEFORE it, so callers pass the content
/// routes in on their own and merge the result. The no-trailing-slash 308 stays
/// outside: it carries no contract content and is meant to be cacheable
/// (#4019). `route_layer` rather than `layer` so the sub-router's default 404
/// fallback is not wrapped: merged fallbacks replace one another, and a wrapped
/// one could otherwise become the node-wide 404 depending on merge order.
fn no_store_html<S: Clone + Send + Sync + 'static>(content_routes: Router<S>) -> Router<S> {
    content_routes.route_layer(tower_http::set_header::SetResponseHeaderLayer::overriding(
        axum::http::header::CACHE_CONTROL,
        |response: &axum::response::Response| {
            is_html_response(response).then(|| axum::http::HeaderValue::from_static("no-store"))
        },
    ))
}

/// Whether `response` is an HTML document, by its `Content-Type`.
fn is_html_response(response: &axum::response::Response) -> bool {
    response
        .headers()
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .map(str::trim)
        .is_some_and(|mime| {
            mime.eq_ignore_ascii_case("text/html")
                || mime.eq_ignore_ascii_case("application/xhtml+xml")
        })
}

#[instrument(level = "debug")]
async fn home() -> axum::response::Response {
    axum::response::Response::default()
}

/// `GET /freenet-notify-sw.js` — serves the notification service worker.
///
/// The gateway shell registers this worker so it can call
/// `ServiceWorkerRegistration.showNotification()`, which is the ONLY way to
/// display a web notification on mobile browsers (they reject the page-level
/// `new Notification()` constructor). It is served at the ORIGIN ROOT on
/// purpose: a service worker's default scope is the directory of its script, so
/// `/freenet-notify-sw.js` gets scope `/`, which covers every
/// `/v{1,2}/contract/web/<key>/` shell page with a single registration. The
/// worker has no `fetch` handler, so it never intercepts or alters any request.
async fn notify_service_worker() -> impl IntoResponse {
    (
        [
            (
                axum::http::header::CONTENT_TYPE,
                "text/javascript; charset=utf-8",
            ),
            // Modest cache; a new binary rolls out an updated worker within the
            // hour, and the browser also revalidates the worker script on
            // navigation regardless of this header.
            (axum::http::header::CACHE_CONTROL, "max-age=3600"),
            (axum::http::header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            // Defense-in-depth: the worker makes NO network requests (no fetch,
            // no importScripts), so lock its own execution context to nothing.
            // showNotification()/clients/postMessage are JS API calls, not
            // CSP-governed resource loads, so this does not affect it.
            (
                axum::http::header::CONTENT_SECURITY_POLICY,
                "default-src 'none'",
            ),
        ],
        NOTIFY_SW_JS,
    )
}

#[allow(clippy::too_many_arguments)]
async fn web_home(
    Path(key): Path<String>,
    Extension(rs): Extension<HttpClientApiRequest>,
    axum::extract::State(config): axum::extract::State<Config>,
    req_headers: axum::http::HeaderMap,
    api_version: ApiVersion,
    query_string: Option<String>,
    hosted_mode: bool,
    peer: Option<ClientPeer>,
    host_trusted: bool,
    origin_contracts: Option<&OriginContractMap>,
    custom_domain: Option<&crate::server::custom_domains::CustomDomainRequest>,
    handoff_sources: &[String],
    admission: Option<&hosted_admission::HostedAdmission>,
) -> Result<axum::response::Response, WebSocketApiError> {
    // Check if this is the sandboxed iframe requesting its content
    let is_sandbox = query_string
        .as_ref()
        .map(|qs| qs.split('&').any(|p| p == "__sandbox=1"))
        .unwrap_or(false);

    if is_sandbox {
        return serve_sandbox_response(
            key,
            api_version,
            None,
            query_string.as_deref(),
            &req_headers,
            rs,
            &config.webapp_cache,
        )
        .await;
    }

    // Root document load: render the shell that wraps the contract root.
    let gate = shell_gate(admission, &req_headers, &key, origin_contracts, peer);
    render_shell_response(
        key,
        &config,
        api_version,
        query_string,
        None,
        rs,
        hosted_mode,
        peer,
        host_trusted,
        origin_contracts,
        custom_domain,
        handoff_sources,
        gate,
    )
    .await
}

/// Generates a shell page response: a fresh auth token + secure cookie,
/// the contract fetched/unpacked into the cache, and the iframe wrapper
/// with the shell CSP and anti-framing headers.
///
/// Shared by `web_home` (root document loads, `sub_path = None`) and the
/// deep-link branch of `web_subpages` (`sub_path = Some(path)` so a
/// reloaded/bookmarked sub-page URL renders the shell pointed at that
/// page instead of 404ing or being flattened to the contract root; see
/// freenet/freenet-core#3841). Both must issue the SAME credentials and
/// headers; factoring it here keeps the deep-link path from drifting out
/// of sync with the root path (e.g. forgetting the cookie or the CSP).
#[allow(clippy::too_many_arguments)]
async fn render_shell_response(
    key: String,
    config: &Config,
    api_version: ApiVersion,
    query_string: Option<String>,
    sub_path: Option<&str>,
    rs: HttpClientApiRequest,
    hosted_mode: bool,
    // The requesting connection, for the issuance audit log. `None` only
    // where no `ConnectInfo` is installed (standalone test routers).
    peer: Option<ClientPeer>,
    // Result of [`request_host_trusted`] for this request.
    host_trusted: bool,
    origin_contracts: Option<&OriginContractMap>,
    // Set when the request arrived on a verified custom domain.
    custom_domain: Option<&crate::server::custom_domains::CustomDomainRequest>,
    // Set when this request is for an identity-handoff receiving origin: the
    // source origins the shell asks for an existing access key. Empty otherwise.
    handoff_sources: &[String],
    // Hosted-mode admission control (#5773). `None` outside hosted mode or
    // when the active-user cap is disabled.
    admission: Option<hosted_admission::ShellGate<'_>>,
) -> Result<axum::response::Response, WebSocketApiError> {
    use headers::{Header, HeaderMapExt};

    // The token below attests its holder as this contract's app. Issue it
    // only when the request's `Host` names this node, the same allowlist the WebSocket
    // upgrade and `/permission` endpoints apply. Checked before minting so a
    // refused request leaves no token behind.
    if !host_trusted {
        return Ok(untrusted_host_response());
    }

    // A hosted node at its active-user cap serves the busy page instead of
    // the shell. Checked before the contract fetch and the token mint, so a
    // turned-away visitor costs one small response. A refused request always
    // gets the busy page: falling through would fetch the contract before the
    // sub-path is validated. Its local link drops a sub-path or key that does
    // not validate, down to the visitor's own node home page.
    if let Some(gate) = admission.filter(|_| hosted_mode) {
        if !gate
            .admission
            .admits_visitor(gate.returning_visitor, gate.source)
        {
            let local_path = hosted_admission::busy_page_local_path(
                &key,
                api_version,
                sub_path,
                query_string.as_deref(),
            )
            .or_else(|| hosted_admission::busy_page_local_path(&key, api_version, None, None))
            .unwrap_or_else(|| "/".to_string());
            return Ok(hosted_admission::busy_page_response(&local_path));
        }
    }

    // Shell page: generate auth token, serve iframe wrapper with CSP.
    let token = AuthToken::generate();
    let parsed_instance_id = ContractInstanceId::from_base58(&key).ok();
    let cookie = shell_token_cookie(&token, &key, api_version, config.localhost);

    let token_header = headers::Authorization::bearer(token.as_str()).unwrap();
    let contract_response = path_handlers::contract_home(
        key,
        rs,
        token.clone(),
        api_version,
        query_string,
        sub_path,
        hosted_mode,
        &config.webapp_cache,
        custom_domain,
        handoff_sources,
    )
    .await?;

    // Only register and log the issued token AFTER `contract_home` has fetched
    // and unpacked the contract. Registering eagerly before the GET would let
    // unauthenticated requests for non-existent keys populate `origin_contracts`
    // even when the node answers 404/503.
    if let Some(instance_id) = parsed_instance_id {
        if let Some(origin_contracts) = origin_contracts {
            insert_origin_contract(
                origin_contracts,
                token.clone(),
                OriginContract::new(instance_id, ClientId::next()),
            );
        }
        // AUDIT (GHSA-824h-7x5x-wfmf): record every app-identity auth token
        // actually issued (parsed contract ID and peer address only; never the
        // raw path or the token itself).
        tracing::info!(
            contract_id = %instance_id,
            peer_addr = ?peer.and_then(|p| p.socket_addr()),
            api_version = %api_version.prefix(),
            custom_domain = custom_domain.map(|c| c.host.as_str()),
            "Issued app-identity auth token for a contract shell page"
        );
    }

    let mut response = contract_response.into_response();
    response.headers_mut().typed_insert(token_header);
    response.headers_mut().insert(
        headers::SetCookie::name(),
        headers::HeaderValue::from_str(&cookie.to_string()).unwrap(),
    );
    // CSP: shell page runs the inline postMessage bridge script, embeds a sandboxed
    // iframe, and opens the real WebSocket on behalf of the iframe. connect-src must
    // allow:
    //   - 'self' so the shell can fetch same-origin endpoints (e.g. the
    //     /permission/pending poller injected by path_handlers). Without it
    //     every Freenet webapp logs a repeating CSP violation every few
    //     seconds and the permission-prompt overlay never appears.
    //   - ws: / wss: so the bridge can open the real WebSocket on behalf of
    //     the sandboxed iframe.
    //   - on an identity-handoff receiving origin, frame-src also names the
    //     handoff source origins, whose pages the shell loads in hidden iframes.
    response.headers_mut().insert(
        axum::http::header::CONTENT_SECURITY_POLICY,
        shell_page_csp(handoff_sources),
    );
    // Shell page must not be framed itself
    response.headers_mut().insert(
        axum::http::header::X_FRAME_OPTIONS,
        axum::http::HeaderValue::from_static("DENY"),
    );
    response.headers_mut().insert(
        axum::http::header::X_CONTENT_TYPE_OPTIONS,
        axum::http::HeaderValue::from_static("nosniff"),
    );

    Ok(response)
}

/// Reads the `HostedMode` flag for the contract-web (shell) route, TOLERANTLY.
///
/// The shell route is the per-user-token *minting/UX* point, not the security
/// gate. Unlike the WebSocket `connection_info` middleware — where a missing
/// `Extension<HostedMode>` MUST fail loud (a dropped flag there could silently
/// put public users on a shared Local namespace) — this route must fail SAFE to
/// off: absent extension ⇒ `HostedMode(false)` ⇒ the shell mints no userToken ⇒
/// unchanged (non-hosted) behavior.
///
/// Why tolerant: only `serve_client_api_in_impl` installs the `Extension`. The
/// public `HttpClientApi::as_router` composition path returns a router WITHOUT
/// it, so a required extractor here would make `/v{1,2}/contract/web/...` reject
/// with a missing-extension 500 even for plain sandbox requests — a regression
/// for that supported standalone composition mode. The production serve path
/// still installs the real `Extension`, so hosted mode works there.
fn hosted_mode_or_default(ext: Option<Extension<crate::server::HostedMode>>) -> bool {
    ext.map(|Extension(hm)| hm.0).unwrap_or(false)
}

/// The page gate's input for a shell load: the admission state, and whether
/// the request presents a still-registered shell token for this same app (a
/// reload or an in-app navigation by a visitor already let in).
fn shell_gate<'a>(
    admission: Option<&'a hosted_admission::HostedAdmission>,
    headers: &axum::http::HeaderMap,
    key: &str,
    origin_contracts: Option<&OriginContractMap>,
    peer: Option<ClientPeer>,
) -> Option<hosted_admission::ShellGate<'a>> {
    let admission = admission?;
    let returning_visitor = match (origin_contracts, ContractInstanceId::from_base58(key)) {
        (Some(map), Ok(contract)) => hosted_import::presented_tokens(headers, None)
            .any(|token| map.get(&token).is_some_and(|o| o.contract_id == contract)),
        _ => false,
    };
    Some(hosted_admission::ShellGate {
        admission,
        returning_visitor,
        source: hosted_admission::client_source(peer, headers),
    })
}

/// The cookie carrying a shell page's app-identity token.
///
/// `HttpOnly`: nothing in the shell or in a webapp reads it from script (the
/// shell gets the token from the page body, the sandboxed app from its URL).
fn shell_token_cookie(
    token: &AuthToken,
    key: &str,
    api_version: ApiVersion,
    localhost: bool,
) -> cookie::Cookie<'static> {
    use headers::Header;
    let auth_header = headers::Authorization::<headers::authorization::Bearer>::name().to_string();
    let version_prefix = api_version.prefix();
    // Don't set a cookie domain — the browser will default to the request's origin host,
    // which works for both localhost and remote access.
    cookie::Cookie::build((auth_header, format!("Bearer {}", token.as_str())))
        .path(format!("/{version_prefix}/contract/web/{key}"))
        .same_site(cookie::SameSite::Strict)
        .max_age(cookie::time::Duration::days(1))
        .secure(!localhost)
        .http_only(true)
        .build()
}

/// The refusal for [`request_host_trusted`]. Not logged; the body tells the
/// user what to change.
fn untrusted_host_response() -> axum::response::Response {
    (
        axum::http::StatusCode::FORBIDDEN,
        "Host header not allowed for this node. To use a hostname or public address, \
         start the node with --allowed-host <name>; a reverse proxy must pass the \
         browser's Host header through unchanged.",
    )
        .into_response()
}

/// Middleware for the node dashboard pages, which show the node's identity,
/// peers and hosted contracts: refuse them for an untrusted `Host`.
async fn require_trusted_host(
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    if !request_host_trusted(req.headers(), req.extensions()) {
        return untrusted_host_response();
    }
    next.run(req).await
}

/// Whether this request's `Host` names this node: `localhost` on any port, an
/// `allowed-host` entry, or a private/LAN or `allowed-source-cidrs` IP literal
/// (see `is_host_acceptable`). Gates the pages a
/// browser reaches by navigation, which carries no `Origin`: the contract
/// shell (before it issues an app-identity token) and the node dashboard.
///
/// Where the router carries no `AllowedHosts` / `AllowedSourceCidrs` layer
/// (the standalone `as_router` composition), the lists are taken as empty, so
/// only `localhost` or a private IP-literal `Host` qualifies.
fn request_host_trusted(
    headers: &axum::http::HeaderMap,
    extensions: &axum::http::Extensions,
) -> bool {
    let no_hosts = crate::server::AllowedHosts::default();
    let no_cidrs = crate::server::AllowedSourceCidrs::default();
    crate::client_events::websocket::is_host_acceptable(
        headers,
        extensions
            .get::<crate::server::AllowedHosts>()
            .unwrap_or(&no_hosts),
        extensions
            .get::<crate::server::AllowedSourceCidrs>()
            .unwrap_or(&no_cidrs),
    )
}

#[allow(clippy::too_many_arguments)]
async fn web_subpages(
    key: String,
    last_path: String,
    api_version: ApiVersion,
    query_string: Option<String>,
    req_headers: axum::http::HeaderMap,
    config: &Config,
    request_sender: HttpClientApiRequest,
    hosted_mode: bool,
    peer: Option<ClientPeer>,
    host_trusted: bool,
    origin_contracts: Option<&OriginContractMap>,
    custom_domain: Option<&crate::server::custom_domains::CustomDomainRequest>,
    handoff_sources: &[String],
    admission: Option<&hosted_admission::HostedAdmission>,
) -> Result<axum::response::Response, WebSocketApiError> {
    let is_sandbox = query_string
        .as_ref()
        .map(|qs| qs.split('&').any(|p| p == "__sandbox=1"))
        .unwrap_or(false);

    // For sandbox sub-page requests to HTML files, serve through the sandbox
    // content pipeline (with WebSocket shim + navigation interceptor injected).
    if is_sandbox && is_html_page(&last_path) {
        return serve_sandbox_response(
            key,
            api_version,
            Some(&last_path),
            query_string.as_deref(),
            &req_headers,
            request_sender,
            &config.webapp_cache,
        )
        .await;
    }

    // Top-level document loads of contract HTML sub-paths (pasted URLs,
    // bookmarks, cross-contract link clicks, deep-link reloads) must be
    // served the shell page — NOT the raw contract HTML — so the response
    // carries a fresh auth token + cookie and wraps the contract in the
    // sandbox iframe. Otherwise `variable_content` serves raw HTML with no
    // `authToken`, breaking webapps that read credentials from
    // `location.search` (freenet/river#208: Delta links hit "Connection
    // failed" on the destination).
    //
    // The sub-path is threaded into shell generation so the iframe's
    // `data-src` points at `/{prefix}/contract/web/{key}/{sub_path}?__sandbox=1`,
    // landing the in-iframe webapp on the requested route instead of the
    // contract root. This is the fuller fix for path-based deep-link reload
    // (#3841): previously this branch issued a 303 redirect to the shell
    // root, which preserved URL fragments (enough for hash-routed apps like
    // Delta) but flattened path-routed deep links to `/`. Rendering the
    // shell in place preserves the path AND avoids the extra round-trip.
    //
    // Clients without `Sec-Fetch-Dest` (curl, older browsers) intentionally
    // fall through to `variable_content` — matches pre-PR behaviour and
    // avoids changing the response shape for non-browser clients.
    let fetch_dest = req_headers
        .get("sec-fetch-dest")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if should_serve_shell_for_subpage(is_sandbox, &last_path, fetch_dest) {
        let gate = shell_gate(admission, &req_headers, &key, origin_contracts, peer);
        return render_shell_response(
            key,
            config,
            api_version,
            query_string,
            Some(&last_path),
            request_sender,
            hosted_mode,
            peer,
            host_trusted,
            origin_contracts,
            custom_domain,
            handoff_sources,
            gate,
        )
        .await;
    }

    let version_prefix = api_version.prefix();
    let full_path: String = format!("/{version_prefix}/contract/web/{key}/{last_path}");
    let result = path_handlers::variable_content(
        key,
        full_path,
        api_version,
        request_sender,
        &config.webapp_cache,
    )
    .await
    .map_err(|e| *e);
    // Attach the sandbox CORS headers to BOTH success and error responses. The
    // sandboxed iframe has a null origin, so a subresource response WITHOUT
    // `Access-Control-Allow-Origin` is reported by the browser as an opaque
    // "CORS error" that masks the real status — a plain 404 for a missing asset
    // (or a 400 for a rejected path) looked like a CORS failure to the app
    // (user report: SUB0PT1MAL / cirro, 2026-07-29). Building the response from
    // the error here, and then adding the headers, lets the app see the true
    // status with CORS allowed.
    //
    // SECURITY: error bodies on this route are now cross-origin-readable by a
    // malicious contract's iframe JS. Keep them non-sensitive — reflected
    // request path and generic io/parse messages only. Any new error path here
    // MUST NOT embed internal filesystem paths, config, or secrets.
    let mut response = match result {
        Ok(r) => r.into_response(),
        Err(e) => e.into_response(),
    };
    add_sandbox_cors_headers(&mut response);
    // Everything served from here is contract-authored, so it is sandboxed
    // unconditionally: the node decides its origin, not whichever context
    // embeds it. See `CONTRACT_CONTENT_SANDBOX_CSP` for why the iframe's
    // `sandbox` attribute is not sufficient on its own, and why keying this on
    // `Sec-Fetch-Dest: document` would leave the hole open — a contract that
    // escapes to an unsandboxed popup embeds these bytes as an `iframe` dest,
    // not a `document` one.
    //
    // Two shapes, because a top-level document is the one case where nothing
    // legitimate arrives:
    //   - `document`: no `allow-scripts`. A contract-authored `evil.svg`, served
    //     as `image/svg+xml`, executes script when it IS the document, and
    //     `nosniff` does not help — the type is genuinely scriptable.
    //   - anything else: the full token list, matching the app iframe, so the
    //     app's own subresources and any HTML it frames itself behave exactly
    //     as before. On a non-document response the `sandbox` directive has no
    //     effect at all (it applies to documents and workers), so this is inert
    //     for scripts, styles and images; it is the `iframe`/`embed`/`object`
    //     and header-less cases it is there for.
    let sandbox_csp = if fetch_dest == "document" {
        CONTRACT_DOCUMENT_SANDBOX_CSP
    } else {
        CONTRACT_CONTENT_SANDBOX_CSP
    };
    response.headers_mut().insert(
        axum::http::header::CONTENT_SECURITY_POLICY,
        axum::http::HeaderValue::from_static(sandbox_csp),
    );
    Ok(response)
}

/// Builds a 303 redirect to the contract's shell root, preserving
/// inbound query parameters (minus sensitive ones that must never be
/// attacker-controlled across the redirect).
///
/// Validates `key` as a `ContractInstanceId` before interpolating into
/// the `Location` header. A crafted path containing e.g. percent-encoded
/// CRLF would otherwise reach `HeaderValue::try_from` inside
/// `Redirect::to`, which panics on invalid header values. Returning a
/// structured `InvalidParam` error instead keeps the handler panic-free
/// and lets axum serialise a normal 4xx response.
///
/// `__sandbox=1` is stripped so a crafted deep link cannot land the
/// victim inside `web_home`'s sandbox branch and bypass shell
/// generation entirely. `authToken` is stripped so a malicious
/// cross-contract link cannot inject a token into the destination
/// shell's `location.search`; the shell generates its own token via
/// `AuthToken::generate()` and any forwarded value would only mislead
/// webapps that read credentials from the URL.
fn redirect_to_shell_root(
    key: &str,
    api_version: ApiVersion,
    query_string: Option<&str>,
) -> Result<axum::response::Response, WebSocketApiError> {
    let shell_url = build_canonical_shell_url(key, api_version, None, query_string)?;
    Ok(axum::response::Redirect::to(&shell_url).into_response())
}

/// Validate `key`, filter sensitive query params, and return the
/// canonical `/{prefix}/contract/web/{key}/[?query]` URL. Shared
/// between `redirect_to_shell_root` (303 See Other for cross-contract
/// HTML subpath redirects) and the no-trailing-slash redirect handlers
/// in `v1.rs`/`v2.rs` (308 Permanent Redirect for canonical URL form,
/// freenet/freenet-core#4019).
///
/// `key` is interpolated into a `Location` header by the caller, so
/// validation MUST reject CRLF-bearing input here before
/// `HeaderValue::try_from` ever sees it. The check via
/// `ContractInstanceId::from_base58` also rejects path-traversal-style
/// inputs like `../../etc/passwd` that would point the redirect at an
/// attacker-chosen URL on the reader's gateway.
///
/// Sensitive query params (`__sandbox`, `authToken`) are stripped:
/// `__sandbox` would otherwise drop the redirect victim straight into
/// `web_home`'s sandbox branch, bypassing shell generation; `authToken`
/// is the shell's auth credential, which must only come from
/// `AuthToken::generate()` and never from an attacker-supplied URL.
pub(super) fn build_canonical_shell_url(
    key: &str,
    api_version: ApiVersion,
    sub_path: Option<&str>,
    query_string: Option<&str>,
) -> Result<String, WebSocketApiError> {
    if key.is_empty() {
        return Err(WebSocketApiError::InvalidParam {
            error_cause: "empty contract key in redirect target".into(),
        });
    }
    let _instance_id =
        ContractInstanceId::from_base58(key).map_err(|err| WebSocketApiError::InvalidParam {
            error_cause: format!("invalid contract key in redirect target: {err}"),
        })?;

    let filtered_query = query_string
        .map(|qs| {
            qs.split('&')
                .filter(|p| !p.is_empty())
                .filter(|p| !is_sensitive_query_param(p))
                .collect::<Vec<_>>()
                .join("&")
        })
        .filter(|s| !s.is_empty());

    // A sub-path lands the shell on the page that was actually requested
    // instead of the contract root. Sanitized with the SAME check `shell_page`
    // applies before interpolating it into the iframe `data-src`, so a crafted
    // path cannot break out of the URL's path component and into the `Location`
    // header (`?`, `#`, control chars, CRLF, `.`/`..` segments are all
    // rejected).
    let sub_path = sub_path
        .filter(|sp| !sp.is_empty())
        .map(path_handlers::sanitize_shell_sub_path)
        .transpose()?
        .unwrap_or_default();

    let prefix = api_version.prefix();
    Ok(match filtered_query {
        Some(qs) => format!("/{prefix}/contract/web/{key}/{sub_path}?{qs}"),
        None => format!("/{prefix}/contract/web/{key}/{sub_path}"),
    })
}

/// Builds a 303 redirect to the shell for a specific contract SUB-PAGE,
/// preserving the inbound query minus the sensitive params.
///
/// Used when a `?__sandbox=1` URL is loaded as a top-level document. Redirecting
/// to the contract ROOT there is lossy in a way users notice: an app that opens
/// its own current page in a new tab (`window.open(location.href)`, or a
/// hash-only open that inherits `__sandbox=1` from the base) lands on the
/// contract root with its query dropped — losing, for example, an invitation
/// parameter. Before #5100 the interceptor's `window.open` override hid this by
/// stripping `__sandbox` and forwarding the clean URL; the override is gone, so
/// the server has to land the redirect on the right page itself.
fn redirect_to_shell_sub_page(
    key: &str,
    api_version: ApiVersion,
    sub_path: Option<&str>,
    query_string: Option<&str>,
) -> Result<axum::response::Response, WebSocketApiError> {
    let shell_url = build_canonical_shell_url(key, api_version, sub_path, query_string)?;
    Ok(axum::response::Redirect::to(&shell_url).into_response())
}

/// Query parameters that must be stripped before forwarding a user URL
/// into the shell. `__sandbox` is a server-interpreted routing flag;
/// `authToken` is the shell's auth credential and must only come from
/// `AuthToken::generate()`, never from an attacker-controlled URL.
///
/// The NAME is percent-decoded before the check. A raw prefix match is
/// bypassable by encoding one character of the name — `authT%6Fken=evil`
/// survives it, and `new URLSearchParams(...).get("authToken")` in the iframe
/// then returns `evil`, which is exactly the webapp-reads-its-credential-from-
/// `location.search` case this exists to prevent. Only the name is decoded; the
/// value is forwarded byte-for-byte, since re-encoding it could break a signed
/// or opaque app parameter.
pub(super) fn is_sensitive_query_param(param: &str) -> bool {
    // Prefix-match so variants like `__sandbox_debug` or `authTokenExtra`
    // (from a future refactor or an adversarial URL) are also stripped.
    // Shared with `path_handlers::shell_page`, which forwards query params into
    // the iframe — the two filters used to be separate copies of this rule.
    let name = param.split('=').next().unwrap_or(param);
    let decoded = percent_decode_ascii(name);
    decoded.starts_with("__sandbox") || decoded.starts_with("authToken")
}

/// The shell's recovery stamp `_freload` (name percent-decoded, as above).
/// Not part of [`is_sensitive_query_param`]: the canonicalising redirects must
/// keep it (it bounds the top-level retry), only the app's iframe drops it.
pub(super) fn is_recovery_stamp_param(param: &str) -> bool {
    let name = param.split('=').next().unwrap_or(param);
    percent_decode_ascii(name) == "_freload"
}

/// Percent-decodes the ASCII escapes in a query-parameter NAME so it can be
/// compared against a literal. Deliberately minimal: invalid escapes are left
/// as-is (they cannot form the names we are looking for), and non-ASCII bytes
/// are passed through, because the only decision this feeds is a prefix match
/// against two ASCII literals.
fn percent_decode_ascii(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = String::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        // Read the two hex digits as BYTES. Slicing `&s[i + 1..i + 3]` would
        // panic whenever `%` is followed by a multi-byte character (`%é`), and
        // a query string is attacker-controlled on every request.
        if let (Some(b'%'), Some(hi), Some(lo)) = (
            bytes.get(i).copied(),
            bytes.get(i + 1).copied(),
            bytes.get(i + 2).copied(),
        ) {
            if let (Some(hi), Some(lo)) = ((hi as char).to_digit(16), (lo as char).to_digit(16)) {
                out.push((hi as u8 * 16 + lo as u8) as char);
                i += 3;
                continue;
            }
        }
        // Byte-wise passthrough: a non-ASCII byte becomes its Latin-1 char.
        // That mangles multi-byte text, which is fine and deliberate — the only
        // consumer prefix-compares the result against two ASCII literals, and a
        // mangled non-ASCII name cannot equal either.
        out.push(bytes[i] as char);
        i += 1;
    }
    out
}

/// Returns true if a contract sub-path request is a top-level HTML
/// document load that must be served the shell page (with the sub-path
/// threaded into the iframe), rather than raw contract HTML.
///
/// Only top-level document loads (`Sec-Fetch-Dest: document`) of HTML
/// sub-paths are ambiguous with pasted URLs, bookmarks, cross-contract
/// link clicks, and deep-link reloads; serving them the shell guarantees
/// a fresh auth token + cookie and the sandbox wrapper while preserving
/// the requested path in the iframe's `data-src` (#3841). Sandbox iframe
/// requests (`__sandbox=1`) already flow through the sandbox pipeline and
/// are never handled here. Sub-resource fetches (`Sec-Fetch-Dest` =
/// `script`/`style`/`image`/`empty`/...) and non-HTML asset paths fall
/// through to `variable_content` so real assets still 404 normally.
fn should_serve_shell_for_subpage(is_sandbox: bool, last_path: &str, fetch_dest: &str) -> bool {
    !is_sandbox && is_html_page(last_path) && fetch_dest == "document"
}

/// Returns true if the path looks like an HTML page request.
///
/// Matches `.html`/`.htm` extensions, directory-style paths (`news/`),
/// and extensionless paths (`about/team`) that likely resolve to `index.html`.
fn is_html_page(path: &str) -> bool {
    let lower = path.to_lowercase();
    lower.ends_with(".html")
        || lower.ends_with(".htm")
        || lower.ends_with('/')
        || !lower.contains('.')
}

/// Serves sandbox content (contract HTML + WS shim) inside the iframe and adds
/// the appropriate CORS and CSP headers.
///
/// Shared by `web_home` (for the root page) and `web_subpages` (for sub-pages).
/// No auth token or cookie -- the shell page handles auth via postMessage.
///
/// Includes `Sec-Fetch-Dest` check: if a sandbox URL is loaded as a top-level
/// document (e.g. pasted in the address bar), redirect to the shell page instead
/// of serving raw sandbox content outside the iframe.
#[allow(clippy::too_many_arguments)]
async fn serve_sandbox_response(
    key: String,
    api_version: ApiVersion,
    sub_path: Option<&str>,
    query_string: Option<&str>,
    req_headers: &axum::http::HeaderMap,
    request_sender: HttpClientApiRequest,
    webapp_cache: &path_handlers::WebappCache,
) -> Result<axum::response::Response, WebSocketApiError> {
    // Block top-level navigation to sandbox URLs. Sec-Fetch-Dest: iframe is set
    // by the browser automatically and cannot be spoofed by scripts.
    let fetch_dest = req_headers
        .get("sec-fetch-dest")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if fetch_dest == "document" {
        // Land on the requested page, not the contract root — see
        // `redirect_to_shell_sub_page`. A sub-path the sanitizer rejects falls
        // back to the root rather than erroring: this branch exists to keep raw
        // sandbox content off a top-level document, and that job is done by
        // redirecting at all, whatever the target.
        return redirect_to_shell_sub_page(&key, api_version, sub_path, query_string)
            .or_else(|_| redirect_to_shell_root(&key, api_version, query_string));
    }

    let contract_response = match path_handlers::serve_sandbox_content(
        key,
        api_version,
        sub_path,
        request_sender,
        webapp_cache,
    )
    .await
    {
        Ok(r) => r.into_response(),
        Err(e) => {
            // Same null-origin reasoning as `web_subpages`: an error subresource
            // response without CORS is surfaced by the browser as an opaque
            // "CORS error" inside the iframe, masking the real status. Attach the
            // sandbox CORS headers so the app sees the true 4xx/5xx. (CSP is only
            // meaningful on served content, so it is skipped for the error.)
            //
            // SECURITY: as in `web_subpages`, these error bodies are now
            // cross-origin-readable by a malicious contract's iframe JS. Keep
            // them non-sensitive — any new error path here MUST NOT embed
            // internal filesystem paths, config, or secrets.
            let mut response = e.into_response();
            add_sandbox_cors_headers(&mut response);
            // The body reflects the request path, so sandbox it too rather than
            // reasoning about whether the current error renderer can be coaxed
            // into emitting markup. Origin-CSP is skipped (there is no contract
            // content to load subresources for); the sandbox directive is the
            // part that matters.
            response.headers_mut().insert(
                axum::http::header::CONTENT_SECURITY_POLICY,
                axum::http::HeaderValue::from_static(CONTRACT_CONTENT_SANDBOX_CSP),
            );
            return Ok(response);
        }
    };
    let mut response = contract_response;
    add_sandbox_cors_headers(&mut response);
    // See `sandbox_csp_for_origin` for why we interpolate a concrete origin
    // rather than using `'self'`, and `sandbox_origin_from_headers` for why we
    // honor the proxy's forwarded scheme/host (so the CSP matches the browser's
    // real `https://` origin behind a TLS-terminating reverse proxy).
    let local_api_origin = sandbox_origin_from_headers(req_headers);
    let csp = sandbox_csp_for_origin(&local_api_origin);
    if let Ok(csp_value) = axum::http::HeaderValue::from_str(&csp) {
        response
            .headers_mut()
            .insert(axum::http::header::CONTENT_SECURITY_POLICY, csp_value);
    }
    Ok(response)
}

/// Adds CORS and security headers needed for sandbox iframe responses.
///
/// Sandboxed iframes have a null origin, so sub-resource requests require
/// `Access-Control-Allow-Origin: *` to load correctly.
fn add_sandbox_cors_headers(response: &mut axum::response::Response) {
    response.headers_mut().insert(
        axum::http::header::ACCESS_CONTROL_ALLOW_ORIGIN,
        axum::http::HeaderValue::from_static("*"),
    );
    response.headers_mut().insert(
        axum::http::header::X_CONTENT_TYPE_OPTIONS,
        axum::http::HeaderValue::from_static("nosniff"),
    );
}

impl ClientEventsProxy for HttpClientApi {
    #[instrument(level = "debug", skip(self))]
    fn recv(&mut self) -> BoxFuture<'_, Result<OpenRequest<'static>, ClientError>> {
        async move {
            while let Some(msg) = self.proxy_server_request.recv().await {
                match msg {
                    ClientConnection::NewConnection {
                        callbacks,
                        assigned_token,
                        evict,
                    } => {
                        let cli_id = ClientId::next();
                        if callbacks
                            .try_send(HostCallbackResult::NewId { id: cli_id })
                            .is_err()
                        {
                            // HTTP client aborted before ID assignment. Skip registration
                            // and continue rather than returning an error, so transient
                            // aborts cannot trip `MAX_CONSECUTIVE_TRANSIENT_ERRORS` and
                            // terminate the HTTP proxy slot (#3479).
                            if let Some(tok) = evict {
                                tok.cancel();
                            }
                            tracing::debug!(
                                %cli_id,
                                "NewConnection callback closed or full -- HTTP client disconnected before ID assignment"
                            );
                            continue;
                        }
                        if let Some((assigned_token, contract)) = assigned_token {
                            let origin = OriginContract::new(contract, cli_id);
                            insert_origin_contract(
                                &self.origin_contracts,
                                assigned_token.clone(),
                                origin,
                            );
                            tracing::debug!(
                                ?assigned_token,
                                ?contract,
                                ?cli_id,
                                "Stored assigned token in origin_contracts map"
                            );
                        }
                        self.response_channels.retain(|_, ch| !ch.is_closed());
                        self.response_channels.insert(cli_id, callbacks);
                        continue;
                    }
                    ClientConnection::Request {
                        client_id,
                        req,
                        auth_token,
                        origin_contract,
                        // Forwarded explicitly rather than swallowed by `..`.
                        // Every request on THIS proxy is node-internal today
                        // (webapp-cache fetches, which carry no origin), so
                        // dropping it would be inert — but the producers set it
                        // deliberately, and a future client-facing request here
                        // would otherwise lose its attestation silently.
                        connection_scope,
                        user_context,
                        ..
                    } => {
                        // The node never answers a `Disconnect`, so `send()`
                        // would never remove this client's channel: drop it
                        // here or it stays until the process exits.
                        if matches!(
                            &*req,
                            freenet_stdlib::client_api::ClientRequest::Disconnect { .. }
                        ) {
                            self.response_channels.remove(&client_id);
                        }
                        return Ok(OpenRequest::new(client_id, req)
                            .with_token(auth_token)
                            .with_origin_contract(origin_contract)
                            .with_connection_scope(connection_scope)
                            .with_user_context(user_context));
                    }
                }
            }
            tracing::warn!("Shutting down HTTP client API receiver");
            Err(ErrorKind::Disconnect.into())
        }
        .boxed()
    }

    #[instrument(level = "debug", skip(self, result))]
    fn send(
        &mut self,
        id: ClientId,
        result: Result<HostResponse, ClientError>,
    ) -> BoxFuture<'_, Result<(), ClientError>> {
        async move {
            if let Some(ch) = self.response_channels.remove(&id) {
                let should_rm = result
                    .as_ref()
                    .map_err(|err| matches!(err.kind(), ErrorKind::Disconnect))
                    .err()
                    .unwrap_or(false);
                match ch.try_send(HostCallbackResult::Result {
                    id,
                    result,
                    delegate_origin: None,
                }) {
                    Ok(()) if !should_rm => {
                        // still alive connection, keep it
                        self.response_channels.insert(id, ch);
                    }
                    Ok(()) => {
                        tracing::info!("dropped connection to client #{id}");
                    }
                    Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                        tracing::warn!(
                            client_id = %id,
                            "Dropping slow HTTP client whose response queue is full"
                        );
                    }
                    Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                        tracing::info!("dropped connection to client #{id}");
                    }
                }
            } else {
                tracing::warn!("client: {id} not found");
            }
            Ok(())
        }
        .boxed()
    }

    fn set_op_manager(&self, op_manager: &dyn std::any::Any) {
        // Wire the export endpoint's per-node handle (shared with the router
        // Extension) to the live node. See `hosted_export`. The caller passes an
        // `Arc<OpManager>` behind `&dyn Any` to keep the `pub(crate)` `OpManager`
        // out of the public `ClientEventsProxy` signature; downcast it here.
        if let Some(op_manager) = op_manager.downcast_ref::<Arc<crate::node::OpManager>>() {
            self.export_op_manager.set(op_manager);
            // Write-once like the export handle; a repeat is the same node.
            if self
                .webapp_node_key
                .set(crate::util::get_progress::NodeKey::of(op_manager))
                .is_err()
            {
                tracing::debug!("webapp node key already set; ignoring repeat wiring");
            }
        } else {
            tracing::error!(
                "HttpClientApi::set_op_manager called with a non-OpManager argument; \
                 hosted export will be unavailable on this node"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use freenet_stdlib::client_api::ClientRequest;

    /// The gateway's fetches and the node's GET driver share a progress cell by
    /// naming the same node. The node names itself to the server when it wires
    /// its `OpManager` in; until then the server has no identity to register
    /// under.
    #[tokio::test]
    async fn the_node_names_itself_to_the_gateway_when_it_wires_its_op_manager() {
        use crate::client_events::ClientEventsProxy;
        use crate::util::get_progress::NodeKey;
        let (api, _router) = HttpClientApi::as_router(&"127.0.0.1:0".parse().unwrap());
        assert!(api.webapp_node_key.get().is_none(), "unwired at first");
        let (op_manager, _rx, _peers, _guards, _store) =
            crate::operations::route_attempt::driver_test_support::op_manager_with_peers_and_store(
                "gateway-node-key",
                0,
            )
            .await;
        api.set_op_manager(&op_manager);
        // The key the router's own cache registers fetches under is the one
        // `start_client_get` scopes the driver with (`NodeKey::of(&op_manager)`).
        assert_eq!(
            api.webapp_cache.node_key_for_test(),
            Some(NodeKey::of(&op_manager))
        );
    }

    /// The HTTP handlers register a transient client with the node and send a
    /// `Disconnect` after waiting on it. Hyper drops the handler future when
    /// the browser aborts the load, which used to skip that `Disconnect`, so
    /// the response channel (and the subscription under the client id) leaked.
    /// Drives the real `HttpClientApi` and drops the handler mid-wait.
    #[tokio::test(start_paused = true)]
    async fn aborted_handler_still_releases_its_client() {
        use crate::client_events::ClientEventsProxy;
        let (mut api, _router) = HttpClientApi::as_router(&"127.0.0.1:0".parse().unwrap());
        let (tx, rx) = mpsc::channel(1);
        api.proxy_server_request = rx;
        let sender = HttpClientApiRequest(tx);
        let cache_root = tempfile::tempdir().unwrap();
        let cache = path_handlers::WebappCache::with_root(cache_root.path().to_path_buf());
        let id = ContractInstanceId::new([7u8; 32]);

        for presence_query in [false, true] {
            let handler = {
                let sender = sender.clone();
                let cache = cache.clone();
                tokio::spawn(async move {
                    if presence_query {
                        let _known = path_handlers::is_locally_known(id, &sender).await;
                    } else {
                        drop(
                            path_handlers::ensure_contract_cached(id, &sender, None, &cache).await,
                        );
                    }
                })
            };
            // The handler is now suspended waiting for the node's answer to
            // its first request (the GET, or the diagnostics query).
            let first = tokio::time::timeout(std::time::Duration::from_secs(5), api.recv())
                .await
                .expect("handler must send a request")
                .expect("recv must not fail");
            assert!(!matches!(*first.request, ClientRequest::Disconnect { .. }));
            assert_eq!(api.response_channels.len(), 1);

            // The browser aborts the load: the handler future is dropped.
            handler.abort();
            assert!(handler.await.unwrap_err().is_cancelled());

            // The presence query's client is released by the dropped handler at
            // once. A contract fetch is shared and outlives the handler that
            // started it (#6639), so its client is released when the fetch
            // ends: here, at the stall timeout with nothing arriving, and not
            // before.
            let aborted_at = tokio::time::Instant::now();
            let wait = if presence_query {
                std::time::Duration::from_secs(5)
            } else {
                std::time::Duration::from_secs(40)
            };
            let last = loop {
                let msg = tokio::time::timeout(wait, api.recv())
                    .await
                    .expect("an aborted handler must still release its client")
                    .expect("recv must not fail");
                // The fetch carries on after the handler: its Get still follows.
                if matches!(*msg.request, ClientRequest::Disconnect { .. }) {
                    break msg;
                }
            };
            if !presence_query {
                assert!(
                    aborted_at.elapsed() >= std::time::Duration::from_secs(25),
                    "a shared fetch must keep its client until it ends, released after {:?}",
                    aborted_at.elapsed()
                );
            }
            assert!(matches!(*last.request, ClientRequest::Disconnect { .. }));
            assert!(
                api.response_channels.is_empty(),
                "presence_query={presence_query}: client leaked after the handler was dropped"
            );
        }
    }

    /// A client's final `Disconnect` is never answered by the node, so the
    /// proxy must drop that client's response channel itself. Before the fix
    /// the entry (~10 KB per page load) stayed until the process exited.
    #[tokio::test]
    async fn disconnect_drops_http_response_channel() {
        use crate::client_events::ClientEventsProxy;
        let (mut api, _router) = HttpClientApi::as_router(&"127.0.0.1:0".parse().unwrap());
        let (tx, rx) = mpsc::channel(8);
        api.proxy_server_request = rx;

        const N: usize = 25;
        let mut keep_open = vec![];
        for _ in 0..N {
            let (cb_tx, mut cb_rx) = mpsc::channel(4);
            tx.send(ClientConnection::NewConnection {
                callbacks: cb_tx,
                assigned_token: None,
                evict: None,
            })
            .await
            .unwrap();
            // recv() processes the NewConnection while waiting for a request,
            // so drive it concurrently with the client side.
            let client = async {
                let Some(HostCallbackResult::NewId { id }) = cb_rx.recv().await else {
                    unreachable!("NewId must be the first callback")
                };
                tx.send(ClientConnection::Request {
                    client_id: id,
                    req: Box::new(ClientRequest::Disconnect { cause: None }),
                    auth_token: None,
                    origin_contract: None,
                    connection_scope: crate::client_events::ConnectionScope::Local,
                    user_context: None,
                    api_version: Default::default(),
                })
                .await
                .unwrap();
            };
            let (req, ()) = tokio::join!(api.recv(), client);
            let req = req.expect("Disconnect must be forwarded");
            assert!(matches!(*req.request, ClientRequest::Disconnect { .. }));
            keep_open.push(cb_rx);
        }
        assert!(
            api.response_channels.is_empty(),
            "{} response channels leaked after {N} disconnected clients",
            api.response_channels.len()
        );
    }

    /// Builds an `HttpClientApiRequest` whose receiver is dropped immediately,
    /// so any attempt to send on it fails fast with a closed-channel error.
    /// Suitable for redirect-branch tests that must never reach the full
    /// fetch/unpack pipeline — the handler short-circuits to a redirect before
    /// the sender is used, and if it doesn't the send error surfaces as a
    /// bounded test failure instead of a 30-second timeout.
    fn dead_request_sender() -> HttpClientApiRequest {
        let (tx, _rx) = mpsc::channel(1);
        HttpClientApiRequest::from_sender(tx)
    }

    /// Regression for #5291: composing the router must not abort the process
    /// because something in the system temp directory is in the way.
    ///
    /// `as_router_with_origin_contracts` used to `create_dir_all` a vestigial
    /// `$TMPDIR/freenet/webs` and `panic!` on failure. Nothing had read that
    /// directory since the real webapp cache was renamed in April 2025, so its
    /// only remaining effect was to kill the node at startup when `$TMPDIR`
    /// happened to hold a non-directory (or another user's) `freenet` entry.
    /// That is exactly what blocked release v0.2.124: the auto-update canary
    /// stages the binary it gates AT `$TMPDIR/freenet`, so the mkdir hit
    /// ENOTDIR and the node exited 101 before the update check could run.
    ///
    /// Run in a **child process** (a re-exec of this test binary filtered to
    /// this one test) for two reasons: the hostile condition is a process-wide
    /// environment variable, which `set_var` makes unsound to install from a
    /// test thread in edition 2024, and the failure mode is a `panic!` in a
    /// non-async constructor, which a child's exit status observes directly.
    /// The child fails every time without the fix and passes every time with
    /// it.
    #[test]
    fn router_construction_survives_a_hostile_temp_dir() {
        const CHILD_ENV: &str = "FREENET_TEST_5291_CHILD";
        const CHILD_TEST: &str =
            "server::client_api::tests::router_construction_survives_a_hostile_temp_dir";

        if std::env::var_os(CHILD_ENV).is_some() {
            // Premise: the environment really is the hostile one the parent
            // built. If `temp_dir()` ignored our variables the child would pass
            // vacuously, so assert the collision exists before relying on it.
            let clash = std::env::temp_dir().join("freenet");
            assert!(
                clash.is_file(),
                "premise: {} must exist as a FILE for this child to reproduce \
                 the #5291 condition; got metadata {:?}",
                clash.display(),
                std::fs::metadata(&clash)
            );

            let (api, _router) = HttpClientApi::as_router(&"127.0.0.1:0".parse().unwrap());
            drop(api);
            return;
        }

        let tmp = crate::util::tests::get_temp_dir();
        // The obstruction: `$TMPDIR/freenet` exists, as a file.
        std::fs::write(tmp.path().join("freenet"), b"not a directory")
            .expect("stage the blocking file");

        // Two cache roots, because the deleted mkdir was not the only
        // `create_dir_all` this function reaches.
        //
        // `benign` keeps the child's REAL webapp cache off the developer's home
        // cache while the obstruction sits where the DELETED mkdir used to
        // point. That is the #5291 case proper.
        //
        // `obstructed` puts the cache root itself under the blocking file, so
        // the surviving `create_dir_all` in `WebappCache::with_root` fails too.
        // `with_root` is documented to warn and carry on, and
        // `with_root_tolerates_a_root_that_is_not_a_directory` pins that
        // directly — but a guard on `with_root` says nothing about the caller,
        // and it is this function's job not to turn that warning back into a
        // dead node. Without this case, making `with_root` fatal would
        // reinstate the whole #5291 class with the test still green.
        let benign = tmp.path().join("webapp_cache");
        let obstructed = tmp.path().join("freenet").join("webapp_cache");

        for (label, cache) in [("benign", &benign), ("obstructed", &obstructed)] {
            // Re-exec the running image: after a concurrent rebuild replaces the test
            // binary, Linux current_exe() reports "<path> (deleted)" and the spawn fails (#5185).
            let exe = if cfg!(target_os = "linux") {
                std::path::PathBuf::from("/proc/self/exe")
            } else {
                std::env::current_exe().expect("test binary path")
            };
            let output = std::process::Command::new(exe)
                .args(["--exact", "--test-threads=1", "--nocapture", CHILD_TEST])
                .env(CHILD_ENV, "1")
                // `temp_dir()` reads TMPDIR on unix and TMP/TEMP on Windows.
                .env("TMPDIR", tmp.path())
                .env("TMP", tmp.path())
                .env("TEMP", tmp.path())
                .env("FREENET_WEBAPP_CACHE_DIR", cache)
                .output()
                .expect("re-exec the test binary");
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                output.status.success(),
                "[{label}] composing the router must not panic when \
                 $TMPDIR/freenet is not a directory (#5291).\nstdout:\n{stdout}\n\
                 stderr:\n{stderr}",
            );
            // Fail CLOSED on a rename: libtest exits 0 when its filter matches
            // nothing, so without this the check goes vacuous the moment this
            // function moves or is renamed.
            assert!(
                stdout.contains("1 passed"),
                "[{label}] the child must actually have run {CHILD_TEST} — if \
                 this function was renamed or moved, update CHILD_TEST.\n\
                 stdout:\n{stdout}\nstderr:\n{stderr}",
            );
        }

        // The other half of the premise. The child asserts the TMPDIR knob took
        // effect; this asserts the CACHE-ROOT knob did. If
        // `FREENET_WEBAPP_CACHE_DIR` ever stopped being read, the obstructed
        // case would quietly resolve to the ProjectDirs default, create it
        // successfully, and pass while testing nothing.
        assert!(
            benign.is_dir(),
            "premise: the child must honour FREENET_WEBAPP_CACHE_DIR — {} was \
             never created, so the obstructed case did not exercise the \
             surviving create_dir_all",
            benign.display()
        );
    }

    #[test]
    fn is_html_page_detects_html_extensions() {
        assert!(is_html_page("page.html"));
        assert!(is_html_page("page.HTML"));
        assert!(is_html_page("page.htm"));
        assert!(is_html_page("dir/page.html"));
    }

    /// The shell-route HostedMode read must fail SAFE to off: an absent
    /// extension maps to `false` (no userToken minted), a present one to its
    /// real value. This is the inverse of the WS gate, which fails loud.
    #[test]
    fn hosted_mode_or_default_absent_is_off() {
        assert!(
            !hosted_mode_or_default(None),
            "absent HostedMode extension must map to hosted-off"
        );
        assert!(
            !hosted_mode_or_default(Some(Extension(crate::server::HostedMode(false)))),
            "present HostedMode(false) must stay off"
        );
        assert!(
            hosted_mode_or_default(Some(Extension(crate::server::HostedMode(true)))),
            "present HostedMode(true) must be honored"
        );
    }

    /// Regression (Codex re-review of #4513): the contract-web shell route must
    /// NOT require an `Extension<HostedMode>`. A composition without that layer
    /// (`as_router_with_origin_contracts`, before a caller adds it) must still
    /// serve the shell. A required extractor here made `/v{1,2}/contract/web/...`
    /// reject with axum's missing-extension 500 even for plain requests — a
    /// regression for that supported standalone composition mode.
    ///
    /// We drive the REAL `as_router_with_origin_contracts` router (no layer). The
    /// returned `HttpClientApi` owns the proxy receiver; we drop it so the
    /// shell render's `NewConnection` send fails fast (closed channel) instead
    /// of blocking. The point is only that the request reaches the handler body
    /// — proving the extractor tolerated the absent extension — so we assert the
    /// response body is NOT axum's "Missing request extension" rejection.
    #[tokio::test]
    async fn contract_web_route_does_not_require_hosted_mode_extension() {
        use axum::body::to_bytes;
        use tower::ServiceExt;

        // A syntactically valid contract key so routing + key parsing succeed
        // and execution reaches the shell-render body.
        let key = "EqJ5YpEEV3XLqEvKWLQHFhGAac2qXzSUoE6k2zbdnXBr";

        for uri in [
            format!("/v1/contract/web/{key}/"),
            format!("/v2/contract/web/{key}/"),
        ] {
            // `as_router_with_origin_contracts` has NO HostedMode layer
            // (`as_router` adds one). EXPLICITLY drop the returned `HttpClientApi` (it owns the
            // proxy receiver) so the handler's `NewConnection` send hits a
            // closed channel and fails fast — otherwise the shell render would
            // block awaiting a `NewId` reply that nothing services. A bare
            // `_api` binding would keep the receiver alive to end-of-scope, so
            // we `drop` it by name.
            let (api, router) = HttpClientApi::as_router_with_origin_contracts(
                &"127.0.0.1:0".parse().unwrap(),
                Arc::new(DashMap::new()),
                crate::contract::user_input::pending_prompts(),
                crate::config::default_webapp_cache_dir(),
            );
            drop(api);

            let req = axum::http::Request::builder()
                .uri(&uri)
                .body(axum::body::Body::empty())
                .unwrap();
            // Timeout guard: if a future change makes this route block (e.g. the
            // send no longer fails fast), surface it as a clear assertion rather
            // than a CI hang.
            let resp =
                tokio::time::timeout(std::time::Duration::from_secs(10), router.oneshot(req))
                    .await
                    .unwrap_or_else(|_| panic!("{uri} shell route hung instead of returning"))
                    .unwrap();

            // Whatever the handler does downstream (here: a fast NodeError from
            // the closed channel), it must NOT be axum's extractor rejection.
            let status = resp.status();
            let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
            let body = String::from_utf8_lossy(&body);
            assert!(
                !body.contains("Missing request extension"),
                "{uri} must tolerate an absent HostedMode extension, not 500 on \
                 the missing extractor; got status {status}, body: {body}"
            );
        }
    }

    #[test]
    fn is_html_page_detects_directory_style_paths() {
        assert!(is_html_page("news/"));
        assert!(is_html_page("about/team/"));
    }

    #[test]
    fn is_html_page_detects_extensionless_paths() {
        // Extensionless paths are likely directory-style navigation
        assert!(is_html_page("news"));
        assert!(is_html_page("about/team"));
    }

    #[test]
    fn is_html_page_rejects_non_html_files() {
        assert!(!is_html_page("app.js"));
        assert!(!is_html_page("style.css"));
        assert!(!is_html_page("image.png"));
        assert!(!is_html_page("assets/app.wasm"));
    }

    /// Regression test for freenet/freenet-core#3842.
    ///
    /// The shell page CSP must allow same-origin HTTP fetches (`'self'` in
    /// `connect-src`) so the JavaScript that `path_handlers` injects can
    /// poll `/permission/pending` without tripping a CSP violation. Before
    /// the fix, `connect-src` was `ws: wss:` only, and every Freenet webapp
    /// logged a repeating "Content-Security-Policy: blocked the loading of
    /// a resource (connect-src) at http://.../permission/pending" error and
    /// permission prompts never surfaced.
    ///
    /// Also verifies the WebSocket schemes stay allowed so the bridge can
    /// still open ws/wss connections for the sandboxed iframe.
    #[test]
    fn shell_page_csp_allows_same_origin_and_websocket_connect() {
        let csp = SHELL_PAGE_CSP;
        let connect_src = csp
            .split(';')
            .map(str::trim)
            .find(|d| d.starts_with("connect-src"))
            .expect("connect-src directive present");
        // Present: 'self' for same-origin fetches (#3842 fix), plus ws:/wss:
        // for the WebSocket bridge.
        assert!(
            connect_src.contains("'self'"),
            "connect-src must include 'self' (regression #3842); got: {connect_src}"
        );
        assert!(
            connect_src.contains("ws:"),
            "connect-src must include ws:; got: {connect_src}"
        );
        assert!(
            connect_src.contains("wss:"),
            "connect-src must include wss:; got: {connect_src}"
        );
        // default-src 'none' doesn't affect connect-src (which is set
        // explicitly), but it guards unset directives (font-src, media-src,
        // object-src, ...) — defence in depth. Pinned so it's not silently
        // relaxed in a future refactor.
        assert!(
            csp.contains("default-src 'none'"),
            "default-src should stay 'none' for defence in depth; got: {csp}"
        );
    }

    /// The shell registers a same-origin notification service worker (the only
    /// way to show notifications on mobile). With `default-src 'none'` and no
    /// `worker-src`, the registration would fall back to `script-src`
    /// (`'unsafe-inline'`, which forbids a script URL) and be CSP-blocked. So
    /// the shell CSP must grant `worker-src 'self'`.
    #[test]
    fn shell_page_csp_allows_service_worker() {
        let csp = SHELL_PAGE_CSP;
        let worker_src = csp
            .split(';')
            .map(str::trim)
            .find(|d| d.starts_with("worker-src"))
            .expect("worker-src directive present so the SW registration isn't CSP-blocked");
        assert!(
            worker_src.contains("'self'"),
            "worker-src must include 'self' so /freenet-notify-sw.js can register; got: {worker_src}"
        );
    }

    /// Regression #6629: Firefox and WebKit check a `<a download href="blob:">`
    /// clicked in the app frame against the SHELL's `frame-src`, and drop it
    /// silently unless `blob:` is listed. The widening stops there: no `data:`,
    /// no wildcard, no remote scheme.
    #[test]
    fn shell_page_csp_frame_src_allows_self_and_blob_only() {
        let frame_src = SHELL_PAGE_CSP
            .split(';')
            .map(str::trim)
            .find(|d| d.starts_with("frame-src"))
            .expect("frame-src directive present");
        assert_eq!(frame_src, "frame-src 'self' blob:");
    }

    /// `GET /freenet-notify-sw.js` must serve the notification service worker as
    /// JavaScript. The worker is the only way to show notifications on mobile
    /// (the page-level `Notification` constructor is unsupported there), and it
    /// MUST NOT carry a `fetch` handler — that would silently intercept every
    /// request on the origin.
    #[tokio::test]
    async fn notify_service_worker_route_serves_js() {
        use axum::body::to_bytes;

        let response = notify_service_worker().await.into_response();
        assert_eq!(response.status(), axum::http::StatusCode::OK);

        let content_type = response
            .headers()
            .get(axum::http::header::CONTENT_TYPE)
            .expect("service worker must set a Content-Type")
            .to_str()
            .unwrap();
        assert!(
            content_type.contains("javascript"),
            "service worker must be served as JavaScript so the browser accepts it; got: {content_type}"
        );
        // The worker makes no network requests, so its own execution context is
        // locked to `default-src 'none'` (defense-in-depth). Pin the header so a
        // refactor can't silently drop it. Read before consuming the body below.
        assert_eq!(
            response
                .headers()
                .get(axum::http::header::CONTENT_SECURITY_POLICY)
                .and_then(|v| v.to_str().ok()),
            Some("default-src 'none'"),
            "the served worker must carry a locked-down CSP"
        );

        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let src = std::str::from_utf8(&body).unwrap();
        assert!(
            src.contains("notificationclick"),
            "worker must route notification clicks"
        );
        assert!(
            src.contains("skipWaiting") && src.contains("clients.claim"),
            "worker must activate and claim clients so the first notification shows without a reload"
        );
        assert!(
            src.contains("__freenet_notify_click__"),
            "worker must post clicks back to the shell for iframe routing"
        );
        // A fetch handler would make this root-scoped worker intercept every
        // request on the origin. Its ABSENCE is a hard invariant — the worker
        // exists only to own showNotification() and click routing. Catch every
        // form: addEventListener('fetch'/"fetch") AND self.onfetch. Also forbid
        // importScripts, so it stays a self-contained, no-network worker.
        assert!(
            !src.contains("'fetch'")
                && !src.contains("\"fetch\"")
                && !src.contains("onfetch")
                && !src.contains("importScripts"),
            "worker must NOT register a fetch handler in any form, nor importScripts (it must not intercept or make requests)"
        );
        // Click routing reads the tag + originating URL from notification data
        // and routes only to the originating contract's window. Pin the read
        // side of the shell<->worker contract and the per-contract routing.
        assert!(
            src.contains("data.fnTag") && src.contains("data.fnUrl"),
            "worker must read the routing tag and originating URL from notification data"
        );
        assert!(
            src.contains("pickNotifyClient"),
            "worker must route the click only to the originating contract's window"
        );
    }

    /// The worker must be REACHABLE at the origin root `/freenet-notify-sw.js`.
    /// Root path matters: a service worker's scope defaults to its script's
    /// directory, so serving it at `/` gives it scope `/`, covering every
    /// `/v{1,2}/contract/web/<key>/` shell page with one registration. This
    /// drives the real `as_router` router so a mis-registered or shadowed route
    /// fails the test, not just production.
    #[tokio::test]
    async fn notify_service_worker_route_is_wired() {
        use axum::body::to_bytes;
        use tower::ServiceExt;

        let (api, router) = HttpClientApi::as_router(&"127.0.0.1:0".parse().unwrap());
        drop(api);

        let req = axum::http::Request::builder()
            .uri("/freenet-notify-sw.js")
            .body(axum::body::Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();

        assert_eq!(
            resp.status(),
            axum::http::StatusCode::OK,
            "GET /freenet-notify-sw.js must route to the service worker handler"
        );
        let content_type = resp
            .headers()
            .get(axum::http::header::CONTENT_TYPE)
            .expect("service worker must set a Content-Type")
            .to_str()
            .unwrap()
            .to_string();
        assert!(
            content_type.contains("javascript"),
            "must be served as JavaScript so the browser accepts it as a worker; got: {content_type}"
        );
        let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        assert!(
            std::str::from_utf8(&body)
                .unwrap()
                .contains("notificationclick"),
            "the served script must be the notification worker"
        );
    }

    /// The contract HTML served into the app frame must carry the `sandbox`
    /// directive itself, not merely inherit the iframe attribute.
    ///
    /// The attribute governs only the frame the shell creates. A contract that
    /// escapes to a popup it controls (possible since the iframe regained
    /// `allow-popups-to-escape-sandbox`) can re-embed this very response in an
    /// unsandboxed context; without the header the app's own HTML then runs at
    /// the node's real origin, with `localStorage` and same-origin `fetch`.
    /// That is the #3818 escape, and it needs no SVG or other exotic type —
    /// the contract's ordinary index page is enough.
    ///
    /// Pin the directive first, and the token list second: the tokens must
    /// match the iframe's `sandbox` attribute, because the effective policy is
    /// the INTERSECTION of the two. A token missing here silently withdraws a
    /// capability from every contract app (dropping `allow-forms` breaks every
    /// form; dropping `allow-popups` breaks the new-tab fix this shipped with).
    #[test]
    fn sandbox_csp_sandboxes_the_contract_document_itself() {
        let csp = sandbox_csp_for_origin("http://127.0.0.1:7509");
        let sandbox = csp
            .split(';')
            .map(str::trim)
            .find(|d| d.starts_with("sandbox"))
            .unwrap_or_else(|| {
                panic!(
                    "contract content must be served a `sandbox` CSP directive so its \
                     opaque origin does not depend on who embeds it (#3818); got: {csp}"
                )
            });
        assert_eq!(
            sandbox, CONTRACT_CONTENT_SANDBOX_CSP,
            "the contract document's sandbox tokens must match the app iframe's \
             `sandbox` attribute exactly — the effective policy is the intersection, \
             so any token dropped here is withdrawn from every contract app"
        );
        // No `allow-same-origin`: that single token would hand the contract the
        // node's real origin directly and undo the whole isolation model.
        assert!(
            !sandbox.contains("allow-same-origin"),
            "allow-same-origin would give contract content the node's own origin"
        );

        // The top-level-document policy is STRICTER, and must be pinned against
        // something other than itself. `web_subpages_sandboxes_contract_assets`
        // compares the served header to this constant, so widening the constant
        // moves both sides together and nothing goes red — verified by mutation:
        // setting it equal to CONTRACT_CONTENT_SANDBOX_CSP left the whole suite
        // green. What it uniquely buys is that a contract-authored `evil.svg`
        // navigated to directly cannot run script, and cannot paint a scripted
        // full-page UI under the node's own address.
        assert!(
            !CONTRACT_DOCUMENT_SANDBOX_CSP.contains("allow-scripts"),
            "a contract asset loaded as a TOP-LEVEL document must not be allowed \
             to run script: nothing legitimate arrives there, and the opaque \
             origin alone would still leave a scripted page under the node's URL"
        );
        assert!(
            !CONTRACT_DOCUMENT_SANDBOX_CSP.contains("allow-same-origin"),
            "allow-same-origin would give a navigated-to contract asset the \
             node's own origin"
        );
    }

    /// The sandbox iframe has an opaque (null) origin because the sandbox
    /// attribute omits `allow-same-origin`, so WebKit doesn't match CSP `'self'`
    /// against the local API server. `sandbox_csp_for_origin` must interpolate the
    /// explicit origin into BOTH `default-src` and `connect-src`, otherwise
    /// the webapp inside the sandbox can't load its own resources or talk
    /// to the local API — the same class of bug as #3842, different page.
    #[test]
    fn sandbox_csp_includes_explicit_origin_in_connect_src() {
        let csp = sandbox_csp_for_origin("http://127.0.0.1:7509");
        let connect_src = csp
            .split(';')
            .map(str::trim)
            .find(|d| d.starts_with("connect-src"))
            .expect("connect-src directive present");
        assert!(
            connect_src.contains("http://127.0.0.1:7509"),
            "sandbox connect-src must include the explicit local API origin; got: {connect_src}"
        );
        let default_src = csp
            .split(';')
            .map(str::trim)
            .find(|d| d.starts_with("default-src"))
            .expect("default-src directive present");
        assert!(
            default_src.contains("http://127.0.0.1:7509"),
            "sandbox default-src must include the explicit local API origin; got: {default_src}"
        );
        // blob: and data: must remain allowed for client-side WASM/Blob
        // workflows (e.g. spawning Web Workers from a Blob URL).
        assert!(connect_src.contains("blob:"));
        assert!(connect_src.contains("data:"));
    }

    /// Regression test for cross-contract link handling (Delta report,
    /// freenet/river#208 follow-up) and deep-link reload (#3841). Top-level
    /// HTML sub-path document loads must be served the shell page so the
    /// response carries a fresh auth token; before the original fix these
    /// loads served raw HTML with no `authToken`.
    #[test]
    fn subpage_serves_shell_for_top_level_html_document_load() {
        assert!(should_serve_shell_for_subpage(false, "page2", "document"));
        assert!(should_serve_shell_for_subpage(
            false,
            "about/team",
            "document"
        ));
        assert!(should_serve_shell_for_subpage(false, "news/", "document"));
        assert!(should_serve_shell_for_subpage(
            false,
            "index.html",
            "document"
        ));
    }

    #[test]
    fn subpage_does_not_serve_shell_for_sub_resource_fetches() {
        // Non-HTML assets must be served so the page can load resources.
        // These still fall through to `variable_content`, so a genuinely
        // missing asset 404s as before (the fix must not mask real 404s).
        for path in ["app.js", "style.css", "app.wasm", "logo.png"] {
            assert!(
                !should_serve_shell_for_subpage(false, path, "document"),
                "{path} must not be served the shell"
            );
        }
        // Only top-level document loads are ambiguous with pasted URLs and
        // cross-contract clicks; iframe/xhr/fetch must never be intercepted.
        for dest in ["iframe", "empty", "script", "style", "image", ""] {
            assert!(
                !should_serve_shell_for_subpage(false, "page2", dest),
                "Sec-Fetch-Dest={dest} must not be served the shell"
            );
        }
    }

    #[test]
    fn subpage_does_not_serve_shell_for_sandbox_requests() {
        // Sandbox iframe requests flow through the sandbox content pipeline;
        // intercepting would break multi-page navigation inside the sandbox.
        assert!(!should_serve_shell_for_subpage(true, "page2", "iframe"));
        assert!(!should_serve_shell_for_subpage(true, "page2", "document"));
    }

    /// A valid contract key used across redirect tests. Constructed from
    /// 32 zero bytes so `ContractInstanceId::from_base58` accepts it.
    fn valid_contract_key_b58() -> String {
        use freenet_stdlib::prelude::ContractInstanceId;
        let bytes = [0u8; 32];
        ContractInstanceId::new(bytes).to_string()
    }

    #[test]
    fn redirect_to_shell_root_drops_sensitive_params_and_preserves_others() {
        let key = valid_contract_key_b58();
        // Mixed query with sensitive + harmless params.
        let query = Some("authToken=attacker&invite=abc&__sandbox=1&room=42");
        let resp = redirect_to_shell_root(&key, ApiVersion::V1, query)
            .expect("valid key should not fail validation");
        let loc = resp
            .headers()
            .get(axum::http::header::LOCATION)
            .expect("redirect must set Location")
            .to_str()
            .unwrap()
            .to_string();

        // Pin the full shape: contract sub-path, preserved query (order
        // preserved, sensitive params stripped).
        assert_eq!(
            loc,
            format!("/v1/contract/web/{key}/?invite=abc&room=42"),
            "sensitive params must be stripped, harmless ones preserved in order"
        );

        // Defensive: ensure attacker token never appears anywhere in the
        // redirect URL. If a future refactor reintroduces it, this fails.
        assert!(
            !loc.contains("authToken"),
            "authToken must never appear in redirect target"
        );
        assert!(
            !loc.contains("__sandbox"),
            "__sandbox must never appear in redirect target"
        );
    }

    #[test]
    fn redirect_to_shell_root_omits_query_when_empty() {
        let key = valid_contract_key_b58();
        let resp = redirect_to_shell_root(&key, ApiVersion::V1, None).unwrap();
        let loc = resp
            .headers()
            .get(axum::http::header::LOCATION)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        assert_eq!(loc, format!("/v1/contract/web/{key}/"));
        assert!(!loc.contains('?'));

        // A query that is entirely sensitive params must also produce no
        // trailing `?` — keeps the URL canonical so browsers don't show
        // a bare `?` in the address bar.
        let resp =
            redirect_to_shell_root(&key, ApiVersion::V1, Some("authToken=x&__sandbox=1")).unwrap();
        let loc = resp
            .headers()
            .get(axum::http::header::LOCATION)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        assert_eq!(loc, format!("/v1/contract/web/{key}/"));
    }

    #[test]
    fn redirect_to_shell_root_uses_303_see_other_for_fragment_preservation() {
        // A 303 See Other (axum's `Redirect::to` default) has RFC 7231
        // SHOULD semantics for URL-fragment preservation across the
        // redirect, and converts any method to GET. Pin so that a future
        // refactor to `Redirect::temporary` (307) or `Redirect::permanent`
        // (308) doesn't silently change fragment semantics for hash-routed
        // webapps like Delta.
        let key = valid_contract_key_b58();
        let resp = redirect_to_shell_root(&key, ApiVersion::V1, None).unwrap();
        assert_eq!(resp.status(), axum::http::StatusCode::SEE_OTHER);
    }

    /// Regression test for the L3 panic surface raised during review:
    /// without key validation, a crafted path containing percent-encoded
    /// CRLF would reach `HeaderValue::try_from` inside `Redirect::to`,
    /// which panics on invalid header values. Validating via
    /// `ContractInstanceId::from_base58` first converts this into a
    /// structured 4xx response.
    #[test]
    fn redirect_to_shell_root_rejects_invalid_key_instead_of_panicking() {
        // Obvious garbage.
        assert!(matches!(
            redirect_to_shell_root("not-a-real-contract-key", ApiVersion::V1, None),
            Err(WebSocketApiError::InvalidParam { .. })
        ));
        // CRLF-bearing key: exactly the panic surface L3 flagged. Must
        // return an error, not panic inside the handler.
        assert!(matches!(
            redirect_to_shell_root("AAAA\r\nInjected: x", ApiVersion::V1, None),
            Err(WebSocketApiError::InvalidParam { .. })
        ));
        // Empty key.
        assert!(matches!(
            redirect_to_shell_root("", ApiVersion::V1, None),
            Err(WebSocketApiError::InvalidParam { .. })
        ));
    }

    /// The router state must be rooted at the directory the node's config
    /// names, not at a process-wide default.
    ///
    /// This is the half of the isolation that lives in core; the other half is
    /// the `#[freenet_test]` harness setting `webapp_cache_dir` (pinned in
    /// `freenet-macros`). The cache is LRU-EVICTED, so a builder that fell back
    /// to the default would put every integration test back to deleting from
    /// the developer's real `~/.cache/freenet/webapp_cache` — the bug a
    /// `#[cfg(test)]`-gated redirect missed, because `cfg(test)` is false when
    /// an integration test links the lib as an ordinary dependency.
    ///
    /// Scope, stated plainly: this pins `Config::new`, the one constructor the
    /// router uses, against ignoring its argument. It does not re-prove the
    /// call chain above it — that is the compiler's job, since the root is a
    /// required parameter with no default anywhere between here and
    /// `WebsocketApiConfig`.
    #[test]
    fn router_config_is_rooted_at_the_configured_webapp_cache_dir() {
        let root = tempfile::tempdir().expect("tempdir");
        let configured = root.path().join("webapp_cache");
        assert_ne!(
            configured,
            crate::config::default_webapp_cache_dir(),
            "premise: the configured dir must differ from the default, or this \
             test would pass even if the argument were ignored"
        );

        let config = Config::new(true, configured.clone());

        assert_eq!(
            config.webapp_cache_root(),
            configured.as_path(),
            "the router's cache must be rooted where the node's config says"
        );
    }

    /// A minimal localhost `Config` for handler tests. The webapp cache is
    /// rooted in a per-process temp dir: it is LRU-size-bounded, so a handler
    /// test that reached the real directory would DELETE from the developer's
    /// cache.
    fn localhost_config() -> Config {
        static TEST_CACHE_ROOT: std::sync::LazyLock<tempfile::TempDir> =
            std::sync::LazyLock::new(|| tempfile::tempdir().expect("test webapp cache root"));
        Config {
            localhost: true,
            webapp_cache: path_handlers::WebappCache::with_root(
                TEST_CACHE_ROOT.path().to_path_buf(),
            ),
        }
    }

    /// End-to-end regression for #3841: a top-level document load of an
    /// HTML sub-path must be served the SHELL page (rendered in place with
    /// the sub-path threaded into the iframe), NOT a raw redirect to the
    /// contract root and NOT raw contract HTML. Routing into the shell is
    /// observable on the client-connection channel: `render_shell_response`
    /// → `contract_home` → `ensure_contract_cached` emits a `NewConnection`
    /// before any response is produced, whereas the old behaviour returned a
    /// synchronous 303 without touching the channel.
    ///
    /// Pins the wiring the predicate-only tests do not reach: the
    /// `Sec-Fetch-Dest` header lookup, the `RawQuery` interaction, and the
    /// branch selection in `web_subpages`. The full shell HTML (iframe
    /// `data-src` carrying the sub-path) is asserted at the `contract_home`
    /// layer in path_handlers.rs, which can prime the webapp cache.
    #[tokio::test]
    async fn web_subpages_serves_shell_for_top_level_document_load() {
        let key = valid_contract_key_b58();

        // Case 1: top-level HTML document load of an HTML sub-path
        // (non-sandbox — a pasted/bookmarked/reloaded deep link). Must
        // route into the shell-render path. We observe the `NewConnection`
        // the render emits on the channel, then abort before delivering a
        // GetResponse to keep the test bounded.
        let mut headers = axum::http::HeaderMap::new();
        headers.insert("sec-fetch-dest", "document".parse().unwrap());
        let (tx, mut rx) = mpsc::channel(4);
        let sender = HttpClientApiRequest::from_sender(tx);
        let handler = {
            let key = key.clone();
            tokio::spawn(async move {
                web_subpages(
                    key,
                    "page2".to_string(),
                    ApiVersion::V1,
                    Some("authToken=attacker&invite=abc".to_string()),
                    headers,
                    &localhost_config(),
                    sender,
                    false,
                    None,
                    true,
                    None,
                    None,
                    &[],
                    None,
                )
                .await
                .map(|_| ())
            })
        };
        let msg = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .expect("shell render must emit on the channel (not a synchronous redirect)")
            .expect("channel must stay open for the send");
        assert!(
            matches!(msg, ClientConnection::NewConnection { .. }),
            "top-level document load must route into the shell render path \
             (NewConnection), not a 303 redirect; got: {msg:?}"
        );
        handler.abort();

        // Case 1b: a sandbox sub-page request with `Sec-Fetch-Dest:
        // document` must still redirect to the shell root (via the
        // sandbox branch's existing top-level-load guard) rather than
        // serving raw sandbox content in the top frame. This guards the
        // sandbox short-circuit that runs *before* the deep-link block,
        // which is the path a pasted `?__sandbox=1` URL hits. Unchanged
        // by #3841 — it is a security guard, not a deep-link.
        let mut headers = axum::http::HeaderMap::new();
        headers.insert("sec-fetch-dest", "document".parse().unwrap());
        let resp = web_subpages(
            key.clone(),
            "page2".to_string(),
            ApiVersion::V1,
            Some("__sandbox=1".to_string()),
            headers,
            &localhost_config(),
            dead_request_sender(),
            false,
            None,
            true,
            None,
            None,
            &[],
            None,
        )
        .await
        .expect("sandbox document load must redirect, not error");
        assert_eq!(resp.status(), axum::http::StatusCode::SEE_OTHER);

        // Case 2: missing Sec-Fetch-Dest (curl, older browsers) falls
        // through to variable_content — pre-PR behaviour preserved, no
        // change in response shape for non-browser clients. With a dead
        // request sender the cache-miss fetch fails fast with a
        // closed-channel error (see `dead_request_sender`). We assert
        // only that the response is NOT a shell-root redirect.
        let res = web_subpages(
            key.clone(),
            "page2".to_string(),
            ApiVersion::V1,
            None,
            axum::http::HeaderMap::new(),
            &localhost_config(),
            dead_request_sender(),
            false,
            None,
            true,
            None,
            None,
            &[],
            None,
        )
        .await;
        match res {
            Ok(resp) => assert_ne!(resp.status(), axum::http::StatusCode::SEE_OTHER),
            Err(_) => {
                // variable_content returned an error for the cache-miss
                // fetch attempt — that's fine, the point is that we did
                // not take a redirect branch.
            }
        }
    }

    /// The shell refuses to mint an app-identity token for a request whose
    /// `Host` does not name this node, and refuses BEFORE minting: no
    /// `NewConnection` reaches the node, and neither the `Authorization`
    /// header nor the token cookie is set. Covers both entry points (root
    /// document and deep-link sub-page).
    #[tokio::test]
    async fn shell_refuses_untrusted_host_before_minting_a_token() {
        let key = valid_contract_key_b58();
        let check = |resp: axum::response::Response, what: &str| {
            assert_eq!(resp.status(), axum::http::StatusCode::FORBIDDEN, "{what}");
            assert!(
                resp.headers()
                    .get(axum::http::header::AUTHORIZATION)
                    .is_none()
                    && resp.headers().get(axum::http::header::SET_COOKIE).is_none(),
                "{what}: a refused shell must carry no token"
            );
        };

        let (tx, mut rx) = mpsc::channel(4);
        let resp = web_home(
            Path(key.clone()),
            Extension(HttpClientApiRequest::from_sender(tx)),
            axum::extract::State(localhost_config()),
            axum::http::HeaderMap::new(),
            ApiVersion::V1,
            None,
            false,
            None,
            false,
            None,
            None,
            &[],
            None,
        )
        .await
        .expect("a refused shell is a response, not an error");
        check(resp, "root shell");
        assert!(rx.try_recv().is_err(), "root shell must not reach the node");

        let mut headers = axum::http::HeaderMap::new();
        headers.insert("sec-fetch-dest", "document".parse().unwrap());
        let (tx, mut rx) = mpsc::channel(4);
        let resp = web_subpages(
            key,
            "page2".to_string(),
            ApiVersion::V1,
            None,
            headers,
            &localhost_config(),
            HttpClientApiRequest::from_sender(tx),
            false,
            None,
            false,
            None,
            None,
            &[],
            None,
        )
        .await
        .expect("a refused shell is a response, not an error");
        check(resp, "deep-link shell");
        assert!(
            rx.try_recv().is_err(),
            "deep-link shell must not reach the node"
        );
    }

    /// A hosted node at its active-user cap (#5773) serves the busy page in
    /// place of the shell to a NEW visitor, on both shell entry points, without
    /// minting a token or reaching the node. Everything else goes on to the
    /// node: a returning visitor (live shell token for the same app), the
    /// sandbox iframe and asset loads an admitted user's app depends on, a node
    /// below the cap, and a node that is not hosted.
    ///
    /// An address holding its share of active users is refused the shell too.
    ///
    /// FALSIFY: remove the admission check in `render_shell_response` (the
    /// busy arms reach the node); gate before the sandbox/asset branches (those
    /// arms get 503); ignore `returning_visitor` (the returning arms get 503);
    /// drop the `hosted_mode` filter (the not-hosted arms get 503); pass
    /// `ClientSource(None)` to the page gate (the per-address arm reaches the
    /// node).
    #[tokio::test]
    async fn a_hosted_node_at_capacity_serves_the_busy_page_instead_of_the_shell() {
        use hosted_admission::HostedAdmission;

        #[derive(Clone, Copy, Debug)]
        enum Load {
            Root,
            Deep,
            SandboxRoot,
            SandboxDeep,
            Asset,
            BadDeep,
        }
        #[derive(Debug)]
        enum Outcome {
            Busy(String),
            ReachedNode,
        }

        async fn load(
            what: Load,
            key: String,
            hosted: bool,
            admission: HostedAdmission,
            origin: OriginContractMap,
            cookie: Option<String>,
            client_ip: Option<&'static str>,
        ) -> Outcome {
            let (tx, mut rx) = mpsc::channel(4);
            let rs = HttpClientApiRequest::from_sender(tx);
            let mut headers = axum::http::HeaderMap::new();
            if let Some(cookie) = cookie {
                headers.insert(axum::http::header::COOKIE, cookie.parse().unwrap());
            }
            // As the TLS proxy delivers it: from loopback, naming the client.
            let peer = client_ip.map(|ip| {
                headers.insert(hosted_admission::CLIENT_IP_HEADER, ip.parse().unwrap());
                ClientPeer::tcp(std::net::SocketAddr::from(([127, 0, 0, 1], 40000)))
            });
            // What a browser sends: the shell is a document, the app frame an
            // iframe; an asset fetch is left without the header.
            match what {
                Load::Root | Load::Deep | Load::BadDeep => {
                    headers.insert("sec-fetch-dest", "document".parse().unwrap());
                }
                Load::SandboxRoot | Load::SandboxDeep => {
                    headers.insert("sec-fetch-dest", "iframe".parse().unwrap());
                }
                Load::Asset => {}
            }
            let mut call = tokio::spawn(async move {
                let admission = Some(&admission);
                let origin = Some(&origin);
                let config = localhost_config();
                let resp = match what {
                    Load::Root | Load::SandboxRoot => {
                        web_home(
                            Path(key),
                            Extension(rs),
                            axum::extract::State(config),
                            headers,
                            ApiVersion::V1,
                            match what {
                                Load::SandboxRoot => Some("__sandbox=1".to_string()),
                                Load::Root
                                | Load::Deep
                                | Load::SandboxDeep
                                | Load::Asset
                                | Load::BadDeep => Some("invitation=abc".to_string()),
                            },
                            hosted,
                            peer,
                            true,
                            origin,
                            None,
                            &[],
                            admission,
                        )
                        .await
                    }
                    Load::Deep | Load::SandboxDeep | Load::Asset | Load::BadDeep => {
                        web_subpages(
                            key,
                            match what {
                                Load::Asset => "app.js".to_string(),
                                // Rejected by the sub-path validation.
                                Load::BadDeep => "a b".to_string(),
                                Load::Root | Load::Deep | Load::SandboxRoot | Load::SandboxDeep => {
                                    "page2".to_string()
                                }
                            },
                            ApiVersion::V2,
                            matches!(what, Load::SandboxDeep).then(|| "__sandbox=1".to_string()),
                            headers,
                            &config,
                            rs,
                            hosted,
                            peer,
                            true,
                            origin,
                            None,
                            &[],
                            admission,
                        )
                        .await
                    }
                };
                resp.expect("a response, not an error")
            });
            // Biased so a finished call is read first: it drops the node
            // sender as it returns, which also makes `rx.recv()` ready (None).
            tokio::select! {
                biased;
                done = &mut call => {
                    let resp = done.unwrap();
                    assert_eq!(resp.status(), axum::http::StatusCode::SERVICE_UNAVAILABLE, "{what:?}");
                    assert_eq!(resp.headers()[axum::http::header::RETRY_AFTER], "120");
                    assert!(
                        resp.headers().get(axum::http::header::SET_COOKIE).is_none(),
                        "{what:?}: the busy page sets no token cookie"
                    );
                    assert!(rx.try_recv().is_err(), "{what:?}: a busy page never reaches the node");
                    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
                    Outcome::Busy(String::from_utf8(bytes.to_vec()).unwrap())
                }
                reached = rx.recv() => {
                    assert!(reached.is_some(), "{what:?}");
                    call.abort();
                    Outcome::ReachedNode
                }
                _ = tokio::time::sleep(std::time::Duration::from_secs(10)) => {
                    panic!("{what:?}: neither a response nor a request to the node")
                }
            }
        }

        let key = valid_contract_key_b58();
        let contract = ContractInstanceId::from_base58(&key).unwrap();
        let full = HostedAdmission::new(1).unwrap(); // page cap 1, connection cap 2
        let _active = full
            .admit_connection(crate::wasm_runtime::UserId::new([7; 32]), None)
            .unwrap();
        let origin: OriginContractMap = Arc::new(crate::util::compact_dashmap());
        let mine = AuthToken::generate();
        let elsewhere = AuthToken::generate();
        origin.insert(
            mine.clone(),
            OriginContract::new(contract, ClientId::next()),
        );
        origin.insert(
            elsewhere.clone(),
            OriginContract::new(ContractInstanceId::new([9; 32]), ClientId::next()),
        );
        let cookie = |t: &AuthToken| Some(format!("authorization=Bearer {}", t.as_str()));
        let unknown = AuthToken::generate();

        // A new visitor at the cap gets the busy page on both entry points,
        // linking the same app on their own peer.
        let run_from = |what, hosted, adm: &HostedAdmission, cookie, client_ip| {
            load(
                what,
                key.clone(),
                hosted,
                adm.clone(),
                origin.clone(),
                cookie,
                client_ip,
            )
        };
        let run =
            |what, hosted, adm: &HostedAdmission, cookie| run_from(what, hosted, adm, cookie, None);
        let Outcome::Busy(html) = run(Load::Root, true, &full, None).await else {
            panic!("a new visitor at the cap gets the busy page");
        };
        assert!(
            html.contains(&format!(
                "http://127.0.0.1:7509/v1/contract/web/{key}/?invitation=abc"
            )),
            "links the same app on the visitor's own peer"
        );
        let Outcome::Busy(html) = run(Load::Deep, true, &full, None).await else {
            panic!("a deep link at the cap gets the busy page");
        };
        assert!(
            html.contains(&format!(
                "http://127.0.0.1:7509/v2/contract/web/{key}/page2"
            )),
            "a deep link keeps its version and path"
        );
        // A sub-path the shell would reject still gets the busy page rather
        // than falling through to a contract fetch; its local link is the
        // app's root.
        let Outcome::Busy(html) = run(Load::BadDeep, true, &full, None).await else {
            panic!("an invalid sub-path at the cap gets the busy page");
        };
        assert!(
            html.contains(&format!("http://127.0.0.1:7509/v2/contract/web/{key}/\"")),
            "the local link falls back to the app root: {html}"
        );
        for token in [&elsewhere, &unknown] {
            assert!(
                matches!(
                    run(Load::Root, true, &full, cookie(token)).await,
                    Outcome::Busy(_)
                ),
                "a token for another app, or one the node never issued, is no pass"
            );
        }

        assert_eq!(origin.len(), 2, "a busy page registers no token");

        // Everything below goes on to the node.
        let open = HostedAdmission::new(5).unwrap();
        let cases = [
            (
                Load::Root,
                true,
                &full,
                cookie(&mine),
                "returning visitor, root",
            ),
            (
                Load::Deep,
                true,
                &full,
                cookie(&mine),
                "returning visitor, deep link",
            ),
            (Load::SandboxRoot, true, &full, None, "sandbox iframe, root"),
            (
                Load::SandboxDeep,
                true,
                &full,
                None,
                "sandbox iframe, sub-page",
            ),
            (Load::Asset, true, &full, None, "app asset"),
            (Load::Root, true, &open, None, "below the cap, root"),
            (Load::Deep, true, &open, None, "below the cap, deep link"),
            (Load::Root, false, &full, None, "not hosted, root"),
            (Load::Deep, false, &full, None, "not hosted, deep link"),
        ];
        for (what, hosted, adm, cookie, label) in cases {
            assert!(
                matches!(run(what, hosted, adm, cookie).await, Outcome::ReachedNode),
                "{label}: must reach the node"
            );
        }

        // An address holding its share of active users (4 at a cap of 40) is
        // refused the shell, new or returning, as its connection would be: a
        // visitor the connection gate turned away reloads onto the busy page
        // rather than a shell that cannot connect. Other addresses go on.
        let shared = HostedAdmission::new(40).unwrap();
        let _office: Vec<_> = (1..=4u8)
            .map(|n| {
                shared
                    .admit_connection(
                        crate::wasm_runtime::UserId::new([n; 32]),
                        Some("203.0.113.1".parse().unwrap()),
                    )
                    .unwrap()
            })
            .collect();
        for cookie in [None, cookie(&mine)] {
            assert!(
                matches!(
                    run_from(
                        Load::Root,
                        true,
                        &shared,
                        cookie.clone(),
                        Some("203.0.113.1")
                    )
                    .await,
                    Outcome::Busy(_)
                ),
                "an address at its share gets the busy page (cookie: {})",
                cookie.is_some()
            );
            assert!(
                matches!(
                    run_from(
                        Load::Root,
                        true,
                        &shared,
                        cookie.clone(),
                        Some("203.0.113.2")
                    )
                    .await,
                    Outcome::ReachedNode
                ),
                "another address is unaffected (cookie: {})",
                cookie.is_some()
            );
        }

        // At the connection cap even a returning visitor gets the busy page,
        // so the shell's recovery reload after a refused connection shows it.
        let _second = full
            .admit_connection(crate::wasm_runtime::UserId::new([8; 32]), None)
            .unwrap();
        assert!(matches!(
            run(Load::Root, true, &full, cookie(&mine)).await,
            Outcome::Busy(_)
        ));
    }

    /// The served v1 and v2 shell routes hand the transport's peer to the page
    /// gate (#5773): behind the TLS proxy, a visitor at an address holding its
    /// share of active users gets the busy page, and one at another address
    /// reaches the node. The test above calls the handlers directly, so it
    /// cannot see a route that drops the peer.
    ///
    /// FALSIFY: pass `None` for the peer in any of `web_home_v1`,
    /// `web_subpages_v1`, `web_home_v2` or `web_subpages_v2` (that route is
    /// named in the failure).
    #[tokio::test]
    async fn shell_routes_pass_the_peer_to_the_per_address_page_gate() {
        use tower::ServiceExt;

        let shared = hosted_admission::HostedAdmission::new(40).unwrap(); // share 4
        let _office: Vec<_> = (1..=4u8)
            .map(|n| {
                shared
                    .admit_connection(
                        crate::wasm_runtime::UserId::new([n; 32]),
                        Some("203.0.113.1".parse().unwrap()),
                    )
                    .unwrap()
            })
            .collect();
        let key = valid_contract_key_b58();

        let mut wrong = Vec::new();
        for uri in [
            format!("/v1/contract/web/{key}/"),
            format!("/v1/contract/web/{key}/page2"),
            format!("/v2/contract/web/{key}/"),
            format!("/v2/contract/web/{key}/page2"),
        ] {
            for (client_ip, busy_expected) in [("203.0.113.1", true), ("203.0.113.2", false)] {
                let (tx, mut rx) = mpsc::channel(4);
                let router = Router::new()
                    .merge(v1::routes(localhost_config()))
                    .merge(v2::routes(localhost_config()))
                    .layer(Extension(HttpClientApiRequest::from_sender(tx)))
                    .layer(Extension(crate::server::HostedMode(true)))
                    .layer(Extension(shared.clone()));
                let req = axum::http::Request::builder()
                    .uri(&uri)
                    .header(axum::http::header::HOST, "127.0.0.1:7509")
                    .header("sec-fetch-dest", "document")
                    .header(hosted_admission::CLIENT_IP_HEADER, client_ip)
                    .extension(axum::extract::ConnectInfo(std::net::SocketAddr::from((
                        [127, 0, 0, 1],
                        40000,
                    ))))
                    .body(axum::body::Body::empty())
                    .unwrap();
                let mut call = tokio::spawn(router.oneshot(req));
                // Biased as above: a finished call also closes `rx`.
                let busy = tokio::select! {
                    biased;
                    done = &mut call => {
                        let status = done.unwrap().unwrap().status();
                        assert_eq!(
                            status,
                            axum::http::StatusCode::SERVICE_UNAVAILABLE,
                            "{uri} from {client_ip}"
                        );
                        true
                    }
                    reached = rx.recv() => {
                        assert!(reached.is_some(), "{uri} from {client_ip}");
                        call.abort();
                        false
                    }
                    _ = tokio::time::sleep(std::time::Duration::from_secs(10)) => {
                        panic!("{uri} from {client_ip}: neither a response nor a node request")
                    }
                };
                if busy != busy_expected {
                    wrong.push(format!("{uri} from {client_ip}: busy page = {busy}"));
                }
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// `request_host_trusted` applies the node's Host allowlist, and with no
    /// allowlist layer (standalone `as_router`) accepts only `localhost` or a
    /// private IP literal.
    #[test]
    fn request_host_trusted_uses_the_host_allowlist() {
        fn headers(host: Option<&str>) -> axum::http::HeaderMap {
            let mut h = axum::http::HeaderMap::new();
            if let Some(host) = host {
                h.insert(axum::http::header::HOST, host.parse().unwrap());
            }
            h
        }
        let mut layered = axum::http::Extensions::new();
        layered.insert::<crate::server::AllowedHosts>(crate::server::AllowedHosts::from(
            crate::server::build_allowed_hosts(
                std::net::Ipv4Addr::LOCALHOST.into(),
                7509,
                &["try.freenet.org".to_string()],
            ),
        ));
        layered.insert(crate::server::AllowedSourceCidrs(Arc::new(vec![
            "100.64.0.0/10".parse().unwrap(),
        ])));
        let bare = axum::http::Extensions::new();

        for host in [
            "127.0.0.1:7509",
            "localhost:7509",
            "[::1]:7509",
            "try.freenet.org",
            "192.168.1.5:7509",
            "[fd00::5]:7509",
            "100.64.1.5:7509",
            "localhost:8000",
            "LOCALHOST",
        ] {
            assert!(
                request_host_trusted(&headers(Some(host)), &layered),
                "{host} must be trusted"
            );
        }
        for host in [
            "evil.example",
            "other.example:7509",
            "localhost.evil.example:7509",
            "8.8.8.8:7509",
            "[2001:db8::1]:7509",
            "100-64-1-5.evil.example:7509",
            "localhost.:7509",
            "localhost:",
            "localhost:80x",
            "localhost:+1",
            "localhost:7509:1",
            "evil.localhost:7509",
        ] {
            assert!(
                !request_host_trusted(&headers(Some(host)), &layered),
                "{host} must not be trusted"
            );
        }
        assert!(
            !request_host_trusted(&headers(None), &layered),
            "missing Host"
        );

        assert!(request_host_trusted(
            &headers(Some("127.0.0.1:1234")),
            &bare
        ));
        assert!(request_host_trusted(
            &headers(Some("localhost:1234")),
            &bare
        ));
        assert!(!request_host_trusted(&headers(Some("evil.example")), &bare));
    }

    /// Custom domains, end to end through the real assembled router: the real
    /// v1/v2 + WebSocket routes, the production extension layers, and
    /// `custom_domains::wrap_router` in front, with a stub node and static DNS.
    /// Asserts on what the pipeline emits: the shell rendered for a clean path,
    /// clean-URL mode only on the custom host, the clean `Location`, cross-app
    /// isolation before the node is reached, and the WebSocket Origin check.
    #[tokio::test]
    async fn custom_domain_serves_its_contract_through_the_real_router() {
        use freenet_stdlib::client_api::{ClientRequest, ContractRequest, ContractResponse};
        use freenet_stdlib::prelude::{
            ContractCode, ContractContainer, ContractWasmAPIVersion, Parameters, WrappedContract,
            WrappedState,
        };
        use futures::FutureExt;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tower::ServiceExt;

        use super::super::custom_domains::{CustomDomains, DnsAnswer, DnsError, DnsResolver};

        let mut archive = tar::Builder::new(std::io::Cursor::new(Vec::new()));
        for (name, body) in [
            ("index.html", &b"<html><body>root-cdom</body></html>"[..]),
            ("page2", b"<html><body>page2-cdom</body></html>"),
            ("style.css", b"body{color:#123}"),
            ("app.js", b"console.log('cdom');"),
        ] {
            let mut header = tar::Header::new_gnu();
            header.set_size(body.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            archive.append_data(&mut header, name, body).unwrap();
        }
        let state = WrappedState::new(
            super::super::app_packaging::WebApp::from_data(Vec::new(), archive)
                .unwrap()
                .pack()
                .unwrap(),
        );
        let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(ContractCode::from(b"cdom-custom-domain-e2e".to_vec())),
            Parameters::from(vec![]),
        )));
        let key = contract.key().id().to_string();
        let other = ContractInstanceId::new([42u8; 32]).to_string();

        /// DNS: app.example.com -> this contract and other.example.com -> the
        /// other contract, both pointing at the target.
        struct StaticDns(String, String);
        impl DnsResolver for StaticDns {
            fn lookup_txt(
                &self,
                name: String,
            ) -> BoxFuture<'static, Result<DnsAnswer<Vec<Vec<u8>>>, DnsError>> {
                let id = match name.as_str() {
                    "_freenet.app.example.com" => Some(&self.0),
                    "_freenet.other.example.com" => Some(&self.1),
                    _ => None,
                };
                let r = match id {
                    Some(id) => Ok(DnsAnswer {
                        data: vec![format!("contract={id}").into_bytes()],
                        ttl: std::time::Duration::from_secs(300),
                    }),
                    None => Err(DnsError::NotFound),
                };
                async move { r }.boxed()
            }
            fn lookup_ip(
                &self,
                name: String,
            ) -> BoxFuture<'static, Result<DnsAnswer<Vec<std::net::IpAddr>>, DnsError>>
            {
                let r = if ["app.example.com", "other.example.com", "try.freenet.org"]
                    .contains(&name.as_str())
                {
                    Ok(DnsAnswer {
                        data: vec!["203.0.113.1".parse().unwrap()],
                        ttl: std::time::Duration::from_secs(300),
                    })
                } else {
                    Err(DnsError::NotFound)
                };
                async move { r }.boxed()
            }
        }

        let cache_root = tempfile::tempdir().unwrap();
        let origin_contracts: OriginContractMap = Arc::new(DashMap::new());
        let (mut api, gw_router) = HttpClientApi::as_router_with_origin_contracts(
            &"127.0.0.1:0".parse().unwrap(),
            origin_contracts.clone(),
            crate::contract::user_input::pending_prompts(),
            cache_root.path().to_path_buf(),
        );
        let (_ws_proxy, ws_router) =
            crate::client_events::websocket::WebSocketProxy::create_router_with_origin_contracts(
                gw_router,
                origin_contracts,
            );
        let new_connections = Arc::new(AtomicUsize::new(0));
        // Every contract the node is asked for: the custom host must only
        // ever reach its own.
        let requested = Arc::new(parking_lot::Mutex::new(Vec::<String>::new()));
        let node = {
            let new_connections = new_connections.clone();
            let requested = requested.clone();
            tokio::spawn(async move {
                let mut clients = HashMap::new();
                while let Some(msg) = api.proxy_server_request.recv().await {
                    match msg {
                        ClientConnection::NewConnection { callbacks, .. } => {
                            new_connections.fetch_add(1, Ordering::SeqCst);
                            let id = ClientId::next();
                            if callbacks.try_send(HostCallbackResult::NewId { id }).is_ok() {
                                clients.insert(id, callbacks);
                            }
                        }
                        ClientConnection::Request { client_id, req, .. } => {
                            let Some(callbacks) = clients.get(&client_id) else {
                                continue;
                            };
                            if let ClientRequest::ContractOp(ContractRequest::Get {
                                key: requested_key,
                                ..
                            }) = *req
                            {
                                requested.lock().push(requested_key.to_string());
                                let _sent = callbacks
                                    .try_send(HostCallbackResult::Result {
                                        id: client_id,
                                        result: Ok(HostResponse::ContractResponse(
                                            ContractResponse::GetResponse {
                                                key: contract.key(),
                                                contract: Some(contract.clone()),
                                                state: state.clone(),
                                            },
                                        )),
                                        delegate_origin: None,
                                    })
                                    .is_ok();
                            }
                        }
                    }
                }
            })
        };

        let static_hosts = crate::server::build_allowed_hosts(
            std::net::Ipv4Addr::LOCALHOST.into(),
            7530,
            &["try.freenet.org".to_string()],
        );
        let domains = Arc::new(
            CustomDomains::new(
                &["try.freenet.org".to_string()],
                Arc::new(static_hosts.clone()),
                Arc::new(StaticDns(key.clone(), other.clone())),
            )
            .unwrap(),
        );
        let allowed_hosts =
            crate::server::AllowedHosts::new(static_hosts).with_custom_domains(domains.clone());
        // The production layer stack (server.rs, loopback bind). Custom domains
        // require hosted mode.
        let router = ws_router
            .layer(Extension(crate::server::HostedMode(true)))
            .layer(Extension(allowed_hosts));
        let unwrapped = crate::server::apply_outer_layers(
            router.clone(),
            false,
            crate::server::AllowedSourceCidrs::default(),
        );
        // Feature off: without the wrapper the verification page does not
        // exist; the real router 404s it.
        for path in [
            "/v1/hosted/domains",
            "/v1/hosted/domains/check?domain=a.example.com",
        ] {
            let req = axum::http::Request::builder()
                .uri(path)
                .header(axum::http::header::HOST, "try.freenet.org")
                .body(axum::body::Body::empty())
                .unwrap();
            let resp = unwrapped.clone().oneshot(req).await.unwrap();
            assert_eq!(resp.status(), axum::http::StatusCode::NOT_FOUND, "{path}");
        }
        let router = crate::server::apply_outer_layers(
            super::super::custom_domains::wrap_router(router, domains),
            false,
            crate::server::AllowedSourceCidrs::default(),
        );
        // Feature on: served on the public host.
        let req = axum::http::Request::builder()
            .uri("/v1/hosted/domains")
            .header(axum::http::header::HOST, "try.freenet.org")
            .body(axum::body::Body::empty())
            .unwrap();
        let resp = router.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), axum::http::StatusCode::OK);

        let send = |host: &str, uri: &str, document: bool| {
            let mut req = axum::http::Request::builder()
                .uri(uri)
                .header(axum::http::header::HOST, host);
            if document {
                req = req.header("sec-fetch-dest", "document");
            }
            let req = req.body(axum::body::Body::empty()).unwrap();
            let router = router.clone();
            async move {
                let resp =
                    tokio::time::timeout(std::time::Duration::from_secs(30), router.oneshot(req))
                        .await
                        .expect("request hung")
                        .unwrap();
                let status = resp.status();
                let headers = resp.headers().clone();
                let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
                    .await
                    .unwrap();
                (status, headers, String::from_utf8_lossy(&body).into_owned())
            }
        };
        let bearer = |headers: &axum::http::HeaderMap| {
            headers
                .get(axum::http::header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.strip_prefix("Bearer "))
                .map(str::to_string)
                .expect("the shell carries its token")
        };
        let clean_opts = r#"{"cleanUrls":true,"publicOrigin":"https://try.freenet.org"}"#;

        // `/` on the custom host is the contract's shell, not the dashboard.
        let (status, headers, body) = send("app.example.com", "/", true).await;
        assert_eq!(status, axum::http::StatusCode::OK, "{body}");
        let token = bearer(&headers);
        assert!(
            body.contains(&format!(
                "freenetBridge(\"{token}\", __freenet_user_token, true, {clean_opts});"
            )),
            "clean-URL bridge call: {body}"
        );
        assert!(body.contains(&format!("data-src=\"/v1/contract/web/{key}/?__sandbox=1\"")));

        // A deep link renders the shell on that page.
        let (status, _, body) = send("app.example.com", "/page2?invite=x", true).await;
        assert_eq!(status, axum::http::StatusCode::OK, "{body}");
        assert!(
            body.contains(&format!(
                "data-src=\"/v1/contract/web/{key}/page2?__sandbox=1&amp;invite=x\""
            )),
            "{body}"
        );
        assert!(body.contains(clean_opts));

        // The no-slash canonicalising redirect lands on the clean root.
        let (status, headers, _) =
            send("app.example.com", &format!("/v1/contract/web/{key}"), false).await;
        assert_eq!(status, axum::http::StatusCode::PERMANENT_REDIRECT);
        assert_eq!(headers.get(axum::http::header::LOCATION).unwrap(), "/");

        // A `__sandbox` URL opened top-level redirects to the clean sub-page.
        let (status, headers, _) =
            send("app.example.com", "/page2?__sandbox=1&invite=x", true).await;
        assert!(status.is_redirection(), "{status}");
        assert_eq!(
            headers.get(axum::http::header::LOCATION).unwrap(),
            "/page2?invite=x"
        );

        // The public host: unchanged prefixed shell, no clean-URL options.
        let (status, headers, body) =
            send("try.freenet.org", &format!("/v1/contract/web/{key}/"), true).await;
        assert_eq!(status, axum::http::StatusCode::OK, "{body}");
        let token = bearer(&headers);
        assert!(
            body.contains(&format!(
                "freenetBridge(\"{token}\", __freenet_user_token, true);"
            )),
            "{body}"
        );
        assert!(!body.contains(clean_opts) && !body.contains(r#""cleanUrls":true"#));
        let (_, headers, _) =
            send("try.freenet.org", &format!("/v1/contract/web/{key}"), false).await;
        assert_eq!(
            headers
                .get(axum::http::header::LOCATION)
                .unwrap()
                .to_str()
                .unwrap(),
            format!("/v1/contract/web/{key}/")
        );

        // Static assets through the contract's sub-page route, with their
        // content types, and a missing one is a 404.
        for (path, ty, body_part) in [
            ("/style.css", "text/css", "color:#123"),
            ("/app.js", "javascript", "console.log"),
        ] {
            let (status, headers, body) = send("app.example.com", path, false).await;
            assert_eq!(status, axum::http::StatusCode::OK, "{path}: {body}");
            let ct = headers
                .get(axum::http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default();
            assert!(ct.contains(ty), "{path}: content-type {ct}");
            assert!(body.contains(body_part), "{path}: {body}");
        }
        let (status, _, _) = send("app.example.com", "/missing.css", false).await;
        assert_eq!(status, axum::http::StatusCode::NOT_FOUND);
        // The shell's iframe request (`?__sandbox=1`, Sec-Fetch-Dest: iframe)
        // gets the app's own HTML.
        let req = axum::http::Request::builder()
            .uri("/page2?__sandbox=1")
            .header(axum::http::header::HOST, "app.example.com")
            .header("sec-fetch-dest", "iframe")
            .body(axum::body::Body::empty())
            .unwrap();
        let resp = router.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), axum::http::StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(String::from_utf8_lossy(&body).contains("page2-cdom"));

        // Another contract never reaches the node on the custom host. A
        // followed link (top-level navigation) is sent to the public origin;
        // anything else is a 404.
        let before = new_connections.load(Ordering::SeqCst);
        for uri in [
            format!("/v1/contract/web/{other}/"),
            format!("/v2/contract/web/{other}/page2?x=1"),
        ] {
            let (status, headers, _) = send("app.example.com", &uri, true).await;
            assert_eq!(status, axum::http::StatusCode::FOUND, "{uri}");
            assert_eq!(
                headers.get(axum::http::header::LOCATION).unwrap(),
                &format!("https://try.freenet.org{uri}"),
            );
            let (status, headers, _) = send("app.example.com", &uri, false).await;
            assert_eq!(status, axum::http::StatusCode::NOT_FOUND, "{uri}");
            assert!(headers.get(axum::http::header::LOCATION).is_none());
        }
        assert_eq!(new_connections.load(Ordering::SeqCst), before);

        // Traversal and odd paths on the custom host never reach another
        // contract: whatever they are, the only contract the node is asked
        // for is the mapped one.
        let long = "a/".repeat(4000);
        let long_query = format!("/?q={}", "b".repeat(16_000));
        let odd = [
            format!("/../v1/contract/web/{other}/"),
            format!("/../../v1/contract/web/{other}/page2"),
            format!("/%2e%2e/v1/contract/web/{other}/"),
            format!("/%2E%2E%2Fv1%2Fcontract%2Fweb%2F{other}%2F"),
            format!("//v1/contract/web/{other}/"),
            format!("/./v1/contract/web/{other}/"),
            format!("/v1/contract/web/./{other}/"),
            format!("/v1/contract/web/{key}/../{other}/"),
            format!("/v1/contract/web/{key}/%2e%2e/{other}/"),
            format!("/..%5cv1%5ccontract%5cweb%5c{other}%5c"),
            format!("/%5c%5cevil.example/{other}/"),
            format!("/%00/v1/contract/web/{other}/"),
            "/page2%00.html".to_string(),
            format!("/{long}"),
            long_query,
        ];
        for uri in &odd {
            for document in [true, false] {
                let (status, headers, body) = send("app.example.com", uri, document).await;
                let short: String = uri.chars().take(80).collect();
                assert!(
                    !body.contains(&other),
                    "{short}: response mentions the other contract ({status})"
                );
                if let Some(loc) = headers.get(axum::http::header::LOCATION) {
                    let loc = loc.to_str().unwrap();
                    assert!(
                        !loc.starts_with("//") && !loc.starts_with("/\\"),
                        "{short}: protocol-relative Location {loc}"
                    );
                    if loc.contains(&other) {
                        // Only the explicit cross-contract hop, and only to
                        // the public origin.
                        assert!(
                            loc.starts_with("https://try.freenet.org/"),
                            "{short}: {loc}"
                        );
                    }
                }
            }
        }
        assert!(
            requested.lock().iter().all(|k| *k == key),
            "the custom host reached another contract: {:?}",
            requested.lock()
        );

        // An unmapped host gets the not-set-up page and never reaches the node.
        let before = new_connections.load(Ordering::SeqCst);
        let (status, _, body) = send("unmapped.example.com", "/", true).await;
        assert_eq!(status, axum::http::StatusCode::NOT_FOUND);
        assert!(body.contains("not set up for Freenet"));
        assert_eq!(new_connections.load(Ordering::SeqCst), before);

        // WebSocket upgrade over a real socket, so the positive case is the
        // actual 101. The Origin must be the custom host itself: another
        // verified custom host is refused like any foreign origin.
        let (status, _, _) = send("other.example.com", "/", true).await;
        assert_eq!(status, axum::http::StatusCode::OK, "other host verified");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = {
            let app = router
                .clone()
                .into_make_service_with_connect_info::<std::net::SocketAddr>();
            tokio::spawn(async move { axum::serve(listener, app).await })
        };
        let real_ws = |host: &'static str, origin: &'static str| async move {
            use tokio_tungstenite::tungstenite::client::IntoClientRequest;
            // As relayed by the TLS proxy: hosted mode requires a user token
            // and refuses one that did not arrive over https.
            let mut req = format!(
                "ws://{addr}/v1/contract/command?encodingProtocol=native&userToken=cdom-user"
            )
            .into_client_request()
            .unwrap();
            req.headers_mut()
                .insert("x-forwarded-proto", "https".parse().unwrap());
            req.headers_mut()
                .insert(axum::http::header::HOST, host.parse().unwrap());
            req.headers_mut()
                .insert(axum::http::header::ORIGIN, origin.parse().unwrap());
            match tokio_tungstenite::connect_async(req).await {
                Ok((_stream, resp)) => resp.status().as_u16(),
                Err(tokio_tungstenite::tungstenite::Error::Http(resp)) => resp.status().as_u16(),
                Err(other) => panic!("unexpected handshake failure: {other}"),
            }
        };
        assert_eq!(
            real_ws("app.example.com", "https://app.example.com").await,
            101
        );
        assert_eq!(
            real_ws("app.example.com", "https://other.example.com").await,
            403,
            "another verified custom host's origin"
        );
        assert_eq!(
            real_ws("app.example.com", "https://evil.example.com").await,
            403
        );
        assert_eq!(
            real_ws("unmapped.example.com", "https://unmapped.example.com").await,
            404,
            "an unmapped host never reaches the WebSocket route"
        );
        server.abort();

        // The same checks through the in-process router.
        let ws = |origin: &str| {
            axum::http::Request::builder()
                .uri("/v1/contract/command?encodingProtocol=native")
                .header(axum::http::header::HOST, "app.example.com")
                .header(axum::http::header::ORIGIN, origin)
                .header(axum::http::header::UPGRADE, "websocket")
                .header(axum::http::header::CONNECTION, "upgrade")
                .header("sec-websocket-version", "13")
                .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
                .body(axum::body::Body::empty())
                .unwrap()
        };
        let refused = |resp: axum::response::Response| async move {
            let status = resp.status();
            let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap();
            status == axum::http::StatusCode::FORBIDDEN
                && String::from_utf8_lossy(&body).contains("origin are not allowed")
        };
        let resp = router
            .clone()
            .oneshot(ws("https://app.example.com"))
            .await
            .unwrap();
        assert!(
            !refused(resp).await,
            "verified custom origin must pass the Origin check"
        );
        let resp = router
            .clone()
            .oneshot(ws("https://evil.example.com"))
            .await
            .unwrap();
        assert!(refused(resp).await, "a foreign origin must be refused");

        node.abort();
    }

    /// Wiring: the real v1/v2 routes feed the request's `Host` and the
    /// router's allowlist layers into the shell check. An unlisted Host is
    /// refused with no token; an allowed Host reaches the render.
    #[tokio::test]
    async fn contract_web_routes_refuse_untrusted_host() {
        use freenet_stdlib::client_api::{ClientRequest, ContractRequest, ContractResponse};
        use freenet_stdlib::prelude::{
            ContractCode, ContractContainer, ContractWasmAPIVersion, Parameters, WrappedContract,
            WrappedState,
        };
        use tower::ServiceExt;

        // A real bundle served by a stub node, so an admitted request renders
        // the actual shell (200 with a token) rather than failing on a closed
        // node channel, which would also read as "not refused".
        let mut archive = tar::Builder::new(std::io::Cursor::new(Vec::new()));
        for (name, body) in [
            ("index.html", &b"<html><body>root-xwhm</body></html>"[..]),
            ("page2", b"<html><body>page2-xwhm</body></html>"),
        ] {
            let mut header = tar::Header::new_gnu();
            header.set_size(body.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            archive.append_data(&mut header, name, body).unwrap();
        }
        let state = WrappedState::new(
            super::super::app_packaging::WebApp::from_data(Vec::new(), archive)
                .unwrap()
                .pack()
                .unwrap(),
        );
        // Unique code, so process-global cache state from other tests cannot
        // reach this one.
        let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(ContractCode::from(b"xwhm-contract-web-host-check".to_vec())),
            Parameters::from(vec![]),
        )));
        let key = contract.key().id().to_string();

        let cache_root = tempfile::tempdir().unwrap();
        let (mut api, router) = HttpClientApi::as_router_with_origin_contracts(
            &"127.0.0.1:0".parse().unwrap(),
            Arc::new(DashMap::new()),
            crate::contract::user_input::pending_prompts(),
            cache_root.path().to_path_buf(),
        );
        let new_connections = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let node = {
            let new_connections = new_connections.clone();
            tokio::spawn(async move {
                let mut clients = HashMap::new();
                while let Some(msg) = api.proxy_server_request.recv().await {
                    match msg {
                        ClientConnection::NewConnection { callbacks, .. } => {
                            new_connections.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            let id = ClientId::next();
                            if callbacks.try_send(HostCallbackResult::NewId { id }).is_ok() {
                                clients.insert(id, callbacks);
                            }
                        }
                        ClientConnection::Request { client_id, req, .. } => {
                            let Some(callbacks) = clients.get(&client_id) else {
                                continue;
                            };
                            if let ClientRequest::ContractOp(ContractRequest::Get { .. }) = *req {
                                let _sent = callbacks
                                    .try_send(HostCallbackResult::Result {
                                        id: client_id,
                                        result: Ok(HostResponse::ContractResponse(
                                            ContractResponse::GetResponse {
                                                key: contract.key(),
                                                contract: Some(contract.clone()),
                                                state: state.clone(),
                                            },
                                        )),
                                        delegate_origin: None,
                                    })
                                    .is_ok();
                            }
                        }
                    }
                }
            })
        };

        let allowed_hosts: crate::server::AllowedHosts =
            crate::server::AllowedHosts::from(crate::server::build_allowed_hosts(
                std::net::Ipv4Addr::LOCALHOST.into(),
                7509,
                &["try.freenet.org".to_string()],
            ));
        let router = router
            .layer(Extension(allowed_hosts))
            .layer(Extension(crate::server::AllowedSourceCidrs::default()));
        for (uri, deep) in [
            (format!("/v1/contract/web/{key}/"), false),
            (format!("/v2/contract/web/{key}/"), false),
            (format!("/v1/contract/web/{key}/page2"), true),
            (format!("/v2/contract/web/{key}/page2"), true),
        ] {
            for (host, refused) in [
                ("other.example:7509", true),
                ("evil.localhost:7509", true),
                ("127.0.0.1:7509", false),
                ("localhost:8000", false),
                // Hosted mode: the reverse proxy passes the public Host.
                ("try.freenet.org", false),
            ] {
                let before = new_connections.load(std::sync::atomic::Ordering::SeqCst);
                let mut req = axum::http::Request::builder()
                    .uri(&uri)
                    .header(axum::http::header::HOST, host);
                if deep {
                    req = req.header("sec-fetch-dest", "document");
                }
                let resp = tokio::time::timeout(
                    std::time::Duration::from_secs(30),
                    router
                        .clone()
                        .oneshot(req.body(axum::body::Body::empty()).unwrap()),
                )
                .await
                .unwrap_or_else(|_| panic!("{uri} hung"))
                .unwrap();
                let after = new_connections.load(std::sync::atomic::Ordering::SeqCst);
                let has_cookie = resp.headers().get(axum::http::header::SET_COOKIE).is_some();
                let has_token = resp
                    .headers()
                    .get(axum::http::header::AUTHORIZATION)
                    .is_some();
                if refused {
                    assert_eq!(
                        resp.status(),
                        axum::http::StatusCode::FORBIDDEN,
                        "{uri} with Host {host}"
                    );
                    assert!(
                        !has_cookie && !has_token,
                        "{uri} with Host {host} must carry no token"
                    );
                    assert_eq!(after, before, "{uri} with Host {host} reached the node");
                } else {
                    assert_eq!(
                        resp.status(),
                        axum::http::StatusCode::OK,
                        "{uri} with Host {host} must render the shell"
                    );
                    assert!(
                        has_cookie && has_token,
                        "{uri} with Host {host}: the shell carries its token"
                    );
                }
            }
        }
        node.abort();
    }

    /// The dashboard's static assets are served through the real router, with
    /// the right type and caching, and nothing outside the allowlist is.
    /// Exercises the route registration itself, which the allowlist unit test
    /// in `home_page.rs` cannot see.
    #[tokio::test]
    async fn dashboard_assets_are_served_by_the_router() {
        use tower::ServiceExt;
        let allowed_hosts: crate::server::AllowedHosts = crate::server::AllowedHosts::from(
            crate::server::build_allowed_hosts(std::net::Ipv4Addr::LOCALHOST.into(), 7509, &[]),
        );
        for ((file, expected), host) in [
            ("inter-latin.woff2", Some("font/woff2")),
            ("ibm-plex-mono-400-latin.woff2", Some("font/woff2")),
            ("ibm-plex-mono-600-latin.woff2", Some("font/woff2")),
            ("freenet-logo.svg", Some("image/svg+xml")),
            ("style.css", None),
            ("OFL-Inter.txt", None),
            ("..%2Fhome_page.rs", None),
        ]
        .into_iter()
        // An untrusted Host too: the connecting page loads the logo on
        // contract requests, which can come in on a hosted custom domain.
        .flat_map(|case| [(case, "127.0.0.1:7509"), (case, "other.example:7509")])
        {
            let (_api, router) = HttpClientApi::as_router(&"127.0.0.1:0".parse().unwrap());
            let router = router
                .layer(Extension(allowed_hosts.clone()))
                .layer(Extension(crate::server::AllowedSourceCidrs::default()));
            let req = axum::http::Request::builder()
                .uri(format!("/dashboard-assets/{file}"))
                .header(axum::http::header::HOST, host)
                .body(axum::body::Body::empty())
                .unwrap();
            let resp =
                tokio::time::timeout(std::time::Duration::from_secs(10), router.oneshot(req))
                    .await
                    .unwrap_or_else(|_| panic!("{file} hung"))
                    .unwrap();
            match expected {
                Some(content_type) => {
                    assert_eq!(
                        resp.status(),
                        axum::http::StatusCode::OK,
                        "{file} via {host}"
                    );
                    let header = |name| {
                        resp.headers()
                            .get(name)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or_default()
                            .to_string()
                    };
                    assert_eq!(
                        header(axum::http::header::CONTENT_TYPE),
                        content_type,
                        "{file}"
                    );
                    assert!(
                        header(axum::http::header::CACHE_CONTROL).contains("max-age"),
                        "{file} should be cacheable"
                    );
                    assert_eq!(
                        header(axum::http::header::X_CONTENT_TYPE_OPTIONS),
                        "nosniff"
                    );
                }
                None => assert_eq!(
                    resp.status(),
                    axum::http::StatusCode::NOT_FOUND,
                    "{file} must not be served"
                ),
            }
        }
    }

    /// The node dashboard pages (`/`, `/peer/..`, `/routing`, `/contract/..`) show the
    /// node's identity, peers and hosted contracts, and are reached by
    /// navigation (no `Origin`), so they get the same Host check as the shell.
    #[tokio::test]
    async fn dashboard_routes_refuse_untrusted_host() {
        use tower::ServiceExt;
        let allowed_hosts: crate::server::AllowedHosts = crate::server::AllowedHosts::from(
            crate::server::build_allowed_hosts(std::net::Ipv4Addr::LOCALHOST.into(), 7509, &[]),
        );
        for uri in [
            "/",
            "/peer/127.0.0.1:31337",
            "/routing",
            "/contract/EqJ5YpEEV3XLqEvKWLQHFhGAac2qXzSUoE6k2zbdnXBr",
        ] {
            for (host, refused) in [
                ("other.example:7509", true),
                ("localhost.evil.example:7509", true),
                ("127.0.0.1:7509", false),
                ("localhost:7509", false),
                // SSH tunnel / port map, and LAN access by IP.
                ("localhost:8000", false),
                ("192.168.1.5:7509", false),
            ] {
                let (_api, router) = HttpClientApi::as_router(&"127.0.0.1:0".parse().unwrap());
                let router = router
                    .layer(Extension(allowed_hosts.clone()))
                    .layer(Extension(crate::server::AllowedSourceCidrs::default()));
                let req = axum::http::Request::builder()
                    .uri(uri)
                    .header(axum::http::header::HOST, host)
                    .body(axum::body::Body::empty())
                    .unwrap();
                let status =
                    tokio::time::timeout(std::time::Duration::from_secs(10), router.oneshot(req))
                        .await
                        .unwrap_or_else(|_| panic!("{uri} hung"))
                        .unwrap()
                        .status();
                if refused {
                    assert_eq!(
                        status,
                        axum::http::StatusCode::FORBIDDEN,
                        "{uri} with Host {host}"
                    );
                } else {
                    assert!(
                        status != axum::http::StatusCode::FORBIDDEN && !status.is_server_error(),
                        "{uri} with Host {host}: got {status}"
                    );
                }
            }
        }

        // The layer covers the dashboard routes only. Gating every route would
        // refuse non-browser clients and proxies whose Host is not on the
        // allowlist; the other routes carry their own checks.
        let (_api, router) = HttpClientApi::as_router(&"127.0.0.1:0".parse().unwrap());
        let router = router
            .layer(Extension(allowed_hosts.clone()))
            .layer(Extension(crate::server::AllowedSourceCidrs::default()));
        for uri in ["/v1/version", "/freenet-notify-sw.js"] {
            let req = axum::http::Request::builder()
                .uri(uri)
                .header(axum::http::header::HOST, "other.example:7509")
                .body(axum::body::Body::empty())
                .unwrap();
            let status = router.clone().oneshot(req).await.unwrap().status();
            assert_eq!(status, axum::http::StatusCode::OK, "{uri}");
        }
    }

    /// The token cookie is `HttpOnly` (script on another localhost port could
    /// otherwise read it; cookies are not port-isolated), and keeps its
    /// existing scoping.
    /// The page gate recognises a returning visitor by the cookie the shell
    /// sets, so the two must agree on its name and value format.
    #[test]
    fn the_page_gate_recognises_the_shell_s_own_cookie() {
        let key = valid_contract_key_b58();
        let contract = ContractInstanceId::from_base58(&key).unwrap();
        let token = AuthToken::generate();
        let origin: OriginContractMap = Arc::new(crate::util::compact_dashmap());
        origin.insert(
            token.clone(),
            OriginContract::new(contract, ClientId::next()),
        );
        let admission = hosted_admission::HostedAdmission::new(1).unwrap();
        let cookie = shell_token_cookie(&token, &key, ApiVersion::V1, false);
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            axum::http::header::COOKIE,
            format!("{}={}", cookie.name(), cookie.value())
                .parse()
                .unwrap(),
        );
        let gate = shell_gate(Some(&admission), &headers, &key, Some(&origin), None).unwrap();
        assert!(gate.returning_visitor);
        let gate = shell_gate(
            Some(&admission),
            &axum::http::HeaderMap::new(),
            &key,
            Some(&origin),
            None,
        )
        .unwrap();
        assert!(!gate.returning_visitor, "no cookie, no pass");
    }

    #[test]
    fn shell_token_cookie_is_http_only() {
        let token = AuthToken::from("tok".to_owned());
        for localhost in [true, false] {
            let c = shell_token_cookie(&token, "KEY", ApiVersion::V1, localhost);
            assert_eq!(c.http_only(), Some(true));
            assert_eq!(c.same_site(), Some(cookie::SameSite::Strict));
            assert_eq!(c.path(), Some("/v1/contract/web/KEY"));
            assert_eq!(c.secure(), Some(!localhost));
            assert!(c.to_string().contains("HttpOnly"));
        }
    }

    /// Regression for the SUB0PT1MAL/cirro CORS report (2026-07-29): an ERROR
    /// subresource response from `web_subpages` MUST still carry
    /// `Access-Control-Allow-Origin: *`.
    ///
    /// The sandboxed iframe has a null origin, so a subresource fetch whose
    /// response lacks the CORS header is reported by the browser as an opaque
    /// "CORS error" that masks the real status. Previously only the SUCCESS
    /// branch of `web_subpages` added the header; a `variable_content` error
    /// (e.g. a rejected path, which returns `Err(InvalidParam)` → 400) returned
    /// a bare response, so the app saw an opaque CORS failure instead of the
    /// true 400. We drive the error branch with a traversal path (a clean
    /// `Err`) and assert the response is both 400 AND CORS-allowed.
    #[tokio::test]
    async fn web_subpages_error_response_carries_cors_header() {
        // A UNIQUE non-zero key so this test can't collide on the process-global
        // webapp cache with another test that might warm the all-zeros key (which
        // would flip the guard's 400 into a cache-fetch 500). See the three
        // path_handlers traversal tests, which use the same unique-seed idiom.
        let key = {
            use freenet_stdlib::prelude::ContractInstanceId;
            let mut bytes = [0u8; 32];
            bytes[0] = 0x3a;
            bytes[1] = 0x54;
            ContractInstanceId::new(bytes).to_string()
        };

        // A `..` traversal makes `variable_content` return Err(InvalidParam).
        // Non-HTML + no `Sec-Fetch-Dest` so it falls through to
        // `variable_content` rather than the shell/sandbox branches.
        let resp = web_subpages(
            key,
            "../../../etc/hostname".to_string(),
            ApiVersion::V1,
            None,
            axum::http::HeaderMap::new(),
            &localhost_config(),
            dead_request_sender(),
            false,
            None,
            true,
            None,
            None,
            &[],
            None,
        )
        .await
        .expect("web_subpages must convert the inner error into a response, not propagate it");

        assert_eq!(
            resp.status(),
            axum::http::StatusCode::BAD_REQUEST,
            "a rejected traversal path must surface as 400"
        );
        assert_eq!(
            resp.headers()
                .get(axum::http::header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .map(|v| v.to_str().unwrap_or("")),
            Some("*"),
            "even an error subresource response must carry the sandbox CORS header, \
             otherwise the null-origin iframe surfaces it as an opaque CORS error"
        );
        // The Err arm of the route gets the sandbox directive too. Its sibling
        // test drives only Ok responses, so without this a header attached to
        // just one arm would go unnoticed — mutation-confirmed.
        assert_eq!(
            resp.headers()
                .get(axum::http::header::CONTENT_SECURITY_POLICY)
                .map(|v| v.to_str().unwrap_or("")),
            Some(CONTRACT_CONTENT_SANDBOX_CSP),
            "the error arm must be sandboxed as well: the body reflects the \
             request path and the response is reachable from a context we do \
             not control (#3818)"
        );
    }

    /// Guard for the companion fix that lets `allow-popups-to-escape-sandbox`
    /// back onto the app iframe (#3818).
    ///
    /// The flag is what makes `target="_blank"` open a real tab in Firefox as
    /// well as Chrome/Safari, and it costs the iframe `sandbox` attribute its
    /// standing as the thing that keeps contract bytes off the node's origin: a
    /// contract can escape to a popup it fully controls and re-embed its own
    /// assets there, unsandboxed. So the sandbox is served as a HEADER on every
    /// response carrying contract bytes — see `CONTRACT_CONTENT_SANDBOX_CSP`
    /// for the full three-step attack and the cross-engine reproduction.
    ///
    /// The cases below are the ones a narrower guard gets wrong. Keying on
    /// `Sec-Fetch-Dest: document`, which is where this started, covers only the
    /// pasted-URL shape and misses the nested-navigable shape the escape
    /// actually uses. `document` keeps the stricter no-`allow-scripts` policy
    /// because nothing legitimate arrives there; everything else gets the app
    /// iframe's own token list so in-frame behaviour is untouched.
    #[tokio::test]
    async fn web_subpages_sandboxes_contract_assets() {
        // Unique non-zero key so the cold-cache error path can't collide with
        // another test on the process-global webapp cache.
        let key = {
            use freenet_stdlib::prelude::ContractInstanceId;
            let mut bytes = [0u8; 32];
            bytes[0] = 0x3a;
            bytes[1] = 0x56;
            ContractInstanceId::new(bytes).to_string()
        };

        // Non-HTML, so `should_serve_shell_for_subpage` is false and every case
        // below reaches `variable_content`. An empty `dest` means "no
        // `Sec-Fetch-Dest` header at all", which is its own case.
        let subpage_dest = |dest: &'static str| {
            let key = key.clone();
            async move {
                let mut headers = axum::http::HeaderMap::new();
                if !dest.is_empty() {
                    headers.insert("sec-fetch-dest", dest.parse().unwrap());
                }
                web_subpages(
                    key,
                    "evil.svg".to_string(),
                    ApiVersion::V1,
                    None,
                    headers,
                    &localhost_config(),
                    dead_request_sender(),
                    false,
                    None,
                    true,
                    None,
                    None,
                    &[],
                    None,
                )
                .await
                .expect("web_subpages must respond, not propagate")
            }
        };

        let csp = |resp: &axum::response::Response| {
            resp.headers()
                .get(axum::http::header::CONTENT_SECURITY_POLICY)
                .map(|v| v.to_str().unwrap_or("").to_string())
        };

        // Top-level document load of a scriptable asset: opaque origin, no script.
        assert_eq!(
            csp(&subpage_dest("document").await).as_deref(),
            Some(CONTRACT_DOCUMENT_SANDBOX_CSP),
            "a contract asset loaded as a top-level document must be sandboxed, \
             or a contract-authored SVG runs script at the node's own origin"
        );

        // A NESTED navigable is the one the escaped-popup attack uses: the
        // contract writes `<iframe src=…>` into an unsandboxed popup it owns,
        // and the request carries `Sec-Fetch-Dest: iframe`, not `document`.
        // Gating on `document` alone left contract bytes executing at the
        // node's real origin — reproduced in all three engines. It must be
        // sandboxed, but WITH `allow-scripts`, because this is also how an app
        // frames its own HTML sub-page from inside the shell.
        for dest in ["iframe", "frame", "embed", "object"] {
            assert_eq!(
                csp(&subpage_dest(dest).await).as_deref(),
                Some(CONTRACT_CONTENT_SANDBOX_CSP),
                "a contract asset loaded as a `{dest}` navigable must still be \
                 sandboxed: an escaped popup embeds it exactly this way, and \
                 without the header it runs at the node's own origin (#3818)"
            );
        }

        // A client that sends no `Sec-Fetch-Dest` at all (curl, and browsers
        // predating Fetch Metadata) must not be the way around it either. CSP
        // is inert for non-browsers, so this costs them nothing.
        assert_eq!(
            csp(&subpage_dest("").await).as_deref(),
            Some(CONTRACT_CONTENT_SANDBOX_CSP),
            "a request without `Sec-Fetch-Dest` must fail CLOSED: the header is \
             the only signal, and an older browser that omits it would otherwise \
             be served unsandboxed contract bytes"
        );

        // Subresource fetches are sandboxed too, which is INERT for them — the
        // `sandbox` directive applies to documents and workers, not to an image
        // or a stylesheet. Asserting it here keeps the rule "every response on
        // this route carries the header" simple enough to hold, rather than an
        // allow-list of destinations that a new dest name would silently escape.
        assert_eq!(
            csp(&subpage_dest("image").await).as_deref(),
            Some(CONTRACT_CONTENT_SANDBOX_CSP),
            "the header is unconditional on this route"
        );
    }

    /// A percent-encoded parameter NAME must not slip the sensitive-param
    /// filter. `authT%6Fken=evil` reads back as `authToken` from
    /// `new URLSearchParams(location.search)` inside the iframe, which is
    /// precisely the "webapp reads its credential from `location.search`" case
    /// the filter exists for; a raw `starts_with` never sees it.
    #[test]
    fn sensitive_query_params_are_matched_after_decoding_the_name() {
        for evil in [
            "authT%6Fken=evil",
            "%61uthToken=evil",
            "%5F%5Fsandbox=1",
            "__sandbo%78=1",
            "%61uthTokenExtra=evil",
        ] {
            assert!(
                is_sensitive_query_param(evil),
                "{evil} must be stripped: the browser decodes the name before a \
                 webapp reads it back"
            );
        }
        // Ordinary app params are untouched, including ones that merely
        // CONTAIN an escape in their value.
        for ok in [
            "invitation=abc",
            "room=%2Fpath",
            "q=authToken",
            "myauthToken=x",
        ] {
            assert!(!is_sensitive_query_param(ok), "{ok} must be preserved");
        }
        // A malformed escape is not a decode, and must not become one.
        assert!(!is_sensitive_query_param("auth%zzToken=x"));
        // Multi-byte characters around a `%` must not panic: a query string is
        // attacker-controlled on every request, and byte-slicing the two hex
        // digits would land mid-character.
        for odd in [
            // 3-byte char after `%`: byte index i+3 lands INSIDE it, so a
            // `&str` slice of the two hex digits panics. Reachable with one
            // unauthenticated GET carrying raw non-ASCII in the query — hyper
            // accepts it, browsers just never send it.
            "%\u{20ac}=1",
            "a%\u{20ac}b=1",
            // 4-byte char.
            "%\u{1f600}=1",
            "%é=1",
            "auth%é=1",
            "%",
            "%2",
            "a%",
            "%e2%82%ac=1",
            "authToken%=1",
            "π=1",
        ] {
            let _ = is_sensitive_query_param(odd);
        }
        // …and one that must still be caught despite the neighbouring escape.
        assert!(is_sensitive_query_param("authT%6Fken%é=1"));
    }

    /// `_freload` is matched exactly (name percent-decoded, as the browser
    /// reads it), and stays OUT of `is_sensitive_query_param`: that filter is
    /// shared with the canonicalising redirects, which must keep the stamp so
    /// the top-level connecting-page retry stays bounded.
    #[test]
    fn recovery_stamp_param_is_matched_exactly_and_not_sensitive() {
        for stamp in [
            "_freload=1-0",
            "_freload",
            "_freload=",
            "_fre%6Coad=1",
            "%5Ffreload=1",
        ] {
            assert!(is_recovery_stamp_param(stamp), "{stamp} is the stamp");
            assert!(
                !is_sensitive_query_param(stamp),
                "{stamp} must survive the redirects' sensitive-param filter"
            );
        }
        for other in [
            "_freload2=1",
            "x_freload=1",
            "_FRELOAD=1",
            "_freload_x=1",
            "q=_freload",
        ] {
            assert!(!is_recovery_stamp_param(other), "{other} is an app param");
        }
    }

    /// Regression test for the sub-page loss that removing the `window.open`
    /// override exposed (#5100 review).
    ///
    /// An app that opens its own current page in a new tab — `window.open(
    /// location.href)`, or a hash-only open that inherits `__sandbox=1` from
    /// the base — now reaches the server as a TOP-LEVEL document load of a
    /// `?__sandbox=1` URL. That must not be served raw (it is contract HTML
    /// outside its iframe), so it redirects; the bug is redirecting to the
    /// contract ROOT, which silently drops both the page and the app's own
    /// query params. The deleted override used to hide this by stripping
    /// `__sandbox` client-side and forwarding the clean URL.
    ///
    /// `__sandbox` and `authToken` must still be stripped from the target:
    /// this URL is attacker-reachable (a pasted deep link), and the shell must
    /// mint its own token rather than adopt one from the URL.
    #[tokio::test]
    async fn top_level_sandbox_url_redirects_to_the_same_page_not_the_root() {
        let key = {
            use freenet_stdlib::prelude::ContractInstanceId;
            let mut bytes = [0u8; 32];
            bytes[0] = 0x3a;
            bytes[1] = 0x57;
            ContractInstanceId::new(bytes).to_string()
        };
        let mut headers = axum::http::HeaderMap::new();
        headers.insert("sec-fetch-dest", "document".parse().unwrap());
        let config = localhost_config();

        let resp = serve_sandbox_response(
            key.clone(),
            ApiVersion::V1,
            Some("rooms/index.html"),
            Some("__sandbox=1&invitation=abc&authToken=stolen"),
            &headers,
            dead_request_sender(),
            &config.webapp_cache,
        )
        .await
        .expect("a top-level sandbox URL must redirect, not error");

        let location = resp
            .headers()
            .get(axum::http::header::LOCATION)
            .and_then(|v| v.to_str().ok())
            .expect("redirect carries a Location")
            .to_string();

        assert_eq!(
            location,
            format!("/v1/contract/web/{key}/rooms/index.html?invitation=abc"),
            "the redirect must land on the requested page with the app's own \
             query preserved, and must strip `__sandbox` and `authToken`"
        );
    }

    /// A sub-path the shell sanitizer rejects must still redirect — the point
    /// of this branch is that raw sandbox content never becomes a top-level
    /// document, and that holds whatever the redirect target is. Falling back
    /// to the contract root is the safe answer; erroring would turn a hostile
    /// URL into a 400 that leaks nothing but also serves the user nothing.
    #[tokio::test]
    async fn top_level_sandbox_url_with_an_unusable_sub_path_falls_back_to_root() {
        let key = {
            use freenet_stdlib::prelude::ContractInstanceId;
            let mut bytes = [0u8; 32];
            bytes[0] = 0x3a;
            bytes[1] = 0x58;
            ContractInstanceId::new(bytes).to_string()
        };
        let mut headers = axum::http::HeaderMap::new();
        headers.insert("sec-fetch-dest", "document".parse().unwrap());
        let config = localhost_config();

        for bad in ["../escape/index.html", "a\rb/index.html"] {
            let resp = serve_sandbox_response(
                key.clone(),
                ApiVersion::V1,
                Some(bad),
                Some("__sandbox=1"),
                &headers,
                dead_request_sender(),
                &config.webapp_cache,
            )
            .await
            .unwrap_or_else(|e| panic!("`{bad}` must redirect, not error: {e:?}"));

            let location = resp
                .headers()
                .get(axum::http::header::LOCATION)
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default()
                .to_string();
            assert_eq!(
                location,
                format!("/v1/contract/web/{key}/"),
                "`{bad}` must fall back to the contract root"
            );
        }
    }

    /// Companion regression for the OTHER symmetric CORS-on-error branch: an
    /// HTML sandbox subresource that errors (`serve_sandbox_response` →
    /// `serve_sandbox_content`) MUST also carry the sandbox CORS header, or the
    /// null-origin iframe surfaces it as an opaque CORS failure. Drives the
    /// uncached-contract error (`serve_sandbox_content` returns
    /// `NodeError("Contract not cached yet")`) via a cold cache + dead sender;
    /// no `Sec-Fetch-Dest: document`, so it does NOT take the redirect branch.
    #[tokio::test]
    async fn serve_sandbox_response_error_carries_cors_and_sandbox_headers() {
        // Unique non-zero key so this cold-cache assertion can't collide with
        // another test on the process-global webapp cache.
        let key = {
            use freenet_stdlib::prelude::ContractInstanceId;
            let mut bytes = [0u8; 32];
            bytes[0] = 0x3a;
            bytes[1] = 0x55;
            ContractInstanceId::new(bytes).to_string()
        };
        let config = localhost_config();
        let headers = axum::http::HeaderMap::new();

        let resp = serve_sandbox_response(
            key,
            ApiVersion::V1,
            Some("page.html"),
            None,
            &headers,
            dead_request_sender(),
            &config.webapp_cache,
        )
        .await
        .expect(
            "serve_sandbox_response must convert the inner error into a response, not propagate it",
        );

        assert!(
            !resp.status().is_success(),
            "an uncached sandbox HTML subresource must be an error status, got {}",
            resp.status()
        );
        assert_eq!(
            resp.headers()
                .get(axum::http::header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .map(|v| v.to_str().unwrap_or("")),
            Some("*"),
            "the sandbox-HTML error branch must carry the CORS header too, \
             otherwise the null-origin iframe surfaces it as an opaque CORS error"
        );
        // …and the sandbox directive, for the same reason the success branch
        // carries it: the body reflects the request path, and this response is
        // reachable from a context we do not control once popups can escape the
        // sandbox. Cheaper to sandbox every response on the route than to keep
        // re-deriving whether the current error renderer can emit markup.
        assert_eq!(
            resp.headers()
                .get(axum::http::header::CONTENT_SECURITY_POLICY)
                .map(|v| v.to_str().unwrap_or("")),
            Some(CONTRACT_CONTENT_SANDBOX_CSP),
            "the sandbox-HTML error branch must also be sandboxed (#3818)"
        );
    }

    /// Regression test pinning the ordering inside `web_subpages`: a
    /// sandbox iframe request for an HTML sub-path MUST hit the sandbox
    /// branch, not the top-level-document shell-render branch, even if a
    /// future reorder moves the shell block earlier.
    ///
    /// We cannot exercise the full sandbox pipeline in a unit test
    /// (requires a real contract state in the cache), but we can
    /// assert the predicate-level invariant — `should_serve_shell_for_subpage`
    /// returns false for any sandbox request — and check the source
    /// ordering via byte-offset comparison so that a reorder is caught
    /// mechanically.
    #[test]
    fn web_subpages_sandbox_branch_runs_before_shell_branch() {
        let src = include_str!("client_api.rs");
        // The sandbox short-circuit must appear before the
        // top-level-document shell render inside `web_subpages`. Both
        // markers are unique to that function.
        let sandbox_idx = src
            .find("if is_sandbox && is_html_page(&last_path) {")
            .expect("sandbox short-circuit marker present in web_subpages");
        let shell_idx = src
            .find("should_serve_shell_for_subpage(is_sandbox")
            .expect("subpage shell-render marker present in web_subpages");
        assert!(
            sandbox_idx < shell_idx,
            "sandbox branch must run before the top-level-document shell render: \
             reordering would break sandbox iframe sub-page loads"
        );

        // Predicate-level invariant: sandbox requests are never
        // served the shell-render branch regardless of other inputs.
        assert!(!should_serve_shell_for_subpage(true, "page2", "document"));
        assert!(!should_serve_shell_for_subpage(true, "news/", "document"));
        assert!(!should_serve_shell_for_subpage(
            true,
            "index.html",
            "iframe"
        ));
    }

    #[test]
    fn sandbox_csp_adapts_to_remote_host_origin() {
        // When the gateway is accessed over the LAN, the Host header gives
        // the LAN address; the CSP must still match rather than being
        // pinned to localhost.
        let csp = sandbox_csp_for_origin("http://192.168.1.42:7509");
        assert!(csp.contains("http://192.168.1.42:7509"));
        assert!(!csp.contains("127.0.0.1"));
    }

    fn hdrs(pairs: &[(&str, &str)]) -> axum::http::HeaderMap {
        let mut h = axum::http::HeaderMap::new();
        for (k, v) in pairs {
            h.insert(
                axum::http::HeaderName::from_bytes(k.as_bytes()).unwrap(),
                axum::http::HeaderValue::from_str(v).unwrap(),
            );
        }
        h
    }

    /// Regression for the live-deploy bug: behind a TLS-terminating reverse
    /// proxy the browser's origin is `https://<public-host>`, but the sandbox
    /// CSP origin was hardcoded to `http://<Host>` — so the CSP blocked the
    /// webapp's own `https://` assets and the app never loaded. The origin must
    /// honor `X-Forwarded-Proto: https`.
    #[test]
    fn sandbox_origin_honors_forwarded_https_scheme() {
        let origin = sandbox_origin_from_headers(&hdrs(&[
            ("host", "127.0.0.1:7509"),
            ("x-forwarded-proto", "https"),
            ("x-forwarded-host", "localhost:8443"),
        ]));
        // https scheme + the public host the browser actually used.
        assert_eq!(origin, "https://localhost:8443");
        // And the resulting CSP allows that exact (https) origin.
        let csp = sandbox_csp_for_origin(&origin);
        assert!(csp.contains("https://localhost:8443"));
        assert!(!csp.contains("http://localhost:8443"));
    }

    /// A proxy that preserves Host (e.g. Caddy) needs no `X-Forwarded-Host`:
    /// the scheme still upgrades from `X-Forwarded-Proto`.
    #[test]
    fn sandbox_origin_forwarded_proto_without_forwarded_host_uses_host() {
        let origin = sandbox_origin_from_headers(&hdrs(&[
            ("host", "try.example.org"),
            ("x-forwarded-proto", "https"),
        ]));
        assert_eq!(origin, "https://try.example.org");
    }

    /// A direct (no-proxy) connection is unchanged: `http://<Host>`.
    #[test]
    fn sandbox_origin_direct_connection_is_http_host() {
        assert_eq!(
            sandbox_origin_from_headers(&hdrs(&[("host", "127.0.0.1:7509")])),
            "http://127.0.0.1:7509"
        );
        // Explicit `X-Forwarded-Proto: http` must NOT upgrade to https.
        assert_eq!(
            sandbox_origin_from_headers(&hdrs(&[
                ("host", "127.0.0.1:7509"),
                ("x-forwarded-proto", "http"),
            ])),
            "http://127.0.0.1:7509"
        );
    }

    /// No host at all → `'self'` fallback (unchanged).
    #[test]
    fn sandbox_origin_no_host_falls_back_to_self() {
        assert_eq!(sandbox_origin_from_headers(&hdrs(&[])), "'self'");
    }

    /// Bracketed IPv6 literal hosts (`[::1]:7509`, `[::1]`) are invalid in CSP3
    /// host-source expressions across browsers; returning `'self'` avoids
    /// emitting an ignored source token without widening CSP to `http:`.
    #[test]
    fn sandbox_origin_bracketed_ipv6_falls_back_to_self() {
        for headers in [
            hdrs(&[("host", "[::1]:7509")]),
            hdrs(&[("host", "[::1]")]),
            hdrs(&[
                ("host", "127.0.0.1:7509"),
                ("x-forwarded-host", "[::1]:8443"),
            ]),
        ] {
            let origin = sandbox_origin_from_headers(&headers);
            assert_eq!(origin, "'self'");
            let csp = sandbox_csp_for_origin(&origin);
            assert!(csp.contains("'self'"), "{csp}");
            assert!(!csp.contains("[::1]"), "{csp}");
        }
    }

    /// Multi-proxy: comma-separated `X-Forwarded-Host`/`-Proto` must use the
    /// first (client-facing) entry, not the whole list (which is an invalid
    /// CSP origin that would re-break the app).
    #[test]
    fn sandbox_origin_uses_first_of_comma_separated_forwarded_values() {
        let origin = sandbox_origin_from_headers(&hdrs(&[
            ("host", "127.0.0.1:7509"),
            ("x-forwarded-proto", "https, http"),
            ("x-forwarded-host", "public.example, proxy.internal"),
        ]));
        assert_eq!(origin, "https://public.example");
    }

    /// Regression for #5323: every HTML document served under a contract key
    /// must be `Cache-Control: no-store`, while assets and the no-trailing-slash
    /// 308 keep their caching untouched.
    ///
    /// Drives the REAL composed router rather than a handler, because the bug
    /// is about the route tree: HTML leaves through several unrelated pipelines
    /// (shell page, sandboxed HTML, raw HTML through `ServeFile`), and a header
    /// wired into only some of them would pass a handler-level test while the
    /// rest stayed cacheable. The asset cases pin the other half: a `no-store`
    /// there would cancel web.freenet.org's immutable caching of hashed assets.
    /// Each case asserts a 200 and a body only its pipeline produces, so an
    /// early error response (which carries `no-store` of its own) cannot stand
    /// in for the success path it was meant to exercise.
    #[tokio::test]
    async fn contract_html_is_served_no_store_and_assets_are_not() {
        use axum::body::{Body, to_bytes};
        use axum::http::{
            Method, Request, StatusCode,
            header::{CACHE_CONTROL, LAST_MODIFIED},
        };
        use freenet_stdlib::client_api::{ClientRequest, ContractRequest, ContractResponse};
        use freenet_stdlib::prelude::{
            ContractCode, ContractContainer, ContractWasmAPIVersion, Parameters, WrappedContract,
            WrappedState,
        };
        use tower::ServiceExt;

        // A real packed bundle, so the stub node's GetResponse unpacks into the
        // cache and each pipeline serves an actual file.
        let mut archive = tar::Builder::new(std::io::Cursor::new(Vec::new()));
        for (name, body) in [
            ("index.html", &b"<html><body>root-5323</body></html>"[..]),
            ("page.html", b"<html><body>page-5323</body></html>"),
            ("app.js", b"fetch(\"/./assets/app.wasm\");"),
            ("style.css", b"body { color: red; }"),
        ] {
            let mut header = tar::Header::new_gnu();
            header.set_size(body.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            archive.append_data(&mut header, name, body).unwrap();
        }
        let state = WrappedState::new(
            super::super::app_packaging::WebApp::from_data(Vec::new(), archive)
                .unwrap()
                .pack()
                .unwrap(),
        );
        // Unique code ⇒ unique key, so process-global cache state left by other
        // tests cannot reach this one.
        let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(ContractCode::from(b"issue-5323-no-store".to_vec())),
            Parameters::from(vec![]),
        )));
        let key = contract.key().id().to_string();

        let cache_root = tempfile::tempdir().unwrap();
        let (mut api, router) = HttpClientApi::as_router_with_origin_contracts(
            &"127.0.0.1:0".parse().unwrap(),
            Arc::new(DashMap::new()),
            crate::contract::user_input::pending_prompts(),
            cache_root.path().to_path_buf(),
        );

        // Stub node: assigns client ids and answers every GET with the bundle.
        // A send to a handler that has already given up is ignored rather than
        // panicking here: the panic would be swallowed with this task, and the
        // handler's own request then fails with a clearer message.
        let node = tokio::spawn(async move {
            let mut clients = HashMap::new();
            while let Some(msg) = api.proxy_server_request.recv().await {
                match msg {
                    ClientConnection::NewConnection { callbacks, .. } => {
                        let id = ClientId::next();
                        if callbacks.try_send(HostCallbackResult::NewId { id }).is_ok() {
                            clients.insert(id, callbacks);
                        }
                    }
                    ClientConnection::Request { client_id, req, .. } => {
                        let Some(callbacks) = clients.get(&client_id) else {
                            continue;
                        };
                        if let ClientRequest::ContractOp(ContractRequest::Get { .. }) = *req {
                            let _sent = callbacks
                                .try_send(HostCallbackResult::Result {
                                    id: client_id,
                                    result: Ok(HostResponse::ContractResponse(
                                        ContractResponse::GetResponse {
                                            key: contract.key(),
                                            contract: Some(contract.clone()),
                                            state: state.clone(),
                                        },
                                    )),
                                    delegate_origin: None,
                                })
                                .is_ok();
                        }
                    }
                }
            }
        });

        let request = |method: Method, uri: String, fetch_dest: Option<&'static str>| {
            let router = router.clone();
            async move {
                // A browser always sends Host; the shell refuses one that
                // does not name this node.
                let mut req = Request::builder()
                    .method(method)
                    .uri(&uri)
                    .header("host", "127.0.0.1:7509");
                if let Some(dest) = fetch_dest {
                    req = req.header("sec-fetch-dest", dest);
                }
                tokio::time::timeout(
                    std::time::Duration::from_secs(30),
                    router.oneshot(req.body(Body::empty()).unwrap()),
                )
                .await
                .unwrap_or_else(|_| panic!("{uri} hung"))
                .unwrap()
            }
        };
        let get = |uri: String, fetch_dest| request(Method::GET, uri, fetch_dest);
        let cache_control = |resp: &axum::response::Response| {
            resp.headers()
                .get(CACHE_CONTROL)
                .map(|v| v.to_str().unwrap().to_string())
        };

        for prefix in ["v1", "v2"] {
            let base = format!("/{prefix}/contract/web/{key}");
            // The shell is listed first: it is what populates the cache, as in a
            // real browser session.
            const NO_STORE: Option<&str> = Some("no-store");
            // The last column records whether the response carries
            // `Last-Modified`, which in practice is what makes browsers treat a
            // response as heuristically cacheable. It pins the premises the scoping rests on: the JS
            // rewrite branch has none (so leaving it alone is safe), and
            // `ServeFile` assets do (the exposure #5888 tracks). It also tells
            // the raw-HTML row apart from the sandbox rows, which serve the
            // same body.
            for (pipeline, uri, fetch_dest, expected_body, expected_cache_control, last_modified) in [
                (
                    "shell page",
                    format!("{base}/"),
                    None,
                    "__sandbox=1".to_string(),
                    NO_STORE,
                    false,
                ),
                (
                    "deep-link shell page",
                    format!("{base}/page.html"),
                    Some("document"),
                    "__sandbox=1".to_string(),
                    NO_STORE,
                    false,
                ),
                (
                    "sandboxed contract HTML",
                    format!("{base}/?__sandbox=1"),
                    Some("iframe"),
                    "root-5323".to_string(),
                    NO_STORE,
                    false,
                ),
                (
                    "sandboxed sub-page HTML",
                    format!("{base}/page.html?__sandbox=1"),
                    Some("iframe"),
                    "page-5323".to_string(),
                    NO_STORE,
                    false,
                ),
                (
                    // An app framing its own HTML without `__sandbox`: served
                    // raw by `ServeFile`, which adds `Last-Modified`, so it is
                    // the most cacheable HTML of all without the layer.
                    "raw HTML through ServeFile",
                    format!("{base}/page.html"),
                    Some("iframe"),
                    "page-5323".to_string(),
                    NO_STORE,
                    true,
                ),
                (
                    "JS rewrite branch",
                    format!("{base}/app.js"),
                    Some("script"),
                    format!("\"{base}/assets/app.wasm\""),
                    None,
                    false,
                ),
                (
                    "ServeFile asset",
                    format!("{base}/style.css"),
                    Some("style"),
                    "color: red".to_string(),
                    None,
                    true,
                ),
            ] {
                let resp = get(uri.clone(), fetch_dest).await;
                let status = resp.status();
                let header = cache_control(&resp);
                let has_last_modified = resp.headers().contains_key(LAST_MODIFIED);
                let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
                let body = String::from_utf8_lossy(&body);
                assert_eq!(
                    status,
                    StatusCode::OK,
                    "{pipeline} ({uri}) must succeed, or this is not testing its \
                     success pipeline; body: {body}"
                );
                assert!(
                    body.contains(&expected_body),
                    "{uri} must be served by the {pipeline} pipeline \
                     (expected {expected_body:?}); got: {body}"
                );
                assert_eq!(
                    header.as_deref(),
                    expected_cache_control,
                    "{pipeline} ({uri}): HTML must be `Cache-Control: no-store`, or \
                     a browser that has it open keeps running the old bundle after \
                     a republish (#5323); assets must be left alone"
                );
                assert_eq!(
                    has_last_modified, last_modified,
                    "{pipeline} ({uri}): unexpected presence of Last-Modified"
                );
            }

            // HEAD is served by the same `get` route, so it is covered too.
            let uri = format!("{base}/page.html?__sandbox=1");
            let resp = request(Method::HEAD, uri.clone(), Some("iframe")).await;
            assert_eq!(resp.status(), StatusCode::OK, "HEAD {uri}");
            assert_eq!(cache_control(&resp).as_deref(), Some("no-store"));

            // A sandbox URL loaded as a top-level document is answered with a
            // 303 to the shell. It carries no HTML, so the layer leaves it
            // alone, which is fine: a 303 is not cacheable by default.
            let resp = get(format!("{base}/?__sandbox=1"), Some("document")).await;
            assert_eq!(resp.status(), StatusCode::SEE_OTHER, "{base}/?__sandbox=1");
            assert_eq!(cache_control(&resp), None);

            // The redirect carries no contract content and was made a 308 so the
            // browser can cache it (#4019). It is outside the layer, and untyped
            // besides, so this pins the result rather than the routing.
            let resp = get(base.clone(), None).await;
            assert_eq!(resp.status(), StatusCode::PERMANENT_REDIRECT, "{base}");
            assert_eq!(
                cache_control(&resp),
                None,
                "the no-trailing-slash redirect {base} must stay cacheable"
            );
        }

        // Routes outside the contract subtree keep their own cache policy. The
        // notification worker is deliberately cacheable. The homepage used to be
        // the case that caught the layer being widened to the whole router. It
        // now sends `no-store` itself (`dashboard_html_response`), as the node's
        // other pages do, so widening the layer would no longer change them;
        // `no_store_html`'s own test pins that it wraps only its routes.
        // (Whether the 404 fallback is wrapped depends on merge order here, so
        // `no_store_html`'s own test pins that.)
        let resp = get("/freenet-notify-sw.js".to_string(), None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(cache_control(&resp).as_deref(), Some("max-age=3600"));
        for (uri, expected) in [("/", Some("no-store")), ("/v1/version", None)] {
            let resp = get(uri.to_string(), None).await;
            assert_eq!(resp.status(), StatusCode::OK, "{uri}");
            assert_eq!(cache_control(&resp).as_deref(), expected, "{uri}");
        }

        node.abort();
    }

    /// `no_store_html` must replace a cacheable header a handler set on HTML
    /// (including XHTML), leave non-HTML responses alone, wrap only the routes
    /// it was given, and leave the sub-router's fallback alone (a merged
    /// fallback can become the whole node's 404). The fallback is HTML so that
    /// wrapping it would actually show.
    #[tokio::test]
    async fn no_store_html_overrides_only_html_and_wraps_only_its_routes() {
        use axum::http::{Request, StatusCode, header::CACHE_CONTROL, header::CONTENT_TYPE};
        use axum::routing::get;
        use tower::ServiceExt;

        let html = || async {
            (
                [
                    (CONTENT_TYPE, "Text/HTML; charset=utf-8"),
                    (CACHE_CONTROL, "max-age=3600"),
                ],
                "<p>",
            )
        };
        let xhtml = || async {
            (
                [
                    (CONTENT_TYPE, "application/xhtml+xml"),
                    (CACHE_CONTROL, "max-age=3600"),
                ],
                "<p/>",
            )
        };
        let css = || async {
            (
                [(CONTENT_TYPE, "text/css"), (CACHE_CONTROL, "max-age=3600")],
                "p {}",
            )
        };
        let router: Router = Router::new()
            .merge(no_store_html(
                Router::new()
                    .route("/inside.html", get(html))
                    .route("/inside.xhtml", get(xhtml))
                    .route("/inside.css", get(css))
                    .fallback(html),
            ))
            .route("/outside.html", get(html));

        for (uri, status, expected) in [
            ("/inside.html", StatusCode::OK, Some("no-store")),
            ("/inside.xhtml", StatusCode::OK, Some("no-store")),
            ("/inside.css", StatusCode::OK, Some("max-age=3600")),
            ("/outside.html", StatusCode::OK, Some("max-age=3600")),
            ("/missing", StatusCode::OK, Some("max-age=3600")),
        ] {
            let resp = router
                .clone()
                .oneshot(
                    Request::builder()
                        .uri(uri)
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), status, "{uri}");
            assert_eq!(
                resp.headers()
                    .get(CACHE_CONTROL)
                    .map(|v| v.to_str().unwrap()),
                expected,
                "{uri}"
            );
        }
    }

    #[tokio::test]
    async fn origin_contracts_not_populated_when_contract_get_fails() {
        use axum::http::{Request, StatusCode};
        use freenet_stdlib::client_api::{ContractRequest, ContractResponse};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tower::ServiceExt;

        let missing_key = valid_contract_key_b58();
        let origin_contracts: OriginContractMap = Arc::new(DashMap::new());
        let gets_seen = Arc::new(AtomicUsize::new(0));
        let cache_root = tempfile::tempdir().unwrap();
        let (mut api, router) = HttpClientApi::as_router_with_origin_contracts(
            &"127.0.0.1:0".parse().unwrap(),
            origin_contracts.clone(),
            crate::contract::user_input::pending_prompts(),
            cache_root.path().to_path_buf(),
        );

        let gets_seen_node = gets_seen.clone();
        let node = tokio::spawn(async move {
            let mut clients = HashMap::new();
            while let Some(msg) = api.proxy_server_request.recv().await {
                match msg {
                    ClientConnection::NewConnection {
                        callbacks,
                        assigned_token,
                        ..
                    } => {
                        let id = ClientId::next();
                        if let Some((tok, contract)) = assigned_token {
                            insert_origin_contract(
                                &api.origin_contracts,
                                tok,
                                OriginContract::new(contract, id),
                            );
                        }
                        if callbacks.try_send(HostCallbackResult::NewId { id }).is_ok() {
                            clients.insert(id, callbacks);
                        }
                    }
                    ClientConnection::Request { client_id, req, .. } => {
                        if let ClientRequest::ContractOp(ContractRequest::Get { key, .. }) = *req
                            && let Some(callbacks) = clients.get(&client_id)
                        {
                            gets_seen_node.fetch_add(1, Ordering::SeqCst);
                            let _sent = callbacks
                                .try_send(HostCallbackResult::Result {
                                    id: client_id,
                                    result: Ok(HostResponse::ContractResponse(
                                        ContractResponse::NotFound { instance_id: key },
                                    )),
                                    delegate_origin: None,
                                })
                                .is_ok();
                        }
                    }
                }
            }
        });

        let resp = router
            .oneshot(
                Request::builder()
                    .uri(format!("/v1/contract/web/{missing_key}/"))
                    .header("host", "localhost:7509")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        node.abort();

        assert_eq!(
            gets_seen.load(Ordering::SeqCst),
            1,
            "request must have reached contract_home and issued a GET"
        );
        assert_eq!(
            resp.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "ContractResponse::NotFound maps to 503"
        );
        assert!(
            origin_contracts.is_empty(),
            "failed contract GET must not leak tokens into origin_contracts (found {})",
            origin_contracts.len()
        );
    }

    /// Positive-path test: successful shell page loads (both v1 root `/` and v2
    /// deep-link document loads) must register the exact emitted bearer token
    /// in `origin_contracts` mapped to the contract's `ContractInstanceId`.
    #[tokio::test]
    async fn shell_page_get_registers_bearer_token_in_origin_contracts() {
        use axum::http::{Request, StatusCode, header::AUTHORIZATION};
        use freenet_stdlib::client_api::{ContractRequest, ContractResponse};
        use freenet_stdlib::prelude::{
            ContractCode, ContractContainer, ContractWasmAPIVersion, Parameters, WrappedContract,
            WrappedState,
        };
        use tower::ServiceExt;

        let mut tar_bytes = Vec::new();
        {
            let mut tar = tar::Builder::new(&mut tar_bytes);
            let html = b"<!doctype html><html><body>ok</body></html>";
            let mut hdr = tar::Header::new_gnu();
            hdr.set_size(html.len() as u64);
            hdr.set_mode(0o644);
            hdr.set_cksum();
            tar.append_data(&mut hdr, "index.html", &html[..]).unwrap();
            tar.finish().unwrap();
        }
        let mut xz_bytes = Vec::new();
        {
            use std::io::Write;
            let mut enc = xz2::write::XzEncoder::new(&mut xz_bytes, 1);
            enc.write_all(&tar_bytes).unwrap();
            enc.finish().unwrap();
        }
        let mut state_bytes = Vec::new();
        state_bytes.extend_from_slice(&(0u64).to_be_bytes()); // metadata len = 0
        state_bytes.extend_from_slice(&(xz_bytes.len() as u64).to_be_bytes());
        state_bytes.extend_from_slice(&xz_bytes);
        let state = WrappedState::new(state_bytes);

        let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(ContractCode::from(b"origin-contracts-happy-path".to_vec())),
            Parameters::from(vec![]),
        )));
        let expected_id = *contract.key().id();
        let key = expected_id.to_string();

        let origin_contracts: OriginContractMap = Arc::new(DashMap::new());
        let cache_root = tempfile::tempdir().unwrap();
        let (mut api, router) = HttpClientApi::as_router_with_origin_contracts(
            &"127.0.0.1:0".parse().unwrap(),
            origin_contracts.clone(),
            crate::contract::user_input::pending_prompts(),
            cache_root.path().to_path_buf(),
        );

        let node = tokio::spawn(async move {
            let mut clients = HashMap::new();
            while let Some(msg) = api.proxy_server_request.recv().await {
                match msg {
                    ClientConnection::NewConnection { callbacks, .. } => {
                        let id = ClientId::next();
                        if callbacks.try_send(HostCallbackResult::NewId { id }).is_ok() {
                            clients.insert(id, callbacks);
                        }
                    }
                    ClientConnection::Request { client_id, req, .. } => {
                        if let ClientRequest::ContractOp(ContractRequest::Get { .. }) = *req
                            && let Some(callbacks) = clients.get(&client_id)
                        {
                            let _sent = callbacks
                                .try_send(HostCallbackResult::Result {
                                    id: client_id,
                                    result: Ok(HostResponse::ContractResponse(
                                        ContractResponse::GetResponse {
                                            key: contract.key(),
                                            contract: Some(contract.clone()),
                                            state: state.clone(),
                                        },
                                    )),
                                    delegate_origin: None,
                                })
                                .is_ok();
                        }
                    }
                }
            }
        });

        for (uri, deep) in [
            (format!("/v1/contract/web/{key}/"), false),
            (format!("/v2/contract/web/{key}/page2"), true),
        ] {
            let mut req = Request::builder()
                .uri(&uri)
                .header("host", "localhost:7509");
            if deep {
                req = req.header("sec-fetch-dest", "document");
            }
            let resp = router
                .clone()
                .oneshot(req.body(axum::body::Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(
                resp.status(),
                StatusCode::OK,
                "shell load {uri} must succeed"
            );
            let auth = resp
                .headers()
                .get(AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .expect("shell response must carry Authorization header");
            let raw_token = auth
                .strip_prefix("Bearer ")
                .expect("Authorization must be Bearer token");
            let token = AuthToken::from(raw_token.to_string());
            let entry = origin_contracts
                .get(&token)
                .expect("issued bearer token must be registered in origin_contracts");
            assert_eq!(entry.contract_id, expected_id);
        }
        node.abort();
        assert_eq!(origin_contracts.len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn origin_contracts_bounded_and_evicts_least_recently_accessed() {
        let map: OriginContractMap = Arc::new(DashMap::new());
        let contract = ContractInstanceId::new([3u8; 32]);
        let t0 = Instant::now();
        let cap = 10usize;
        let mut tokens = Vec::new();

        for i in 0..cap as u64 {
            let tok = AuthToken::generate();
            let mut origin = OriginContract::new(contract, ClientId::next());
            origin.last_accessed = t0 + std::time::Duration::from_secs(i);
            insert_origin_contract_with_cap(&map, tok.clone(), origin, cap);
            tokens.push(tok);
        }
        assert_eq!(map.len(), cap);

        // Refresh the oldest inserted token (`tokens[0]`) as if a WebSocket
        // connection just authenticated with it. It must survive eviction while
        // the untouched second-oldest token (`tokens[1]`) is evicted instead.
        map.get_mut(&tokens[0]).unwrap().last_accessed = t0 + std::time::Duration::from_secs(100);

        for i in (cap as u64)..50 {
            let tok = AuthToken::generate();
            let mut origin = OriginContract::new(contract, ClientId::next());
            origin.last_accessed = t0 + std::time::Duration::from_secs(i);
            insert_origin_contract_with_cap(&map, tok.clone(), origin, cap);
            tokens.push(tok);
            assert!(
                map.len() <= cap,
                "origin_contracts exceeded cap {cap}: len={} at step {i}",
                map.len()
            );
        }

        assert!(
            map.contains_key(&tokens[0]),
            "refreshed token must survive LRU eviction"
        );
        assert!(
            !map.contains_key(&tokens[1]),
            "untouched older token must be evicted"
        );
        assert!(map.contains_key(tokens.last().unwrap()));
    }

    #[test]
    fn origin_contracts_concurrent_inserts_respect_hard_cap() {
        use std::sync::Barrier;

        const THREADS: usize = 32;
        const CAP: usize = 16;
        const PER_THREAD: usize = 32;

        let map: OriginContractMap = Arc::new(DashMap::new());
        let contract = ContractInstanceId::new([5u8; 32]);
        let barrier = Arc::new(Barrier::new(THREADS));

        std::thread::scope(|scope| {
            for _ in 0..THREADS {
                let map = map.clone();
                let barrier = barrier.clone();
                scope.spawn(move || {
                    barrier.wait();
                    for _ in 0..PER_THREAD {
                        let tok = AuthToken::generate();
                        let origin = OriginContract::new(contract, ClientId::next());
                        // `insert_origin_contract_with_cap` asserts `len <= CAP`
                        // under the stripe lock on every insert; calling
                        // `DashMap::len()` unlocked during concurrent
                        // remove+insert across shards is non-linearizable.
                        insert_origin_contract_with_cap(&map, tok, origin, CAP);
                    }
                });
            }
        });
        assert!(
            map.len() <= CAP,
            "origin_contracts exceeded hard cap {CAP}: {}",
            map.len()
        );
    }

    #[tokio::test]
    async fn dashboard_routes_in_router_set_anti_framing_headers() {
        use axum::http::{Request, StatusCode};
        use tower::ServiceExt;

        let origin_contracts: OriginContractMap = Arc::new(DashMap::new());
        let cache_root = tempfile::tempdir().unwrap();
        let (_api, router) = HttpClientApi::as_router_with_origin_contracts(
            &"127.0.0.1:0".parse().unwrap(),
            origin_contracts,
            crate::contract::user_input::pending_prompts(),
            cache_root.path().to_path_buf(),
        );

        for uri in [
            "/",
            "/peer/127.0.0.1:31337",
            "/routing",
            "/contract/4k8g1kL2bK3jH5mN7pQ9rS2tU4vW6xY8zA1bC3dE5fG7",
        ] {
            let resp = router
                .clone()
                .oneshot(
                    Request::builder()
                        .uri(uri)
                        .header("host", "localhost:7509")
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK, "dashboard {uri} must render");
            assert_eq!(
                resp.headers()
                    .get(axum::http::header::X_FRAME_OPTIONS)
                    .and_then(|v| v.to_str().ok()),
                Some("DENY"),
                "dashboard {uri} must set X-Frame-Options: DENY"
            );
            assert_eq!(
                resp.headers()
                    .get(axum::http::header::CONTENT_SECURITY_POLICY)
                    .and_then(|v| v.to_str().ok()),
                Some("frame-ancestors 'none'"),
                "dashboard {uri} must set CSP frame-ancestors 'none'"
            );
            assert_eq!(
                resp.headers()
                    .get(axum::http::header::X_CONTENT_TYPE_OPTIONS)
                    .and_then(|v| v.to_str().ok()),
                Some("nosniff"),
                "dashboard {uri} must set X-Content-Type-Options: nosniff"
            );
        }
    }

    #[test]
    fn shell_page_csp_forbids_framing() {
        assert!(
            SHELL_PAGE_CSP.contains("frame-ancestors 'none'"),
            "SHELL_PAGE_CSP must set frame-ancestors 'none': {SHELL_PAGE_CSP}"
        );
    }

    #[tokio::test]
    async fn http_client_api_send_drops_slow_reader_without_blocking() {
        use crate::client_events::ClientEventsProxy;
        use std::time::Duration;

        let (mut api, _router) = HttpClientApi::as_router(&"127.0.0.1:0".parse().unwrap());

        // 1. Slow reader whose bounded response queue fills up.
        let slow_id = ClientId::next();
        let (cb_tx, mut cb_rx) = mpsc::channel::<HostCallbackResult>(2);
        api.response_channels.insert(slow_id, cb_tx);

        for _ in 0..2 {
            tokio::time::timeout(
                Duration::from_secs(1),
                api.send(slow_id, Ok(HostResponse::Ok)),
            )
            .await
            .expect("send within capacity must not block")
            .expect("send must succeed");
            assert!(api.response_channels.contains_key(&slow_id));
        }

        // 3rd send hits a full queue: returns promptly without blocking and evicts client.
        tokio::time::timeout(
            Duration::from_secs(1),
            api.send(slow_id, Ok(HostResponse::Ok)),
        )
        .await
        .expect("full HTTP response queue must not block proxy send")
        .expect("evicting slow reader must not error proxy");
        assert!(
            !api.response_channels.contains_key(&slow_id),
            "slow HTTP client must be removed from response_channels on Full"
        );
        assert!(cb_rx.recv().await.is_some());
        assert!(cb_rx.recv().await.is_some());
        assert!(
            cb_rx.recv().await.is_none(),
            "evicted HTTP client receiver must observe closure after draining"
        );

        // 2. Closed receiver drops entry cleanly without erroring proxy.
        let closed_id = ClientId::next();
        let (closed_tx, closed_rx) = mpsc::channel::<HostCallbackResult>(2);
        drop(closed_rx);
        api.response_channels.insert(closed_id, closed_tx);
        api.send(closed_id, Ok(HostResponse::Ok))
            .await
            .expect("closed receiver must not error proxy");
        assert!(!api.response_channels.contains_key(&closed_id));

        // 3. Disconnect error removes the entry after delivering it.
        let disc_id = ClientId::next();
        let (disc_tx, mut disc_rx) = mpsc::channel::<HostCallbackResult>(2);
        api.response_channels.insert(disc_id, disc_tx);
        api.send(disc_id, Err(ErrorKind::Disconnect.into()))
            .await
            .expect("disconnect send must succeed");
        assert!(!api.response_channels.contains_key(&disc_id));
        assert!(disc_rx.recv().await.is_some());
        assert!(disc_rx.recv().await.is_none());
    }

    #[tokio::test]
    async fn http_client_api_recv_ignores_aborted_new_connection_without_error() {
        use crate::client_events::ClientEventsProxy;
        use std::time::Duration;

        let (mut api, _router) = HttpClientApi::as_router(&"127.0.0.1:0".parse().unwrap());
        let (tx, rx) = mpsc::channel(8);
        api.proxy_server_request = rx;

        // Send an aborted NewConnection whose receiver is already dropped.
        let (dead_tx, dead_rx) = mpsc::channel(4);
        drop(dead_rx);
        let evict_tok = tokio_util::sync::CancellationToken::new();
        tx.send(ClientConnection::NewConnection {
            callbacks: dead_tx,
            assigned_token: None,
            evict: Some(evict_tok.clone()),
        })
        .await
        .unwrap();

        // Followed by a valid connection + Disconnect request.
        let (live_tx, mut live_rx) = mpsc::channel(4);
        tx.send(ClientConnection::NewConnection {
            callbacks: live_tx,
            assigned_token: None,
            evict: None,
        })
        .await
        .unwrap();

        let client = async {
            let Some(HostCallbackResult::NewId { id }) = live_rx.recv().await else {
                panic!("live NewConnection must receive NewId");
            };
            tx.send(ClientConnection::Request {
                client_id: id,
                req: Box::new(ClientRequest::Disconnect { cause: None }),
                auth_token: None,
                origin_contract: None,
                connection_scope: crate::client_events::ConnectionScope::Local,
                user_context: None,
                api_version: Default::default(),
            })
            .await
            .unwrap();
        };

        let (res, ()) = tokio::join!(
            tokio::time::timeout(Duration::from_secs(2), api.recv()),
            client
        );
        let open_req = res
            .expect("recv must not hang after aborted NewConnection")
            .expect("aborted NewConnection must not return Err(NodeUnavailable)");
        assert!(matches!(
            *open_req.request,
            ClientRequest::Disconnect { .. }
        ));
        assert!(
            evict_tok.is_cancelled(),
            "aborted NewConnection must cancel its evict token"
        );
        assert!(
            api.response_channels.is_empty(),
            "neither aborted nor disconnected client should remain registered"
        );
    }

    #[tokio::test]
    async fn new_connection_reaps_response_channels_dropped_after_new_id() {
        use crate::client_events::ClientEventsProxy;
        use std::time::Duration;

        let (mut api, _router) = HttpClientApi::as_router(&"127.0.0.1:0".parse().unwrap());
        let (tx, rx) = mpsc::channel(16);
        api.proxy_server_request = rx;

        // Pre-existing live client L stays connected across client B's NewConnection.
        let (l_tx, mut l_rx) = mpsc::channel(4);
        tx.send(ClientConnection::NewConnection {
            callbacks: l_tx,
            assigned_token: None,
            evict: None,
        })
        .await
        .unwrap();

        // Client A receives NewId, then aborts/times out BEFORE creating
        // DisconnectOnDrop (dropping its receiver without sending Disconnect).
        let (a_tx, mut a_rx) = mpsc::channel(4);
        tx.send(ClientConnection::NewConnection {
            callbacks: a_tx,
            assigned_token: None,
            evict: None,
        })
        .await
        .unwrap();

        let (b_tx, mut b_rx) = mpsc::channel(4);
        let client = async {
            let Some(HostCallbackResult::NewId { id: id_l }) = l_rx.recv().await else {
                panic!("client L must receive NewId");
            };
            let Some(HostCallbackResult::NewId { id: id_a }) = a_rx.recv().await else {
                panic!("client A must receive NewId");
            };
            // Client A drops its callback receiver without sending Disconnect.
            drop(a_rx);

            // Client B connects and cleanly disconnects; processing B's
            // NewConnection must prune A's now-closed sender while keeping L.
            tx.send(ClientConnection::NewConnection {
                callbacks: b_tx,
                assigned_token: None,
                evict: None,
            })
            .await
            .unwrap();
            let Some(HostCallbackResult::NewId { id: id_b }) = b_rx.recv().await else {
                panic!("client B must receive NewId");
            };
            tx.send(ClientConnection::Request {
                client_id: id_b,
                req: Box::new(ClientRequest::Disconnect { cause: None }),
                auth_token: None,
                origin_contract: None,
                connection_scope: crate::client_events::ConnectionScope::Local,
                user_context: None,
                api_version: Default::default(),
            })
            .await
            .unwrap();
            (id_l, id_a)
        };

        let (res, (id_l, id_a)) = tokio::join!(
            tokio::time::timeout(Duration::from_secs(2), api.recv()),
            client
        );
        let open_req = res.expect("recv must not hang").expect("recv must succeed");
        assert!(matches!(
            *open_req.request,
            ClientRequest::Disconnect { .. }
        ));
        assert!(
            !api.response_channels.contains_key(&id_a),
            "client A's closed response channel must be pruned on subsequent NewConnection"
        );
        assert!(
            api.response_channels.contains_key(&id_l) && api.response_channels.len() == 1,
            "pre-existing live client L must survive retain on subsequent NewConnection"
        );
        drop(l_rx);
    }
}
