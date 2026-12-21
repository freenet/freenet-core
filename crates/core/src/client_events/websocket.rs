use std::{
    collections::{HashMap, HashSet},
    pin::Pin,
    sync::{Arc, Mutex as StdMutex, OnceLock},
    task::{Context, Poll},
    time::Duration,
};

/// Tracks auth tokens that have already been warned about to avoid log spam.
/// When a client repeatedly tries to use an invalid token (e.g., after node restart),
/// we only want to log the warning once per token rather than flooding the logs.
/// Holds a SHA-256 of each token, not the token: a revoked native app grant
/// token (#5264) lands here too, and is still a credential-shaped secret.
static WARNED_INVALID_TOKENS: OnceLock<StdMutex<HashSet<[u8; 32]>>> = OnceLock::new();

/// Maximum number of warned tokens to track before clearing the set.
/// This prevents unbounded memory growth if many invalid tokens are tried.
const MAX_WARNED_TOKENS: usize = 1000;

/// Special error message prefix that clients can detect to know they need to refresh
/// and get a new auth token. This is sent when a client connects with a stale token
/// that is no longer valid (e.g., after node restart).
pub const AUTH_TOKEN_INVALID_ERROR: &str = "AUTH_TOKEN_INVALID";

/// WebSocket application close code the node uses to tell the shell that the
/// presented auth token is stale (e.g. a node restart wiped the in-memory token
/// map). This is the shell's TRUSTED stale-token signal: it rides the close
/// frame of a socket the shell itself opened to the node, so — unlike the error
/// message BODY, which a contract's own `GetResponse` state could echo verbatim
/// — a sandboxed contract cannot forge it. The shell watches for exactly this
/// code on a server-initiated close to trigger an autonomous recovery reload
/// (see `shell_bridge.js`). 4401 is in the WebSocket private-use application
/// range (4000-4999) and deliberately mirrors HTTP 401 Unauthorized.
///
/// A hosted node at its active-user cap also closes a refused connection with
/// this code (#5773): the shell's reload then lands on the page gate, which
/// shows the busy page. See `server::client_api::hosted_admission`.
pub const AUTH_TOKEN_INVALID_CLOSE_CODE: u16 = 4401;

/// Error prefix sent before a [`AUTH_TOKEN_UNAVAILABLE_CLOSE_CODE`] close.
pub const AUTH_TOKEN_UNAVAILABLE_ERROR: &str = "AUTH_TOKEN_UNAVAILABLE";

/// WebSocket close code for a token the node could not check right now: it is
/// not a shell-page token, and the native app grant store (#5264) was not
/// available (the node is still starting, or a storage read failed). Unlike
/// [`AUTH_TOKEN_INVALID_CLOSE_CODE`] this does NOT mean the token is invalid,
/// so a native client must keep its durable grant token and retry later.
/// Mirrors HTTP 503.
pub const AUTH_TOKEN_UNAVAILABLE_CLOSE_CODE: u16 = 4503;

/// Error prefix sent before a [`AUTH_TOKEN_NOT_USABLE_HERE_CLOSE_CODE`] close.
pub const AUTH_TOKEN_NOT_USABLE_HERE_ERROR: &str = "AUTH_TOKEN_NOT_USABLE_HERE";

/// WebSocket close code for a token sent in the `Authorization` header that
/// this connection cannot use as a native app grant (#5264), so the grant
/// store is not consulted at all: the connection is not local, its `Host` is
/// not loopback, it carries forwarding headers, the node is hosted, or this
/// router serves no grants. Unlike [`AUTH_TOKEN_INVALID_CLOSE_CODE`] this says
/// nothing about the token itself: a native client must keep it. It can be
/// used only on a direct loopback connection to a node that serves grants. A
/// stale shell-page token (sent in the query string) still gets 4401. Mirrors
/// HTTP 403.
pub const AUTH_TOKEN_NOT_USABLE_HERE_CLOSE_CODE: u16 = 4403;

/// What the upgrade found out about the connection's auth token.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TokenCheck {
    /// No token, or a token that resolved to an app.
    Valid,
    /// A token that names nothing: stale shell-page token, revoked grant.
    Invalid,
    /// A token that could not be checked right now; see
    /// [`AUTH_TOKEN_UNAVAILABLE_CLOSE_CODE`].
    Unavailable,
    /// A header token this connection cannot use as a grant; see
    /// [`AUTH_TOKEN_NOT_USABLE_HERE_CLOSE_CODE`].
    NotUsableHere,
    /// A header token the grant store was asked about and does not hold
    /// (revoked, or never issued). Same close code as [`TokenCheck::Invalid`]
    /// (4401), with an explanation written for a native client.
    GrantNotFound,
}

/// Whether the native app grant lookup applies to an upgrade.
enum GrantGate {
    /// Look the token up in the grant store.
    Applies(AppGrantState),
    /// A header token that cannot be a grant here: the connection is not local,
    /// its `Host` is not loopback, it carries forwarding headers, the node is
    /// hosted, or this router serves no grants.
    NotHere,
    /// A token taken from the query string: never a grant (that is where the
    /// shell-page tokens travel).
    NoGrants,
}

/// The decision behind [`GrantGate`], without the state it carries, so it can
/// be tested on its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum GrantGateKind {
    Applies,
    NotHere,
    NoGrants,
}

/// Decide whether a token on an upgrade may be looked up as a native app
/// grant. Only a header token can be a grant. It is looked up only on a
/// non-hosted node that serves grants, for a local connection whose headers
/// pass [`upgrade_may_use_grant`]; any other header token is "not usable
/// here" (4403, keep the token), never "invalid" (4401, discard it).
struct GrantGateInputs {
    has_grant_state: bool,
    hosted: bool,
    token_from_header: bool,
    headers_allow_grant: bool,
    connection_scope: ConnectionScope,
}

fn grant_gate_kind(inputs: GrantGateInputs) -> GrantGateKind {
    let GrantGateInputs {
        has_grant_state,
        hosted,
        token_from_header,
        headers_allow_grant,
        connection_scope,
    } = inputs;
    if !token_from_header {
        return GrantGateKind::NoGrants;
    }
    if has_grant_state
        && !hosted
        && headers_allow_grant
        && connection_scope == ConnectionScope::Local
    {
        GrantGateKind::Applies
    } else {
        GrantGateKind::NotHere
    }
}

/// The outcome of a grant lookup. A store that could not be consulted must
/// stay [`TokenCheck::Unavailable`] (4503, retry), never become
/// [`TokenCheck::Invalid`] (4401), or a client would discard a valid token.
/// Returning the grant itself in `Ok` means only a found grant can open the
/// connection.
fn grant_outcome(lookup: GrantLookup) -> Result<LiveGrant, TokenCheck> {
    match lookup {
        GrantLookup::Granted(grant) => Ok(grant),
        GrantLookup::Unavailable => Err(TokenCheck::Unavailable),
        GrantLookup::NotFound => Err(TokenCheck::GrantNotFound),
    }
}

/// Interval for sending WebSocket ping frames to keep connection alive.
/// Idle TCP connections may be closed by the OS, browser, or intermediate
/// proxies after extended periods of inactivity. 30 seconds is a safe
/// interval that prevents most idle timeouts while not creating excessive
/// overhead.
const WEBSOCKET_PING_INTERVAL: Duration = Duration::from_secs(30);

/// How long a client may leave a ping unanswered, sending nothing else either,
/// before the node closes the connection (#5922).
///
/// Browsers and tungstenite clients answer pings by themselves while they are
/// reading, so this only ends connections whose client is gone, hung or
/// suspended. A client the OS suspended for longer reconnects when it resumes.
/// The deadline is checked when a ping is due, so the close comes up to one
/// [`WEBSOCKET_PING_INTERVAL`] later.
///
/// It is ten pings, not two or three, because of large uploads. Browsers send a
/// WebSocket message as one frame, a pong cannot be sent in the middle of a
/// frame, and the node sees nothing of a frame until all of it has arrived. A
/// client uploading a big contract over a slow link therefore looks idle until
/// it finishes. Five minutes, the same allowance [`WS_STREAM_TIMEOUT`] gives a
/// large response, lets the largest message the node accepts
/// ([`WEBSOCKET_MAX_MESSAGE_SIZE`]) through at about 3 Mbit/s.
///
/// A native client that is alive but stops taking responses for longer than the
/// deadline is closed too: `freenet-stdlib`'s request handler waits on a
/// response channel of capacity 1 and does not poll the socket meanwhile, so it
/// answers no pings.
const WEBSOCKET_CLIENT_IDLE_DEADLINE: Duration =
    Duration::from_secs(10 * WEBSOCKET_PING_INTERVAL.as_secs());

/// Most bytes one read syscall on a client WebSocket takes, and so the most
/// tungstenite zero-fills before each read attempt (see `configure_upgrade`).
/// 16 KiB holds any ordinary request in one read; larger frames just take more
/// reads into a buffer already reserved at their full length.
const WEBSOCKET_READ_BUFFER_SIZE: usize = 16 * 1024;

// Largest client WebSocket message, and frame, the node accepts (see
// `configure_upgrade`). Defined in the parent module so it is available
// without the `websocket` feature: the transport derives its stream-size cap
// from it.
use super::WEBSOCKET_MAX_MESSAGE_SIZE;

/// Per-client rate limiter for delegate operations.
///
/// Wraps `TrackedBackoff` to throttle clients that repeatedly send requests
/// for missing/failing delegates. Without this, a single misbehaving client
/// retrying at ~3 Hz can flood the event loop and cause "node not available"
/// errors for all clients. See #3305, #3332.
///
/// Tracking approach:
/// - On outgoing requests: checks for existing backoff and rejects immediately
///   if in backoff (returns the remaining duration so the caller can send an
///   error response without forwarding to the node or blocking the event loop),
///   deduplicating the rejection WARN to once per active backoff window.
/// - On incoming responses: extracts the delegate key from typed DelegateError
///   variants or from the originating `delegate_origin` metadata carried on
///   `HostCallbackResult::Result` for flattened errors, and records successes
///   from both `listeners.next()` (`ApplicationMessages`) and
///   `process_host_response`.
///
/// Two lanes (#5727). Registration failures (`RegisterError` or any failure on
/// a `RegisterDelegate` request) back off registrations; every other delegate
/// error backs off the other delegate operations. Since #5727 a network-mode
/// node answers a request to an unregistered delegate with
/// `DelegateError::Missing`, which arms the operations lane for that key. The
/// registration that fixes it must not be refused by that, while a registration
/// that itself keeps failing must still be throttled.
struct DelegateRateLimiter {
    /// Operations lane: armed by `Missing`, `MissingSecret`, and any
    /// non-registration delegate failure.
    backoff: TrackedBackoff<[u8; 32]>,
    /// Registration lane: armed by `RegisterError` and any failed
    /// `RegisterDelegate` request.
    register_backoff: TrackedBackoff<[u8; 32]>,
    /// Tracks `(lane, key)` pairs that have already emitted a `WARN` log during
    /// the current active backoff window so repeated in-window rejections log
    /// at `DEBUG`. Cleared on each new failure window, on success, and on
    /// expiry cleanup.
    warned_in_window: std::collections::HashSet<(BackoffLane, [u8; 32])>,
}

/// Which [`DelegateRateLimiter`] lane a request is checked against, or an error
/// is recorded into.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum BackoffLane {
    Registration,
    Operations,
}

impl BackoffLane {
    // Wildcards: `ApplicationMessages`, `UnregisterDelegate`, every other
    // error, and any future variant stay on the operations lane, which is the
    // pre-#5727 behaviour. Only registration is carved out.
    #[allow(clippy::wildcard_enum_match_arm)]
    fn for_request(req: &freenet_stdlib::client_api::DelegateRequest<'_>) -> Self {
        match req {
            freenet_stdlib::client_api::DelegateRequest::RegisterDelegate { .. } => {
                Self::Registration
            }
            _ => Self::Operations,
        }
    }

    #[allow(clippy::wildcard_enum_match_arm)]
    fn for_error(err: &DelegateError) -> Self {
        match err {
            DelegateError::RegisterError(_) => Self::Registration,
            _ => Self::Operations,
        }
    }
}

impl DelegateRateLimiter {
    fn new() -> Self {
        let config = ExponentialBackoff::new(
            Duration::from_millis(100), // base: 100ms after first failure
            Duration::from_secs(30),    // max: 30s cap
        );
        Self {
            backoff: TrackedBackoff::new(config.clone(), 64),
            register_backoff: TrackedBackoff::new(config, 64),
            warned_in_window: std::collections::HashSet::new(),
        }
    }

    /// Opportunistically evict idle entries whose backoff and grace period have
    /// elapsed, and drop stale in-window warning markers.
    fn cleanup_expired(&mut self) {
        self.backoff.cleanup_after_retry_grace();
        self.register_backoff.cleanup_after_retry_grace();
        let backoff = &self.backoff;
        let register_backoff = &self.register_backoff;
        self.warned_in_window.retain(|(lane, key)| match lane {
            BackoffLane::Operations => backoff.is_in_backoff(key),
            BackoffLane::Registration => register_backoff.is_in_backoff(key),
        });
    }

    /// Check if a delegate key is currently in backoff on `lane`.
    /// Returns the remaining backoff duration, or `None` if the request can proceed.
    fn check_backoff_in(&self, delegate_key: &[u8], lane: BackoffLane) -> Option<Duration> {
        let key = to_key_array(delegate_key)?;
        match lane {
            BackoffLane::Registration => self.register_backoff.remaining_backoff(&key),
            BackoffLane::Operations => self.backoff.remaining_backoff(&key),
        }
    }

    /// Returns `true` on the first rejection in the current active backoff
    /// window for `(delegate_key, lane)` so callers emit `WARN` once per
    /// window and `DEBUG` on subsequent in-window rejections.
    fn should_warn_backoff_rejection(&mut self, delegate_key: &[u8], lane: BackoffLane) -> bool {
        let Some(key) = to_key_array(delegate_key) else {
            return true;
        };
        if self.warned_in_window.len() >= 128 {
            self.cleanup_expired();
        }
        self.warned_in_window.insert((lane, key))
    }

    /// Emit `WARN` on the first rejection in the current active backoff window
    /// for `(delegate_key, lane)` and `DEBUG` on subsequent in-window
    /// rejections.
    fn log_backoff_rejection(
        &mut self,
        client_id: ClientId,
        delegate_key: &DelegateKey,
        lane: BackoffLane,
        remaining: Duration,
    ) {
        if self.should_warn_backoff_rejection(delegate_key.bytes(), lane) {
            tracing::warn!(
                %client_id,
                %delegate_key,
                backoff_ms = remaining.as_millis(),
                "Rejecting delegate request due to repeated failures (retry after backoff)"
            );
        } else {
            tracing::debug!(
                %client_id,
                %delegate_key,
                backoff_ms = remaining.as_millis(),
                "Rejecting delegate request due to repeated failures (repeated in backoff window)"
            );
        }
    }

    /// Record a delegate error for a specific key on `lane`.
    fn record_error_in(&mut self, delegate_key: &[u8], lane: BackoffLane) {
        self.cleanup_expired();
        if let Some(key) = to_key_array(delegate_key) {
            match lane {
                BackoffLane::Registration => self.register_backoff.record_failure(key),
                BackoffLane::Operations => self.backoff.record_failure(key),
            }
            self.warned_in_window.remove(&(lane, key));
        }
    }

    /// Operations-lane shorthand, kept for the existing backoff tests.
    #[cfg(test)]
    fn check_backoff(&self, delegate_key: &[u8]) -> Option<Duration> {
        self.check_backoff_in(delegate_key, BackoffLane::Operations)
    }

    /// Operations-lane shorthand, kept for the existing backoff tests.
    #[cfg(test)]
    fn record_error(&mut self, delegate_key: &[u8]) {
        self.record_error_in(delegate_key, BackoffLane::Operations);
    }

    #[cfg(test)]
    fn failure_count_in(&self, delegate_key: &[u8], lane: BackoffLane) -> u32 {
        let Some(key) = to_key_array(delegate_key) else {
            return 0;
        };
        match lane {
            BackoffLane::Registration => self.register_backoff.failure_count(&key),
            BackoffLane::Operations => self.backoff.failure_count(&key),
        }
    }

    /// Record a successful delegate response. Immediately clears active retry
    /// windows on both lanes while decaying the failure count by half so an
    /// intermittent-success client does not reset straight back to the base delay.
    fn record_success(&mut self, delegate_key: &[u8]) {
        self.cleanup_expired();
        if let Some(key) = to_key_array(delegate_key) {
            self.backoff.record_success_with_decay(&key);
            self.register_backoff.record_success_with_decay(&key);
            self.warned_in_window
                .remove(&(BackoffLane::Operations, key));
            self.warned_in_window
                .remove(&(BackoffLane::Registration, key));
        }
    }
}

/// Convert a delegate key byte slice to a fixed-size array, or `None` if wrong length.
fn to_key_array(key: &[u8]) -> Option<[u8; 32]> {
    key.try_into().ok()
}

/// Extract the delegate key bytes from a `DelegateError`, if available.
///
/// Most `DelegateError` variants carry a `DelegateKey`; `ExecutionError` and
/// `ForbiddenSecretAccess` do not, so we return `None` for those.
fn delegate_error_key(err: &DelegateError) -> Option<&[u8]> {
    match err {
        DelegateError::RegisterError(key) => Some(key.bytes()),
        DelegateError::Missing(key) => Some(key.bytes()),
        DelegateError::MissingSecret { key, .. } => Some(key.bytes()),
        DelegateError::ExecutionError(_) | DelegateError::ForbiddenSecretAccess(_) => None,
        // non_exhaustive: future variants without a key get no tracking
        _ => None,
    }
}

use axum::{
    Extension, Router,
    extract::{
        Query, WebSocketUpgrade,
        ws::{CloseFrame, Message, WebSocket},
    },
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
};
use freenet_stdlib::{
    client_api::{
        ClientRequest, ContractRequest, ContractResponse, DelegateError, ErrorKind, HostResponse,
        RequestError,
    },
    prelude::*,
};
use futures::{FutureExt, SinkExt, StreamExt, future::BoxFuture};
use headers::Header;
use serde::Deserialize;
use tokio::sync::mpsc;
use tokio_stream::StreamMap;
use zeroize::Zeroizing;

use crate::{
    client_events::AuthToken,
    server::{ApiVersion, ClientConnection, HostCallbackResult},
    util::{
        EncodingProtocol,
        backoff::{ExponentialBackoff, TrackedBackoff},
    },
};

use super::chunk_reassembly::{BoundedReassembly, ReassemblyBudget};
use super::client_peer::ClientPeer;
use super::{
    ClientError, ClientEventsProxy, ClientId, ConnectionScope, HostNotification, OpenRequest,
};
use crate::client_events::user_op_rate_limit::UserOpRateLimiter;
use crate::contract::delegate_capabilities::is_extension_origin;
use crate::server::client_api::OriginContractMap;
use crate::server::client_api::app_grants::{
    AppGrantState, GrantLookup, LiveGrant, LiveGrantGuard, redact_uri_for_log,
    upgrade_may_use_grant,
};
use crate::wasm_runtime::UserSecretContext;

/// Checks if a WebSocket Origin header value refers to localhost.
///
/// Delimiter-aware: rejects origins like `http://localhost.evil.com` by requiring
/// the hostname to be followed by `:`, `/`, or end-of-string.
///
/// Also reused by the permission-prompt endpoints
/// (`crates/core/src/server/client_api/permission_prompts.rs`) so the HTTP and
/// WS layers agree on what counts as a loopback Origin.
pub(crate) fn is_localhost_origin(origin: &str) -> bool {
    let prefixes = [
        "http://localhost:",
        "http://localhost/",
        "https://localhost:",
        "https://localhost/",
        "http://127.0.0.1:",
        "http://127.0.0.1/",
        "https://127.0.0.1:",
        "https://127.0.0.1/",
        "http://[::1]:",
        "http://[::1]/",
        "https://[::1]:",
        "https://[::1]/",
    ];
    let exact = [
        "http://localhost",
        "https://localhost",
        "http://127.0.0.1",
        "https://127.0.0.1",
        "http://[::1]",
        "https://[::1]",
    ];
    prefixes.iter().any(|p| origin.starts_with(p)) || exact.contains(&origin)
}

/// Returns `true` if the request's `Host` header is in the allowed set.
///
/// Reused by the permission-prompt endpoints (see [`crate::server::client_api`])
/// so HTTP and WS layers share the same Host allowlist check.
///
/// "Allowed" means the static allowlist, or a custom domain whose DNS mapping
/// is verified and cached (see [`crate::server::AllowedHosts`] and
/// `server::custom_domains`). This is the single chokepoint every Host-trust
/// decision goes through.
pub(crate) fn is_allowed_host(
    headers: &axum::http::HeaderMap,
    allowed_hosts: &crate::server::AllowedHosts,
) -> bool {
    let Some(host_header) = headers
        .get(axum::http::header::HOST)
        .and_then(|h| h.to_str().ok())
    else {
        return false;
    };
    allowed_hosts.contains(&host_header.to_lowercase())
}

/// Returns `true` if the request's `Host` header IP is acceptable for a
/// privileged WS upgrade **and** the `Origin` is a same-IP literal for it.
///
/// The Host IP qualifies on either of two branches:
///
/// 1. **Operator-configured CIDR** (`--allowed-source-cidrs` / config
///    `allowed-source-cidrs`), e.g. a Tailnet range.
/// 2. **Default LAN/private** (no operator config required): the Host IP
///    is private (RFC 1918 / loopback / link-local / IPv6 ULA, but **not**
///    the unspecified `0.0.0.0` / `::`).
///
/// On both branches the Origin must be an IP literal equal to the Host IP
/// (direct browser access, or the shell page served from that address).
/// `Origin: null` is **rejected** on both: it identifies no page, and the
/// node's own dApp iframe never needs it because the shell page opens the
/// real WebSocket on its behalf (its Origin is the node's own address).
///
/// This closes #3957 (LAN access works out of the box). The default-LAN
/// branch matches what
/// [`is_private_ip`](crate::server::is_private_ip) and the
/// `private_network_filter` accept for **source** IPs, modulo the
/// unspecified-address exclusion, so the HTTP and WS layers agree on
/// what counts as a trusted network position.
///
/// **Not covered by the default-LAN branch:** CGNAT (100.64/10),
/// public-unicast IPv4/IPv6, IPv6 GUA, and `0.0.0.0` / `::`. Tailnet,
/// CGNAT, and other non-private but operator-controlled ranges still
/// require `--allowed-source-cidrs` (see `host_header_ip_in_tailscale_cidr_allowed`).
///
/// An `Origin` that is a hostname (for example `https://example.com`) is
/// refused: only an IP literal matching the Host IP is accepted. No DNS
/// resolution happens at this layer; only string-parseable IP literals are
/// compared.
pub(crate) fn host_header_ip_in_cidrs(
    headers: &axum::http::HeaderMap,
    origin_str: &str,
    allowed_cidrs: &crate::server::AllowedSourceCidrs,
) -> bool {
    let Some(host_ip) = trusted_host_header_ip(headers, allowed_cidrs) else {
        return false;
    };
    origin_is_same_ip_literal(origin_str, host_ip)
}

/// Returns `true` if the request's `Host` header names this node: `localhost`
/// on any port (so an SSH tunnel or port map such as `localhost:8000`
/// qualifies), an entry in `allowed_hosts`, or an IP literal on either branch
/// of [`host_header_ip_in_cidrs`] (private/LAN, or inside
/// `allowed-source-cidrs`).
///
/// This is the Host half of the check without an Origin, for endpoints a
/// browser reaches by top-level navigation (which carries no `Origin`),
/// such as the contract shell page that issues an app-identity token. A
/// browser sets `Host` from the URL it loads, so a page can only produce one
/// of these values from an origin that is that value: `localhost:<port>` is
/// no broader than `127.0.0.1:<port>`. Any other name, including
/// `*.localhost`, is refused unless it is on the allowlist; names are never
/// resolved.
pub(crate) fn is_host_acceptable(
    headers: &axum::http::HeaderMap,
    allowed_hosts: &crate::server::AllowedHosts,
    allowed_cidrs: &crate::server::AllowedSourceCidrs,
) -> bool {
    is_localhost_host(headers)
        || is_allowed_host(headers, allowed_hosts)
        || trusted_host_header_ip(headers, allowed_cidrs).is_some()
}

/// Whether the `Host` header is `localhost` with an optional numeric port
/// (case-insensitive). `localhost.` and subdomains do not qualify.
fn is_localhost_host(headers: &axum::http::HeaderMap) -> bool {
    let Some(host) = headers
        .get(axum::http::header::HOST)
        .and_then(|h| h.to_str().ok())
    else {
        return false;
    };
    let name_len = host.find(':').unwrap_or(host.len());
    let (name, port) = host.split_at(name_len);
    name.eq_ignore_ascii_case("localhost") && (port.is_empty() || is_colon_port(port))
}

/// The `Host` header's IP (IPv4-mapped v6 normalized to v4) when it is inside
/// an operator-configured CIDR or qualifies for the default LAN/private
/// branch; `None` for a hostname, a malformed value, a missing header, or any
/// other IP.
fn trusted_host_header_ip(
    headers: &axum::http::HeaderMap,
    allowed_cidrs: &crate::server::AllowedSourceCidrs,
) -> Option<std::net::IpAddr> {
    let host_header = headers
        .get(axum::http::header::HOST)
        .and_then(|h| h.to_str().ok())?;
    let host_ip = normalize_mapped_v6(parse_host_header_ip(host_header)?);
    (allowed_cidrs.contains_ip(&host_ip) || is_default_lan_host_ip(&host_ip)).then_some(host_ip)
}

/// Whether a `Host` header IP qualifies for the default LAN/private path.
///
/// Stricter than [`is_private_ip`](crate::server::is_private_ip): rejects
/// the unspecified addresses (`0.0.0.0` / `::`). `is_private_ip` accepts
/// them for source-IP filter purposes (legitimate kernel-source values),
/// but no real browser legitimately sends `Host: 0.0.0.0` or `Host: [::]`,
/// and accepting them would widen the matchable-Host surface for no use
/// case.
fn is_default_lan_host_ip(ip: &std::net::IpAddr) -> bool {
    if ip.is_unspecified() {
        return false;
    }
    crate::server::is_private_ip(ip)
}

/// Origin gate shared by both branches of [`host_header_ip_in_cidrs`]:
/// requires the Origin to parse to an IP literal that matches the Host IP
/// after IPv4-mapped-v6 normalization. `Origin: null` and hostname Origins
/// are rejected.
fn origin_is_same_ip_literal(origin_str: &str, host_ip: std::net::IpAddr) -> bool {
    let Some(origin_host) = parse_origin_host(origin_str) else {
        return false;
    };
    let Ok(origin_ip) = origin_host.parse::<std::net::IpAddr>() else {
        return false;
    };
    normalize_mapped_v6(origin_ip) == host_ip
}

/// Extracts the IP part of a `Host` header value, handling `host:port`,
/// `[v6]`, and `[v6]:port`. Returns `None` on any deviation from these
/// forms, including bare unbracketed IPv6, malformed brackets, trailing
/// garbage, and non-numeric ports.
///
/// Strict parsing is deliberate: this function gates a security decision
/// (CIDR membership for WS upgrades), so any ambiguous input must fail
/// closed. RFC 7230 requires brackets for IPv6 in the Host header;
/// anything else is either a bug or an attempt to confuse the parser.
pub(crate) fn parse_host_header_ip(host_header: &str) -> Option<std::net::IpAddr> {
    let host = host_header.trim();
    // Bracketed IPv6 form: `[...]` or `[...]:port`. The content inside the
    // brackets must parse as IPv6 (not IPv4 — RFC 3986 forbids bracketed
    // v4). Anything after `]` must be either empty or a numeric port.
    if let Some(rest) = host.strip_prefix('[') {
        let end = rest.find(']')?;
        let inside = &rest[..end];
        let after = &rest[end + 1..];
        let v6: std::net::Ipv6Addr = inside.parse().ok()?;
        if !after.is_empty() && !is_colon_port(after) {
            return None;
        }
        return Some(std::net::IpAddr::V6(v6));
    }
    // Unbracketed: must be IPv4 or IPv4:port. Bare IPv6 without brackets
    // is non-conformant and rejected to avoid ambiguity with `host:port`
    // where the host is a multi-colon IPv6 literal.
    let (host_part, after) = host
        .rsplit_once(':')
        .map(|(h, p)| (h, Some(p)))
        .unwrap_or((host, None));
    let v4: std::net::Ipv4Addr = host_part.parse().ok()?;
    if let Some(port) = after
        && (port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()))
    {
        return None;
    }
    Some(std::net::IpAddr::V4(v4))
}

/// `true` when `s` looks like a `:port` suffix with an all-digit port body.
fn is_colon_port(s: &str) -> bool {
    let Some(rest) = s.strip_prefix(':') else {
        return false;
    };
    !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit())
}

/// Extracts the host part of an `Origin` header (e.g. `https://100.64.1.5:7509`
/// → `100.64.1.5`). Returns `None` for unparseable or scheme-less values so
/// `origin_is_same_ip_literal` falls through to reject.
///
/// We hand-roll a minimal parser rather than pull in `url`: browsers produce
/// `scheme://authority` for Origin, and we only need the authority's host-part.
/// Userinfo (`user@host`) in Origin is not sent by any real browser, but we
/// tolerate it by stripping the `user@` prefix.
fn parse_origin_host(origin: &str) -> Option<&str> {
    let after_scheme = origin.split_once("://").map(|(_, rest)| rest)?;
    // Strip path/query: Origin header is scheme://authority, but defence in
    // depth against a weird value like `http://host/extra`.
    let authority = after_scheme
        .split_once('/')
        .map(|(a, _)| a)
        .unwrap_or(after_scheme);
    // Strip userinfo.
    let host_and_port = authority
        .rsplit_once('@')
        .map(|(_, hp)| hp)
        .unwrap_or(authority);
    // Bracketed IPv6: `[::1]:port` or `[::1]`.
    if let Some(rest) = host_and_port.strip_prefix('[') {
        let end = rest.find(']')?;
        return Some(&rest[..end]);
    }
    // Strip trailing `:port` only when there's exactly one colon (IPv4/host).
    // Bare IPv6 without brackets is non-conformant in Origin and doesn't
    // occur in practice; fall through to `parse()` which will simply fail.
    Some(
        match host_and_port
            .as_bytes()
            .iter()
            .filter(|&&b| b == b':')
            .count()
        {
            0 | 1 => host_and_port
                .rsplit_once(':')
                .map(|(h, _)| h)
                .unwrap_or(host_and_port),
            _ => host_and_port,
        },
    )
}

fn normalize_mapped_v6(ip: std::net::IpAddr) -> std::net::IpAddr {
    match ip {
        std::net::IpAddr::V6(v6) => v6
            .to_ipv4_mapped()
            .map(std::net::IpAddr::V4)
            .unwrap_or(std::net::IpAddr::V6(v6)),
        v4 => v4,
    }
}

/// Checks if an error represents a client-side disconnect rather than a server error.
///
/// Client disconnects are expected behavior when clients timeout, crash, or close
/// connections without proper WebSocket close handshake. These should be logged
/// as warnings rather than errors since they don't indicate server problems.
fn is_client_disconnect_error(error: &anyhow::Error) -> bool {
    let error_msg = error.to_string().to_lowercase();

    // WebSocket protocol errors from tungstenite
    if error_msg.contains("connection reset without closing handshake")
        || error_msg.contains("connection closed without")
    {
        return true;
    }

    // IO errors indicating client-side disconnects
    if error_msg.contains("connection reset")
        || error_msg.contains("connection aborted")
        || error_msg.contains("broken pipe")
        || error_msg.contains("connection refused")
        || error_msg.contains("not connected")
        || error_msg.contains("websocket send timed out")
        || error_msg.contains("response channel closed")
        || error_msg.contains("client evicted as slow reader")
        || error_msg.contains("app grant revoked")
    {
        return true;
    }

    false
}

/// What every client connection shares: the queue to the node, and the node's
/// budget for unfinished chunked requests.
#[derive(Clone)]
struct WebSocketRequest(mpsc::Sender<ClientConnection>, ReassemblyBudget);

impl std::ops::Deref for WebSocketRequest {
    type Target = mpsc::Sender<ClientConnection>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

struct ResponseChannel {
    tx: mpsc::Sender<HostCallbackResult>,
    evict: Option<tokio_util::sync::CancellationToken>,
}

impl ResponseChannel {
    fn new(
        tx: mpsc::Sender<HostCallbackResult>,
        evict: Option<tokio_util::sync::CancellationToken>,
    ) -> Self {
        Self { tx, evict }
    }

    fn evict(self) {
        if let Some(tok) = self.evict {
            tok.cancel();
        }
    }
}

pub struct WebSocketProxy {
    proxy_server_request: mpsc::Receiver<ClientConnection>,
    response_channels: HashMap<ClientId, ResponseChannel>,
    /// Abort guard for the detached `axum::serve` server task(s) and the
    /// token-cleanup loop spawned by `serve_client_api_in_impl`. Held here so
    /// that when the node tears down its client-events task (which owns this
    /// proxy via the client combinator) those server tasks are aborted too,
    /// freeing the bound ports on shutdown. See issue #4401.
    ///
    /// `None` for proxies created directly via `create_router*` in tests, where
    /// no server task is spawned.
    server_aborts: Option<crate::util::AbortOnDrop>,
}

/// Channel capacity for WebSocket client connections to the node event loop.
///
/// This must be large enough to handle bursts of concurrent client connections
/// and requests without filling up. When this channel is full, new client
/// connections fail with `NodeUnavailable`, which cascades to ALL connecting
/// clients — not just the ones causing the load. See #3332.
///
/// Previous value of 10 was far too small: a single misbehaving client retrying
/// at 3 Hz could saturate it within seconds, causing all other clients to get
/// "node not available" errors.
const PARALLELISM: usize = 256;

impl WebSocketProxy {
    pub fn create_router(server_routing: Router) -> (Self, Router) {
        // Create a default empty origin contracts map
        let origin_contracts = Arc::new(crate::util::compact_dashmap());
        Self::create_router_with_origin_contracts(server_routing, origin_contracts)
    }

    pub fn create_router_with_origin_contracts(
        server_routing: Router,
        origin_contracts: OriginContractMap,
    ) -> (Self, Router) {
        let (proxy_request_sender, proxy_server_request) = mpsc::channel(PARALLELISM);

        let ws_request = WebSocketRequest(proxy_request_sender, ReassemblyBudget::for_host());

        // Each version route gets its own Extension<ApiVersion> via a nested router,
        // eliminating the need for per-version wrapper functions.
        let v1_route = Router::new()
            .route("/v1/contract/command", get(websocket_commands))
            .layer(Extension(ApiVersion::V1));
        let v2_route = Router::new()
            .route("/v2/contract/command", get(websocket_commands))
            .layer(Extension(ApiVersion::V2));

        let router = server_routing
            .merge(v1_route)
            .merge(v2_route)
            .layer(Extension(origin_contracts))
            .layer(Extension(ws_request))
            .layer(axum::middleware::from_fn(connection_info));

        (
            WebSocketProxy {
                proxy_server_request,
                response_channels: HashMap::new(),
                server_aborts: None,
            },
            router,
        )
    }

    /// Attach the abort guard for the detached server tasks so they are torn
    /// down when this proxy is dropped (issue #4401).
    pub(crate) fn with_server_aborts(mut self, aborts: crate::util::AbortOnDrop) -> Self {
        self.server_aborts = Some(aborts);
        self
    }

    /// Sets up a subscription notification channel and builds the `OpenRequest`.
    ///
    /// Returns `None` if the client has already disconnected or its bounded
    /// response queue is full (slow reader). Returning `None` instead of an
    /// error prevents transient disconnects or slow readers from killing
    /// `client_fn` (#3479).
    #[allow(clippy::too_many_arguments)]
    fn setup_subscription(
        &mut self,
        client_id: ClientId,
        key: String,
        req: Box<ClientRequest<'static>>,
        auth_token: Option<AuthToken>,
        origin_contract: Option<ContractInstanceId>,
        connection_scope: ConnectionScope,
        user_context: Option<UserSecretContext>,
    ) -> Option<OpenRequest<'static>> {
        let (tx, rx) =
            tokio::sync::mpsc::channel(crate::contract::SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        let ch = self.response_channels.get(&client_id)?;
        match ch.tx.try_send(HostCallbackResult::SubscriptionChannel {
            key,
            id: client_id,
            callback: rx,
        }) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_)) => {
                tracing::warn!(
                    %client_id,
                    "Dropping slow WebSocket client: response queue full during subscription setup"
                );
                if let Some(entry) = self.response_channels.remove(&client_id) {
                    entry.evict();
                }
                return None;
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                tracing::debug!(%client_id, "Client channel closed during subscription setup");
                self.response_channels.remove(&client_id);
                return None;
            }
        }
        Some(
            OpenRequest::new(client_id, req)
                .with_notification(tx)
                .with_token(auth_token)
                .with_origin_contract(origin_contract)
                .with_connection_scope(connection_scope)
                .with_user_context(user_context),
        )
    }

    async fn internal_proxy_recv(
        &mut self,
        msg: ClientConnection,
    ) -> Result<Option<OpenRequest<'_>>, ClientError> {
        match msg {
            ClientConnection::NewConnection {
                callbacks, evict, ..
            } => {
                let cli_id = ClientId::next();
                if callbacks
                    .try_send(HostCallbackResult::NewId { id: cli_id })
                    .is_err()
                {
                    if let Some(tok) = evict {
                        tok.cancel();
                    }
                    // Client disconnected before ID assignment -- normal under load (#3479).
                    tracing::debug!(
                        %cli_id,
                        "NewConnection callback closed or full -- client disconnected before ID assignment"
                    );
                    return Ok(None);
                }
                self.response_channels.retain(|_, ch| !ch.tx.is_closed());
                self.response_channels
                    .insert(cli_id, ResponseChannel::new(callbacks, evict));
                Ok(None)
            }
            ClientConnection::Request {
                connection_scope,
                client_id,
                req,
                auth_token,
                origin_contract,
                user_context,
                ..
            } => {
                // Extract a notification-channel label if this request needs one.
                // Contract subscriptions attach a channel so state updates flow
                // back to the client; a delegate `ApplicationMessages` request
                // attaches one so notification-driven delegate replies can be
                // routed back to this app (#3275). The label is display-only; the
                // callback receiver is what actually carries the messages.
                let sub_key: Option<String> = match &*req {
                    ClientRequest::ContractOp(ContractRequest::Subscribe { key, .. }) => {
                        Some(key.to_string())
                    }
                    ClientRequest::ContractOp(ContractRequest::Get {
                        key,
                        subscribe: true,
                        ..
                    }) => Some(key.to_string()),
                    ClientRequest::ContractOp(ContractRequest::Put {
                        contract,
                        subscribe: true,
                        ..
                    }) => Some(contract.key().id().to_string()),
                    // A delegate app-message request registers this app for
                    // notification-driven delegate replies (#3275): thread a
                    // notification channel so process_open_request can register
                    // it and so those replies reach this client's WS.
                    ClientRequest::DelegateOp(
                        freenet_stdlib::client_api::DelegateRequest::ApplicationMessages {
                            key,
                            ..
                        },
                    ) => Some(key.to_string()),
                    ClientRequest::DelegateOp(_)
                    | ClientRequest::ContractOp(_)
                    | ClientRequest::Disconnect { .. }
                    | ClientRequest::Authenticate { .. }
                    | ClientRequest::NodeQueries(_)
                    | ClientRequest::Close
                    | _ => None,
                };

                // A forwarded `Disconnect` is the client's last message and the
                // node never answers it, so `send()` (the only other place an
                // entry is removed) would never run: drop the response channel
                // here or it stays until the process exits. Always forward
                // `Disconnect` even if the client was already evicted, so
                // `ClientEventsCombinator` and `sweep_disconnected_client` clean
                // up node-side subscriptions and delegate registrations.
                let is_disconnect = matches!(&*req, ClientRequest::Disconnect { .. });
                if is_disconnect {
                    self.response_channels.remove(&client_id);
                } else if !self.response_channels.contains_key(&client_id) {
                    // Reject requests from clients that were already evicted
                    // (e.g. slow reader whose bounded queue filled) so they
                    // cannot keep injecting work whose responses cannot be
                    // delivered.
                    tracing::debug!(
                        %client_id,
                        "Dropping request from evicted or disconnected WebSocket client"
                    );
                    return Ok(None);
                }

                let open_req = if let Some(key) = sub_key {
                    tracing::debug!(%client_id, contract = %key, "setting up subscription channel");
                    match self.setup_subscription(
                        client_id,
                        key,
                        req,
                        auth_token,
                        origin_contract,
                        connection_scope,
                        user_context,
                    ) {
                        Some(r) => r,
                        None => return Ok(None),
                    }
                } else {
                    OpenRequest::new(client_id, req)
                        .with_token(auth_token)
                        .with_origin_contract(origin_contract)
                        .with_connection_scope(connection_scope)
                        .with_user_context(user_context)
                };
                Ok(Some(open_req))
            }
        }
    }
}

struct EncodingProtocolExt(EncodingProtocol);

impl headers::Header for EncodingProtocolExt {
    fn name() -> &'static axum::http::HeaderName {
        static HEADER: OnceLock<axum::http::HeaderName> = OnceLock::new();
        HEADER.get_or_init(|| axum::http::HeaderName::from_static("encoding-protocol"))
    }

    fn decode<'i, I>(values: &mut I) -> Result<Self, headers::Error>
    where
        Self: Sized,
        I: Iterator<Item = &'i axum::http::HeaderValue>,
    {
        values
            .next()
            .and_then(|val| match val.to_str().ok()? {
                "native" => Some(EncodingProtocolExt(EncodingProtocol::Native)),
                "flatbuffers" => Some(EncodingProtocolExt(EncodingProtocol::Flatbuffers)),
                _ => None,
            })
            .ok_or_else(headers::Error::invalid)
    }

    fn encode<E: Extend<axum::http::HeaderValue>>(&self, values: &mut E) {
        let header = match self.0 {
            EncodingProtocol::Native => axum::http::HeaderValue::from_static("native"),
            EncodingProtocol::Flatbuffers => axum::http::HeaderValue::from_static("flatbuffers"),
        };
        values.extend([header]);
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConnectionInfo {
    auth_token: Option<AuthToken>,
    encoding_protocol: Option<EncodingProtocol>,
    /// Accepted for backward compatibility but ignored — streaming is always enabled.
    #[allow(dead_code)]
    streaming: Option<bool>,
    /// Durable per-user token for hosted mode (P2 of #4381). This is a SEPARATE
    /// credential from `auth_token` (the per-app session token minted by the
    /// HTTP attestation flow): `auth_token` identifies which app-contract a
    /// connection is acting for, whereas `user_token` identifies WHICH USER's
    /// secret namespace the connection's delegate secret operations bind to.
    /// The browser shell page supplies it as the `userToken` query parameter on
    /// the WS upgrade URL (the P2-frontend follow-up mints/stores/presents it).
    /// It is honored ONLY when the node runs in hosted mode; otherwise it is
    /// ignored entirely and every connection stays single-user.
    ///
    /// Held in a [`Zeroizing`] buffer so the raw token bytes are wiped on drop
    /// rather than lingering in freed heap memory: the token is the master seed
    /// from which the per-user DEK derives (the derived DEK and plaintext
    /// secrets are already `Zeroizing`). `serde` deserializes the inner `String`
    /// and moves it into the wrapper, so the token never exists as a separate
    /// un-zeroized owned copy.
    user_token: Option<Zeroizing<String>>,
}

/// Decide a connection's per-user secret namespace from the hosted-mode flag
/// and the presented user token (P2 of #4381).
///
/// This is the security-critical gate, factored out of the `connection_info`
/// middleware so it can be unit-tested in isolation:
///
/// - hosted mode OFF => always `None` (token ignored entirely; single-user).
/// - hosted mode ON, non-empty token => `Some` context derived solely from the
///   token bytes.
/// - hosted mode ON, no token or empty token => `None`. This helper also serves
///   routes that need no token (the shell and other HTTP routes); the client
///   API refuses such a connection on a hosted node before the upgrade (see
///   `websocket_commands`).
///
/// `None` means [`crate::wasm_runtime::SecretScope::Local`] downstream. On a
/// hosted node no client-API connection reaches that scope, and with hosted
/// mode off the path is byte-for-byte the pre-#4381 behavior.
pub(crate) fn derive_user_context(
    hosted_mode: bool,
    user_token: Option<&str>,
) -> Option<UserSecretContext> {
    match (hosted_mode, user_token) {
        (true, Some(token)) if !token.is_empty() => {
            Some(UserSecretContext::from_token(token.as_bytes()))
        }
        // hosted on but no/empty token (the client API refuses such a
        // connection before this matters), or hosted off (token ignored).
        (true, _) | (false, _) => None,
    }
}

/// Outcome of the "should this connection's user token be honored?" gate.
///
/// Pure decision over `(hosted_mode, has_token, peer, xfp_https)`, factored
/// out of the `connection_info` middleware so the security property is provable
/// without standing up a WS stack (refuse-plaintext-token invariant of #4381).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UserTokenDecision {
    /// Honor the token: derive the per-user secret context from it.
    Honor,
    /// Hosted mode + a token were present, but the connection is not
    /// demonstrably secure (not a loopback source carrying
    /// `X-Forwarded-Proto: https`). Reject the upgrade rather than silently
    /// dropping the token — silently falling back to `Local` would put the user
    /// on the WRONG namespace under a public plaintext deployment.
    RejectInsecure,
    /// No per-user scoping (`SecretScope::Local`). Reached for the flag-off
    /// path and for `has_token == false`. On a node that is not hosted this is
    /// the normal single-user path. On a hosted node the client API refuses a
    /// connection with no token before the upgrade (`websocket_commands`), so
    /// only routes that need no token (the shell, other HTTP routes) see this
    /// outcome there.
    ///
    /// NOTE: an EMPTY token (`?userToken=` with no value) counts as no token.
    /// The CALL SITE passes `has_token = false` for it (matching
    /// `derive_user_context`'s empty-is-absent rule). This pure fn keys only on
    /// the `has_token` bool and never inspects token contents, so an empty
    /// token must NOT reach here as `has_token == true`, or it would be wrongly
    /// rejected as insecure.
    Local,
}

/// The security-critical gate: decide whether to honor a per-user `userToken`.
///
/// HONOR only when the connection is demonstrably secure, so an operator who
/// accidentally exposes a plaintext HTTP port to the internet — directly OR
/// through a reverse proxy — cannot leak the durable, node-independent token.
///
/// A loopback source proves only the proxy→node hop is local; the node
/// REQUIRES `X-Forwarded-Proto: https` (set by the TLS-terminating proxy) as
/// positive evidence the browser→proxy hop used TLS. Host is NOT used — it is
/// proxy-rewritable (e.g. nginx's default config rewrites `Host` to the
/// upstream `127.0.0.1:7509`), so it cannot grant trust.
///
/// 1. **source loopback + `X-Forwarded-Proto: https`** ⇒ `Honor`. Either a
///    same-host TLS-terminating reverse proxy (the intended hosted deployment,
///    e.g. Caddy — which sets XFP by default) attesting the browser→proxy hop
///    was TLS, or a local process forging the header — but a local process
///    already has full node access, so loopback is the trust boundary.
/// 2. **source loopback + NO `X-Forwarded-Proto: https`** (header missing or
///    `http`) ⇒ `RejectInsecure`. A direct plaintext connection — even
///    loopback — or a plaintext reverse proxy (nginx default, no XFP). Without
///    positive HTTPS evidence the token may have crossed the network in
///    cleartext, so it is refused: secure by default.
/// 3. **source non-loopback** (any XFP) ⇒ `RejectInsecure`. The token crossed
///    the network to reach the node directly; never honor it.
///
/// `X-Forwarded-Proto` is trusted **only** from a loopback source (branch 1
/// requires loopback). From an off-host source it is client-spoofable
/// (`curl -H 'X-Forwarded-Proto: https'`) and is never consulted (branch 3).
///
/// Decision table (only reached when hosted mode is on and a non-empty token is
/// present — see the call site's `has_token` non-empty check):
///
/// | source     | xfp_https | outcome          |
/// |------------|-----------|------------------|
/// | loopback   | true      | `Honor`          |
/// | loopback   | false     | `RejectInsecure` |
/// | non-loop   | any       | `RejectInsecure` |
/// | `None`     | any       | `RejectInsecure` |
///
/// "Loopback" here is [`ClientPeer::is_same_host`]. A missing peer (`None`) is
/// treated as insecure (fail closed): we cannot prove loopback, so we must not
/// honor the token. In production `ConnectInfo` always yields the peer address;
/// `None` only arises in unit tests that omit it.
pub(crate) fn decide_user_token(
    hosted_mode: bool,
    has_token: bool,
    peer: Option<ClientPeer>,
    xfp_https: bool,
) -> UserTokenDecision {
    // Flag off, or no token presented: no rejection here. This is the ONLY
    // path when hosted mode is off, so the whole invariant is hosted-gated and
    // the flag-off behavior is byte-for-byte unchanged. A hosted node's client
    // API refuses a tokenless connection separately (`websocket_commands`).
    if !hosted_mode || !has_token {
        return UserTokenDecision::Local;
    }

    // Hosted mode + a token: the source MUST be loopback. A non-loopback source
    // means the token reached the node directly over the network — never honor.
    // No peer: cannot prove loopback ⇒ fail closed.
    if !peer.is_some_and(|p| p.is_same_host()) {
        return UserTokenDecision::RejectInsecure;
    }

    // Source is loopback. The proxy→node hop is local, but that says nothing
    // about the browser→proxy hop. Require positive HTTPS evidence
    // (`X-Forwarded-Proto: https`, set by the TLS-terminating proxy) before
    // honoring the token; otherwise the token may have crossed the network in
    // cleartext (direct plaintext, or a plaintext proxy). `xfp_https` is
    // trusted here ONLY because we've already proven the source is loopback.
    if xfp_https {
        UserTokenDecision::Honor
    } else {
        UserTokenDecision::RejectInsecure
    }
}

/// Where the connection's auth token came from. Set by [`connection_info`].
#[derive(Clone, Debug)]
pub(crate) struct UpgradeTokenSource {
    /// The token came from the `Authorization: Bearer` header (as opposed to
    /// the `authToken` query parameter). A native app grant (#5264) is
    /// honoured only from the header.
    pub(crate) from_header: bool,
    /// The upgrade has a browser extension's `Origin` (#6861) and presented
    /// its token as the grant subprotocol; such an upgrade is opened only for
    /// a grant bound to that origin.
    pub(crate) extension: Option<ExtensionUpgrade>,
}

/// Prefix of the WebSocket subprotocol that carries a browser extension's
/// grant token (#6861): `freenet-grant.<token>`. A browser cannot set an
/// `Authorization` header on a WebSocket, but it can name subprotocols, and
/// the token (base58) is valid RFC 6455 subprotocol syntax.
pub(crate) const GRANT_SUBPROTOCOL_PREFIX: &str = "freenet-grant.";

/// Longest token accepted in the grant subprotocol. Issued tokens are 32
/// bytes in base58 (at most 44 characters).
const MAX_SUBPROTOCOL_TOKEN_LEN: usize = 128;

/// A WebSocket upgrade whose `Origin` is a browser extension's (#6861). Set by
/// [`connection_info`] only after it found exactly one well-formed grant
/// subprotocol and no other token; [`websocket_commands`] then opens the
/// connection only for a stored grant bound to exactly this origin.
///
/// `Debug` is redacted like [`AuthToken`]'s: the token is a credential.
#[derive(Clone)]
pub(crate) struct ExtensionUpgrade {
    origin: String,
    token: AuthToken,
}

impl ExtensionUpgrade {
    /// The grant subprotocol, as the node echoes it on success.
    fn protocol(&self) -> String {
        format!("{GRANT_SUBPROTOCOL_PREFIX}{}", self.token.as_str())
    }
}

impl std::fmt::Debug for ExtensionUpgrade {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExtensionUpgrade")
            .field("origin", &self.origin)
            .field("token", &"<redacted>")
            .finish()
    }
}

/// Read an extension upgrade's grant token from its subprotocols, or say why
/// the upgrade is refused. The token must arrive ONLY as the grant
/// subprotocol: a query-string token (where shell-page tokens travel) or an
/// `Authorization` header on an extension upgrade is refused, so an extension
/// can never present a shell-page token or a native client's grant.
fn extension_upgrade_from(
    headers: &axum::http::HeaderMap,
    origin: &str,
    query_token_present: bool,
) -> Result<ExtensionUpgrade, &'static str> {
    if query_token_present || headers.contains_key(axum::http::header::AUTHORIZATION) {
        return Err("a browser extension presents its grant only as the freenet-grant subprotocol");
    }
    let mut grants = headers
        .get_all(axum::http::header::SEC_WEBSOCKET_PROTOCOL)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .map(str::trim)
        .filter(|p| p.starts_with(GRANT_SUBPROTOCOL_PREFIX));
    let (Some(protocol), None) = (grants.next(), grants.next()) else {
        return Err("a browser extension needs exactly one freenet-grant subprotocol");
    };
    let token = &protocol[GRANT_SUBPROTOCOL_PREFIX.len()..];
    if token.is_empty()
        || token.len() > MAX_SUBPROTOCOL_TOKEN_LEN
        || !token.bytes().all(|b| b.is_ascii_alphanumeric())
    {
        return Err("malformed freenet-grant subprotocol");
    }
    Ok(ExtensionUpgrade {
        origin: origin.to_string(),
        token: AuthToken::from(token.to_string()),
    })
}

async fn connection_info(
    Query(ConnectionInfo {
        auth_token: auth_token_q,
        encoding_protocol,
        streaming: _,
        user_token: user_token_q,
    }): Query<ConnectionInfo>,
    Extension(allowed_hosts): Extension<crate::server::AllowedHosts>,
    Extension(allowed_source_cidrs): Extension<crate::server::AllowedSourceCidrs>,
    Extension(hosted_mode): Extension<crate::server::HostedMode>,
    mut req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    use headers::{
        HeaderMapExt,
        authorization::{Authorization, Bearer},
    };
    // tracing::info!(
    //     "headers: {:?}",
    //     req.headers()
    //         .iter()
    //         .flat_map(|(k, v)| v.to_str().ok().map(|v| format!("{k}: {v}")))
    //         .collect::<Vec<_>>()
    // );

    let encoding_protoc = match req.headers().typed_try_get::<EncodingProtocolExt>() {
        Ok(Some(protoc)) => protoc.0,
        Ok(None) => encoding_protocol.unwrap_or(EncodingProtocol::Flatbuffers),
        Err(_error) => {
            return (
                StatusCode::BAD_REQUEST,
                format!(
                    "Incorrect `{header}` header specification",
                    header = EncodingProtocolExt::name()
                ),
            )
                .into_response();
        }
    };

    // Whether the token arrived in the `Authorization` header rather than the
    // query string. A native app grant token (#5264) is honoured only from the
    // header, so it never has to appear in a URL (where proxies, the trace
    // layer and browser history would record it).
    let mut token_from_header = false;
    let auth_token = match req.headers().typed_try_get::<Authorization<Bearer>>() {
        Ok(Some(value)) => {
            token_from_header = true;
            Some(AuthToken::from(value.token().to_owned()))
        }
        Ok(None) => auth_token_q.clone(),
        Err(_error) => {
            return (
                StatusCode::BAD_REQUEST,
                format!(
                    "Incorrect Bearer `{header}` header specification",
                    header = Authorization::<Bearer>::name()
                ),
            )
                .into_response();
        }
    };

    // Check Origin header for WebSocket upgrades only.
    // This blocks cross-site WebSocket hijacking (evil.com connecting to our gateway)
    // while allowing both localhost and legitimate remote access.
    //
    // Only applied to WebSocket upgrade requests — regular HTTP requests (e.g., asset
    // loads from sandboxed iframes with Origin: null) must pass through without origin
    // validation, since iframe sub-resources legitimately have opaque origins.
    let is_ws_upgrade = req
        .headers()
        .get(axum::http::header::UPGRADE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));

    let mut extension_upgrade: Option<ExtensionUpgrade> = None;
    if is_ws_upgrade {
        if let Some(origin) = req.headers().get(axum::http::header::ORIGIN) {
            if let Ok(origin_str) = origin.to_str() {
                // A browser extension's origin (#6861) is never trusted by its
                // scheme: it goes on only with a grant subprotocol, and
                // `websocket_commands` opens it only for a stored grant bound
                // to exactly this origin. Checked before `is_origin_trusted`,
                // so no other policy (such as an allowed host) can admit an
                // extension without a grant.
                if is_extension_origin(origin_str) {
                    match extension_upgrade_from(req.headers(), origin_str, auth_token_q.is_some())
                    {
                        Ok(upgrade) => extension_upgrade = Some(upgrade),
                        Err(reason) => {
                            tracing::info!(
                                origin = origin_str,
                                reason,
                                "Rejected a browser extension WebSocket upgrade"
                            );
                            return (StatusCode::FORBIDDEN, reason).into_response();
                        }
                    }
                } else
                // A browser always sends `Origin` on a WebSocket handshake.
                // Accept only when the ORIGIN is trusted: a loopback origin
                // (any port; a local dev server is a local process that could
                // open the socket without a browser anyway), a same-IP literal
                // on a private/allowed-CIDR Host, or an origin whose authority
                // equals an allowed Host. The
                // shell page opens the real socket on behalf of the sandboxed
                // iframe, so the node's own UI never needs `Origin: null`,
                // and `null` is refused. Non-browser clients send no Origin and
                // are not affected. Same decision as the permission endpoints.
                if !crate::server::client_api::is_origin_trusted(
                    req.headers(),
                    origin_str,
                    Some(&allowed_hosts),
                    Some(&allowed_source_cidrs),
                ) {
                    let host_header = req
                        .headers()
                        .get(axum::http::header::HOST)
                        .and_then(|h| h.to_str().ok());
                    let forwarded_proto = req
                        .headers()
                        .get("x-forwarded-proto")
                        .and_then(|h| h.to_str().ok());
                    tracing::warn!(
                        origin = origin_str,
                        host = ?host_header,
                        forwarded_proto = ?forwarded_proto,
                        "Rejected WebSocket connection: Origin not trusted"
                    );
                    return (
                        StatusCode::FORBIDDEN,
                        "WebSocket connections from this origin are not allowed",
                    )
                        .into_response();
                }
            } else {
                return (StatusCode::BAD_REQUEST, "Invalid Origin header").into_response();
            }
        }
    }

    // Derive the per-connection user secret context (hosted mode, P2 of #4381),
    // gated by the refuse-plaintext-token secure-connection check below.
    //
    // SECURITY-CRITICAL boundary: this is the ONE place a `UserSecretContext` is
    // constructed. It happens here, at connection establishment, from the user
    // token presented on the upgrade request — never from a `ClientRequest`, a
    // delegate message, or anything reachable from WASM. Downstream the context
    // is immutable and travels with the connection.
    //
    // Token source: the `userToken` query parameter (canonical, supplied by the
    // browser shell page on the WS URL), OR an `X-Freenet-User-Token` header
    // which, if present, takes precedence (mirrors how a Bearer `auth_token`
    // header overrides its query form). The token is sensitive: we derive the
    // context and then drop the raw bytes — they are never stored or logged.
    // `hosted_mode` is a REQUIRED `Extension<HostedMode>` extractor (above), not
    // read tolerantly: it is a security-isolation flag, so a missing injection
    // must fail loud (500) rather than silently default to hosted-off. The single
    // bring-up choke point `server::serve_client_api_in_impl` injects it on both
    // router branches (loopback and LAN), so production always has it; a 500 here
    // means a misconfiguration to surface, not to paper over. A silent
    // default-to-false in a real hosted deployment that lost the injection would
    // disable per-user isolation (all users -> Local shared namespace ->
    // cross-user clobber) — for a security flag, fail-loud beats fail-silent.
    // Wrap the header value directly in `Zeroizing` (the `.to_str()` borrow into
    // the header buffer is a separate concern) so the only owned copy of the raw
    // token is wiped on drop. `user_token_q` is already `Zeroizing` from the
    // query deserialization, so neither branch leaves a plain un-zeroized copy.
    let user_token: Option<Zeroizing<String>> = req
        .headers()
        .get("x-freenet-user-token")
        .and_then(|v| v.to_str().ok())
        .map(|s| Zeroizing::new(s.to_owned()))
        .or(user_token_q);

    // REFUSE-PLAINTEXT-TOKEN invariant (#4381): a `userToken` is a durable,
    // node-independent, high-value credential that names a per-user secret
    // namespace. Honor it ONLY over a demonstrably secure connection, so an
    // operator who accidentally exposes a plaintext HTTP port to the internet —
    // directly OR through a reverse proxy — cannot leak it. "Secure" requires a
    // loopback source carrying `X-Forwarded-Proto: https` (positive evidence the
    // browser→proxy hop used TLS, set by the TLS-terminating proxy). See
    // `decide_user_token` for the full rationale and truth table.
    //
    // Peer: read from the request extensions (`ClientPeer::from_extensions`,
    // the `ConnectInfo` that `into_make_service_with_connect_info` injects for
    // every connection, the same plumbing `private_network_filter` extracts).
    // We read it from `req.extensions()` rather than as a typed extractor so a
    // missing ConnectInfo (only possible in unit tests that omit it) yields
    // `None` and fails CLOSED in the gate below, instead of 500-ing the request.
    //
    // Host is NOT consulted: a loopback source proves only the proxy→node hop is
    // local, and `Host` is proxy-rewritable (nginx's default rewrites it to the
    // upstream `127.0.0.1:7509`), so it cannot grant trust. The node requires
    // positive HTTPS evidence instead.
    //
    // `X-Forwarded-Proto` is trusted ONLY when the source is loopback; from any
    // off-host source it is client-spoofable, so `decide_user_token` consults it
    // only after the source is already proven loopback.
    let peer = ClientPeer::from_extensions(req.extensions());
    let xfp_https = req
        .headers()
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("https"));

    // Borrow the token as a `&str` for the gate and derivation. This does NOT
    // copy the token: it borrows out of the `Zeroizing<String>` buffer, which
    // still owns the bytes and wipes them on drop. `derive_user_context` keeps
    // its `Option<&str>` signature, so `from_token` receives byte-identical
    // input — the only change here is the owning container's zero-on-drop.
    let token_str: Option<&str> = user_token.as_deref().map(String::as_str);

    // `has_token` is a NON-EMPTY check, matching `derive_user_context`'s
    // empty-is-absent semantics: an empty `?userToken=` is treated as no token,
    // so it is never gated as insecure here. On a hosted node a client-API
    // connection with no token is then refused by `websocket_commands`; this
    // middleware also runs for the shell and other HTTP routes, which need no
    // token.
    let user_context = match decide_user_token(
        hosted_mode.0,
        token_str.is_some_and(|t| !t.is_empty()),
        peer,
        xfp_https,
    ) {
        UserTokenDecision::Honor => derive_user_context(hosted_mode.0, token_str),
        UserTokenDecision::Local => None,
        UserTokenDecision::RejectInsecure => {
            // Fail LOUD, not silent. Dropping the token and falling back to Local
            // would silently put the user on the WRONG (shared) namespace under a
            // public plaintext deployment; rejecting surfaces the misconfiguration
            // to the operator/user instead. Do not log the token (high-value
            // credential); log only the non-secret source IP and path.
            tracing::warn!(
                source_ip = ?peer.and_then(|p| p.ip()),
                xfp_https,
                request_path = %redact_uri_for_log(req.uri()),
                "Rejected hosted user token over an insecure connection \
                 (need a loopback source carrying X-Forwarded-Proto: https)"
            );
            return (
                StatusCode::FORBIDDEN,
                "hosted user token requires a secure (TLS/loopback) connection",
            )
                .into_response();
        }
    };

    // Do NOT log credentials. The auth token, the user token, and the full
    // request URI are all sensitive: the URI query string carries
    // `?auth_token=<raw>` and `?userToken=<raw>` verbatim, and the user token
    // is an especially high-value credential (durable, node-independent, names
    // a per-user secret namespace). Log only the URI PATH and non-secret
    // presence/derived flags. `?user_context` is safe — its `Debug` redacts the
    // dek_secret and prints only the non-secret user_id (or `None`).
    tracing::debug!(
        auth_token_present = auth_token.is_some(),
        hosted_mode = hosted_mode.0,
        ?user_context,
        request_path = %redact_uri_for_log(req.uri()),
        "connection_info middleware: resolved auth token, hosted-mode context, and encoding protocol",
    );
    // ATTESTED-ORIGIN scope (GHSA-824h-7x5x-wfmf). Classified HERE, from the
    // same kernel-observed `peer` the token gate above already reads, and
    // NOT inside `websocket_commands`'s `on_upgrade` closure — that closure has
    // no extractor and therefore no access to `ConnectInfo`, which is exactly
    // why the connection's scope has to be captured at this layer and carried
    // down as an extension (mirroring `user_context`).
    //
    // Fail closed: a missing `ConnectInfo` yields `Remote`, so a connection we
    // cannot prove local never receives an attested application identity.
    let connection_scope = ConnectionScope::from_peer(peer);
    // The client's address for the hosted admission's per-source limit (#5773),
    // read only where a cap is installed, so a node without one never parses
    // or warns about the header.
    if req
        .extensions()
        .get::<crate::server::client_api::hosted_admission::HostedAdmission>()
        .is_some()
    {
        let client_source =
            crate::server::client_api::hosted_admission::client_source(peer, req.headers());
        req.extensions_mut().insert(client_source);
    }
    req.extensions_mut().insert(encoding_protoc);
    // An extension upgrade carries its token only in `ExtensionUpgrade`
    // (and `extension_upgrade_from` refused any other token).
    let auth_token = if extension_upgrade.is_some() {
        None
    } else {
        auth_token
    };
    req.extensions_mut().insert(auth_token);
    req.extensions_mut().insert(UpgradeTokenSource {
        from_header: token_from_header,
        extension: extension_upgrade,
    });
    req.extensions_mut().insert(user_context);
    req.extensions_mut().insert(connection_scope);
    // `streaming` query parameter is accepted but ignored — streaming is now
    // always enabled for payloads exceeding CHUNK_THRESHOLD (512 KiB).

    next.run(req).await
}

#[allow(clippy::too_many_arguments)]
async fn websocket_commands(
    ws: WebSocketUpgrade,
    Extension(auth_token): Extension<Option<AuthToken>>,
    Extension(encoding_protoc): Extension<EncodingProtocol>,
    Extension(rs): Extension<WebSocketRequest>,
    Extension(origin_contracts): Extension<OriginContractMap>,
    Extension(api_version): Extension<ApiVersion>,
    // The per-connection user secret context derived in `connection_info`
    // (hosted mode). `None` outside hosted mode or when no user token was
    // presented. Owned and moved into the connection task below.
    Extension(user_context): Extension<Option<UserSecretContext>>,
    // Whether this connection is entitled to an attested application identity
    // (GHSA-824h-7x5x-wfmf), classified in `connection_info` from the
    // kernel-observed peer address. Moved into the connection task below and
    // fixed for the connection's lifetime, exactly like `user_context`.
    Extension(connection_scope): Extension<ConnectionScope>,
    // Per-node per-user operation rate limiter (#4561, P5 of #4381). Installed
    // as an `Extension` by `serve_client_api_in_impl` (the only path that has
    // the operator config). OPTIONAL: the standalone `create_router` test path
    // and `run_local_node` install no limiter, so absence ⇒ no op rate limiting.
    // This is safe because op rate limiting only ever fires for a connection
    // that carries a `UserSecretContext`, which only the hosted serve path
    // (which DOES install the limiter) ever derives.
    op_rate_limiter: Option<Extension<UserOpRateLimiter>>,
    // The node's secrets dir for stamping per-user last-activity markers
    // (#4561). OPTIONAL: only `serve_client_api_in_impl` installs it; the
    // standalone test paths install nothing, so absence ⇒ no activity stamping.
    activity_secrets_dir: Option<Extension<crate::server::ActivitySecretsDir>>,
    Extension(hosted_mode): Extension<crate::server::HostedMode>,
    // Native app grants (#5264): consulted when the token is not a shell-page
    // token. OPTIONAL: only `serve_client_api_in_impl` installs it on the
    // WebSocket routes, so standalone test routers honour no grants.
    app_grants: Option<Extension<AppGrantState>>,
    // Where the token came from, including a browser extension's grant
    // subprotocol (#6861).
    token_source: Option<Extension<UpgradeTokenSource>>,
    // Hosted active-user cap (#5773). OPTIONAL: installed only on a hosted
    // node with the cap on, so absence admits every connection.
    hosted_admission: Option<
        Extension<crate::server::client_api::hosted_admission::HostedAdmission>,
    >,
    // The client's address for the admission's per-source limit, resolved in
    // `connection_info`. OPTIONAL like the admission itself.
    client_source: Option<Extension<crate::server::client_api::hosted_admission::ClientSource>>,
    headers: axum::http::HeaderMap,
) -> Response {
    let app_grants = app_grants.map(|Extension(g)| g);
    // A browser extension's upgrade (#6861) is decided FIRST, before the
    // hosted-node and admission checks and before the upgrade, so every
    // refusal is a plain 403 the extension can see. The same gate as a
    // native header token (`grant_gate_kind`: a non-hosted node that serves
    // grants, a local connection, a loopback `Host`, no forwarding headers),
    // and the grant must be bound to exactly this origin.
    let mut ws = ws;
    let mut extension_grant: Option<(AuthToken, LiveGrant)> = None;
    let (token_from_header, extension_upgrade) = match token_source {
        Some(Extension(source)) => (source.from_header, source.extension),
        None => (false, None),
    };
    if let Some(upgrade) = extension_upgrade {
        // `token_from_header: true`: the subprotocol is the extension's
        // counterpart of the native client's header, and this keeps both
        // kinds of grant on one tested decision.
        let may_use_grant = grant_gate_kind(GrantGateInputs {
            has_grant_state: app_grants.is_some(),
            hosted: hosted_mode.0,
            token_from_header: true,
            headers_allow_grant: upgrade_may_use_grant(&headers),
            connection_scope,
        }) == GrantGateKind::Applies;
        let Some(grants) = app_grants.as_ref().filter(|_| may_use_grant) else {
            return (
                StatusCode::FORBIDDEN,
                "browser extensions can connect only directly over loopback to a node that serves app grants",
            )
                .into_response();
        };
        match grants
            .resolve_extension_connection(&upgrade.token, &upgrade.origin)
            .await
        {
            GrantLookup::Granted(grant) => {
                tracing::debug!(contract_id = %grant.contract_id, "Browser extension connected with an app grant");
                ws = ws.protocols([upgrade.protocol()]);
                extension_grant = Some((upgrade.token, grant));
            }
            GrantLookup::NotFound => {
                tracing::info!(
                    origin = %upgrade.origin,
                    "Rejected a browser extension WebSocket upgrade: no approved grant for this extension"
                );
                return (
                    StatusCode::FORBIDDEN,
                    "this browser extension has no approved grant on this node",
                )
                    .into_response();
            }
            GrantLookup::Unavailable => {
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    "app grants cannot be checked right now; retry",
                )
                    .into_response();
            }
        }
    }
    // A hosted node serves its client API only to a connection that presented
    // a user token: every request on it runs under that user's namespace, and
    // a connection without one would run under the node's own `Local` scope,
    // which no visitor of a hosted node may use. The hosted shell always
    // presents a token (its bridge refuses to connect without one), so this
    // refuses only clients that left it out. Refused before the upgrade, so
    // nothing reaches the node. Other routes (the shell, `/v1/version`) are not
    // client-API connections and are unaffected.
    if hosted_mode.0 && user_context.is_none() {
        tracing::debug!(
            ?connection_scope,
            "Refused a client-API connection to a hosted node without a user token"
        );
        return (
            StatusCode::FORBIDDEN,
            "this hosted Freenet node requires a user token (userToken) on the client API",
        )
            .into_response();
    }
    // Admission (#5773): held for the connection's life by the upgrade task
    // below, so the user stops counting as active when their last connection
    // ends. A refused connection is upgraded and closed at once with the
    // shell's trusted recovery code: a browser cannot read the status of a
    // refused upgrade, while the close makes the shell reload onto the page
    // gate and its busy page. Nothing of the refused connection reaches the
    // node.
    let admission_guard = match (hosted_admission, user_context.as_ref()) {
        (Some(Extension(admission)), Some(ctx)) if hosted_mode.0 => {
            let source = client_source.and_then(|Extension(s)| s.0);
            match admission.admit_connection(*ctx.user_id(), source) {
                Some(guard) => Some(guard),
                None => return ws.on_upgrade(close_refused_at_capacity),
            }
        }
        _ => None,
    };
    let op_rate_limiter = op_rate_limiter.map(|Extension(l)| l);
    let activity_secrets_dir = activity_secrets_dir.map(|Extension(d)| d);
    // A grant is consulted only where it could be honoured: not on a hosted
    // node (whose connections run under a per-user namespace), not for a token
    // taken from the query string, not when the upgrade came through a reverse
    // proxy (the same refusal the grant's HTTP routes make), and only for a
    // connection classified as local, the only kind that can carry an attested
    // app identity. Anything else skips the lookup entirely: no store read, no
    // live registration.
    let grant_gate = match (
        grant_gate_kind(GrantGateInputs {
            has_grant_state: app_grants.is_some(),
            hosted: hosted_mode.0,
            token_from_header,
            headers_allow_grant: upgrade_may_use_grant(&headers),
            connection_scope,
        }),
        app_grants,
    ) {
        (GrantGateKind::Applies, Some(g)) => GrantGate::Applies(g),
        (GrantGateKind::NoGrants, _) => GrantGate::NoGrants,
        (GrantGateKind::Applies | GrantGateKind::NotHere, _) => GrantGate::NotHere,
    };
    let on_upgrade = move |ws: WebSocket| async move {
        // Releases this connection's admission slot when the connection ends.
        let _admission_guard = admission_guard;
        // Held for the connection's life when it was opened with a native app
        // grant; revoking the grant cancels it and closes the connection.
        let mut live_grant: Option<LiveGrantGuard> = None;
        // Get the data we need from the DashMap
        // Track whether a token was provided but is invalid (stale/expired)
        let (auth_and_instance, token_check) = if let Some((token, grant)) = extension_grant {
            // A browser extension's grant (#6861), resolved before the
            // upgrade. From here on it is a native grant connection.
            live_grant = Some(grant.guard);
            (Some((token, grant.contract_id)), TokenCheck::Valid)
        } else if let Some(token) = auth_token.as_ref() {
            // Tokens are credentials: never log them (`AuthToken`'s Debug is
            // redacted, and nothing here prints the raw value).
            let grant = if let Some(mut entry) = origin_contracts.get_mut(token) {
                let origin = entry.value_mut();
                // Real-clock WebSocket/HTTP gateway boundary (matches
                // `OriginContract::last_accessed: tokio::time::Instant` and
                // `server.rs` token cleanup; outside DST simulation).
                origin.last_accessed = tokio::time::Instant::now();
                tracing::trace!(contract_id = ?origin.contract_id, "Found token in origin_contracts map");
                Ok(origin.contract_id)
            } else {
                match &grant_gate {
                    GrantGate::Applies(g) => match grant_outcome(g.resolve_connection(token).await)
                    {
                        // A user-approved native app grant (#5264). From here
                        // on the connection is handled exactly as a shell-page
                        // token for the same app: same `(token, contract)`
                        // pair, same scope gate.
                        Ok(grant) => {
                            tracing::debug!(contract_id = %grant.contract_id, "Connection opened with a native app grant");
                            live_grant = Some(grant.guard);
                            Ok(grant.contract_id)
                        }
                        Err(check) => Err(check),
                    },
                    GrantGate::NotHere => Err(TokenCheck::NotUsableHere),
                    GrantGate::NoGrants => Err(TokenCheck::Invalid),
                }
            };
            match grant {
                Ok(contract_id) => (Some((token.clone(), contract_id)), TokenCheck::Valid),
                Err(TokenCheck::Unavailable) => {
                    // Debug, not info: a client retrying through a node start
                    // would otherwise log this once per attempt.
                    tracing::debug!(
                        "Could not check an auth token against app grants now; asking the client to retry"
                    );
                    (None, TokenCheck::Unavailable)
                }
                Err(TokenCheck::NotUsableHere) => {
                    tracing::debug!(
                        "Auth token is not a shell-page token, and this connection cannot use an app grant"
                    );
                    (None, TokenCheck::NotUsableHere)
                }
                Err(check) => {
                    // Rate-limit warnings: only log once per unique token to avoid log spam
                    // when clients repeatedly retry with the same stale token
                    let warned_tokens =
                        WARNED_INVALID_TOKENS.get_or_init(|| StdMutex::new(HashSet::new()));
                    let token_hash: [u8; 32] =
                        <sha2::Sha256 as sha2::Digest>::digest(token.as_str().as_bytes()).into();
                    let mut warned = warned_tokens.lock().unwrap();

                    // Clear set if it gets too large to prevent unbounded memory growth
                    if warned.len() >= MAX_WARNED_TOKENS {
                        warned.clear();
                    }

                    if warned.insert(token_hash) {
                        // First time seeing this invalid token - log it
                        tracing::warn!(
                            "Auth token not found in origin_contracts map or among app grants. \
                             This usually means the node was restarted and the client has a stale token, \
                             or an app grant was revoked. \
                             Client should refresh the page to get a new token."
                        );
                    } else {
                        // Already warned about this token - use debug level to reduce noise
                        tracing::debug!("Auth token still not found (already warned)");
                    }
                    (None, check) // Token was provided but is invalid
                }
            }
        } else {
            tracing::trace!("No auth token provided in WebSocket request");
            (None, TokenCheck::Valid) // No token provided - not an error
        };

        // Only evaluate auth_and_instance for trace when trace is enabled
        if tracing::enabled!(tracing::Level::TRACE) {
            // Not the subprotocol itself: an extension's carries its token.
            tracing::trace!(
                subprotocol = ws.protocol().is_some(),
                ?auth_and_instance,
                "websocket connection established"
            );
        } else {
            tracing::trace!(
                subprotocol = ws.protocol().is_some(),
                "websocket connection established"
            );
        }
        if let Err(error) = websocket_interface(
            rs.clone(),
            auth_and_instance,
            user_context,
            connection_scope,
            op_rate_limiter,
            activity_secrets_dir,
            token_check,
            live_grant,
            encoding_protoc,
            api_version,
            ws,
        )
        .await
        {
            // Client-side disconnects (e.g., closing without handshake) are expected
            // and should not be logged as errors. These occur when clients timeout,
            // crash, or close connections abruptly.
            if is_client_disconnect_error(&error) {
                tracing::warn!("WebSocket client disconnect: {error}");
            } else {
                tracing::error!("WebSocket protocol error: {error}");
            }
        }
    };

    configure_upgrade(ws).on_upgrade(on_upgrade)
}

/// Transport limits for a client WebSocket. Shared with the end-to-end tests so
/// they exercise the shipped configuration.
fn configure_upgrade(ws: WebSocketUpgrade) -> WebSocketUpgrade {
    // 100MB limit: WASM contract uploads can be very large and tungstenite's
    // defaults (64 MiB per message, 16 MiB per frame) would reject them.
    // Streaming chunks individual responses but the initial PUT still arrives
    // as a single WebSocket message, and browsers send a message as ONE frame,
    // so the frame limit has to match the message limit or any PUT over
    // 16 MiB is refused and the connection reset.
    //
    // Read buffer: tungstenite's `FrameCodec::read_in` zero-fills the read
    // buffer up to `read_buffer_size` before EVERY read attempt, including
    // ones that return WouldBlock, so the 128 KiB default cost a 128 KiB memset
    // per poll of the connection (2.5% of node CPU on a hosted peer, #5795).
    // The setting only caps how much one read syscall takes: a frame's full
    // length is still reserved up front, so large messages are unaffected.
    ws.max_message_size(WEBSOCKET_MAX_MESSAGE_SIZE)
        .max_frame_size(WEBSOCKET_MAX_MESSAGE_SIZE)
        .read_buffer_size(WEBSOCKET_READ_BUFFER_SIZE)
}

/// Whether the client has left a ping unanswered for
/// [`WEBSOCKET_CLIENT_IDLE_DEADLINE`]. `unanswered_ping` is when the oldest ping
/// with no frame from the client since was sent.
///
/// The connection loop reads nothing while it is busy with one request or
/// response, which can take minutes. Two things keep that time from counting
/// against a live client: the clock starts at a ping rather than at the
/// client's last frame, so a client that was never asked is never late, and a
/// frame that has arrived but was not read yet counts as an answer. The peek
/// leaves that frame in place for the loop to read.
fn client_ignored_pings<S>(
    client_stream: &mut futures::stream::Peekable<S>,
    unanswered_ping: Option<tokio::time::Instant>,
) -> bool
where
    S: futures::Stream + Unpin,
{
    unanswered_ping.is_some_and(|sent| sent.elapsed() >= WEBSOCKET_CLIENT_IDLE_DEADLINE)
        // `unconstrained`: a spent tokio coop budget would make a waiting frame
        // look absent.
        && tokio::task::unconstrained(std::pin::Pin::new(client_stream).peek())
            .now_or_never()
            .is_none()
}

/// Send a synthetic Disconnect to the node so subscription cleanup always runs.
async fn notify_disconnect(
    request_sender: &WebSocketRequest,
    client_id: ClientId,
    auth_token: &Option<(AuthToken, ContractInstanceId)>,
    connection_scope: ConnectionScope,
    api_version: ApiVersion,
) {
    tracing::debug!(%client_id, "Notifying node of disconnect for subscription cleanup");
    if let Err(e) = request_sender
        .send(ClientConnection::Request {
            client_id,
            req: Box::new(ClientRequest::Disconnect { cause: None }),
            auth_token: auth_token.as_ref().map(|t| t.0.clone()),
            origin_contract: auth_token.as_ref().map(|t| t.1),
            connection_scope,
            // Synthetic disconnect: no secret operations, so no user context.
            user_context: None,
            api_version,
        })
        .await
    {
        tracing::debug!(%client_id, error = %e, "Failed to send disconnect notification");
    }
}

#[allow(clippy::too_many_arguments)]
async fn websocket_interface(
    request_sender: WebSocketRequest,
    auth_token: Option<(AuthToken, ContractInstanceId)>,
    // Per-connection user secret context (hosted mode). Derived once at upgrade
    // and immutable for the life of this connection; cloned into each
    // `ClientConnection::Request` so every request from this connection (and
    // only this connection) binds to the same user namespace.
    user_context: Option<UserSecretContext>,
    // Whether this connection may receive an attested application identity
    // (GHSA-824h-7x5x-wfmf). Classified once in `connection_info` from the
    // kernel-observed peer address and immutable for the connection's life,
    // like `user_context`; copied into every `ClientConnection::Request`.
    connection_scope: ConnectionScope,
    // Per-node per-user op rate limiter (hosted mode, #4561). `None` on the
    // standalone/local paths that install no limiter. Shared across all of a
    // user's connections; consulted in `process_client_request` only when this
    // connection carries a `user_context`.
    op_rate_limiter: Option<UserOpRateLimiter>,
    // The node's secrets dir for per-user last-activity stamping (#4561). `None`
    // on standalone/test paths; an empty path also disables stamping. Used only
    // when this connection carries a `user_context` (hosted mode).
    activity_secrets_dir: Option<crate::server::ActivitySecretsDir>,
    token_check: TokenCheck,
    // Set when the connection was opened with a native app grant (#5264).
    // Revoking the grant cancels it, and the loop below then closes the
    // connection. Dropped (deregistered) when this function returns.
    live_grant: Option<LiveGrantGuard>,
    encoding_protoc: EncodingProtocol,
    api_version: ApiVersion,
    ws: WebSocket,
) -> anyhow::Result<()> {
    let (mut response_rx, client_id, evicted) =
        new_client_connection(&request_sender, auth_token.clone()).await?;
    let (mut server_sink, client_stream) = ws.split();
    // Peekable for `client_ignored_pings`.
    let mut client_stream = client_stream.peekable();

    // Stamp last-activity on CONNECT (#4561, inactive-user TTL): a fresh
    // connection from a hosted user is activity, so refresh their `.last_seen`
    // marker right away (debounced — a no-op if a recent stamp exists). Gated on
    // `user_context.is_some()` so Local/non-hosted connections never write a
    // marker. Best-effort and off the request hot path (runs once per
    // connection). See `stamp_activity` for the wall-clock + debounce details.
    if let (Some(ctx), Some(dir)) = (user_context.as_ref(), activity_secrets_dir.as_ref()) {
        stamp_activity(dir, ctx);
    }
    // Subscription notification receivers for this connection. Owned by this
    // task alone (no lock) and polled event-driven from the select! below.
    let mut listeners = SubscriptionListeners::default();

    // Bounded in bytes and in time; the ping tick below expires what the client
    // leaves unfinished.
    let mut conn_state = ConnectionState {
        encoding_protoc,
        reassembly: BoundedReassembly::new(
            request_sender.1.clone(),
            user_context.as_ref().map(|ctx| *ctx.user_id()),
        ),
        next_stream_id: 0,
        blocked_node_queries_logged: false,
    };

    // If a token was provided but is invalid (stale/expired), or could not be
    // checked right now, immediately send an error to the client and close, so
    // it can refresh (invalid) or retry later (unavailable). This prevents
    // endless retry loops on a stale token, and keeps a native client from
    // discarding a valid grant token while the node is starting.
    if token_check != TokenCheck::Valid {
        let (prefix, explanation, close_code) = match token_check {
            TokenCheck::Unavailable => (
                AUTH_TOKEN_UNAVAILABLE_ERROR,
                "The node could not check this token right now. Keep the token and retry shortly.",
                AUTH_TOKEN_UNAVAILABLE_CLOSE_CODE,
            ),
            TokenCheck::NotUsableHere => (
                AUTH_TOKEN_NOT_USABLE_HERE_ERROR,
                "This connection cannot use an app grant. App grants are honoured only on a \
                 direct loopback connection to a Freenet node that serves them (not through a \
                 proxy, and not on a hosted node). Keep the token.",
                AUTH_TOKEN_NOT_USABLE_HERE_CLOSE_CODE,
            ),
            TokenCheck::GrantNotFound => (
                AUTH_TOKEN_INVALID_ERROR,
                "This token is not a current page token or app grant: the grant was revoked \
                 or never issued. A native client should request a new app grant.",
                AUTH_TOKEN_INVALID_CLOSE_CODE,
            ),
            TokenCheck::Invalid | TokenCheck::Valid => (
                AUTH_TOKEN_INVALID_ERROR,
                "The auth token is no longer valid. This usually happens after a node restart. \
                 Please refresh the page to get a new token.",
                AUTH_TOKEN_INVALID_CLOSE_CODE,
            ),
        };
        let error_msg = format!("{prefix}: {explanation}");
        let error: ClientError = ErrorKind::Unhandled {
            cause: std::borrow::Cow::Owned(error_msg),
        }
        .into();

        // The send can fail when the client is already gone. That must not skip
        // the Disconnect below, or the node keeps this client's response
        // channel until exit, so the result is only propagated afterwards.
        let send_result: anyhow::Result<()> = async {
            let serialized_error = match encoding_protoc {
                EncodingProtocol::Flatbuffers => encode_client_error_fbs(&error),
                EncodingProtocol::Native => {
                    bincode::serialize(&Err::<HostResponse, ClientError>(error))?
                }
            };
            send_response_message(
                &mut server_sink,
                serialized_error,
                &mut conn_state,
                None,
                &evicted,
                &tokio_util::sync::CancellationToken::new(),
            )
            .await?;
            tracing::debug!(
                prefix,
                "Sent auth token error to client, closing connection"
            );
            Ok(())
        }
        .await;

        // Close the connection after sending the error. Keeping it open causes delegate
        // failures: all subsequent messages would be processed with origin_contract=None
        // (since auth_token=None), so the delegate receives origin=None and fails with
        // "missing message origin". The client handles AUTH_TOKEN_INVALID by reloading
        // the page to get a fresh token, so closing is the correct behavior.
        notify_disconnect(
            &request_sender,
            client_id,
            &auth_token,
            connection_scope,
            api_version,
        )
        .await;
        send_result?;
        // Close with the trusted application code (not a bare close) so the shell
        // can distinguish a stale-token rejection from any other disconnect and
        // recover autonomously -- see AUTH_TOKEN_INVALID_CLOSE_CODE. The serialized
        // error above is still sent first (unchanged) for clients that decode it.
        if let Err(e) = send_ws_close(
            &mut server_sink,
            Some(CloseFrame {
                code: close_code,
                reason: prefix.into(),
            }),
        )
        .await
        {
            tracing::debug!(error = %e, "Failed to send WebSocket close frame after auth error");
        }
        return Ok(());
    }

    // Per-connection rate limiter for delegate operations (#3305, #3332)
    let mut delegate_rate_limiter = DelegateRateLimiter::new();

    // Never cancelled for a connection that holds no grant.
    let grant_revoked = live_grant
        .as_ref()
        .map(LiveGrantGuard::revoked)
        .unwrap_or_default();

    // Create ping interval to keep connection alive and prevent idle timeout
    let mut ping_interval = tokio::time::interval(WEBSOCKET_PING_INTERVAL);
    // After the loop was busy for several intervals, send one ping, not one per
    // interval missed.
    ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Don't send ping immediately on connection, wait for first interval
    ping_interval.tick().await;
    // When the oldest ping the client has not reacted to was sent. Any frame
    // from the client clears it, not only a pong.
    let mut unanswered_ping: Option<tokio::time::Instant> = None;

    loop {
        // IMPORTANT: Only cancellation-safe futures (recv, next, tick) go inside the
        // select futures below. Processing functions (process_client_request,
        // process_host_response) run in branch handlers AFTER the select resolves,
        // so they cannot be cancelled by other branches. `listeners.next()` is
        // cancel-safe too: it only polls `mpsc::Receiver::poll_recv`, which never
        // loses a message when the future is dropped before completing.
        //
        // Every branch is event-driven (woken by its own waker), so an idle
        // connection does not wake at all between pings. Do NOT reintroduce a
        // timer-polled branch here: each loop pass re-polls `client_stream`, and
        // every such poll costs a read-buffer memset in tungstenite (#5795).
        //
        // NOTE: Do NOT add `biased;` here. Biased select polls branches in declaration
        // order, which starves host responses, subscription notifications, and pings
        // when client messages arrive in bursts.
        tokio::select! {
            next_msg = client_stream.next() => {
                let next_msg = match next_msg
                    .ok_or_else::<ClientError, _>(|| ErrorKind::Disconnect.into())
                {
                    Err(err) => {
                        tracing::debug!(err = %err, "client channel closed");
                        notify_disconnect(&request_sender, client_id, &auth_token, connection_scope, api_version).await;
                        if let Err(e) = send_ws_close(&mut server_sink, None).await {
                            tracing::debug!(error = %e, "Failed to send WebSocket close frame");
                        }
                        return Ok(());
                    }
                    Ok(v) => v,
                };
                unanswered_ping = None;
                // The select is unbiased, so a request already pipelined behind
                // a revocation or slow-reader eviction can win the race. Never
                // act on it.
                if evicted.is_cancelled() {
                    tracing::warn!(%client_id, "Dropping a request on a WebSocket connection evicted as slow reader");
                    notify_disconnect(&request_sender, client_id, &auth_token, connection_scope, api_version).await;
                    if let Err(e) = send_ws_close(&mut server_sink, None).await {
                        tracing::debug!(error = %e, "Failed to send WebSocket close frame after slow-reader eviction");
                    }
                    return Ok(());
                }
                if grant_revoked.is_cancelled() {
                    tracing::info!(%client_id, "Dropping a request on a connection whose app grant was revoked");
                    notify_disconnect(&request_sender, client_id, &auth_token, connection_scope, api_version).await;
                    close_revoked_grant(&mut server_sink).await;
                    return Ok(());
                }
                // Process the request outside the select -- runs to completion
                match process_client_request(
                    client_id,
                    next_msg,
                    &request_sender,
                    auth_token.as_ref().map(|t| &t.0),
                    auth_token.as_ref().map(|t| t.1),
                    connection_scope,
                    user_context.as_ref(),
                    op_rate_limiter.as_ref(),
                    activity_secrets_dir.as_ref(),
                    api_version,
                    &mut delegate_rate_limiter,
                    &mut conn_state,
                )
                .await
                {
                    Ok(Some(error)) => {
                        if let Err(err) = send_ws_frame(&mut server_sink, error, &evicted, &grant_revoked).await {
                            tracing::debug!(err = %err, "error sending error response to client");
                            notify_disconnect(&request_sender, client_id, &auth_token, connection_scope, api_version).await;
                            return finish_send_error(&mut server_sink, &evicted, &grant_revoked, err).await;
                        }
                    }
                    Ok(None) => continue,
                    Err(None) => {
                        tracing::debug!(%client_id, "client channel closed during request processing");
                        notify_disconnect(&request_sender, client_id, &auth_token, connection_scope, api_version).await;
                        if let Err(e) = send_ws_close(&mut server_sink, None).await {
                            tracing::debug!(error = %e, "Failed to send WebSocket close frame");
                        }
                        return Ok(())
                    },
                    Err(Some(err)) => {
                        tracing::debug!(%client_id, err = %err, "client request error");
                        notify_disconnect(&request_sender, client_id, &auth_token, connection_scope, api_version).await;
                        return Err(err)
                    },
                }
            }
            msg = response_rx.recv() => {
                // process_host_response runs in the branch handler (not the select future)
                // so it cannot be cancelled by other branches resolving first.
                let msg = match process_host_response(
                    msg,
                    client_id,
                    &mut server_sink,
                    &mut delegate_rate_limiter,
                    &mut conn_state,
                    &evicted,
                    &grant_revoked,
                )
                .await
                {
                    Ok(msg) => msg,
                    Err(err) => {
                        notify_disconnect(&request_sender, client_id, &auth_token, connection_scope, api_version).await;
                        return finish_send_error(&mut server_sink, &evicted, &grant_revoked, err).await;
                    }
                };
                if let Some(NewSubscription { key, callback }) = msg {
                    tracing::debug!(cli_id = %client_id, contract = %key, "added new notification listener");
                    listeners.insert(key, callback);
                }
            }
            // Guarded so an empty map (whose `next()` resolves to `None` at once)
            // is not polled. When the last listener closes, `next()` yields
            // `None`, the pattern does not match, and select! just disables this
            // branch for the current pass: a closed listener never ends the
            // connection.
            Some(notification) = listeners.next(), if !listeners.is_empty() => {
                // `ApplicationMessages` successes arrive via the per-app
                // notification listener rather than `process_host_response`.
                // Decay any prior backoff streak on success so recovered
                // delegates do not remain penalized on long-lived connections.
                let response_ref = notification.as_result();
                if let Ok(HostResponse::DelegateResponse { key, .. }) = response_ref {
                    delegate_rate_limiter.record_success(key.bytes());
                }
                match response_ref {
                    Ok(res) => tracing::debug!(response = %res, cli_id = %client_id, "sending notification"),
                    Err(err) => tracing::debug!(response = %err, cli_id = %client_id, "sending notification error"),
                }
                let stream_content = extract_stream_content(response_ref);
                let serialized_res: bytes::Bytes = match (conn_state.encoding_protoc, notification) {
                    (EncodingProtocol::Flatbuffers, HostNotification::Shared(shared)) => {
                        match shared.fbs_bytes(encode_client_error_fbs) {
                            Ok(b) => b,
                            Err(err) => {
                                notify_disconnect(&request_sender, client_id, &auth_token, connection_scope, api_version).await;
                                return Err(err.into());
                            }
                        }
                    }
                    (EncodingProtocol::Native, HostNotification::Shared(shared)) => {
                        match shared.native_bytes() {
                            Ok(b) => b,
                            Err(err) => {
                                notify_disconnect(&request_sender, client_id, &auth_token, connection_scope, api_version).await;
                                return Err(anyhow::anyhow!(err));
                            }
                        }
                    }
                    (EncodingProtocol::Flatbuffers, HostNotification::Unique(response)) => {
                        match *response {
                            Ok(res) => match res.into_fbs_bytes() {
                                Ok(b) => bytes::Bytes::from(b),
                                Err(err) => {
                                    notify_disconnect(&request_sender, client_id, &auth_token, connection_scope, api_version).await;
                                    return Err(err.into());
                                }
                            },
                            Err(err) => bytes::Bytes::from(encode_client_error_fbs(&err)),
                        }
                    }
                    (EncodingProtocol::Native, HostNotification::Unique(response)) => {
                        match bincode::serialize(&*response) {
                            Ok(b) => bytes::Bytes::from(b),
                            Err(err) => {
                                notify_disconnect(&request_sender, client_id, &auth_token, connection_scope, api_version).await;
                                return Err(err.into());
                            }
                        }
                    }
                };
                if let Err(err) = send_response_message(
                    &mut server_sink,
                    serialized_res,
                    &mut conn_state,
                    stream_content,
                    &evicted,
                    &grant_revoked,
                )
                .await
                {
                    tracing::debug!(err = %err, "error sending notification to client");
                    notify_disconnect(&request_sender, client_id, &auth_token, connection_scope, api_version).await;
                    return finish_send_error(&mut server_sink, &evicted, &grant_revoked, err).await;
                }
            }
            // The proxy evicted this connection because its bounded response
            // queue filled (slow reader). Break out immediately so buffered
            // responses are released and node-side subscriptions are cleaned up
            // via `notify_disconnect` rather than waiting for the queue to drain.
            _ = evicted.cancelled() => {
                tracing::warn!(%client_id, "Closing WebSocket connection evicted as slow reader");
                notify_disconnect(&request_sender, client_id, &auth_token, connection_scope, api_version).await;
                if let Err(e) = send_ws_close(&mut server_sink, None).await {
                    tracing::debug!(error = %e, "Failed to send WebSocket close frame after slow-reader eviction");
                }
                return Ok(());
            }
            // The native app grant this connection was opened with was revoked
            // (#5264). Close with the same trusted code as an invalid token: the
            // credential is no longer valid. `cancelled()` is cancel-safe and
            // event-driven, so an idle connection does not wake for it.
            _ = grant_revoked.cancelled() => {
                tracing::info!(%client_id, "Closing a connection whose app grant was revoked");
                notify_disconnect(&request_sender, client_id, &auth_token, connection_scope, api_version).await;
                close_revoked_grant(&mut server_sink).await;
                return Ok(());
            }
            // Send periodic pings to keep connection alive and prevent idle
            // timeout, and close the connection of a client that has stopped
            // answering them (#5922). Checked here rather than in a timer
            // branch of its own, which would add wake-ups (#5795).
            _ = ping_interval.tick() => {
                // Here because an idle client sends no chunk that would do it.
                conn_state.reassembly.expire();
                if client_ignored_pings(&mut client_stream, unanswered_ping) {
                    tracing::info!(
                        %client_id,
                        deadline_secs = WEBSOCKET_CLIENT_IDLE_DEADLINE.as_secs(),
                        "Closing a WebSocket connection whose client stopped answering pings"
                    );
                    notify_disconnect(&request_sender, client_id, &auth_token, connection_scope, api_version).await;
                    if grant_revoked.is_cancelled() {
                        close_revoked_grant(&mut server_sink).await;
                    } else if let Err(e) = send_ws_close(&mut server_sink, None).await {
                        tracing::debug!(error = %e, "Failed to send WebSocket close frame to an unresponsive client");
                    }
                    return Ok(());
                }
                unanswered_ping.get_or_insert_with(tokio::time::Instant::now);
                tracing::trace!(%client_id, "sending WebSocket ping to keep connection alive");
                if let Err(err) = send_ws_frame(&mut server_sink, Message::Ping(vec![].into()), &evicted, &grant_revoked).await {
                    tracing::debug!(%client_id, %err, "ping failed, connection dead");
                    notify_disconnect(&request_sender, client_id, &auth_token, connection_scope, api_version).await;
                    return finish_send_error(&mut server_sink, &evicted, &grant_revoked, err).await;
                }
            }
        }
    }
}

/// Close a connection refused by the hosted active-user cap (#5773) with the
/// shell's recovery code; see the admission block in [`websocket_commands`].
async fn close_refused_at_capacity(mut ws: WebSocket) {
    if let Err(e) = send_ws_close(
        &mut ws,
        Some(CloseFrame {
            code: AUTH_TOKEN_INVALID_CLOSE_CODE,
            reason: "hosted node at capacity".into(),
        }),
    )
    .await
    {
        tracing::debug!(error = %e, "Failed to close a connection refused at capacity");
    }
}

/// Send the documented 4401/`app grant revoked` close frame (best-effort,
/// bounded by [`WS_CLOSE_TIMEOUT`]).
async fn close_revoked_grant<S, E>(tx: &mut S)
where
    S: futures::Sink<Message, Error = E> + Unpin,
    E: Into<anyhow::Error>,
{
    if let Err(e) = send_ws_close(
        tx,
        Some(CloseFrame {
            code: AUTH_TOKEN_INVALID_CLOSE_CODE,
            reason: "app grant revoked".into(),
        }),
    )
    .await
    {
        tracing::debug!(error = %e, "Failed to send WebSocket close frame after grant revocation");
    }
}

/// Finalize an outbound send error in `websocket_interface`.
///
/// When an app grant revocation interrupts an outgoing send, preserve the
/// documented 4401/`app grant revoked` close frame so native clients can
/// distinguish revocation from a transient network drop. When slow-reader
/// eviction interrupts a send, attempt a short bounded close frame and exit
/// cleanly. Otherwise propagate the underlying send error.
async fn finish_send_error<S, E>(
    tx: &mut S,
    evicted: &tokio_util::sync::CancellationToken,
    grant_revoked: &tokio_util::sync::CancellationToken,
    err: anyhow::Error,
) -> anyhow::Result<()>
where
    S: futures::Sink<Message, Error = E> + Unpin,
    E: Into<anyhow::Error>,
{
    if grant_revoked.is_cancelled() {
        close_revoked_grant(tx).await;
        return Ok(());
    }
    if evicted.is_cancelled() {
        if let Err(e) = send_ws_close(tx, None).await {
            tracing::debug!(error = %e, "Failed to send WebSocket close frame after slow-reader eviction");
        }
        return Ok(());
    }
    Err(err)
}

/// Per-frame deadline when writing to a client WebSocket.
///
/// Without a send timeout, a client that stops reading TCP data (a slow reader)
/// fills the kernel send buffer and stalls `SplitSink::send().await` forever,
/// leaking the connection task and backing up its bounded response queue.
pub(crate) const WS_SEND_TIMEOUT: Duration = Duration::from_secs(30);

/// Total deadline across a single multi-chunk response transfer.
///
/// Prevents a slow-drip reader consuming one chunk every ~29s (just under
/// [`WS_SEND_TIMEOUT`]) from pinning a connection task and holding a large
/// response buffer open for hours.
const WS_STREAM_TIMEOUT: Duration = Duration::from_secs(300);

/// Shorter deadline for best-effort teardown frames (close frames and
/// channel-closed error notices).
const WS_CLOSE_TIMEOUT: Duration = Duration::from_secs(5);

async fn send_ws_frame_with_timeout<S, E>(
    tx: &mut S,
    msg: Message,
    timeout: Duration,
) -> anyhow::Result<()>
where
    S: futures::Sink<Message, Error = E> + Unpin,
    E: Into<anyhow::Error>,
{
    match tokio::time::timeout(timeout, tx.send(msg)).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(err)) => Err(err.into()),
        Err(_) => Err(anyhow::anyhow!(
            "WebSocket send timed out after {}s (slow reader)",
            timeout.as_secs()
        )),
    }
}

async fn send_ws_frame_cancellable<S, E>(
    tx: &mut S,
    msg: Message,
    timeout: Duration,
    evicted: &tokio_util::sync::CancellationToken,
    grant_revoked: &tokio_util::sync::CancellationToken,
) -> anyhow::Result<()>
where
    S: futures::Sink<Message, Error = E> + Unpin,
    E: Into<anyhow::Error>,
{
    if evicted.is_cancelled() {
        return Err(anyhow::anyhow!(
            "WebSocket send aborted: client evicted as slow reader"
        ));
    }
    if grant_revoked.is_cancelled() {
        return Err(anyhow::anyhow!("WebSocket send aborted: app grant revoked"));
    }
    tokio::select! {
        res = send_ws_frame_with_timeout(tx, msg, timeout) => res,
        _ = evicted.cancelled() => Err(anyhow::anyhow!(
            "WebSocket send aborted: client evicted as slow reader"
        )),
        _ = grant_revoked.cancelled() => Err(anyhow::anyhow!(
            "WebSocket send aborted: app grant revoked"
        )),
    }
}

async fn send_ws_frame(
    tx: &mut futures::stream::SplitSink<WebSocket, Message>,
    msg: Message,
    evicted: &tokio_util::sync::CancellationToken,
    grant_revoked: &tokio_util::sync::CancellationToken,
) -> anyhow::Result<()> {
    send_ws_frame_cancellable(tx, msg, WS_SEND_TIMEOUT, evicted, grant_revoked).await
}

async fn send_ws_close<S, E>(tx: &mut S, frame: Option<CloseFrame>) -> anyhow::Result<()>
where
    S: futures::Sink<Message, Error = E> + Unpin,
    E: Into<anyhow::Error>,
{
    send_ws_frame_with_timeout(tx, Message::Close(frame), WS_CLOSE_TIMEOUT).await
}

/// Maximum chunks to send before yielding to the tokio runtime.
/// Prevents starving other tokio tasks on the same worker thread when
/// sending large chunked responses (e.g., 200 chunks for a 50 MiB payload).
const MAX_CHUNKS_PER_BATCH: usize = 64;

/// Prepare response messages for non-async contexts (unit tests).
/// For the actual send path, use `send_response_message` which serializes
/// and sends one chunk at a time to avoid doubling peak memory.
#[cfg(test)]
fn prepare_response_messages(
    payload: Vec<u8>,
    conn_state: &mut ConnectionState,
    stream_content: Option<freenet_stdlib::client_api::StreamContent>,
) -> Result<Vec<Vec<u8>>, Box<dyn std::error::Error + Send + Sync>> {
    use freenet_stdlib::client_api::streaming::{CHUNK_THRESHOLD, chunk_response};

    if payload.len() > CHUNK_THRESHOLD {
        let stream_id = conn_state.next_stream_id;
        conn_state.next_stream_id = conn_state.next_stream_id.wrapping_add(1);

        let mut messages = Vec::new();

        if let Some(content) = stream_content {
            if conn_state.encoding_protoc == EncodingProtocol::Native {
                let header: HostResponse = HostResponse::StreamHeader {
                    stream_id,
                    total_bytes: payload.len() as u64,
                    content,
                };
                messages.push(bincode::serialize(&Ok::<_, ClientError>(header))?);
            }
        }

        let chunks = chunk_response(payload, stream_id);
        match conn_state.encoding_protoc {
            EncodingProtocol::Flatbuffers => {
                for chunk in chunks {
                    messages.push(chunk.into_fbs_bytes()?);
                }
            }
            EncodingProtocol::Native => {
                for chunk in chunks {
                    messages.push(bincode::serialize(&Ok::<_, ClientError>(chunk))?);
                }
            }
        }
        Ok(messages)
    } else {
        Ok(vec![payload])
    }
}

async fn send_response_message<S, E>(
    tx: &mut S,
    serialized: impl Into<bytes::Bytes>,
    conn_state: &mut ConnectionState,
    stream_content: Option<freenet_stdlib::client_api::StreamContent>,
    evicted: &tokio_util::sync::CancellationToken,
    grant_revoked: &tokio_util::sync::CancellationToken,
) -> anyhow::Result<()>
where
    S: futures::Sink<Message, Error = E> + Unpin,
    E: Into<anyhow::Error>,
{
    use freenet_stdlib::client_api::streaming::{CHUNK_SIZE, CHUNK_THRESHOLD};

    let serialized: bytes::Bytes = serialized.into();
    if serialized.len() > CHUNK_THRESHOLD {
        let stream_id = conn_state.next_stream_id;
        conn_state.next_stream_id = conn_state.next_stream_id.wrapping_add(1);

        let stream_future = async {
            // Send StreamHeader before chunks if content type is known.
            // StreamHeader is only supported over Native encoding (bincode), since
            // flatbuffers clients use transparent reassembly via StreamChunk only.
            if let Some(content) = stream_content
                && conn_state.encoding_protoc == EncodingProtocol::Native
            {
                let header: HostResponse = HostResponse::StreamHeader {
                    stream_id,
                    total_bytes: serialized.len() as u64,
                    content,
                };
                let header_bytes = bincode::serialize(&Ok::<_, ClientError>(header))?;
                send_ws_frame_cancellable(
                    tx,
                    Message::Binary(header_bytes.into()),
                    WS_SEND_TIMEOUT,
                    evicted,
                    grant_revoked,
                )
                .await?;
            }

            // Slice chunk payloads zero-copy from `serialized: Bytes` and encode
            // each `StreamChunk` envelope per connection (since `stream_id` is
            // connection-local) without cloning the full inner buffer or
            // materializing all encoded frames at once.
            let total = serialized.len().div_ceil(CHUNK_SIZE).max(1) as u32;
            for i in 0..total as usize {
                let start = i * CHUNK_SIZE;
                let end = (start + CHUNK_SIZE).min(serialized.len());
                let chunk = HostResponse::StreamChunk {
                    stream_id,
                    index: i as u32,
                    total,
                    data: serialized.slice(start..end),
                };
                let b = match conn_state.encoding_protoc {
                    EncodingProtocol::Flatbuffers => chunk.into_fbs_bytes()?,
                    EncodingProtocol::Native => bincode::serialize(&Ok::<_, ClientError>(chunk))?,
                };
                send_ws_frame_cancellable(
                    tx,
                    Message::Binary(b.into()),
                    WS_SEND_TIMEOUT,
                    evicted,
                    grant_revoked,
                )
                .await?;

                // Yield to the tokio runtime periodically so other tasks on this
                // worker thread can make progress during large chunked transfers.
                if (i + 1) % MAX_CHUNKS_PER_BATCH == 0 {
                    tokio::task::yield_now().await;
                }
            }
            Ok(())
        };

        match tokio::time::timeout(WS_STREAM_TIMEOUT, stream_future).await {
            Ok(res) => res,
            Err(_) => Err(anyhow::anyhow!(
                "WebSocket send timed out after {}s streaming chunked response (slow reader)",
                WS_STREAM_TIMEOUT.as_secs()
            )),
        }
    } else {
        send_ws_frame_cancellable(
            tx,
            Message::Binary(serialized),
            WS_SEND_TIMEOUT,
            evicted,
            grant_revoked,
        )
        .await
    }
}

async fn new_client_connection(
    request_sender: &WebSocketRequest,
    assigned_token: Option<(AuthToken, ContractInstanceId)>,
) -> Result<
    (
        mpsc::Receiver<HostCallbackResult>,
        ClientId,
        tokio_util::sync::CancellationToken,
    ),
    ClientError,
> {
    let (response_sender, mut response_recv) =
        mpsc::channel(crate::server::CLIENT_RESPONSE_CHANNEL_CAPACITY);
    let evicted = tokio_util::sync::CancellationToken::new();
    tracing::debug!(?assigned_token, "sending new client connection request");
    request_sender
        .send(ClientConnection::NewConnection {
            callbacks: response_sender,
            assigned_token,
            evict: Some(evicted.clone()),
        })
        .await
        .map_err(|_| ErrorKind::NodeUnavailable)?;
    match response_recv.recv().await {
        Some(HostCallbackResult::NewId { id: client_id, .. }) => {
            Ok((response_recv, client_id, evicted))
        }
        None => Err(ErrorKind::NodeUnavailable.into()),
        other => unreachable!("received unexpected message after NewConnection: {other:?}"),
    }
}

#[derive(Debug)]
struct NewSubscription {
    /// Display label for the notification source (contract instance id or, for
    /// delegate app-message routing #3275, a delegate key). Logging only.
    key: String,
    callback: mpsc::Receiver<HostNotification>,
}

/// The subscription notification receivers of one WebSocket connection.
///
/// Polled as a single event-driven stream from the connection's select! loop,
/// so a notification wakes the connection task directly instead of waiting for
/// a timer poll. Entries are keyed by a per-connection counter rather than by
/// their label, because one connection may hold several receivers for the same
/// contract (each subscribe request gets its own channel) and every one of them
/// must keep delivering. A receiver whose sender is gone is dropped from the
/// map once its buffered messages have been delivered.
#[derive(Default)]
struct SubscriptionListeners {
    next_id: u64,
    streams: StreamMap<u64, SubscriptionListener>,
}

impl SubscriptionListeners {
    fn insert(&mut self, label: String, rx: mpsc::Receiver<HostNotification>) {
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1);
        let replaced = self.streams.insert(id, SubscriptionListener { label, rx });
        // A u64 counter cannot wrap within a connection's lifetime, so an id is
        // never reused and no live listener is ever replaced.
        debug_assert!(replaced.is_none(), "listener id {id} reused");
    }

    fn is_empty(&self) -> bool {
        self.streams.is_empty()
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.streams.len()
    }

    /// Next notification from any listener; `None` once no listener is left.
    ///
    /// # Cancel safety
    ///
    /// Cancel-safe: it only polls `mpsc::Receiver::poll_recv`, so dropping the
    /// future before it completes loses no message.
    async fn next(&mut self) -> Option<HostNotification> {
        self.streams
            .next()
            .await
            .map(|(_, notification)| notification)
    }
}

/// One subscription's notification receiver, as a stream that logs its own
/// removal (the map drops an ended stream without telling its owner).
///
/// `poll_next` must stay a pure passthrough to `mpsc::Receiver::poll_recv`,
/// which is what registers the waker. Do not add buffering, `try_recv`, or an
/// early `Pending` here: the old 10 ms timer poll masked any such lost wake-up,
/// and nothing does now, so the bug would be a notification that silently
/// waits for the next unrelated wake (up to the 30 s ping).
struct SubscriptionListener {
    label: String,
    rx: mpsc::Receiver<HostNotification>,
}

impl futures::Stream for SubscriptionListener {
    type Item = HostNotification;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<HostNotification>> {
        let this = self.get_mut();
        let polled = this.rx.poll_recv(cx);
        if let Poll::Ready(None) = polled {
            tracing::debug!(contract = %this.label, "listener removed");
        }
        polled
    }
}

struct ConnectionState {
    encoding_protoc: EncodingProtocol,
    reassembly: BoundedReassembly,
    next_stream_id: u32,
    blocked_node_queries_logged: bool,
}

/// Extract `StreamContent` metadata from a host response for `StreamHeader`.
/// Returns `Some` for response types where incremental consumption is useful
/// (currently `GetResponse`), `None` for all others.
fn extract_stream_content(
    result: &Result<HostResponse, ClientError>,
) -> Option<freenet_stdlib::client_api::StreamContent> {
    match result {
        Ok(HostResponse::ContractResponse(ContractResponse::GetResponse {
            key, contract, ..
        })) => Some(freenet_stdlib::client_api::StreamContent::GetResponse {
            key: *key,
            includes_contract: contract.is_some(),
        }),
        _ => None,
    }
}

/// Which `ClientRequest`s count against the per-user operation rate limit
/// (#4561). The rule is "does this make the node do real executor/network
/// work that a hosted visitor could flood with?":
///
/// - `ContractOp` — GET/PUT/UPDATE/SUBSCRIBE on the contract loop.
/// - `DelegateOp` — runs a delegate's WASM on the node's ONE delegate
///   executor, serialized node-wide by its lock (on the delegate lane, or the
///   contract loop for a round-trip that needs it), with a fresh wasmtime
///   instance + secret-store fsync/redb txn; per-user secret
///   ops are the whole point of hosted mode, so this is the primary flood
///   vector. The existing `DelegateRateLimiter` only backs off a delegate KEY
///   that is repeatedly FAILING; a successful-but-abusive delegate flood is
///   otherwise unbounded.
/// - `NodeQueries` — `NodeDiagnostics` clones the full connection map and the
///   hosting-key set inline on the network event loop. We rate-limit it rather
///   than block it: a hosted client may legitimately query diagnostics, and a
///   public proxy that wants to forbid recon entirely should drop it at the
///   proxy allowlist (P4), not here.
///
/// Everything else — `Authenticate`, `Disconnect`, `Close`, `StreamChunk`
/// (control / reassembly, bounded in bytes by `chunk_reassembly`) — does
/// not count, so a client can always authenticate and disconnect even while
/// throttled.
/// Stamp a hosted user's durable last-activity marker (#4561, P5 of #4381,
/// inactive-user TTL). Wraps [`crate::wasm_runtime::stamp_user_last_seen`] with
/// the real wall-clock now and the default debounce, and short-circuits when no
/// secrets dir is configured (empty path ⇒ standalone/test composition with no
/// tree to mark). Cheap on the hot path: a single `stat`, and a write only when
/// the marker is older than the debounce interval.
fn stamp_activity(dir: &crate::server::ActivitySecretsDir, ctx: &UserSecretContext) {
    let base = dir.0.as_ref();
    if base.as_os_str().is_empty() {
        return;
    }
    // Single shared wall-clock source (incl. its clamp-to-0) so the stamp hook
    // and the reclaim sweep can never drift.
    let now = crate::wasm_runtime::wall_clock_unix_secs();
    crate::wasm_runtime::stamp_user_last_seen(
        base,
        ctx.user_id(),
        now,
        crate::wasm_runtime::DEFAULT_LAST_SEEN_DEBOUNCE_SECS,
    );
}

fn is_rate_limited_op(req: &ClientRequest<'_>) -> bool {
    matches!(
        req,
        ClientRequest::ContractOp(_) | ClientRequest::DelegateOp(_) | ClientRequest::NodeQueries(_)
    )
}

/// The contract or delegate a rate-limited request targets, for the rejection
/// text (`contract <id>` / `delegate <key>`). `None` for requests with no single
/// target, such as node queries.
fn rate_limited_target(req: &ClientRequest<'_>) -> Option<String> {
    match req {
        ClientRequest::ContractOp(op) => match op {
            ContractRequest::Put { contract, .. } => {
                Some(format!("contract {}", contract.key().id()))
            }
            ContractRequest::Update { key, .. } => Some(format!("contract {}", key.id())),
            ContractRequest::Get { key, .. }
            | ContractRequest::Subscribe { key, .. }
            | ContractRequest::Unsubscribe { key } => Some(format!("contract {key}")),
            // `ContractRequest` is `#[non_exhaustive]`, so a variant added in
            // freenet-stdlib lands here and falls back to the unnamed message.
            _ => None,
        },
        ClientRequest::DelegateOp(op) => Some(format!("delegate {}", op.key())),
        ClientRequest::Disconnect { .. }
        | ClientRequest::Authenticate { .. }
        | ClientRequest::NodeQueries(_)
        | ClientRequest::Close
        | ClientRequest::StreamChunk { .. }
        | _ => None,
    }
}

/// Encode a [`ClientError`] as a Flatbuffers `HostResponse` tagged with
/// `HostResponseType::Error` (discriminant `5`) and an `Error { msg }` table.
///
/// `freenet-stdlib` 0.12.x's `ClientError::into_fbs_bytes()` tags the union
/// with `HostResponseType::Ok` (`4`), causing Flatbuffers clients to ignore
/// the frame instead of dispatching `onErr`.
fn encode_client_error_fbs(error: &ClientError) -> Vec<u8> {
    const HOST_RESPONSE_TYPE_ERROR: u8 = 5;
    let mut fbb = flatbuffers::FlatBufferBuilder::new();
    let msg = fbb.create_string(&error.to_string());
    let err_start = fbb.start_table();
    fbb.push_slot_always::<flatbuffers::WIPOffset<_>>(4, msg); // Error::VT_MSG
    let err = fbb.end_table(err_start);

    let resp_start = fbb.start_table();
    fbb.push_slot::<u8>(4, HOST_RESPONSE_TYPE_ERROR, 0); // HostResponse::VT_RESPONSE_TYPE
    fbb.push_slot_always::<flatbuffers::WIPOffset<_>>(6, err); // HostResponse::VT_RESPONSE
    let resp = fbb.end_table(resp_start);
    fbb.finish(resp, None);
    fbb.finished_data().to_vec()
}

#[allow(clippy::too_many_arguments)]
async fn process_client_request(
    client_id: ClientId,
    msg: Result<Message, axum::Error>,
    request_sender: &mpsc::Sender<ClientConnection>,
    auth_token: Option<&AuthToken>,
    origin_contract: Option<ContractInstanceId>,
    connection_scope: ConnectionScope,
    user_context: Option<&UserSecretContext>,
    op_rate_limiter: Option<&UserOpRateLimiter>,
    activity_secrets_dir: Option<&crate::server::ActivitySecretsDir>,
    api_version: ApiVersion,
    rate_limiter: &mut DelegateRateLimiter,
    conn_state: &mut ConnectionState,
) -> Result<Option<Message>, Option<anyhow::Error>> {
    let raw_msg = match msg {
        Ok(Message::Binary(data)) => data.to_vec(),
        Ok(Message::Text(data)) => data.as_bytes().to_vec(),
        Ok(Message::Close(_)) => return Err(None),
        Ok(Message::Ping(ping)) => return Ok(Some(Message::Pong(ping))),
        Ok(m) => {
            tracing::debug!(msg = ?m, "received random message");
            return Ok(None);
        }
        Err(err) => return Err(Some(err.into())),
    };

    // Decode raw bytes into a ClientRequest based on the encoding protocol.
    // Returns the decoded request or a WebSocket error message to send back.
    fn decode_client_request(
        bytes: &[u8],
        encoding: EncodingProtocol,
    ) -> Result<ClientRequest<'static>, Option<Message>> {
        match encoding {
            EncodingProtocol::Flatbuffers => ClientRequest::try_decode_fbs(bytes)
                .map(|d| d.into_owned())
                .map_err(|err| Some(Message::Binary(err.into_fbs_bytes().into()))),
            EncodingProtocol::Native => bincode::deserialize::<ClientRequest>(bytes)
                .map(|d| d.into_owned())
                .map_err(|err| {
                    match bincode::serialize(&Err::<HostResponse, ClientError>(
                        ErrorKind::DeserializationError {
                            cause: format!("{err}").into(),
                        }
                        .into(),
                    )) {
                        Ok(b) => Some(Message::Binary(b.into())),
                        Err(ser_err) => {
                            tracing::error!("failed to serialize error response: {ser_err}");
                            None
                        }
                    }
                }),
        }
    }

    let req = match decode_client_request(&raw_msg, conn_state.encoding_protoc) {
        Ok(req) => req,
        Err(msg) => return Ok(msg),
    };

    // Handle StreamChunk: reassemble chunked requests from any client.
    // freenet-stdlib 0.2.2+ automatically chunks large ClientRequest messages
    // (>512 KiB), and the server always reassembles them. Both directions
    // (client→server and server→client) chunk transparently above the threshold.
    //
    // Chunks are transport framing, not operations, so they are not counted by
    // the per-user op rate limit below. `chunk_reassembly` limits the bytes
    // they may hold per connection, per hosted user and per node.
    let req = if let ClientRequest::StreamChunk {
        stream_id,
        index,
        total,
        data,
    } = req
    {
        match conn_state
            .reassembly
            .receive_chunk(stream_id, index, total, data)
        {
            Ok(Some(complete)) => {
                match decode_client_request(&complete, conn_state.encoding_protoc) {
                    Ok(req) => req,
                    Err(msg) => return Ok(msg),
                }
            }
            Ok(None) => return Ok(None),
            Err(e) => {
                tracing::warn!(%client_id, error = %e, "streaming reassembly error");
                // Send error response to client instead of killing the connection.
                // A single malformed chunk (duplicate, out-of-range, etc.) should not
                // terminate the entire session. Match the connection's negotiated
                // encoding protocol so Flatbuffers clients do not receive bincode.
                let error: ClientError = ErrorKind::Unhandled {
                    cause: format!("stream reassembly error: {e}").into(),
                }
                .into();
                let serialized = match conn_state.encoding_protoc {
                    EncodingProtocol::Flatbuffers => Ok(encode_client_error_fbs(&error)),
                    EncodingProtocol::Native => {
                        bincode::serialize(&Err::<HostResponse, ClientError>(error))
                            .map_err(|ser_err| ser_err.to_string())
                    }
                };
                let error_msg = match serialized {
                    Ok(b) => Some(Message::Binary(b.into())),
                    Err(ser_err) => {
                        tracing::error!("failed to serialize reassembly error: {ser_err}");
                        None
                    }
                };
                return Ok(error_msg);
            }
        }
    } else {
        req
    };

    // Rate-limit delegate requests that have been failing repeatedly (#3305).
    // If the delegate key is in backoff, reject the request immediately without
    // forwarding it to the node. This prevents a single misbehaving client from
    // flooding the event loop (which caused "node not available" for all clients,
    // #3332) and avoids blocking the connection's event loop with a sleep (which
    // would stall pings, subscriptions, and other responses).
    if let ClientRequest::DelegateOp(ref delegate_req) = req {
        let key_bytes: &[u8] = delegate_req.key().bytes();
        let lane = BackoffLane::for_request(delegate_req);
        if let Some(remaining) = rate_limiter.check_backoff_in(key_bytes, lane) {
            rate_limiter.log_backoff_rejection(client_id, delegate_req.key(), lane, remaining);
            // NOT `DelegateError::Missing`, which this used to send.
            //
            // `Missing` is what the executor returns when a delegate genuinely
            // is not registered on this node. Sending it for a throttled
            // request overloaded it with a second, incompatible meaning, and a
            // client had no way to tell them apart:
            //
            //   - not registered  -> the app is built against a stale delegate
            //                        key; the user must update it, and the
            //                        developer needs to know.
            //   - rate limited    -> transient; back off and retry.
            //
            // Those want opposite responses, and conflating them cost a real
            // user: an app built against a re-keyed ghostkeys delegate told
            // someone to go buy a Ghost Key they already owned
            // (freenet/ghostkeys#21).
            //
            // `ExecutionError` carries a message rather than a key, which is
            // fine here -- the client sent the request, so it knows which
            // delegate. A dedicated `RateLimited { key, retry_after }` variant
            // would be better still, but that is a freenet-stdlib change and
            // this is the fix that does not need one.
            let error: ClientError = ErrorKind::RequestError(RequestError::DelegateError(
                DelegateError::ExecutionError(
                    format!(
                        "delegate {} is rate limited after repeated failures; retry in {} ms",
                        delegate_req.key(),
                        remaining.as_millis()
                    )
                    .into(),
                ),
            ))
            .into();
            let serialized = match conn_state.encoding_protoc {
                EncodingProtocol::Flatbuffers => encode_client_error_fbs(&error),
                EncodingProtocol::Native => {
                    bincode::serialize(&Err::<HostResponse, ClientError>(error))
                        .map_err(|e| Some(anyhow::anyhow!("serialize error: {:?}", e)))?
                }
            };
            return Ok(Some(Message::Binary(serialized.into())));
        }
    }

    // Stamp last-activity for this hosted user on EVERY request (#4561,
    // inactive-user TTL). Done BEFORE the rate-limit check below so a user who
    // is currently being THROTTLED still counts as active and can never be
    // reclaimed as "abandoned" — a rate-limited request is the strongest
    // possible evidence the user is present. Gated on `user_context.is_some()`
    // (hosted mode honored a token), and debounced to ~free on the hot path
    // (a single `stat`, no write, unless the marker is >1h stale). See
    // `stamp_activity`.
    if let (Some(ctx), Some(dir)) = (user_context, activity_secrets_dir) {
        stamp_activity(dir, ctx);
    }

    // Per-user operation rate limit (#4561, P5 of #4381). Bounds how fast a
    // single HOSTED user can issue WORK-CAUSING operations so one visitor cannot
    // flood the node's executor/network. See `is_rate_limited_op` for exactly
    // which requests count — crucially this includes DelegateOp (per-user secret
    // ops run WASM on the SAME serial contract loop and are MORE expensive than
    // a GET/PUT; the existing `DelegateRateLimiter` only backs off FAILING keys,
    // so successful delegate floods were entirely unthrottled) and NodeQueries
    // (NodeDiagnostics clones the connection map + hosting-key set inline on the
    // network loop). The check is GATED on `user_context.is_some()` — i.e.
    // hosted mode honored a user token for this connection — so Local /
    // non-hosted / tokenless connections are NEVER rate-limited (the "never
    // break single-user default" invariant). Reject BEFORE forwarding to the
    // node, so an over-rate request costs no executor/network work; the client
    // retries shortly.
    if let (Some(user_context), Some(limiter)) = (user_context, op_rate_limiter) {
        if limiter.op_limiting_enabled()
            && is_rate_limited_op(&req)
            && !limiter.try_acquire_op(user_context.user_id())
        {
            tracing::debug!(
                %client_id,
                user_id = ?user_context.user_id(),
                "Rejecting operation: per-user operation rate limit exceeded"
            );
            // Name the refused request's target so the client can match the
            // rejection to the request it sent. Without it a client with many
            // requests in flight cannot tell which one to retry, and each
            // rejected request sits out its own timeout (River on
            // try.freenet.org: nothing arrived for 10 s). The key is in the
            // message text, the same way `missing delegate <key>` and the
            // delegate backoff error carry theirs, so the error stays an
            // `OperationError` and no wire format changes.
            let cause = match rate_limited_target(&req) {
                Some(target) => {
                    format!("operation rate limit exceeded for {target}; retry shortly")
                }
                None => "operation rate limit exceeded; retry shortly".to_string(),
            };
            let error: ClientError = ErrorKind::OperationError {
                cause: std::borrow::Cow::Owned(cause),
            }
            .into();
            let serialized = match conn_state.encoding_protoc {
                EncodingProtocol::Flatbuffers => encode_client_error_fbs(&error),
                EncodingProtocol::Native => {
                    bincode::serialize(&Err::<HostResponse, ClientError>(error))
                        .map_err(|e| Some(anyhow::anyhow!("serialize error: {:?}", e)))?
                }
            };
            return Ok(Some(Message::Binary(serialized.into())));
        }
    }

    // Scope check: contract web apps (identified by origin_contract) cannot use NodeQueries.
    // This prevents malicious contracts from exfiltrating peer topology data.
    if origin_contract.is_some() {
        if let ClientRequest::NodeQueries(_) = &req {
            if !conn_state.blocked_node_queries_logged {
                conn_state.blocked_node_queries_logged = true;
                tracing::warn!(
                    %client_id,
                    contract = ?origin_contract,
                    "Blocked NodeQueries from contract web app"
                );
            } else {
                tracing::debug!(
                    %client_id,
                    contract = ?origin_contract,
                    "Blocked NodeQueries from contract web app (repeated on connection)"
                );
            }
            let error: ClientError = ErrorKind::Unhandled {
                cause: std::borrow::Cow::Borrowed(
                    "NodeQueries is not available to contract web applications",
                ),
            }
            .into();
            let serialized = match conn_state.encoding_protoc {
                // Defensive: `freenet-stdlib` 0.12.x does not decode Flatbuffers
                // `NodeQueries` yet, so this keeps framing consistent once it does.
                EncodingProtocol::Flatbuffers => encode_client_error_fbs(&error),
                EncodingProtocol::Native => {
                    bincode::serialize(&Err::<HostResponse, ClientError>(error))
                        .map_err(|e| Some(anyhow::anyhow!("serialize error: {:?}", e)))?
                }
            };
            return Ok(Some(Message::Binary(serialized.into())));
        }
    }

    // Intercept explicit disconnect requests sent by the client as data messages
    if matches!(req, ClientRequest::Disconnect { .. }) {
        // Treat this like a WebSocket close message
        tracing::debug!("Client explicitly sent a Disconnect request, closing connection.");
        return Err(None); // Signal graceful closure to websocket_interface
    }

    // Do not let an in-band `ClientRequest::Authenticate` overwrite the
    // connection's auth token. Connection identity (`auth_token`,
    // `origin_contract`, `user_context`, `connection_scope`) is bound once at
    // WebSocket upgrade from verified credentials (GHSA-824h-7x5x-wfmf).
    // The request is still forwarded so older stdlib clients receive no
    // unexpected error (client_events.rs treats Authenticate as a no-op).

    tracing::debug!(
        req = %crate::util::bounded_debug::ClientRequestSummary(&req),
        "received client request"
    );
    request_sender
        .send(ClientConnection::Request {
            client_id,
            req: Box::new(req),
            auth_token: auth_token.cloned(),
            origin_contract,
            connection_scope,
            // Clone the connection's user context into this request. Every
            // request from this connection carries the SAME context, derived
            // once at upgrade; a client cannot vary it per-request.
            user_context: user_context.cloned(),
            api_version,
        })
        .await
        .map_err(|err| Some(err.into()))?;
    Ok(None)
}

async fn process_host_response<S, E>(
    msg: Option<HostCallbackResult>,
    client_id: ClientId,
    tx: &mut S,
    rate_limiter: &mut DelegateRateLimiter,
    conn_state: &mut ConnectionState,
    evicted: &tokio_util::sync::CancellationToken,
    grant_revoked: &tokio_util::sync::CancellationToken,
) -> anyhow::Result<Option<NewSubscription>>
where
    S: futures::Sink<Message, Error = E> + Unpin,
    E: Into<anyhow::Error>,
{
    let encoding_protoc = conn_state.encoding_protoc;
    match msg {
        Some(HostCallbackResult::Result {
            id,
            result,
            delegate_origin,
        }) => {
            debug_assert_eq!(id, client_id);

            // Update delegate rate limiter based on response (#3305).
            // On success: clear active backoff window and decay the failure streak.
            // On error: extract the delegate key from typed DelegateError variants
            // when available, and fall back to the request's originating
            // `delegate_origin` so flattened OperationError / keyless
            // ExecutionError failures also arm and escalate backoff.
            match &result {
                Ok(HostResponse::DelegateResponse { key, .. }) => {
                    rate_limiter.record_success(key.bytes());
                }
                Err(err) if !matches!(err.kind(), ErrorKind::Disconnect) => {
                    if let ErrorKind::RequestError(RequestError::DelegateError(delegate_err)) =
                        err.kind()
                    {
                        if let Some(key_bytes) = delegate_error_key(delegate_err) {
                            rate_limiter
                                .record_error_in(key_bytes, BackoffLane::for_error(delegate_err));
                        } else if let Some(origin) = delegate_origin {
                            let (key, is_register) = *origin;
                            let lane = if is_register {
                                BackoffLane::Registration
                            } else {
                                BackoffLane::Operations
                            };
                            rate_limiter.record_error_in(&key, lane);
                        }
                    } else if let Some(origin) = delegate_origin {
                        let (key, is_register) = *origin;
                        let lane = if is_register {
                            BackoffLane::Registration
                        } else {
                            BackoffLane::Operations
                        };
                        rate_limiter.record_error_in(&key, lane);
                    }
                }
                _ => {}
            }

            let result = match result {
                Ok(res) => {
                    let response_type = match res {
                        HostResponse::ContractResponse { .. } => "ContractResponse",
                        HostResponse::DelegateResponse { .. } => "DelegateResponse",
                        HostResponse::QueryResponse(_) => "QueryResponse",
                        HostResponse::Ok => "HostResponse::Ok",
                        HostResponse::StreamChunk { .. } => "StreamChunk",
                        HostResponse::StreamHeader { .. } => "StreamHeader",
                        _ => "Unknown",
                    };

                    // Enhanced logging for UPDATE responses
                    match &res {
                        HostResponse::ContractResponse(ContractResponse::UpdateResponse {
                            key,
                            summary,
                        }) => {
                            tracing::debug!(
                                client_id = %id,
                                contract = %key,
                                summary_size = summary.size(),
                                phase = "update_response",
                                "Processing UpdateResponse for WebSocket delivery"
                            );
                        }
                        HostResponse::ContractResponse(_)
                        | HostResponse::DelegateResponse { .. }
                        | HostResponse::QueryResponse(_)
                        | HostResponse::Ok
                        | _ => {
                            tracing::debug!(response = %res, response_type, cli_id = %id, "sending response");
                        }
                    }

                    match res {
                        HostResponse::ContractResponse(ContractResponse::GetResponse {
                            key,
                            contract,
                            state,
                        }) => Ok(ContractResponse::GetResponse {
                            key,
                            contract,
                            state,
                        }
                        .into()),
                        other @ (HostResponse::ContractResponse(_)
                        | HostResponse::DelegateResponse { .. }
                        | HostResponse::QueryResponse(_)
                        | HostResponse::Ok
                        | _) => Ok(other),
                    }
                }
                Err(err) => {
                    tracing::debug!(response = %err, cli_id = %id, "sending response error");
                    Err(err)
                }
            };
            // Log when UPDATE response is about to be sent over WebSocket
            let is_update_response = match &result {
                Ok(HostResponse::ContractResponse(ContractResponse::UpdateResponse {
                    key,
                    ..
                })) => {
                    tracing::debug!(
                        client_id = %client_id,
                        contract = %key,
                        phase = "serializing",
                        "Serializing UpdateResponse for WebSocket delivery"
                    );
                    Some(*key)
                }
                _ => None,
            };

            let stream_content = extract_stream_content(&result);

            let serialized_res = match encoding_protoc {
                EncodingProtocol::Flatbuffers => match result {
                    Ok(res) => res.into_fbs_bytes()?,
                    Err(err) => encode_client_error_fbs(&err),
                },
                EncodingProtocol::Native => bincode::serialize(&result)?,
            };

            // Log serialization completion for UPDATE responses
            if let Some(key) = is_update_response {
                tracing::debug!(
                    client_id = %client_id,
                    contract = %key,
                    size_bytes = serialized_res.len(),
                    phase = "serialized",
                    "Serialized UpdateResponse for WebSocket delivery"
                );
            }

            let send_result = send_response_message(
                tx,
                serialized_res,
                conn_state,
                stream_content,
                evicted,
                grant_revoked,
            )
            .await;

            // Log WebSocket send result for UPDATE responses
            if let Some(key) = is_update_response {
                match &send_result {
                    Ok(()) => {
                        tracing::debug!(
                            client_id = %client_id,
                            contract = %key,
                            phase = "sent",
                            "Successfully sent UpdateResponse over WebSocket"
                        );
                    }
                    Err(err) => {
                        tracing::error!(
                            client_id = %client_id,
                            contract = %key,
                            error = ?err,
                            phase = "error",
                            "Failed to send UpdateResponse over WebSocket"
                        );
                    }
                }
            }

            send_result?;
            Ok(None)
        }
        Some(HostCallbackResult::SubscriptionChannel { key, id, callback }) => {
            debug_assert_eq!(id, client_id);
            Ok(Some(NewSubscription { key, callback }))
        }
        Some(HostCallbackResult::NewId { id: cli_id }) => {
            tracing::debug!(%cli_id, "new client registered");
            Ok(None)
        }
        None => {
            let error: ClientError = ErrorKind::NodeUnavailable.into();
            let result_error = match encoding_protoc {
                EncodingProtocol::Flatbuffers => encode_client_error_fbs(&error),
                EncodingProtocol::Native => {
                    bincode::serialize(&Err::<HostResponse, ClientError>(error))?
                }
            };
            // Best-effort short teardown deadline (WS_CLOSE_TIMEOUT) so a
            // stalled client whose response channel closed does not hold the
            // task open for the full 30s frame timeout.
            if let Err(err) = send_ws_frame_with_timeout(
                tx,
                Message::Binary(result_error.into()),
                WS_CLOSE_TIMEOUT,
            )
            .await
            {
                tracing::debug!(
                    client_id = %client_id,
                    error = %err,
                    "Failed to send disconnect error before closing WebSocket"
                );
            } else if let Err(err) = send_ws_close(tx, None).await {
                tracing::debug!(
                    client_id = %client_id,
                    error = %err,
                    "Failed to send WebSocket close frame on response channel closure"
                );
            }
            tracing::warn!(
                client_id = %client_id,
                "Response channel closed while handling responses"
            );
            Err(anyhow::anyhow!(
                "response channel closed while handling responses for client {}",
                client_id
            ))
        }
    }
}

impl ClientEventsProxy for WebSocketProxy {
    fn recv(&mut self) -> BoxFuture<'_, Result<OpenRequest<'static>, ClientError>> {
        async move {
            loop {
                let msg = self.proxy_server_request.recv().await;
                if let Some(msg) = msg {
                    if let Some(reply) = self.internal_proxy_recv(msg).await? {
                        break Ok(reply.into_owned());
                    }
                } else {
                    break Err(ClientError::from(ErrorKind::ChannelClosed));
                }
            }
        }
        .boxed()
    }

    fn send(
        &mut self,
        id: ClientId,
        result: Result<HostResponse, ClientError>,
    ) -> BoxFuture<'_, Result<(), ClientError>> {
        self.send_with_delegate_origin(id, result, None)
    }

    fn send_with_delegate_origin(
        &mut self,
        id: ClientId,
        result: Result<HostResponse, ClientError>,
        delegate_origin: Option<([u8; 32], bool)>,
    ) -> BoxFuture<'_, Result<(), ClientError>> {
        async move {
            // Log UPDATE responses specifically
            match &result {
                Ok(HostResponse::ContractResponse(
                    freenet_stdlib::client_api::ContractResponse::UpdateResponse { key, summary },
                )) => {
                    tracing::debug!(
                        client_id = %id,
                        contract = %key,
                        summary_size = summary.size(),
                        "WebSocket send() called with UpdateResponse"
                    );
                }
                Ok(other_response) => {
                    tracing::debug!(
                        client_id = %id,
                        response = %other_response,
                        "WebSocket send() called with response"
                    );
                }
                Err(error) => {
                    tracing::debug!(
                        client_id = %id,
                        error = %crate::util::bounded_debug::DisplayPreview(error),
                        "WebSocket send() called with error"
                    );
                }
            }

            if let Some(ch) = self.response_channels.remove(&id) {
                // Log success/failure of sending UPDATE responses
                if let Ok(HostResponse::ContractResponse(
                    freenet_stdlib::client_api::ContractResponse::UpdateResponse { key, .. },
                )) = &result
                {
                    tracing::debug!(
                        client_id = %id,
                        contract = %key,
                        "Found WebSocket channel, sending UpdateResponse"
                    );
                }

                // Check if this is an UPDATE response and extract key before moving result
                let update_key = match &result {
                    Ok(HostResponse::ContractResponse(
                        freenet_stdlib::client_api::ContractResponse::UpdateResponse {
                            key, ..
                        },
                    )) => Some(*key),
                    _ => None,
                };

                let should_rm = result
                    .as_ref()
                    .map_err(|err| matches!(err.kind(), ErrorKind::Disconnect))
                    .err()
                    .unwrap_or(false);

                let send_result = ch.tx.try_send(HostCallbackResult::Result {
                    id,
                    result,
                    delegate_origin: delegate_origin.map(Box::new),
                });

                // Log UPDATE response send result
                if let Some(key) = update_key {
                    match send_result.is_ok() {
                        true => {
                            tracing::debug!(
                                client_id = %id,
                                contract = %key,
                                phase = "sent",
                                "Successfully sent UpdateResponse to client"
                            );
                        }
                        false => {
                            tracing::error!(
                                client_id = %id,
                                contract = %key,
                                phase = "error",
                                "Failed to send UpdateResponse - channel send failed"
                            );
                        }
                    }
                }

                match send_result {
                    Ok(()) if !should_rm => {
                        // still alive connection, keep it
                        self.response_channels.insert(id, ch);
                    }
                    Ok(()) => {
                        tracing::info!(
                            client_id = %id,
                            "Dropped connection to client"
                        );
                    }
                    Err(mpsc::error::TrySendError::Full(_)) => {
                        tracing::warn!(
                            client_id = %id,
                            "Dropping slow WebSocket client: response queue full"
                        );
                        ch.evict();
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => {
                        tracing::info!(
                            client_id = %id,
                            "Dropped connection to client (response channel closed)"
                        );
                    }
                }
            } else {
                // Log when client is not found for UPDATE responses
                match &result {
                    Ok(HostResponse::ContractResponse(
                        freenet_stdlib::client_api::ContractResponse::UpdateResponse {
                            key, ..
                        },
                    )) => {
                        tracing::error!(
                            client_id = %id,
                            contract = %key,
                            "Client not found in WebSocket response channels for UpdateResponse"
                        );
                    }
                    _ => {
                        tracing::warn!(
                            client_id = %id,
                            "Client not found in response channels"
                        );
                    }
                }
            }
            Ok(())
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use freenet_stdlib::client_api::streaming::{
        CHUNK_SIZE, CHUNK_THRESHOLD, ReassemblyBuffer, chunk_request,
    };

    /// The hosted-mode flag is the gate: with it OFF, a presented user token is
    /// ignored entirely and no per-user context is derived (single-user).
    #[test]
    fn hosted_mode_off_ignores_user_token() {
        assert!(
            derive_user_context(false, Some("some-user-token")).is_none(),
            "flag off must ignore the token entirely"
        );
        assert!(derive_user_context(false, None).is_none());
        assert!(derive_user_context(false, Some("")).is_none());
    }

    /// With hosted mode ON, a non-empty token yields a context; an absent or
    /// empty token yields no context.
    #[test]
    fn hosted_mode_on_honors_only_a_nonempty_token() {
        assert!(
            derive_user_context(true, Some("alice")).is_some(),
            "flag on + token must derive a context"
        );
        assert!(
            derive_user_context(true, None).is_none(),
            "flag on + no token => no context"
        );
        assert!(
            derive_user_context(true, Some("")).is_none(),
            "flag on + empty token => no context (not an empty-token namespace)"
        );
    }

    /// The derived namespace depends only on the token bytes: same token =>
    /// same UserId; different tokens => different UserId. This pins that the
    /// flag-gated boundary feeds the token straight into the (deterministic)
    /// derivation with no other inputs.
    #[test]
    fn derived_context_namespace_tracks_only_the_token() {
        let a = derive_user_context(true, Some("alice")).unwrap();
        let a_again = derive_user_context(true, Some("alice")).unwrap();
        let b = derive_user_context(true, Some("bob")).unwrap();
        assert_eq!(a.user_id(), a_again.user_id());
        assert_ne!(a.user_id(), b.user_id());
    }

    // ---- refuse-plaintext-token secure-connection gate (#4381) ----

    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

    const LOOPBACK_V4: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST); // 127.0.0.1
    const LOOPBACK_V4_ALT: IpAddr = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 5)); // 127/8
    const LOOPBACK_V6: IpAddr = IpAddr::V6(Ipv6Addr::LOCALHOST); // ::1
    const PUBLIC_V4: IpAddr = IpAddr::V4(Ipv4Addr::new(203, 0, 113, 7)); // TEST-NET-3
    const LAN_V4: IpAddr = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 50)); // private but NOT loopback

    /// A TCP peer at `ip`, as the serve path records it.
    fn peer_at(ip: IpAddr) -> ClientPeer {
        ClientPeer::tcp(std::net::SocketAddr::new(ip, 40000))
    }

    /// `ClientPeer::is_same_host` accepts loopback v4/v6 and v4-mapped-v6 loopback,
    /// and rejects everything else — including a private-but-not-loopback LAN IP
    /// (loopback, not "private", is the trust anchor for the token gate).
    #[test]
    fn loopback_source_detection() {
        let same_host = |ip| peer_at(ip).is_same_host();
        assert!(same_host(LOOPBACK_V4));
        assert!(same_host(LOOPBACK_V4_ALT));
        assert!(same_host(LOOPBACK_V6));
        // ::ffff:127.0.0.1 (IPv4-mapped loopback from a dual-stack socket).
        assert!(same_host("::ffff:127.0.0.1".parse::<IpAddr>().unwrap()));
        assert!(!same_host(PUBLIC_V4));
        assert!(!same_host(LAN_V4));
        // ::ffff:8.8.8.8 (mapped public) must not be treated as loopback.
        assert!(!same_host("::ffff:8.8.8.8".parse::<IpAddr>().unwrap()));
    }

    /// Flag OFF: the gate is inert. A presented token over ANY source/XFP
    /// (even a remote, plaintext one) is `Local` — no rejection path fires. This
    /// proves the whole invariant is hosted-mode-gated and flag-off is unchanged.
    #[test]
    fn gate_flag_off_is_always_local_never_rejects() {
        for source in [Some(PUBLIC_V4), Some(LAN_V4), Some(LOOPBACK_V4), None] {
            for xfp in [false, true] {
                assert_eq!(
                    decide_user_token(false, true, source.map(peer_at), xfp),
                    UserTokenDecision::Local,
                    "flag off must be Local for source={source:?} xfp={xfp}"
                );
            }
        }
    }

    /// No token (any mode/source/XFP): `Local`, never rejected. Token-less
    /// connections are unaffected by the gate in all modes.
    #[test]
    fn gate_no_token_is_always_local() {
        for hosted in [false, true] {
            for source in [Some(PUBLIC_V4), Some(LOOPBACK_V4), None] {
                for xfp in [false, true] {
                    assert_eq!(
                        decide_user_token(hosted, false, source.map(peer_at), xfp),
                        UserTokenDecision::Local,
                        "no token must be Local for hosted={hosted} source={source:?}"
                    );
                }
            }
        }
    }

    /// Hosted ON + token + loopback source + `X-Forwarded-Proto: https` => Honor.
    /// The intended hosted deployment: a same-host TLS-terminating reverse proxy
    /// attesting the browser→proxy hop was TLS (e.g. Caddy, which sets XFP by
    /// default).
    #[test]
    fn gate_loopback_with_https_is_honored() {
        for source in [LOOPBACK_V4, LOOPBACK_V4_ALT, LOOPBACK_V6] {
            assert_eq!(
                decide_user_token(true, true, Some(peer_at(source)), true),
                UserTokenDecision::Honor,
                "loopback {source:?} + XFP=https (intended TLS proxy) must be honored"
            );
        }
    }

    /// Hosted ON + token + loopback source + NO `X-Forwarded-Proto: https` =>
    /// REJECT. This single case now covers BOTH the direct plaintext loopback
    /// connection AND the nginx-default plaintext-proxy gap: nginx's default
    /// rewrites `Host` to the upstream `127.0.0.1:7509` and (without explicit
    /// config) forwards no XFP, so a same-host proxy serving public PLAINTEXT
    /// http presents a loopback source, a local-looking Host, and no XFP — yet
    /// the browser→proxy hop crossed the network in cleartext. Without positive
    /// HTTPS evidence the token is refused: Host is NOT consulted, so it cannot
    /// be used to bypass the gate.
    #[test]
    fn gate_loopback_no_https_is_rejected() {
        for source in [LOOPBACK_V4, LOOPBACK_V4_ALT, LOOPBACK_V6] {
            assert_eq!(
                decide_user_token(true, true, Some(peer_at(source)), false),
                UserTokenDecision::RejectInsecure,
                "loopback {source:?} + NO XFP (direct plaintext or plaintext proxy) \
                 must be rejected — Host must NOT grant trust"
            );
        }
    }

    /// Hosted ON + token + non-loopback source => REJECT for ANY XFP. The token
    /// reached the node directly over the network. XFP is client-spoofable from
    /// off-host and is never consulted here. Covers the directly-exposed
    /// plaintext port and the LAN-exposed port (trust anchor is loopback, NOT
    /// "is_private_ip").
    #[test]
    fn gate_non_loopback_source_is_always_rejected() {
        for source in [PUBLIC_V4, LAN_V4] {
            for xfp in [false, true] {
                assert_eq!(
                    decide_user_token(true, true, Some(peer_at(source)), xfp),
                    UserTokenDecision::RejectInsecure,
                    "non-loopback {source:?} must be rejected (xfp={xfp}) \
                     — spoofable XFP must NOT widen a remote source"
                );
            }
        }
    }

    /// Hosted ON + token + unknown source (`None`) => REJECT (fail closed) for any
    /// XFP. We cannot prove loopback, so we must not honor. In production
    /// ConnectInfo is always present; `None` only arises if the plumbing is missing.
    #[test]
    fn gate_missing_source_fails_closed() {
        for xfp in [false, true] {
            assert_eq!(
                decide_user_token(true, true, None, xfp),
                UserTokenDecision::RejectInsecure,
            );
        }
    }

    /// Regression: an EMPTY `userToken` (`?userToken=` => `Some("")`) must be
    /// treated as no token (Local), NOT rejected as insecure. The call site
    /// computes `has_token` as a NON-EMPTY check, so this gate reports `Local`
    /// for an empty token. The client API still refuses a tokenless connection
    /// on a hosted node (`websocket_commands`); this gate decides only whether
    /// a presented token is honored. It mirrors `derive_user_context`'s
    /// empty-is-absent semantics so the two helpers agree on "empty".
    #[test]
    fn gate_empty_token_is_local_not_rejected() {
        // Replicate the call-site computation of `has_token`.
        let has_token = |t: Option<&str>| t.is_some_and(|t| !t.is_empty());

        // Empty token + hosted on + remote source => Local (the regression).
        assert_eq!(
            decide_user_token(true, has_token(Some("")), Some(peer_at(PUBLIC_V4)), false),
            UserTokenDecision::Local,
            "empty userToken over a remote hosted connection must be Local, not rejected"
        );
        // Empty token + hosted on + loopback + no XFP => Local (no spurious
        // Honor and no rejection either — empty is absent before the gate runs).
        assert_eq!(
            decide_user_token(true, has_token(Some("")), Some(peer_at(LOOPBACK_V4)), false),
            UserTokenDecision::Local,
        );
        // Sanity: a NON-empty token over the same remote source IS rejected, so
        // the empty-token allowance is specifically about emptiness.
        assert_eq!(
            decide_user_token(
                true,
                has_token(Some("alice")),
                Some(peer_at(PUBLIC_V4)),
                false
            ),
            UserTokenDecision::RejectInsecure,
        );
        // Whitespace is intentionally a real (non-empty) token, consistent with
        // derive_user_context — so it IS gated (rejected over a remote source).
        assert_eq!(
            decide_user_token(true, has_token(Some(" ")), Some(peer_at(PUBLIC_V4)), false),
            UserTokenDecision::RejectInsecure,
            "whitespace token is non-empty => treated as a real token"
        );
    }

    /// A hosted node serves its client API only to a connection that presents
    /// a user token. Drives real WebSocket upgrades through the production
    /// router (`connection_info` plus `websocket_commands`) over loopback, as
    /// the hosted reverse proxy reaches the node.
    ///
    /// FALSIFY by removing the hosted-mode check at the top of
    /// `websocket_commands`: the tokenless upgrades succeed.
    #[tokio::test]
    async fn a_hosted_node_refuses_client_api_connections_without_a_user_token() {
        use axum::{Extension, Router};
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;

        async fn serve(hosted: bool) -> std::net::SocketAddr {
            // An ordinary HTTP route beside the client API, standing in for
            // the shell and `/v1/version`: it shares the middleware and must
            // stay reachable without a token.
            let (_proxy, router) = WebSocketProxy::create_router_with_origin_contracts(
                Router::new().route("/v1/version", axum::routing::get(|| async { "version" })),
                crate::server::client_api::OriginContractMap::default(),
            );
            let app = router
                .layer(Extension(crate::server::HostedMode(hosted)))
                .layer(Extension(crate::server::AllowedHosts::default()))
                .layer(Extension(crate::server::AllowedSourceCidrs::default()));
            let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
                .await
                .unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                // Serving ends when the test runtime shuts down; its result is
                // teardown, not a signal.
                drop(
                    axum::serve(
                        listener,
                        app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
                    )
                    .await,
                );
            });
            addr
        }

        // `xfp_https` adds the header the hosted TLS proxy sets, which the node
        // requires before it honours a token from loopback.
        async fn upgrade_at(
            addr: std::net::SocketAddr,
            version: &str,
            query: &str,
            xfp_https: bool,
        ) -> Result<u16, (u16, String)> {
            let mut request = format!("ws://{addr}/{version}/contract/command{query}")
                .into_client_request()
                .unwrap();
            if xfp_https {
                request
                    .headers_mut()
                    .insert("x-forwarded-proto", "https".parse().unwrap());
            }
            match tokio_tungstenite::connect_async(request).await {
                Ok((_socket, response)) => Ok(response.status().as_u16()),
                Err(tokio_tungstenite::tungstenite::Error::Http(response)) => Err((
                    response.status().as_u16(),
                    String::from_utf8_lossy(response.body().as_deref().unwrap_or_default())
                        .into_owned(),
                )),
                Err(other) => panic!("unexpected upgrade error: {other}"),
            }
        }

        async fn upgrade(
            addr: std::net::SocketAddr,
            query: &str,
            xfp_https: bool,
        ) -> Result<u16, (u16, String)> {
            upgrade_at(addr, "v1", query, xfp_https).await
        }

        let hosted = serve(true).await;
        for version in ["v1", "v2"] {
            for query in ["", "?userToken="] {
                let refused = upgrade_at(hosted, version, query, true).await.expect_err(
                    "a hosted node must refuse a client-API connection without a token",
                );
                assert_eq!(refused.0, 403, "{version} query {query:?}");
                assert!(
                    refused.1.contains("requires a user token"),
                    "refused by the token rule, not another check; got {:?}",
                    refused.1
                );
            }
        }
        // A token without the TLS proxy's header is refused by the
        // insecure-token check, which this rule leaves as it was.
        let insecure = upgrade(hosted, "?userToken=hosted-client-api-user", false)
            .await
            .expect_err("a token without X-Forwarded-Proto: https is refused");
        assert_eq!(insecure.0, 403);
        assert!(
            insecure.1.contains("requires a secure"),
            "refused by the insecure-token check; got {:?}",
            insecure.1
        );
        // Other routes behind the same middleware still answer without a token.
        let version = reqwest::get(format!("http://{hosted}/v1/version"))
            .await
            .expect("the HTTP route answers");
        assert_eq!(
            version.status().as_u16(),
            200,
            "a tokenless HTTP route is served"
        );
        assert_eq!(
            upgrade(hosted, "?userToken=hosted-client-api-user", true).await,
            Ok(101),
            "a connection with a user token is served"
        );

        // A node that is not hosted serves a tokenless connection as before.
        let local = serve(false).await;
        assert_eq!(upgrade(local, "", false).await, Ok(101));
    }

    /// The hosted active-user cap (#5773) at the WebSocket boundary, through
    /// the client-API router: at the cap a NEW user's connection is upgraded
    /// and closed with the shell's recovery code (so the shell reloads onto
    /// the busy page), a user who is already active is still admitted, an open
    /// connection holds its user's slot, closing it frees the slot, and one
    /// client address cannot hold more than its share of users.
    ///
    /// FALSIFY: remove the admission block in `websocket_commands` (B is
    /// admitted, no 4401); drop `_admission_guard` at the top of the upgrade
    /// task (the count falls when A's direct guard goes); never drop it, e.g.
    /// `std::mem::forget` (C's slot is never freed); pass `None` as the source
    /// (the sixth user from one address is admitted).
    #[tokio::test]
    async fn a_hosted_node_at_capacity_refuses_new_users_and_admits_active_ones() {
        use crate::server::client_api::hosted_admission::HostedAdmission;
        use axum::{Extension, Router};
        use std::time::Duration;
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;

        type Upgraded = tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >;

        /// Serve the client-API router with `admission` installed, as a hosted
        /// node does. The proxy is driven like the node's client loop, so an
        /// admitted connection reaches its main loop and notices a close.
        async fn serve(admission: &HostedAdmission) -> std::net::SocketAddr {
            let (mut proxy, router) = WebSocketProxy::create_router_with_origin_contracts(
                Router::new(),
                crate::server::client_api::OriginContractMap::default(),
            );
            tokio::spawn(async move { while proxy.recv().await.is_ok() {} });
            let app = router
                .layer(Extension(admission.clone()))
                .layer(Extension(crate::server::HostedMode(true)))
                .layer(Extension(crate::server::AllowedHosts::default()))
                .layer(Extension(crate::server::AllowedSourceCidrs::default()));
            let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
                .await
                .unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                // Serving ends when the test runtime shuts down.
                drop(
                    axum::serve(
                        listener,
                        app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
                    )
                    .await,
                );
            });
            addr
        }
        /// Upgrade as the reverse proxy would forward a browser from
        /// `client_ip`. Every upgrade succeeds; a refusal is a close frame.
        async fn upgrade(addr: std::net::SocketAddr, token: &str, client_ip: &str) -> Upgraded {
            let mut request = format!("ws://{addr}/v1/contract/command?userToken={token}")
                .into_client_request()
                .unwrap();
            request
                .headers_mut()
                .insert("x-forwarded-proto", "https".parse().unwrap());
            request
                .headers_mut()
                .insert("x-freenet-client-ip", client_ip.parse().unwrap());
            tokio_tungstenite::connect_async(request)
                .await
                .expect("upgraded")
                .0
        }
        async fn refused(mut socket: Upgraded) {
            let frame = tokio::time::timeout(Duration::from_secs(10), socket.next())
                .await
                .expect("a refused connection is closed at once");
            match frame {
                Some(Ok(tokio_tungstenite::tungstenite::Message::Close(Some(cf)))) => {
                    assert_eq!(u16::from(cf.code), AUTH_TOKEN_INVALID_CLOSE_CODE);
                    assert_eq!(cf.reason.as_str(), "hosted node at capacity");
                }
                other => panic!("expected the recovery close, got {other:?}"),
            }
        }
        async fn wait_for(admission: &HostedAdmission, active: usize) {
            tokio::time::timeout(Duration::from_secs(10), async {
                while admission.active_users() != active {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "active users stayed {} instead of {active}",
                    admission.active_users()
                )
            });
        }
        let user_of = |token: &str| {
            *crate::wasm_runtime::UserSecretContext::from_token(token.as_bytes()).user_id()
        };

        // The cap.
        let admission = HostedAdmission::new(1).expect("cap 1"); // connection cap 2
        let addr = serve(&admission).await;
        let a_direct = admission.admit_connection(user_of("user-a"), None).unwrap();
        let mut c_socket = upgrade(addr, "user-c", "198.51.100.3").await;
        // The slot is taken before the 101 is sent, so the count is exact here.
        assert_eq!(admission.active_users(), 2);

        refused(upgrade(addr, "user-b", "198.51.100.2").await).await;
        assert_eq!(admission.active_users(), 2, "a refusal takes no slot");

        let _a_socket = upgrade(addr, "user-a", "198.51.100.1").await;
        assert_eq!(admission.active_users(), 2, "an active user is admitted");
        // A's open connection keeps A active after the direct guard goes.
        drop(a_direct);
        assert_eq!(admission.active_users(), 2);
        refused(upgrade(addr, "user-b", "198.51.100.2").await).await;

        // Closing C's connection frees C's slot, and B gets in.
        c_socket.close(None).await.unwrap();
        wait_for(&admission, 1).await;
        let b_socket = upgrade(addr, "user-b", "198.51.100.2").await;
        assert_eq!(admission.active_users(), 2, "B was admitted");
        // A connection dropped without a close frame (a killed tab, a lost
        // network) frees its slot as well.
        drop(b_socket);
        wait_for(&admission, 1).await;

        // The per-source share: cap 100 allows 5 users per address.
        let admission = HostedAdmission::new(100).unwrap();
        let addr = serve(&admission).await;
        let mut held = Vec::new();
        for n in 0..5 {
            held.push(upgrade(addr, &format!("same-{n}"), "203.0.113.9").await);
        }
        assert_eq!(admission.active_users(), 5);
        refused(upgrade(addr, "same-5", "203.0.113.9").await).await;
        held.push(upgrade(addr, "other", "203.0.113.10").await);
        assert_eq!(admission.active_users(), 6, "another address is unaffected");
    }

    /// The production serve path installs the cap from the operator's config
    /// on a hosted node: with `hosted-max-active-users = 1` (connection cap 2)
    /// the third distinct user is refused with the recovery close, and a new
    /// visitor's shell load on either API version gets the busy page, so the
    /// shell routes really hand the installed admission to the page gate.
    ///
    /// FALSIFY: delete the `.layer(Extension(admission))` in
    /// `serve_client_api_in_impl`, or build the admission from a constant
    /// instead of `config.hosted_max_active_users`: the third user is admitted
    /// and the test times out waiting for the close. Pass `None` for the
    /// admission in `web_home_v1` (or the v2 wrapper): that version's shell
    /// load is not a 503.
    #[tokio::test]
    async fn the_served_hosted_node_applies_the_configured_cap() {
        use std::time::Duration;
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let config = crate::config::WebsocketApiConfig {
            address: std::net::Ipv4Addr::LOCALHOST.into(),
            port,
            hosted_mode: true,
            hosted_max_active_users: 1,
            ..Default::default()
        };
        let (_gw, _proxy) =
            crate::server::serve_client_api_with_listener_for_unit_test(config, listener)
                .await
                .unwrap();
        let connect = |n: u8| async move {
            let mut request =
                format!("ws://127.0.0.1:{port}/v1/contract/command?userToken=served-{n}")
                    .into_client_request()
                    .unwrap();
            request
                .headers_mut()
                .insert("x-forwarded-proto", "https".parse().unwrap());
            request.headers_mut().insert(
                "x-freenet-client-ip",
                format!("192.0.2.{n}").parse().unwrap(),
            );
            tokio_tungstenite::connect_async(request)
                .await
                .expect("upgraded")
                .0
        };
        let _first = connect(1).await;
        let _second = connect(2).await;
        let mut third = connect(3).await;
        let frame = tokio::time::timeout(Duration::from_secs(10), third.next())
            .await
            .expect("the third user is closed at once");
        match frame {
            Some(Ok(tokio_tungstenite::tungstenite::Message::Close(Some(cf)))) => {
                assert_eq!(u16::from(cf.code), AUTH_TOKEN_INVALID_CLOSE_CODE);
            }
            other => panic!("expected the recovery close, got {other:?}"),
        }

        let key = freenet_stdlib::prelude::ContractInstanceId::new([3u8; 32]).to_string();
        let client = reqwest::Client::new();
        for path in [
            format!("/v1/contract/web/{key}/"),
            format!("/v2/contract/web/{key}/"),
            format!("/v1/contract/web/{key}/page"),
            format!("/v2/contract/web/{key}/page"),
        ] {
            let response = client
                .get(format!("http://127.0.0.1:{port}{path}"))
                .header("sec-fetch-dest", "document")
                .header("x-forwarded-proto", "https")
                .header("x-freenet-client-ip", "192.0.2.9")
                .send()
                .await
                .expect("the shell route answers");
            assert_eq!(response.status().as_u16(), 503, "{path}");
            assert!(
                response.text().await.unwrap().contains("Get Freenet"),
                "{path}: the busy page"
            );
        }
    }

    /// GHSA-824h-7x5x-wfmf: the scope `connection_info` attaches to a request
    /// follows the transport's peer address, through the real middleware. It is
    /// what the upgrade path carries into the connection, so a wrong or
    /// constant value here would attest an off-host client.
    ///
    /// Forwarding headers naming loopback must not make a remote peer local.
    ///
    /// FALSIFY: in `connection_info`, replace `ConnectionScope::from_peer(peer)`
    /// with `ConnectionScope::Local` (the remote and missing arms fail) or with
    /// `ConnectionScope::Remote` (the loopback arms fail).
    #[tokio::test]
    async fn middleware_attaches_the_scope_of_the_transport_peer() {
        use axum::{Extension, Router, body::Body, http::Request, routing::get};
        use std::net::SocketAddr;
        use tower::ServiceExt;

        async fn scope(Extension(scope): Extension<ConnectionScope>) -> String {
            format!("{scope:?}")
        }

        for (peer, expected) in [
            (Some("127.0.0.1:40000"), ConnectionScope::Local),
            (Some("[::1]:40000"), ConnectionScope::Local),
            (Some("[::ffff:127.0.0.1]:40000"), ConnectionScope::Local),
            (Some("203.0.113.7:40000"), ConnectionScope::Remote),
            (Some("192.168.1.50:40000"), ConnectionScope::Remote),
            (Some("[::ffff:192.168.1.50]:40000"), ConnectionScope::Remote),
            (None, ConnectionScope::Remote),
        ] {
            let router = Router::new()
                .route("/", get(scope))
                .layer(axum::middleware::from_fn(connection_info))
                .layer(Extension(crate::server::HostedMode(false)))
                .layer(Extension(crate::server::AllowedHosts::default()))
                .layer(Extension(crate::server::AllowedSourceCidrs::default()));
            let mut req = Request::builder()
                .uri("/")
                .header("x-forwarded-for", "127.0.0.1")
                .header("x-freenet-client-ip", "127.0.0.1");
            if let Some(peer) = peer {
                let addr: SocketAddr = peer.parse().unwrap();
                req = req.extension(axum::extract::ConnectInfo(addr));
            }
            let resp = router
                .oneshot(req.body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(resp.status(), axum::http::StatusCode::OK, "{peer:?}");
            let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap();
            assert_eq!(
                String::from_utf8_lossy(&body),
                format!("{expected:?}"),
                "{peer:?}"
            );
        }
    }

    /// Integration-level check that the `connection_info` middleware actually
    /// enforces the gate end-to-end (not just the pure helper): it reads the
    /// `ConnectInfo<SocketAddr>` source, the `X-Forwarded-Proto` header, and the
    /// `userToken`, and returns 403 for an insecure hosted token while passing
    /// everything else through. Builds a minimal router that layers
    /// `connection_info` over a trivial 200 handler, mirroring the production
    /// extension stack (`HostedMode`, `AllowedHosts`, `AllowedSourceCidrs`).
    ///
    /// These requests are NOT WebSocket upgrades (no `Upgrade: websocket`), so
    /// the Origin/Host CSWSH check is skipped — this isolates the user-token gate.
    #[tokio::test]
    async fn middleware_rejects_insecure_hosted_token_and_passes_rest() {
        use axum::{Extension, Router, body::Body, http::Request, http::StatusCode, routing::get};
        use std::net::SocketAddr;
        use tower::ServiceExt;

        async fn handler() -> &'static str {
            "ok"
        }

        // `connection_info` inserts `Extension<Option<UserSecretContext>>`,
        // `Extension<Option<AuthToken>>`, and `Extension<EncodingProtocol>` and
        // then calls the next service; the trivial handler ignores them. The
        // three extractor Extensions it READS must be present or it 500s.
        fn router(hosted: bool) -> Router {
            Router::new()
                .route("/", get(handler))
                .layer(axum::middleware::from_fn(connection_info))
                .layer(Extension(crate::server::HostedMode(hosted)))
                .layer(Extension(crate::server::AllowedHosts::default()))
                .layer(Extension(crate::server::AllowedSourceCidrs::default()))
        }

        // The gate reads only the `X-Forwarded-Proto` header and the
        // `ConnectInfo<SocketAddr>` source — `Host` is NOT consulted (it is
        // proxy-rewritable and cannot grant trust), so the helper does not set
        // it. `xfp_https` sets `X-Forwarded-Proto: https` when true.
        fn req(
            hosted_uri_token: Option<&str>,
            source: Option<SocketAddr>,
            xfp_https: bool,
        ) -> Request<Body> {
            let uri = match hosted_uri_token {
                Some(t) => format!("/?userToken={t}"),
                None => "/".to_string(),
            };
            let mut builder = Request::builder().uri(uri);
            if xfp_https {
                builder = builder.header("x-forwarded-proto", "https");
            }
            if let Some(addr) = source {
                builder = builder.extension(axum::extract::ConnectInfo(addr));
            }
            builder.body(Body::empty()).unwrap()
        }

        let loopback: SocketAddr = ([127, 0, 0, 1], 12345).into();
        let public: SocketAddr = ([203, 0, 113, 7], 443).into();

        // Hosted ON + token + remote plaintext => 403 (the leak-prevention case).
        let resp = router(true)
            .oneshot(req(Some("alice"), Some(public), false))
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::FORBIDDEN,
            "insecure hosted token must be rejected at the middleware"
        );

        // Hosted ON + token + remote + spoofed XFP https => still 403.
        let resp = router(true)
            .oneshot(req(Some("alice"), Some(public), true))
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::FORBIDDEN,
            "XFP from a remote source must not bypass the gate"
        );

        // Hosted ON + token + loopback + XFP https => 200 (intended same-host TLS
        // proxy; e.g. Caddy, which sets X-Forwarded-Proto: https by default).
        let resp = router(true)
            .oneshot(req(Some("alice"), Some(loopback), true))
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "loopback + XFP=https (TLS proxy) hosted token must be honored"
        );

        // Hosted ON + token + loopback + NO XFP => 403. Covers BOTH a direct
        // plaintext loopback connection AND the nginx-default plaintext-proxy
        // gap (loopback source, local-looking rewritten Host, no XFP): without
        // positive HTTPS evidence the token is refused. Host is NOT consulted,
        // so it cannot be used to bypass the gate.
        let resp = router(true)
            .oneshot(req(Some("alice"), Some(loopback), false))
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::FORBIDDEN,
            "loopback + no XFP (direct plaintext or plaintext proxy) must be rejected"
        );

        // Hosted OFF + token + remote => 200 (gate inert; token ignored, Local).
        let resp = router(false)
            .oneshot(req(Some("alice"), Some(public), false))
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "flag off must not reject; token is ignored, not gated"
        );

        // No token + remote (any mode) => 200 (unaffected by the gate).
        let resp = router(true)
            .oneshot(req(None, Some(public), false))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let resp = router(false)
            .oneshot(req(None, Some(public), false))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        // Hosted ON + EMPTY token (`/?userToken=`) + remote => 200, NOT 403:
        // an empty token is no token, so the middleware does not gate it as
        // insecure. (A client-API connection without a token is refused
        // separately, by `websocket_commands`; this router has no such route.)
        let resp = router(true)
            .oneshot(req(Some(""), Some(public), false))
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "empty userToken over a remote hosted connection must be Local (200), not rejected"
        );
    }

    /// The WebSocket upgrade's Origin policy, for each kind of Host.
    ///
    /// Drives the real `connection_info` middleware with the production
    /// `build_allowed_hosts` output for a loopback node on 7509 that also
    /// lists `try.freenet.org` (the hosted-mode reverse proxy passes that
    /// Host through), plus a Tailnet CIDR.
    #[tokio::test]
    async fn ws_upgrade_origin_policy() {
        use axum::{Extension, Router, body::Body, http::Request, http::StatusCode, routing::get};
        use tower::ServiceExt;

        async fn handler() -> &'static str {
            "ok"
        }
        let allowed_hosts: crate::server::AllowedHosts =
            crate::server::AllowedHosts::from(crate::server::build_allowed_hosts(
                std::net::Ipv4Addr::LOCALHOST.into(),
                7509,
                &["try.freenet.org".to_string()],
            ));
        let router = Router::new()
            .route("/v1/contract/command", get(handler))
            .layer(axum::middleware::from_fn(connection_info))
            .layer(Extension(crate::server::HostedMode(false)))
            .layer(Extension(allowed_hosts))
            .layer(Extension(cidrs(&["100.64.0.0/10"])));

        async fn status(router: &Router, host: &str, origin: Option<&str>) -> StatusCode {
            let mut builder = Request::builder()
                .uri("/v1/contract/command")
                .header("host", host)
                .header("upgrade", "websocket")
                .header("connection", "Upgrade");
            if let Some(origin) = origin {
                builder = builder.header("origin", origin);
            }
            router
                .clone()
                .oneshot(builder.body(Body::empty()).unwrap())
                .await
                .unwrap()
                .status()
        }

        let allowed: &[(&str, Option<&str>)] = &[
            // Non-browser clients (fdev, riverctl, CLIs) send no Origin.
            ("127.0.0.1:7509", None),
            // The node's own shell page.
            ("127.0.0.1:7509", Some("http://127.0.0.1:7509")),
            ("localhost:7509", Some("http://localhost:7509")),
            ("[::1]:7509", Some("http://[::1]:7509")),
            // A local dev server on another port (e.g. `dx serve`).
            ("127.0.0.1:7509", Some("http://localhost:8080")),
            // Hosted mode: Origin authority equals an allowed Host.
            ("try.freenet.org", Some("https://try.freenet.org")),
            // LAN and Tailnet access by IP, from the shell served there.
            ("192.168.1.5:7509", Some("http://192.168.1.5:7509")),
            ("100.64.1.5:7509", Some("http://100.64.1.5:7509")),
        ];
        for (host, origin) in allowed {
            assert_eq!(
                status(&router, host, *origin).await,
                StatusCode::OK,
                "Host {host}, Origin {origin:?} must be accepted"
            );
        }

        let forbidden: &[(&str, &str)] = &[
            ("127.0.0.1:7509", "https://evil.example"),
            ("127.0.0.1:7509", "http://127.0.0.1.evil.com"),
            ("127.0.0.1:7509", "http://localhost.evil.com"),
            ("localhost:7509", "https://evil.example"),
            ("[::1]:7509", "https://evil.example"),
            // An opaque origin.
            ("127.0.0.1:7509", "null"),
            ("localhost:7509", "null"),
            ("100.64.1.5:7509", "null"),
            ("192.168.1.5:7509", "null"),
            // An allowed hostname does not admit a foreign Origin.
            ("try.freenet.org", "https://evil.example"),
            ("try.freenet.org", "null"),
            // An unlisted name in both Host and Origin.
            ("other.example:7509", "http://other.example:7509"),
        ];
        for (host, origin) in forbidden {
            assert_eq!(
                status(&router, host, Some(origin)).await,
                StatusCode::FORBIDDEN,
                "Host {host}, Origin {origin} must be refused"
            );
        }
    }

    /// A native app grant connection (#5264) still passes the upgrade's Origin
    /// gate: it carries its token in the `Authorization` header and, as a
    /// non-browser client, no `Origin`. `connection_info` must admit it and
    /// record the header token, which `websocket_commands` requires before it
    /// consults the grant store. A native WebSocket library that adds a
    /// loopback `Origin` is admitted too; a foreign Origin is refused whatever
    /// token it presents.
    #[tokio::test]
    async fn ws_upgrade_admits_native_grant_connections() {
        use axum::{Extension, Router, body::Body, http::Request, http::StatusCode, routing::get};
        use tower::ServiceExt;

        async fn handler(Extension(source): Extension<UpgradeTokenSource>) -> String {
            source.from_header.to_string()
        }
        let allowed_hosts: crate::server::AllowedHosts = crate::server::AllowedHosts::from(
            crate::server::build_allowed_hosts(std::net::Ipv4Addr::LOCALHOST.into(), 7509, &[]),
        );
        let router = Router::new()
            .route("/v1/contract/command", get(handler))
            .layer(axum::middleware::from_fn(connection_info))
            .layer(Extension(crate::server::HostedMode(false)))
            .layer(Extension(allowed_hosts))
            .layer(Extension(crate::server::AllowedSourceCidrs::default()));

        async fn call(router: &Router, host: &str, origin: Option<&str>) -> (StatusCode, String) {
            let mut builder = Request::builder()
                .uri("/v1/contract/command?encodingProtocol=native")
                .header("host", host)
                .header("upgrade", "websocket")
                .header("connection", "Upgrade")
                .header("authorization", "Bearer grant-token-value");
            if let Some(origin) = origin {
                builder = builder.header("origin", origin);
            }
            let resp = router
                .clone()
                .oneshot(builder.body(Body::empty()).unwrap())
                .await
                .unwrap();
            let status = resp.status();
            let body = axum::body::to_bytes(resp.into_body(), 1024).await.unwrap();
            (status, String::from_utf8_lossy(&body).into_owned())
        }

        for (host, origin) in [
            ("127.0.0.1:7509", None),
            ("localhost:7509", None),
            ("[::1]:7509", None),
            ("127.0.0.1:7509", Some("http://127.0.0.1:7509")),
            ("127.0.0.1:7509", Some("http://localhost")),
        ] {
            assert_eq!(
                call(&router, host, origin).await,
                (StatusCode::OK, "true".to_string()),
                "grant upgrade with Host {host}, Origin {origin:?} must pass with a header token"
            );
        }
        for origin in ["https://evil.example", "null"] {
            assert_eq!(
                call(&router, "127.0.0.1:7509", Some(origin)).await.0,
                StatusCode::FORBIDDEN,
                "a bearer token does not admit Origin {origin}"
            );
        }
    }

    /// Drives `connection_info` as a WebSocket upgrade and returns the status.
    async fn ws_upgrade_status(
        router: &axum::Router,
        host: &str,
        origin: Option<&str>,
        forwarded_proto: Option<&str>,
    ) -> axum::http::StatusCode {
        use axum::{body::Body, http::Request};
        use tower::ServiceExt;
        let mut builder = Request::builder()
            .uri("/v1/contract/command")
            .header("host", host)
            .header("upgrade", "websocket")
            .header("connection", "Upgrade");
        if let Some(origin) = origin {
            builder = builder.header("origin", origin);
        }
        if let Some(proto) = forwarded_proto {
            builder = builder.header("x-forwarded-proto", proto);
        }
        router
            .clone()
            .oneshot(builder.body(Body::empty()).unwrap())
            .await
            .unwrap()
            .status()
    }

    fn origin_gate_router(
        hosted: bool,
        bind: std::net::IpAddr,
        extra_hosts: &[&str],
    ) -> axum::Router {
        use axum::{Extension, Router, routing::get};
        async fn handler() -> &'static str {
            "ok"
        }
        let extra: Vec<String> = extra_hosts.iter().map(|h| h.to_string()).collect();
        let allowed_hosts: crate::server::AllowedHosts = crate::server::AllowedHosts::from(
            crate::server::build_allowed_hosts(bind, 7509, &extra),
        );
        Router::new()
            .route("/v1/contract/command", get(handler))
            .layer(axum::middleware::from_fn(connection_info))
            .layer(Extension(crate::server::HostedMode(hosted)))
            .layer(Extension(allowed_hosts))
            .layer(Extension(crate::server::AllowedSourceCidrs::default()))
    }

    /// The upgrade's Origin gate on a HOSTED node (try.freenet.org behind a
    /// TLS proxy that passes the public Host through and sets
    /// `X-Forwarded-Proto: https`). The gate runs before hosted-mode token
    /// handling, so these upgrades carry no user token: an admitted one
    /// reaches the handler, a refused one is 403 here.
    #[tokio::test]
    async fn ws_upgrade_origin_gate_on_a_hosted_node() {
        use axum::http::StatusCode;
        let router = origin_gate_router(
            true,
            std::net::Ipv4Addr::LOCALHOST.into(),
            &["try.freenet.org"],
        );
        let host = "try.freenet.org";
        for (origin, proto) in [
            ("https://try.freenet.org", Some("https")),
            // A proxy that omits X-Forwarded-Proto: authority-only comparison.
            ("https://try.freenet.org", None),
            // Scheme comparison is case-insensitive.
            ("https://try.freenet.org", Some("HTTPS")),
            // Only the first (client-facing) element of a list is compared,
            // so a chain whose last hop was plain HTTP is still `https`.
            ("https://try.freenet.org", Some("https, http")),
            // A plain-HTTP deployment that says so.
            ("http://try.freenet.org", Some("http")),
        ] {
            assert_eq!(
                ws_upgrade_status(&router, host, Some(origin), proto).await,
                StatusCode::OK,
                "Origin {origin}, X-Forwarded-Proto {proto:?}"
            );
        }
        for (origin, proto) in [
            ("https://evil.example", Some("https")),
            ("null", Some("https")),
            // Same authority: the scheme must match X-Forwarded-Proto.
            ("http://try.freenet.org", Some("https")),
            // First element of a list is the client-facing scheme.
            ("http://try.freenet.org", Some("https, http")),
            ("https://try.freenet.org.evil.example", Some("https")),
        ] {
            assert_eq!(
                ws_upgrade_status(&router, host, Some(origin), proto).await,
                StatusCode::FORBIDDEN,
                "Origin {origin}, X-Forwarded-Proto {proto:?}"
            );
        }
        // Host 127.0.0.1 with a non-loopback Origin: refused.
        assert_eq!(
            ws_upgrade_status(
                &router,
                "127.0.0.1:7509",
                Some("https://evil.example"),
                Some("https")
            )
            .await,
            StatusCode::FORBIDDEN
        );
    }

    /// An `--allowed-host` reached on the node's port: the browser sends
    /// `Host: myhost:7509` and `Origin: http://myhost:7509`. Accepted whether
    /// the operator listed the bare name or `name:port`; a different port in
    /// the Origin is refused.
    #[tokio::test]
    async fn ws_upgrade_accepts_a_port_bearing_allowed_host() {
        use axum::http::StatusCode;
        for listed in ["myhost", "myhost:7509"] {
            let router =
                origin_gate_router(false, std::net::Ipv4Addr::UNSPECIFIED.into(), &[listed]);
            assert_eq!(
                ws_upgrade_status(&router, "myhost:7509", Some("http://myhost:7509"), None).await,
                StatusCode::OK,
                "listed as {listed}"
            );
            assert_eq!(
                ws_upgrade_status(&router, "myhost:7509", Some("http://myhost:8080"), None).await,
                StatusCode::FORBIDDEN,
                "listed as {listed}: Origin port differs from Host"
            );
            assert_eq!(
                ws_upgrade_status(&router, "myhost:7509", Some("https://evil.example"), None).await,
                StatusCode::FORBIDDEN,
                "listed as {listed}"
            );
        }
    }

    /// End-to-end wire check (PR #4781): a connection that presents a
    /// stale/invalid auth token is closed with the trusted application close
    /// code `AUTH_TOKEN_INVALID_CLOSE_CODE` (4401). This is the shell's
    /// UNFORGEABLE stale-token signal — it rides the close frame of a socket the
    /// node itself closes, not the message BODY (which a contract's own
    /// `GetResponse` state could echo, the spoof the earlier byte-scan design
    /// allowed). The shell watches for exactly this code to recover autonomously.
    #[tokio::test]
    async fn invalid_auth_token_closes_with_4401_code() {
        use axum::{Extension, Router, response::IntoResponse, routing::get};
        use std::time::Duration;

        // Fake node backend: answer every NewConnection with a fresh id so
        // `new_client_connection` resolves and `websocket_interface` reaches the
        // refused-token close path.
        let (req_tx, mut req_rx) = mpsc::channel::<ClientConnection>(4);
        tokio::spawn(async move {
            while let Some(conn) = req_rx.recv().await {
                if let ClientConnection::NewConnection { callbacks, .. } = conn
                    && callbacks
                        .try_send(HostCallbackResult::NewId {
                            id: ClientId::next(),
                        })
                        .is_err()
                {
                    // The connection under test hung up; nothing left to serve.
                    break;
                }
            }
        });

        async fn ws_handler(
            ws: WebSocketUpgrade,
            Extension(rs): Extension<WebSocketRequest>,
        ) -> impl IntoResponse {
            ws.on_upgrade(move |socket| async move {
                // A `TokenCheck` other than `Valid` drives the refused-token
                // close path.
                // The interface's own return value is not the signal under test:
                // the assertion is the close CODE the client observes.
                drop(
                    websocket_interface(
                        rs,
                        None,
                        None,
                        ConnectionScope::Local,
                        None,
                        None,
                        TokenCheck::Invalid,
                        None,
                        EncodingProtocol::Native,
                        ApiVersion::V1,
                        socket,
                    )
                    .await,
                );
            })
        }

        let app = Router::new()
            .route("/ws", get(ws_handler))
            .layer(Extension(WebSocketRequest(
                req_tx,
                ReassemblyBudget::for_host(),
            )));
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            // Serving ends when the test drops the listener task; its result is
            // teardown noise, not a signal.
            drop(axum::serve(listener, app).await);
        });

        let (mut client, _resp) = tokio_tungstenite::connect_async(format!("ws://{addr}/ws"))
            .await
            .expect("ws connect");

        // The node sends the serialized error frame first, then the close frame;
        // skip anything that is not a Close and read the close code.
        let observed_close_code = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(frame) = client.next().await {
                #[allow(
                    clippy::wildcard_enum_match_arm,
                    reason = "the test reads the CLOSE frame only; every other tungstenite frame kind is deliberately skipped, and that stays right for any variant tungstenite adds"
                )]
                match frame.expect("ws frame") {
                    tokio_tungstenite::tungstenite::Message::Close(Some(cf)) => {
                        return Some(u16::from(cf.code));
                    }
                    tokio_tungstenite::tungstenite::Message::Close(None) => return None,
                    _ => continue,
                }
            }
            None
        })
        .await
        .expect("timed out waiting for the close frame");

        assert_eq!(
            observed_close_code,
            Some(AUTH_TOKEN_INVALID_CLOSE_CODE),
            "an invalid auth token must close the socket with the trusted 4401 code"
        );
    }

    #[test]
    fn grant_lookup_maps_unavailable_to_retry_and_missing_to_invalid() {
        use crate::server::client_api::app_grants::GrantLookup;
        assert!(matches!(
            grant_outcome(GrantLookup::Unavailable),
            Err(TokenCheck::Unavailable)
        ));
        assert!(matches!(
            grant_outcome(GrantLookup::NotFound),
            Err(TokenCheck::GrantNotFound)
        ));
    }

    #[test]
    fn grant_gate_decision() {
        use ConnectionScope::{Local, Remote};
        use GrantGateKind::{Applies, NoGrants, NotHere};
        // The one case that consults the grant store.
        let ok = || GrantGateInputs {
            has_grant_state: true,
            hosted: false,
            token_from_header: true,
            headers_allow_grant: true,
            connection_scope: Local,
        };
        assert_eq!(grant_gate_kind(ok()), Applies);
        // Only a header token is ever a grant.
        assert_eq!(
            grant_gate_kind(GrantGateInputs {
                token_from_header: false,
                ..ok()
            }),
            NoGrants
        );
        // Every other header-token case is "keep the token", not "invalid".
        assert_eq!(
            grant_gate_kind(GrantGateInputs {
                connection_scope: Remote,
                ..ok()
            }),
            NotHere
        );
        assert_eq!(
            grant_gate_kind(GrantGateInputs {
                headers_allow_grant: false,
                ..ok()
            }),
            NotHere
        );
        assert_eq!(
            grant_gate_kind(GrantGateInputs {
                hosted: true,
                ..ok()
            }),
            NotHere
        );
        assert_eq!(
            grant_gate_kind(GrantGateInputs {
                has_grant_state: false,
                ..ok()
            }),
            NotHere
        );
    }

    /// The token-check close codes through the REAL client-API composition
    /// (`serve_client_api_in_impl`, all layers, a real listener): no node runs
    /// behind it, so the grant store is unavailable.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn grant_token_close_codes_through_the_real_upgrade() {
        use std::time::Duration;
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;

        type Client = tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >;

        /// Serve the client API. The receiver yields the attested origin
        /// contract of every GET that reaches the node side.
        async fn serve(
            hosted: bool,
        ) -> (
            u16,
            crate::server::client_api::HttpClientApi,
            tokio::sync::mpsc::UnboundedReceiver<Option<ContractInstanceId>>,
        ) {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();
            let config = crate::config::WebsocketApiConfig {
                address: std::net::Ipv4Addr::LOCALHOST.into(),
                port,
                hosted_mode: hosted,
                ..Default::default()
            };
            let (gw, mut proxy) =
                crate::server::serve_client_api_with_listener_for_unit_test(config, listener)
                    .await
                    .unwrap();
            // Assign connection ids, as the node's client loop would, and
            // report the attested origin of each GET (the probe request; the
            // synthetic Disconnect every closed connection sends is skipped).
            let (opened_tx, opened_rx) = tokio::sync::mpsc::unbounded_channel();
            tokio::spawn(async move {
                while let Ok(req) = proxy.recv().await {
                    if matches!(
                        *req.request,
                        ClientRequest::ContractOp(ContractRequest::Get { .. })
                    ) && opened_tx.send(req.origin_contract).is_err()
                    {
                        // The test stopped listening; keep serving so
                        // connection ids are still assigned.
                        continue;
                    }
                }
            });
            (port, gw, opened_rx)
        }

        /// Open a client-API WebSocket. `token` goes in the `Authorization`
        /// header when `header_token`, else in the query string.
        async fn connect(
            port: u16,
            host: &str,
            token: &str,
            header_token: bool,
            extra: &[(&str, &str)],
            extra_query: &str,
        ) -> Client {
            let query = if header_token {
                extra_query.to_string()
            } else {
                format!("&authToken={token}{extra_query}")
            };
            let url =
                format!("ws://127.0.0.1:{port}/v1/contract/command?encodingProtocol=native{query}");
            let mut request = url.as_str().into_client_request().unwrap();
            request
                .headers_mut()
                .insert(axum::http::header::HOST, host.parse().unwrap());
            if header_token {
                request.headers_mut().insert(
                    axum::http::header::AUTHORIZATION,
                    format!("Bearer {token}").parse().unwrap(),
                );
            }
            for (k, v) in extra {
                request.headers_mut().insert(
                    axum::http::HeaderName::from_bytes(k.as_bytes()).unwrap(),
                    v.parse().unwrap(),
                );
            }
            tokio::time::timeout(
                Duration::from_secs(10),
                tokio_tungstenite::connect_async(request),
            )
            .await
            .expect("connect timed out")
            .expect("upgrade accepted")
            .0
        }

        async fn close_frame(client: &mut Client) -> Option<(u16, String)> {
            tokio::time::timeout(Duration::from_secs(10), async {
                while let Some(frame) = client.next().await {
                    #[allow(
                        clippy::wildcard_enum_match_arm,
                        reason = "only the close frame matters here"
                    )]
                    match frame.ok()? {
                        tokio_tungstenite::tungstenite::Message::Close(Some(cf)) => {
                            return Some((u16::from(cf.code), cf.reason.to_string()));
                        }
                        tokio_tungstenite::tungstenite::Message::Close(None) => return None,
                        _ => continue,
                    }
                }
                None
            })
            .await
            .expect("timed out waiting for the close frame")
        }

        async fn close_code(
            port: u16,
            host: &str,
            header_token: bool,
            extra: &[(&str, &str)],
            extra_query: &str,
        ) -> Option<u16> {
            let token = "a-token-that-is-not-a-shell-page-token";
            let mut client = connect(port, host, token, header_token, extra, extra_query).await;
            close_frame(&mut client).await.map(|(code, _)| code)
        }

        let (port, gw, mut opened) = serve(false).await;
        let local = format!("127.0.0.1:{port}");
        // No node behind the router: the grant store is unavailable.
        assert_eq!(
            close_code(port, &local, true, &[], "").await,
            Some(AUTH_TOKEN_UNAVAILABLE_CLOSE_CODE),
            "a header token on loopback, store unavailable: retry"
        );
        assert_eq!(
            close_code(port, "evil.example:7509", true, &[], "").await,
            Some(AUTH_TOKEN_NOT_USABLE_HERE_CLOSE_CODE),
            "a header token with a non-loopback Host: the grant is not consulted"
        );
        assert_eq!(
            close_code(port, &local, true, &[("x-forwarded-for", "1.2.3.4")], "").await,
            Some(AUTH_TOKEN_NOT_USABLE_HERE_CLOSE_CODE),
            "a header token through a proxy: the grant is not consulted"
        );
        assert_eq!(
            close_code(port, &local, false, &[], "").await,
            Some(AUTH_TOKEN_INVALID_CLOSE_CODE),
            "a query-string token is never a grant: the shell's stale-token code"
        );

        // With a grant store: a stored grant opens a connection, and revoking
        // it closes that connection with the revocation reason.
        let state = gw.app_grants();
        let caps = crate::contract::delegate_capabilities::DelegateCapabilities::new(Arc::new(
            crate::contract::delegate_capabilities::MemoryCapabilityStorage::default(),
        ));
        state.set_local_capabilities(caps.clone());
        let token = crate::contract::delegate_capabilities::GrantToken::generate();
        assert!(
            caps.create_native_grant(
                token.hash(),
                crate::contract::delegate_capabilities::AppIdentity::WebApp(
                    ContractInstanceId::new([4u8; 32])
                ),
                "test",
            )
            .unwrap()
        );
        let app = ContractInstanceId::new([4u8; 32]);
        let mut client = connect(port, &local, token.expose(), true, &[], "").await;
        // Revoke only once the connection is open: a request from it has
        // reached the node carrying the granted app. The live registration
        // alone is not that signal, because it is made BEFORE the grant is
        // read (see `resolve_connection`), so a revocation in that window
        // refuses the upgrade as an unknown grant instead.
        let probe = bincode::serialize(&ClientRequest::ContractOp(ContractRequest::Get {
            key: ContractInstanceId::new([7u8; 32]),
            return_contract_code: false,
            subscribe: false,
            blocking_subscribe: false,
        }))
        .unwrap();
        client
            .send(tokio_tungstenite::tungstenite::Message::Binary(
                probe.into(),
            ))
            .await
            .expect("send a request on the granted connection");
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(10), opened.recv())
                .await
                .expect("timed out waiting for the request to reach the node"),
            Some(Some(app)),
            "a request on the granted connection carries the granted app"
        );
        assert_eq!(state.live_connections(token.hash()), 1);
        assert!(state.revoke(caps.clone(), token.hash()).await.unwrap());
        assert_eq!(
            close_frame(&mut client).await,
            Some((
                AUTH_TOKEN_INVALID_CLOSE_CODE,
                "app grant revoked".to_string()
            ))
        );
        // And a fresh connection with it is refused with the grant wording.
        assert_eq!(
            close_code_with(port, &local, token.expose()).await,
            Some(AUTH_TOKEN_INVALID_CLOSE_CODE)
        );

        // A revocation between the connection's registration and its grant
        // read: the read misses the deleted grant and the upgrade is refused
        // as an unknown grant (4401, grant wording), never opened. This is
        // the window an early readiness signal let the revocation above fall
        // into, giving `AUTH_TOKEN_INVALID` instead of "app grant revoked".
        let token = crate::contract::delegate_capabilities::GrantToken::generate();
        assert!(
            caps.create_native_grant(
                token.hash(),
                crate::contract::delegate_capabilities::AppIdentity::WebApp(app),
                "test",
            )
            .unwrap()
        );
        let release_read = state.hold_next_read();
        let connecting = tokio::spawn({
            let local = local.clone();
            let token = token.expose().to_string();
            async move {
                let mut client = connect(port, &local, &token, true, &[], "").await;
                refusal(&mut client).await
            }
        });
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while state.live_connections(token.hash()) == 0 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the connection registered under its grant"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(state.revoke(caps.clone(), token.hash()).await.unwrap());
        release_read
            .send(())
            .expect("the grant read was held at the gate until now");
        let (error, close) = connecting.await.unwrap();
        assert_eq!(
            close,
            Some((
                AUTH_TOKEN_INVALID_CLOSE_CODE,
                AUTH_TOKEN_INVALID_ERROR.to_string()
            ))
        );
        assert!(
            error.contains("the grant was revoked or never issued"),
            "refused as an unknown grant: {error}"
        );
        assert_eq!(opened.try_recv().ok(), None, "the connection never opened");

        /// The error message the node sends before closing, and the close.
        async fn refusal(client: &mut Client) -> (String, Option<(u16, String)>) {
            let error = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    #[allow(
                        clippy::wildcard_enum_match_arm,
                        reason = "only the binary error frame matters here"
                    )]
                    match client.next().await.expect("socket open").expect("ws frame") {
                        tokio_tungstenite::tungstenite::Message::Binary(b) => {
                            let response: Result<HostResponse, ClientError> =
                                bincode::deserialize(&b).expect("a native response");
                            return response.expect_err("a refusal").to_string();
                        }
                        _ => continue,
                    }
                }
            })
            .await
            .expect("timed out waiting for the error frame");
            (error, close_frame(client).await)
        }
        async fn close_code_with(port: u16, host: &str, token: &str) -> Option<u16> {
            let mut client = connect(port, host, token, true, &[], "").await;
            close_frame(&mut client).await.map(|(code, _)| code)
        }

        // A hosted node serves no grants: a header token is "not usable here"
        // (keep it), never "invalid". A hosted connection needs a user token
        // over a secure (loopback, X-Forwarded-Proto: https) connection, and
        // that forwarding header alone also makes the gate say "not here", so
        // this case cannot isolate the hosted check: without the header the
        // upgrade is refused (403) before the gate runs, and without a user
        // token a hosted node refuses the connection outright. The hosted
        // branch on its own is pinned by `grant_gate_decision`.
        let (hosted_port, _hosted_gw, _hosted_opened) = serve(true).await;
        let hosted_local = format!("127.0.0.1:{hosted_port}");
        assert_eq!(
            close_code(
                hosted_port,
                &hosted_local,
                true,
                &[("x-forwarded-proto", "https")],
                "&userToken=some-hosted-user",
            )
            .await,
            Some(AUTH_TOKEN_NOT_USABLE_HERE_CLOSE_CODE),
            "a header token on a hosted node"
        );
    }

    const EXT_CHROME: &str = "chrome-extension://abcdefghijklmnopabcdefghijklmnop";
    const EXT_FIREFOX: &str = "moz-extension://12345678-1234-4abc-8def-1234567890ab";

    /// `connection_info` lets a browser extension's upgrade (#6861) on only
    /// with exactly one well-formed grant subprotocol and no other token, and
    /// never treats an extension origin as trusted by itself.
    #[tokio::test]
    async fn extension_upgrade_needs_exactly_one_grant_subprotocol() {
        use axum::{Extension, Router, body::Body, http::Request, http::StatusCode, routing::get};
        use tower::ServiceExt;

        async fn handler(
            Extension(source): Extension<UpgradeTokenSource>,
            Extension(auth): Extension<Option<AuthToken>>,
        ) -> String {
            format!(
                "{}|{}|{}",
                source
                    .extension
                    .as_ref()
                    .map_or("-".to_string(), |e| e.origin.clone()),
                source
                    .extension
                    .as_ref()
                    .map_or("-".to_string(), ExtensionUpgrade::protocol),
                auth.is_some()
            )
        }
        let allowed_hosts: crate::server::AllowedHosts = crate::server::AllowedHosts::from(
            crate::server::build_allowed_hosts(std::net::Ipv4Addr::LOCALHOST.into(), 7509, &[]),
        );
        let router = Router::new()
            .route("/v1/contract/command", get(handler))
            .layer(axum::middleware::from_fn(connection_info))
            .layer(Extension(crate::server::HostedMode(false)))
            .layer(Extension(allowed_hosts))
            .layer(Extension(crate::server::AllowedSourceCidrs::default()));

        async fn call(
            router: &Router,
            origin: &str,
            protocols: &[&str],
            extra: &[(&str, &str)],
            query: &str,
        ) -> (StatusCode, String) {
            let mut builder = Request::builder()
                .uri(format!(
                    "/v1/contract/command?encodingProtocol=native{query}"
                ))
                .header("host", "127.0.0.1:7509")
                .header("upgrade", "websocket")
                .header("connection", "Upgrade")
                .header("origin", origin);
            for p in protocols {
                builder = builder.header("sec-websocket-protocol", *p);
            }
            for (k, v) in extra {
                builder = builder.header(*k, *v);
            }
            let resp = router
                .clone()
                .oneshot(builder.body(Body::empty()).unwrap())
                .await
                .unwrap();
            let status = resp.status();
            let body = axum::body::to_bytes(resp.into_body(), 4096).await.unwrap();
            (status, String::from_utf8_lossy(&body).into_owned())
        }

        let max_len_proto = format!(
            "{GRANT_SUBPROTOCOL_PREFIX}{}",
            "a".repeat(MAX_SUBPROTOCOL_TOKEN_LEN)
        );
        let over_max_len_proto = format!(
            "{GRANT_SUBPROTOCOL_PREFIX}{}",
            "a".repeat(MAX_SUBPROTOCOL_TOKEN_LEN + 1)
        );
        assert_eq!(
            call(&router, EXT_CHROME, &["freenet-grant.Abc123"], &[], "").await,
            (
                StatusCode::OK,
                format!("{EXT_CHROME}|freenet-grant.Abc123|false")
            ),
            "the token travels only in the extension upgrade, never as an auth token"
        );
        assert_eq!(
            call(&router, EXT_CHROME, &["freenet-grant.a"], &[], "").await,
            (
                StatusCode::OK,
                format!("{EXT_CHROME}|freenet-grant.a|false")
            ),
            "minimum 1-character grant token is accepted"
        );
        assert_eq!(
            call(&router, EXT_CHROME, &[max_len_proto.as_str()], &[], "").await,
            (
                StatusCode::OK,
                format!("{EXT_CHROME}|{max_len_proto}|false")
            ),
            "grant token of exactly MAX_SUBPROTOCOL_TOKEN_LEN (128) characters is accepted"
        );
        assert_eq!(
            call(
                &router,
                EXT_FIREFOX,
                &["other, freenet-grant.Abc123"],
                &[],
                ""
            )
            .await
            .0,
            StatusCode::OK,
            "other subprotocols alongside are allowed"
        );
        for (why, protocols, extra, query) in [
            ("no subprotocol", &[][..], &[][..], ""),
            (
                "two grants",
                &["freenet-grant.a, freenet-grant.b"][..],
                &[][..],
                "",
            ),
            (
                "two grant headers",
                &["freenet-grant.a", "freenet-grant.b"][..],
                &[][..],
                "",
            ),
            ("empty token", &["freenet-grant."][..], &[][..], ""),
            (
                "token over MAX_SUBPROTOCOL_TOKEN_LEN (129)",
                &[over_max_len_proto.as_str()][..],
                &[][..],
                "",
            ),
            ("not base58", &["freenet-grant.a_b"][..], &[][..], ""),
            (
                "query-string token",
                &["freenet-grant.Abc123"][..],
                &[][..],
                "&authToken=shell-page-token",
            ),
            (
                "authorization header",
                &["freenet-grant.Abc123"][..],
                &[("authorization", "Bearer Abc123")][..],
                "",
            ),
        ] {
            assert_eq!(
                call(&router, EXT_CHROME, protocols, extra, query).await.0,
                StatusCode::FORBIDDEN,
                "{why}"
            );
        }
        // Non-UTF-8 Sec-WebSocket-Protocol values are ignored (not parsed as
        // a valid grant subprotocol) and rejected with 403.
        let non_utf8_req = Request::builder()
            .uri("/v1/contract/command?encodingProtocol=native")
            .header("host", "127.0.0.1:7509")
            .header("upgrade", "websocket")
            .header("connection", "Upgrade")
            .header("origin", EXT_CHROME)
            .header(
                axum::http::header::SEC_WEBSOCKET_PROTOCOL,
                axum::http::HeaderValue::from_bytes(b"freenet-grant.\xff").unwrap(),
            )
            .body(Body::empty())
            .unwrap();
        let non_utf8_resp = router.clone().oneshot(non_utf8_req).await.unwrap();
        assert_eq!(
            non_utf8_resp.status(),
            StatusCode::FORBIDDEN,
            "non-UTF-8 Sec-WebSocket-Protocol header must be refused"
        );
        // Not an extension origin: the ordinary origin policy refuses it.
        assert_eq!(
            call(
                &router,
                "chrome-extension://short",
                &["freenet-grant.Abc123"],
                &[],
                ""
            )
            .await
            .0,
            StatusCode::FORBIDDEN
        );
        // A page origin's subprotocol is not an extension upgrade.
        assert_eq!(
            call(
                &router,
                "http://127.0.0.1:7509",
                &["freenet-grant.Abc123"],
                &[],
                ""
            )
            .await,
            (StatusCode::OK, "-|-|false".to_string())
        );
    }

    #[test]
    fn extension_upgrade_debug_does_not_print_the_token() {
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            axum::http::header::SEC_WEBSOCKET_PROTOCOL,
            "freenet-grant.SecretToken123".parse().unwrap(),
        );
        let upgrade = extension_upgrade_from(&headers, EXT_CHROME, false).unwrap();
        assert_eq!(upgrade.protocol(), "freenet-grant.SecretToken123");
        let source = UpgradeTokenSource {
            from_header: false,
            extension: Some(upgrade),
        };
        let dbg = format!("{source:?}");
        assert!(!dbg.contains("SecretToken123"), "{dbg}");
        assert!(dbg.contains(EXT_CHROME), "{dbg}");
    }

    /// A browser extension's upgrade (#6861) through the real client-API
    /// composition: opened, with the subprotocol echoed and the granted app
    /// attested, only for a grant bound to exactly its origin; refused with a
    /// plain 403 (or 503) before the upgrade in every other case.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn extension_grant_upgrade_through_the_real_router() {
        use crate::contract::delegate_capabilities::{
            AppIdentity, DelegateCapabilities, GrantToken, MemoryCapabilityStorage,
        };
        use std::time::Duration;
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let config = crate::config::WebsocketApiConfig {
            address: std::net::Ipv4Addr::LOCALHOST.into(),
            port,
            ..Default::default()
        };
        let (gw, mut proxy) =
            crate::server::serve_client_api_with_listener_for_unit_test(config, listener)
                .await
                .unwrap();
        let (opened_tx, mut opened) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Ok(req) = proxy.recv().await {
                if matches!(
                    *req.request,
                    ClientRequest::ContractOp(ContractRequest::Get { .. })
                ) && opened_tx.send(req.origin_contract).is_err()
                {
                    continue;
                }
            }
        });
        let local = format!("127.0.0.1:{port}");

        /// Try an extension upgrade. `Ok` with the echoed subprotocol and the
        /// socket, or `Err` with the HTTP status of the refusal.
        async fn upgrade(
            port: u16,
            host: &str,
            origin: &str,
            token: &str,
            extra: &[(&str, &str)],
            query: &str,
        ) -> Result<
            (
                Option<String>,
                tokio_tungstenite::WebSocketStream<
                    tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
                >,
            ),
            u16,
        > {
            let url =
                format!("ws://127.0.0.1:{port}/v1/contract/command?encodingProtocol=native{query}");
            let mut request = url.as_str().into_client_request().unwrap();
            let h = request.headers_mut();
            h.insert(axum::http::header::HOST, host.parse().unwrap());
            h.insert(axum::http::header::ORIGIN, origin.parse().unwrap());
            h.insert(
                axum::http::header::SEC_WEBSOCKET_PROTOCOL,
                format!("{GRANT_SUBPROTOCOL_PREFIX}{token}")
                    .parse()
                    .unwrap(),
            );
            for (k, v) in extra {
                h.insert(
                    axum::http::HeaderName::from_bytes(k.as_bytes()).unwrap(),
                    v.parse().unwrap(),
                );
            }
            match tokio::time::timeout(
                Duration::from_secs(10),
                tokio_tungstenite::connect_async(request),
            )
            .await
            .expect("connect timed out")
            {
                Ok((socket, resp)) => Ok((
                    resp.headers()
                        .get(axum::http::header::SEC_WEBSOCKET_PROTOCOL)
                        .map(|v| v.to_str().unwrap().to_string()),
                    socket,
                )),
                Err(tokio_tungstenite::tungstenite::Error::Http(resp)) => {
                    Err(resp.status().as_u16())
                }
                Err(e) => panic!("unexpected upgrade error: {e}"),
            }
        }

        let app = ContractInstanceId::new([4u8; 32]);
        let token = GrantToken::generate();
        // No node behind the router: the grant store is unavailable.
        assert_eq!(
            upgrade(port, &local, EXT_CHROME, token.expose(), &[], "")
                .await
                .err(),
            Some(503),
            "store unavailable: retry"
        );
        let state = gw.app_grants();
        let caps = DelegateCapabilities::new(Arc::new(MemoryCapabilityStorage::default()));
        state.set_local_capabilities(caps.clone());
        assert_eq!(
            upgrade(port, &local, EXT_CHROME, token.expose(), &[], "")
                .await
                .err(),
            Some(403),
            "an extension origin without a grant"
        );
        assert!(
            caps.create_grant_bound_to(
                token.hash(),
                AppIdentity::WebApp(app),
                "ext",
                Some(EXT_CHROME)
            )
            .unwrap()
        );
        assert_eq!(
            upgrade(port, &local, EXT_FIREFOX, token.expose(), &[], "")
                .await
                .err(),
            Some(403),
            "a grant for origin A from origin B"
        );
        assert_eq!(
            upgrade(
                port,
                &local,
                EXT_CHROME,
                token.expose(),
                &[],
                &format!("&authToken={}", token.expose())
            )
            .await
            .err(),
            Some(403),
            "a query-string token"
        );
        assert_eq!(
            upgrade(
                port,
                &local,
                EXT_CHROME,
                token.expose(),
                &[("x-forwarded-for", "1.2.3.4")],
                ""
            )
            .await
            .err(),
            Some(403),
            "through a proxy"
        );
        assert_eq!(
            upgrade(
                port,
                "localhost.evil.example:7509",
                EXT_CHROME,
                token.expose(),
                &[],
                ""
            )
            .await
            .err(),
            Some(403),
            "a non-loopback Host"
        );

        assert_eq!(
            upgrade(
                port,
                &local,
                EXT_CHROME,
                token.expose(),
                &[("authorization", &format!("Bearer {}", token.expose()))],
                ""
            )
            .await
            .err(),
            Some(403),
            "an Authorization header on an extension upgrade"
        );
        // A native client's grant is not an extension's.
        let native = GrantToken::generate();
        assert!(
            caps.create_grant_bound_to(native.hash(), AppIdentity::WebApp(app), "native", None)
                .unwrap()
        );
        assert_eq!(
            upgrade(port, &local, EXT_CHROME, native.expose(), &[], "")
                .await
                .err(),
            Some(403),
            "a native grant presented by an extension"
        );
        // And an extension's grant is not a native client's: presented in the
        // Authorization header with no Origin, it names no grant (4401).
        {
            let url = format!("ws://127.0.0.1:{port}/v1/contract/command?encodingProtocol=native");
            let mut request = url.as_str().into_client_request().unwrap();
            request.headers_mut().insert(
                axum::http::header::AUTHORIZATION,
                format!("Bearer {}", token.expose()).parse().unwrap(),
            );
            let (mut native_socket, _) = tokio_tungstenite::connect_async(request)
                .await
                .expect("a native upgrade is accepted, then closed");
            let code = tokio::time::timeout(Duration::from_secs(10), async {
                while let Some(frame) = native_socket.next().await {
                    if let Ok(tokio_tungstenite::tungstenite::Message::Close(cf)) = frame {
                        return cf.map(|cf| u16::from(cf.code));
                    }
                }
                None
            })
            .await
            .expect("timed out waiting for the close");
            assert_eq!(code, Some(AUTH_TOKEN_INVALID_CLOSE_CODE));
        }

        let (protocol, mut socket) = upgrade(port, &local, EXT_CHROME, token.expose(), &[], "")
            .await
            .expect("the approved extension connects");
        assert_eq!(
            protocol,
            Some(format!("{GRANT_SUBPROTOCOL_PREFIX}{}", token.expose())),
            "the node echoes the grant subprotocol"
        );
        let probe = bincode::serialize(&ClientRequest::ContractOp(ContractRequest::Get {
            key: ContractInstanceId::new([7u8; 32]),
            return_contract_code: false,
            subscribe: false,
            blocking_subscribe: false,
        }))
        .unwrap();
        socket
            .send(tokio_tungstenite::tungstenite::Message::Binary(
                probe.into(),
            ))
            .await
            .expect("send on the extension connection");
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(10), opened.recv())
                .await
                .expect("timed out waiting for the request to reach the node"),
            Some(Some(app)),
            "a request on the extension connection carries the granted app"
        );
        assert!(state.revoke(caps.clone(), token.hash()).await.unwrap());
        let close = tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(frame) = socket.next().await {
                if let Ok(tokio_tungstenite::tungstenite::Message::Close(cf)) = frame {
                    return cf.map(|cf| (u16::from(cf.code), cf.reason.to_string()));
                }
            }
            None
        })
        .await
        .expect("timed out waiting for the close");
        assert_eq!(
            close,
            Some((
                AUTH_TOKEN_INVALID_CLOSE_CODE,
                "app grant revoked".to_string()
            )),
            "revocation closes it"
        );
        assert_eq!(
            upgrade(port, &local, EXT_CHROME, token.expose(), &[], "")
                .await
                .err(),
            Some(403),
            "a revoked grant"
        );
    }

    /// A token the node could not check (native app grant store unavailable,
    /// #5264) closes with 4503 so a native client keeps its durable token and
    /// retries, instead of the 4401 that means the token is invalid.
    #[tokio::test]
    async fn unavailable_grant_store_closes_with_4503_code() {
        use axum::{Extension, Router, response::IntoResponse, routing::get};
        use std::time::Duration;

        // Fake node backend: answer every NewConnection with a fresh id so
        // `new_client_connection` resolves and `websocket_interface` reaches the
        // refused-token close path.
        let (req_tx, mut req_rx) = mpsc::channel::<ClientConnection>(4);
        tokio::spawn(async move {
            while let Some(conn) = req_rx.recv().await {
                if let ClientConnection::NewConnection { callbacks, .. } = conn
                    && callbacks
                        .try_send(HostCallbackResult::NewId {
                            id: ClientId::next(),
                        })
                        .is_err()
                {
                    // The connection under test hung up; nothing left to serve.
                    break;
                }
            }
        });

        async fn ws_handler(
            ws: WebSocketUpgrade,
            Extension(rs): Extension<WebSocketRequest>,
        ) -> impl IntoResponse {
            ws.on_upgrade(move |socket| async move {
                // A `TokenCheck` other than `Valid` drives the refused-token
                // close path.
                // The interface's own return value is not the signal under test:
                // the assertion is the close CODE the client observes.
                drop(
                    websocket_interface(
                        rs,
                        None,
                        None,
                        ConnectionScope::Local,
                        None,
                        None,
                        TokenCheck::Unavailable,
                        None,
                        EncodingProtocol::Native,
                        ApiVersion::V1,
                        socket,
                    )
                    .await,
                );
            })
        }

        let app = Router::new()
            .route("/ws", get(ws_handler))
            .layer(Extension(WebSocketRequest(
                req_tx,
                ReassemblyBudget::for_host(),
            )));
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            // Serving ends when the test drops the listener task; its result is
            // teardown noise, not a signal.
            drop(axum::serve(listener, app).await);
        });

        let (mut client, _resp) = tokio_tungstenite::connect_async(format!("ws://{addr}/ws"))
            .await
            .expect("ws connect");

        // The node sends the serialized error frame first, then the close frame;
        // skip anything that is not a Close and read the close code.
        let observed_close_code = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(frame) = client.next().await {
                #[allow(
                    clippy::wildcard_enum_match_arm,
                    reason = "the test reads the CLOSE frame only; every other tungstenite frame kind is deliberately skipped, and that stays right for any variant tungstenite adds"
                )]
                match frame.expect("ws frame") {
                    tokio_tungstenite::tungstenite::Message::Close(Some(cf)) => {
                        return Some(u16::from(cf.code));
                    }
                    tokio_tungstenite::tungstenite::Message::Close(None) => return None,
                    _ => continue,
                }
            }
            None
        })
        .await
        .expect("timed out waiting for the close frame");

        assert_eq!(
            observed_close_code,
            Some(AUTH_TOKEN_UNAVAILABLE_CLOSE_CODE),
            "a token that could not be checked must close with 4503, not the invalid-token 4401"
        );
    }

    fn test_conn_state(encoding: EncodingProtocol) -> ConnectionState {
        ConnectionState {
            encoding_protoc: encoding,
            reassembly: BoundedReassembly::new(ReassemblyBudget::for_host(), None),
            next_stream_id: 0,
            blocked_node_queries_logged: false,
        }
    }

    #[test]
    fn test_is_client_disconnect_error() {
        // WebSocket protocol errors
        assert!(is_client_disconnect_error(&anyhow::anyhow!(
            "Connection reset without closing handshake"
        )));
        assert!(is_client_disconnect_error(&anyhow::anyhow!(
            "WebSocket protocol error: Connection reset without closing handshake"
        )));
        assert!(is_client_disconnect_error(&anyhow::anyhow!(
            "Connection closed without performing the closing handshake"
        )));

        // IO errors
        assert!(is_client_disconnect_error(&anyhow::anyhow!(
            "IO error: connection reset by peer"
        )));
        assert!(is_client_disconnect_error(&anyhow::anyhow!(
            "IO error: connection aborted"
        )));
        assert!(is_client_disconnect_error(&anyhow::anyhow!("broken pipe")));
        assert!(is_client_disconnect_error(&anyhow::anyhow!(
            "connection refused"
        )));
        assert!(is_client_disconnect_error(&anyhow::anyhow!(
            "not connected"
        )));

        // Case insensitivity
        assert!(is_client_disconnect_error(&anyhow::anyhow!(
            "CONNECTION RESET BY PEER"
        )));

        // Non-disconnect errors should return false
        assert!(!is_client_disconnect_error(&anyhow::anyhow!(
            "invalid WebSocket handshake"
        )));
        assert!(!is_client_disconnect_error(&anyhow::anyhow!(
            "failed to parse message"
        )));
        assert!(!is_client_disconnect_error(&anyhow::anyhow!(
            "permission denied"
        )));
    }

    #[test]
    fn test_is_localhost_origin() {
        // Valid localhost origins
        assert!(is_localhost_origin("http://localhost"));
        assert!(is_localhost_origin("https://localhost"));
        assert!(is_localhost_origin("http://localhost:3000"));
        assert!(is_localhost_origin("https://localhost:8080"));
        assert!(is_localhost_origin("http://localhost/path"));

        // Valid 127.0.0.1 origins
        assert!(is_localhost_origin("http://127.0.0.1"));
        assert!(is_localhost_origin("https://127.0.0.1"));
        assert!(is_localhost_origin("http://127.0.0.1:50509"));
        assert!(is_localhost_origin("http://127.0.0.1/path"));

        // Valid IPv6 loopback origins
        assert!(is_localhost_origin("http://[::1]"));
        assert!(is_localhost_origin("https://[::1]"));
        assert!(is_localhost_origin("http://[::1]:3000"));
        assert!(is_localhost_origin("http://[::1]/path"));

        // Reject external origins
        assert!(!is_localhost_origin("http://evil.com"));
        assert!(!is_localhost_origin("https://attacker.io:8080"));

        // Reject hostname spoofing (delimiter-aware)
        assert!(!is_localhost_origin("http://localhost.evil.com"));
        assert!(!is_localhost_origin("http://127.0.0.1.evil.com"));

        // Reject empty/garbage
        assert!(!is_localhost_origin(""));
        assert!(!is_localhost_origin("localhost"));
    }

    #[test]
    fn test_is_allowed_host() {
        let allowed: crate::server::AllowedHosts = HashSet::<String>::from_iter(
            [
                "localhost",
                "localhost:7509",
                "127.0.0.1",
                "127.0.0.1:7509",
                "[::1]",
                "[::1]:7509",
                "myhost",
                "myhost:7509",
                "192.168.1.50",
                "192.168.1.50:7509",
                "mynode.example.com",
                "mynode.example.com:7509",
            ]
            .iter()
            .map(|s| s.to_string()),
        )
        .into();

        // Allowed: host with port
        assert!(is_allowed_host(
            &headers_with_host("192.168.1.50:7509"),
            &allowed
        ));
        assert!(is_allowed_host(
            &headers_with_host("mynode.example.com:7509"),
            &allowed
        ));
        assert!(is_allowed_host(
            &headers_with_host("localhost:7509"),
            &allowed
        ));

        // Allowed: host without port
        assert!(is_allowed_host(&headers_with_host("localhost"), &allowed));
        assert!(is_allowed_host(
            &headers_with_host("192.168.1.50"),
            &allowed
        ));

        // Rejected: DNS rebinding
        assert!(!is_allowed_host(
            &headers_with_host("evil.com:7509"),
            &allowed
        ));
        assert!(!is_allowed_host(&headers_with_host("evil.com"), &allowed));

        // Rejected: no Host header
        assert!(!is_allowed_host(&axum::http::HeaderMap::new(), &allowed));

        // Allowed: case insensitive
        assert!(is_allowed_host(&headers_with_host("MyHost:7509"), &allowed));
        assert!(is_allowed_host(
            &headers_with_host("LOCALHOST:7509"),
            &allowed
        ));
    }

    fn headers_with_host(host: &str) -> axum::http::HeaderMap {
        let mut map = axum::http::HeaderMap::new();
        map.insert(
            axum::http::header::HOST,
            axum::http::HeaderValue::from_str(host).unwrap(),
        );
        map
    }

    fn cidrs(list: &[&str]) -> crate::server::AllowedSourceCidrs {
        crate::server::AllowedSourceCidrs(Arc::new(
            list.iter().map(|s| s.parse().unwrap()).collect(),
        ))
    }

    /// Parsing: only the two RFC-compliant shapes (`v4[:port]` and
    /// `[v6][:port]`) are accepted. Every other shape must fail closed.
    #[test]
    fn parse_host_header_ip_variants() {
        // Happy path: IPv4 with and without port.
        assert_eq!(
            parse_host_header_ip("100.64.1.5:7509"),
            Some("100.64.1.5".parse().unwrap())
        );
        assert_eq!(
            parse_host_header_ip("100.64.1.5"),
            Some("100.64.1.5".parse().unwrap())
        );
        // Happy path: bracketed IPv6 with and without port.
        assert_eq!(
            parse_host_header_ip("[fd7a:115c:a1e0::1]:7509"),
            Some("fd7a:115c:a1e0::1".parse().unwrap())
        );
        assert_eq!(
            parse_host_header_ip("[fd7a:115c:a1e0::1]"),
            Some("fd7a:115c:a1e0::1".parse().unwrap())
        );

        // Malformed bracket cases — all rejected. These are the
        // regressions Codex review flagged: trailing junk after `]`
        // used to be silently accepted and would have matched a CIDR.
        assert_eq!(parse_host_header_ip("[100.64.1.5]evil.com"), None);
        assert_eq!(parse_host_header_ip("[100.64.1.5]:7509"), None); // v4 in brackets: no
        assert_eq!(parse_host_header_ip("[fd7a::1]:notaport"), None);
        assert_eq!(parse_host_header_ip("[fd7a::1]garbage"), None);
        assert_eq!(parse_host_header_ip("["), None);
        assert_eq!(parse_host_header_ip("[]"), None);
        assert_eq!(parse_host_header_ip("[::1"), None); // unclosed bracket

        // Unbracketed IPv6 is ambiguous with `host:port`, so rejected.
        assert_eq!(parse_host_header_ip("fd7a:115c:a1e0::1"), None);

        // IPv4 with non-numeric port — rejected.
        assert_eq!(parse_host_header_ip("100.64.1.5:abc"), None);
        assert_eq!(parse_host_header_ip("100.64.1.5:"), None);

        // Hostnames never parse as IPs.
        assert_eq!(parse_host_header_ip("evil.com"), None);
        assert_eq!(parse_host_header_ip("evil.com:7509"), None);
        assert_eq!(parse_host_header_ip("localhost:7509"), None);
        assert_eq!(parse_host_header_ip(""), None);
    }

    /// Regression for the v0.2.47 gap: a user configuring
    /// `allowed-source-cidrs = ["100.64.0.0/10"]` to reach their node via
    /// Tailscale must be able to complete the WebSocket upgrade. The Host
    /// header they send is their own tailnet IP, which is not in
    /// `allowed_hosts` unless duplicated manually. Before the fix, `is_ws_upgrade`
    /// rejected these with 403.
    #[test]
    fn host_header_ip_in_tailscale_cidr_allowed() {
        let allowed = cidrs(&["100.64.0.0/10"]);
        assert!(host_header_ip_in_cidrs(
            &headers_with_host("100.64.1.5:7509"),
            "http://100.64.1.5:7509",
            &allowed,
        ));
        assert!(host_header_ip_in_cidrs(
            &headers_with_host("100.64.1.5"),
            "http://100.64.1.5",
            &allowed,
        ));
        // A neighbouring user's tailnet IP is still inside 100.64.0.0/10;
        // if the operator widened the CIDR, that's the operator's choice.
        assert!(host_header_ip_in_cidrs(
            &headers_with_host("100.127.9.9:7509"),
            "http://100.127.9.9:7509",
            &allowed,
        ));
    }

    /// Regression guard against a CIDR match accidentally widening to any IP:
    /// a non-empty allowlist must still reject IPs outside its ranges.
    #[test]
    fn host_header_ip_outside_cidr_rejected() {
        let allowed = cidrs(&["100.64.0.0/10"]);
        assert!(!host_header_ip_in_cidrs(
            &headers_with_host("8.8.8.8:7509"),
            "http://8.8.8.8:7509",
            &allowed,
        ));
        assert!(!host_header_ip_in_cidrs(
            &headers_with_host("100.128.0.1:7509"),
            "http://100.128.0.1:7509",
            &allowed,
        ));
        assert!(!host_header_ip_in_cidrs(
            &headers_with_host("100.63.255.255:7509"),
            "http://100.63.255.255:7509",
            &allowed,
        ));
    }

    /// DNS-rebinding defense: hostnames must NEVER be accepted via the CIDR
    /// path, even if the attacker sets up a DNS record that resolves to an
    /// IP inside the allowed CIDR. We intentionally do not resolve DNS in
    /// this middleware; only string-parseable IP literals are considered.
    #[test]
    fn host_header_hostname_never_accepted_via_cidr() {
        let allowed = cidrs(&["100.64.0.0/10"]);
        assert!(!host_header_ip_in_cidrs(
            &headers_with_host("evil.com"),
            "http://100.64.1.5",
            &allowed,
        ));
        assert!(!host_header_ip_in_cidrs(
            &headers_with_host("evil.com:7509"),
            "http://100.64.1.5:7509",
            &allowed,
        ));
        // A hostname that happens to look like an IP at a glance is still a
        // hostname to `IpAddr::from_str`, so still rejected.
        assert!(!host_header_ip_in_cidrs(
            &headers_with_host("100-64-1-5.evil.com"),
            "http://100.64.1.5:7509",
            &allowed,
        ));
    }

    /// Default-allow for private/LAN IPs only when the Origin is a
    /// same-IP literal; default-deny for public IPs and for `Origin: null`
    /// (refused on every branch).
    #[test]
    fn host_header_empty_cidrs_accepts_private_with_ip_literal_origin() {
        let empty = crate::server::AllowedSourceCidrs::default();
        // Private (loopback, RFC 1918) + same-IP literal Origin: accepted.
        assert!(host_header_ip_in_cidrs(
            &headers_with_host("127.0.0.1:7509"),
            "http://127.0.0.1:7509",
            &empty,
        ));
        assert!(host_header_ip_in_cidrs(
            &headers_with_host("192.168.1.5:7509"),
            "http://192.168.1.5:7509",
            &empty,
        ));
        // Private Host + Origin: null: REJECTED on the default branch
        // (CSWSH guard against sandboxed iframes on arbitrary sites).
        assert!(!host_header_ip_in_cidrs(
            &headers_with_host("127.0.0.1:7509"),
            "null",
            &empty,
        ));
        assert!(!host_header_ip_in_cidrs(
            &headers_with_host("192.168.1.5:7509"),
            "null",
            &empty,
        ));
        // CGNAT (100.64/10) is NOT private — still requires explicit
        // CIDR even with a same-IP literal Origin (Tailnet users opt in
        // via `--allowed-source-cidrs`).
        assert!(!host_header_ip_in_cidrs(
            &headers_with_host("100.64.1.5:7509"),
            "http://100.64.1.5:7509",
            &empty,
        ));
        // Public IPs always rejected even with a same-IP literal Origin.
        assert!(!host_header_ip_in_cidrs(
            &headers_with_host("8.8.8.8:7509"),
            "http://8.8.8.8:7509",
            &empty,
        ));
    }

    /// Regression for #3957: a node bound to `0.0.0.0` and accessed from
    /// the LAN at its RFC 1918 IP must accept the WS upgrade out of the
    /// box. Reproduces fluffomat's report (Win11 host browsing into an
    /// Alpine VM at `192.168.178.192:7509`, bridged networking) where
    /// `private_network_filter` accepted the connection but the WS
    /// upgrade rejected it because the LAN IP wasn't in `allowed_hosts`
    /// and no `--allowed-source-cidrs` was configured.
    ///
    /// The accepting case is the actual production flow: the shell page
    /// (loaded at `http://<lan-ip>:7509/`) opens a real WebSocket on
    /// behalf of the sandboxed iframe via its postMessage bridge, so the
    /// browser sends `Origin: http://<lan-ip>:7509` — a same-IP literal,
    /// which passes the CSWSH guard. River and Delta both use this
    /// shell-mediated path, so neither relies on the now-rejected
    /// `Origin: null` shortcut on the default-private branch.
    #[test]
    fn lan_ip_accepted_without_explicit_allowlist_3957() {
        let empty = crate::server::AllowedSourceCidrs::default();
        // Production scenario: shell page opens a real WebSocket whose
        // Origin is the gateway's own LAN URL.
        assert!(host_header_ip_in_cidrs(
            &headers_with_host("192.168.178.192:7509"),
            "http://192.168.178.192:7509",
            &empty,
        ));
        // CSWSH guards still hold:

        // - Sandboxed iframe on a 3rd-party site (Origin: null) probing
        //   the LAN-bound gateway: REJECTED by the default-private branch.
        assert!(!host_header_ip_in_cidrs(
            &headers_with_host("192.168.178.192:7509"),
            "null",
            &empty,
        ));
        // - Cross-origin attacker hostname: REJECTED.
        assert!(!host_header_ip_in_cidrs(
            &headers_with_host("192.168.178.192:7509"),
            "https://evil.com",
            &empty,
        ));
        // - Origin spelling a different LAN IP must not hijack via the
        //   same-host check.
        assert!(!host_header_ip_in_cidrs(
            &headers_with_host("192.168.178.192:7509"),
            "http://192.168.178.50:7509",
            &empty,
        ));
    }

    /// Pin: `0.0.0.0` and `::` (unspecified addresses) are NOT acceptable
    /// Host headers on the default-private branch even though
    /// `is_private_ip` returns true for them. No legitimate browser sends
    /// `Host: 0.0.0.0` or `Host: [::]`, so we narrow the default-LAN
    /// surface to actual host IPs.
    #[test]
    fn host_header_unspecified_rejected_on_default_branch() {
        let empty = crate::server::AllowedSourceCidrs::default();
        assert!(!host_header_ip_in_cidrs(
            &headers_with_host("0.0.0.0:7509"),
            "http://0.0.0.0:7509",
            &empty,
        ));
        assert!(!host_header_ip_in_cidrs(
            &headers_with_host("[::]:7509"),
            "http://[::]:7509",
            &empty,
        ));
        // Even with operator CIDR explicitly covering 0.0.0.0/0 — wait,
        // the CIDR validator rejects /0, so the operator path can't
        // actually permit unspecified. This case is reachable only via a
        // crafted CIDR like "0.0.0.0/8", which IS accepted by the
        // validator. Pin the resulting behaviour: unspecified Host inside
        // an explicit operator CIDR remains accepted (operator opt-in).
        let permissive = cidrs(&["0.0.0.0/8"]);
        assert!(host_header_ip_in_cidrs(
            &headers_with_host("0.0.0.0:7509"),
            "http://0.0.0.0:7509",
            &permissive,
        ));
    }

    /// IPv6 CIDRs must work end-to-end, including the bracketed `[v6]:port`
    /// form browsers send in the Host header. To exercise CIDR membership
    /// specifically (not the default-private path) the "outside" case uses
    /// a global-unicast IPv6 (2001:db8::/32 documentation prefix) which is
    /// neither ULA nor link-local nor loopback, so it has no default-allow
    /// path and must be rejected when not in the CIDR.
    #[test]
    fn host_header_ipv6_in_cidr_allowed() {
        let allowed = cidrs(&["fd7a:115c:a1e0::/48"]);
        assert!(host_header_ip_in_cidrs(
            &headers_with_host("[fd7a:115c:a1e0::1]:7509"),
            "http://[fd7a:115c:a1e0::1]:7509",
            &allowed,
        ));
        assert!(host_header_ip_in_cidrs(
            &headers_with_host("[fd7a:115c:a1e0::1]"),
            "http://[fd7a:115c:a1e0::1]",
            &allowed,
        ));
        // Public IPv6 (documentation prefix) outside the /48 — rejected
        // because it isn't ULA/loopback/link-local AND isn't in the CIDR.
        assert!(!host_header_ip_in_cidrs(
            &headers_with_host("[2001:db8::1]:7509"),
            "http://[2001:db8::1]:7509",
            &allowed,
        ));
    }

    /// IPv4-mapped IPv6 (`[::ffff:100.64.1.5]`) in the Host header must be
    /// normalized to IPv4 so an operator's IPv4 CIDR still matches. Mirrors
    /// the same normalization in `is_source_allowed`.
    #[test]
    fn host_header_ipv4_mapped_v6_normalized_to_v4() {
        let allowed = cidrs(&["100.64.0.0/10"]);
        assert!(host_header_ip_in_cidrs(
            &headers_with_host("[::ffff:100.64.1.5]:7509"),
            "http://100.64.1.5:7509",
            &allowed,
        ));
        assert!(host_header_ip_in_cidrs(
            &headers_with_host("[::ffff:100.64.1.5]"),
            "http://[::ffff:100.64.1.5]",
            &allowed,
        ));
        // Mapped v6 OUTSIDE the v4 CIDR still rejected.
        assert!(!host_header_ip_in_cidrs(
            &headers_with_host("[::ffff:8.8.8.8]:7509"),
            "http://8.8.8.8:7509",
            &allowed,
        ));
    }

    /// Missing Host header must not panic and must not accept.
    #[test]
    fn host_header_missing_rejected() {
        let allowed = cidrs(&["100.64.0.0/10"]);
        assert!(!host_header_ip_in_cidrs(
            &axum::http::HeaderMap::new(),
            "http://100.64.1.5:7509",
            &allowed,
        ));
    }

    /// CSWSH regression: an attacker at `https://evil.com` whose browser-side
    /// JS opens `new WebSocket("ws://<victim-tailnet-ip>:7509/...")` sends
    /// `Origin: https://evil.com` along with `Host: <victim-tailnet-ip>:7509`.
    /// The Host IP matches the operator's CIDR, but the Origin does not, so
    /// we must reject. This is the primary guard against cross-site
    /// WebSocket hijacking introduced in earlier iterations of this PR.
    #[test]
    fn cswsh_cross_origin_real_origin_rejected() {
        let allowed = cidrs(&["100.64.0.0/10"]);
        assert!(!host_header_ip_in_cidrs(
            &headers_with_host("100.64.1.5:7509"),
            "https://evil.com",
            &allowed,
        ));
        assert!(!host_header_ip_in_cidrs(
            &headers_with_host("100.64.1.5:7509"),
            "http://evil.com:8080",
            &allowed,
        ));
        // Even an origin that spells an IP but doesn't match the Host IP
        // is rejected — this catches attacker pages hosted on one CIDR
        // peer trying to hijack a different peer.
        assert!(!host_header_ip_in_cidrs(
            &headers_with_host("100.64.1.5:7509"),
            "http://100.64.9.9:7509",
            &allowed,
        ));
    }

    /// Direct browser access (user typed `http://100.64.1.5:7509/` into the
    /// address bar): Origin and Host refer to the same IP. Must be accepted.
    #[test]
    fn direct_browser_access_same_ip_accepted() {
        let allowed = cidrs(&["100.64.0.0/10"]);
        assert!(host_header_ip_in_cidrs(
            &headers_with_host("100.64.1.5:7509"),
            "http://100.64.1.5:7509",
            &allowed,
        ));
        assert!(host_header_ip_in_cidrs(
            &headers_with_host("100.64.1.5:7509"),
            "https://100.64.1.5",
            &allowed,
        ));
    }

    /// `Origin: null` is refused even when the Host IP is inside an
    /// operator-configured CIDR. Freenet's own sandboxed dApp iframe never
    /// needs it: the shell page opens the real WebSocket, so the node sees the
    /// shell's Origin.
    #[test]
    fn origin_null_rejected_even_inside_operator_cidr() {
        let allowed = cidrs(&["100.64.0.0/10"]);
        assert!(!host_header_ip_in_cidrs(
            &headers_with_host("100.64.1.5:7509"),
            "null",
            &allowed,
        ));
        assert!(!host_header_ip_in_cidrs(
            &headers_with_host("[fd7a:115c:a1e0::1]:7509"),
            "null",
            &cidrs(&["fd7a:115c:a1e0::/48"]),
        ));
    }

    /// Unit tests for the Origin host-part extractor.
    #[test]
    fn parse_origin_host_variants() {
        assert_eq!(
            parse_origin_host("http://100.64.1.5:7509"),
            Some("100.64.1.5")
        );
        assert_eq!(parse_origin_host("https://100.64.1.5"), Some("100.64.1.5"));
        assert_eq!(
            parse_origin_host("http://[fd7a:115c:a1e0::1]:7509"),
            Some("fd7a:115c:a1e0::1")
        );
        assert_eq!(parse_origin_host("http://evil.com:8080"), Some("evil.com"));
        // Userinfo (non-standard in Origin, but tolerated).
        assert_eq!(
            parse_origin_host("http://user@100.64.1.5:7509"),
            Some("100.64.1.5")
        );
        // Missing scheme → not a valid Origin.
        assert_eq!(parse_origin_host("evil.com"), None);
        assert_eq!(parse_origin_host(""), None);
    }

    #[test]
    fn test_to_key_array_valid() {
        let key = [42u8; 32];
        assert_eq!(to_key_array(&key), Some(key));
    }

    #[test]
    fn test_to_key_array_wrong_length() {
        assert_eq!(to_key_array(&[0u8; 31]), None);
        assert_eq!(to_key_array(&[0u8; 33]), None);
        assert_eq!(to_key_array(&[]), None);
    }

    #[test]
    fn test_rate_limiter_no_backoff_initially() {
        let limiter = DelegateRateLimiter::new();
        let key = [1u8; 32];
        assert!(limiter.check_backoff(&key).is_none());
    }

    #[test]
    fn test_rate_limiter_backoff_after_error() {
        let mut limiter = DelegateRateLimiter::new();
        let key = [1u8; 32];

        // No backoff before any errors
        assert!(limiter.check_backoff(&key).is_none());

        // Record a failure
        limiter.record_error(&key);

        // Now should be in backoff
        let remaining = limiter.check_backoff(&key);
        assert!(remaining.is_some());
        assert!(remaining.unwrap() > Duration::ZERO);
    }

    #[test]
    fn test_rate_limiter_success_clears_backoff() {
        let mut limiter = DelegateRateLimiter::new();
        let key = [1u8; 32];

        limiter.record_error(&key);
        assert!(limiter.check_backoff(&key).is_some());

        limiter.record_success(&key);
        assert!(limiter.check_backoff(&key).is_none());
    }

    #[test]
    fn test_rate_limiter_independent_keys() {
        let mut limiter = DelegateRateLimiter::new();
        let key_a = [1u8; 32];
        let key_b = [2u8; 32];

        limiter.record_error(&key_a);

        // key_a is in backoff, key_b is not
        assert!(limiter.check_backoff(&key_a).is_some());
        assert!(limiter.check_backoff(&key_b).is_none());

        // Success on key_a doesn't affect key_b
        limiter.record_error(&key_b);
        limiter.record_success(&key_a);
        assert!(limiter.check_backoff(&key_a).is_none());
        assert!(limiter.check_backoff(&key_b).is_some());
    }

    /// #5727: a `Missing` answer arms the OPERATIONS lane, so the registration
    /// that fixes it still goes through, while a registration that keeps
    /// failing (`RegisterError`) is throttled on its own lane.
    #[test]
    fn missing_does_not_block_registration_but_register_errors_do() {
        use freenet_stdlib::client_api::DelegateRequest;
        let code = DelegateCode::from(vec![0u8, 1, 2, 3]);
        let params = Parameters::from(vec![]);
        let container =
            DelegateContainer::Wasm(DelegateWasmAPIVersion::V1(Delegate::from((&code, &params))));
        let key = container.key().clone();
        let register = DelegateRequest::RegisterDelegate {
            delegate: container,
            cipher: [0u8; 32],
            nonce: [0u8; 24],
        };
        let app = DelegateRequest::ApplicationMessages {
            key: key.clone(),
            params: Parameters::from(vec![]),
            inbound: vec![],
        };
        assert_eq!(
            BackoffLane::for_request(&register),
            BackoffLane::Registration
        );
        assert_eq!(BackoffLane::for_request(&app), BackoffLane::Operations);
        assert_eq!(
            BackoffLane::for_request(&DelegateRequest::UnregisterDelegate(key.clone())),
            BackoffLane::Operations
        );

        let mut limiter = DelegateRateLimiter::new();
        let missing = DelegateError::Missing(key.clone());
        limiter.record_error_in(key.bytes(), BackoffLane::for_error(&missing));
        assert!(
            limiter
                .check_backoff_in(key.bytes(), BackoffLane::for_request(&app))
                .is_some(),
            "a repeated probe of a missing delegate stays throttled (#3305)"
        );
        assert!(
            limiter
                .check_backoff_in(key.bytes(), BackoffLane::for_request(&register))
                .is_none(),
            "a Missing answer must not refuse the registration that fixes it"
        );

        let reg_err = DelegateError::RegisterError(key.clone());
        limiter.record_error_in(key.bytes(), BackoffLane::for_error(&reg_err));
        assert!(
            limiter
                .check_backoff_in(key.bytes(), BackoffLane::for_request(&register))
                .is_some(),
            "a registration that keeps failing must still be throttled"
        );

        limiter.record_success(key.bytes());
        assert!(
            limiter
                .check_backoff_in(key.bytes(), BackoffLane::Operations)
                .is_none()
        );
        assert!(
            limiter
                .check_backoff_in(key.bytes(), BackoffLane::Registration)
                .is_none(),
            "a successful response clears the registration lane too"
        );
    }

    /// A throttled delegate request must NOT be reported as a missing
    /// delegate.
    ///
    /// `Missing` means "not registered on this node", which tells a client its
    /// build references a delegate that no longer exists — an app-update
    /// problem the developer needs to hear about. Throttling is transient and
    /// wants a retry. Sending `Missing` for both left clients unable to
    /// distinguish them, and cost a real user: an app built against a re-keyed
    /// ghostkeys delegate told someone to buy a Ghost Key they already owned
    /// (freenet/ghostkeys#21).
    ///
    /// Pins the variant rather than the wording, except for a substring that
    /// makes the cause legible in a log.
    #[test]
    fn throttled_request_is_not_reported_as_a_missing_delegate() {
        let key = DelegateKey::new([7u8; 32], CodeHash::new([7u8; 32]));
        let remaining = Duration::from_millis(250);

        // Mirrors what the backoff branch constructs.
        let err = DelegateError::ExecutionError(
            format!(
                "delegate {} is rate limited after repeated failures; retry in {} ms",
                key,
                remaining.as_millis()
            )
            .into(),
        );

        assert!(
            !matches!(err, DelegateError::Missing(_)),
            "throttling must not masquerade as an unregistered delegate"
        );
        let DelegateError::ExecutionError(msg) = &err else {
            panic!("expected ExecutionError, got {err:?}");
        };
        assert!(
            msg.contains("rate limited"),
            "the cause should be legible in the message: {msg}"
        );

        // And it carries no key, so it cannot be mistaken for a per-delegate
        // failure by the tracker.
        assert!(delegate_error_key(&err).is_none());
    }

    /// Pin the WIRING, not just the shape.
    ///
    /// The tests above construct the error by hand, so they prove what a
    /// throttle rejection should look like but not that the backoff branch
    /// actually builds one. A future edit could reinstate
    /// `DelegateError::Missing` there and they would all still pass.
    ///
    /// Source-scrape instead (same idiom as `server.rs` and
    /// `ring/update_rate_limit.rs`): the backoff branch must not name
    /// `Missing`. Anchored on `check_backoff`, which is the branch's own
    /// condition, so this survives the surrounding code being reorganised.
    #[test]
    fn backoff_branch_does_not_construct_a_missing_delegate_error() {
        const SRC: &str = include_str!("websocket.rs");

        let (body, _) = SRC
            .split_once("\nmod tests {")
            .expect("websocket.rs should have a tests module");

        let idx = body
            .find("rate_limiter.check_backoff_in(key_bytes")
            .expect("the delegate backoff branch should still exist");

        // The branch is short; take a generous window rather than trying to
        // brace-match.
        let window = &body[idx..(idx + 2000).min(body.len())];

        // Strip line comments before asserting. The branch carries a comment
        // explaining why it does NOT use `Missing`, and a naive scrape cannot
        // tell that apart from code that does -- which is exactly what this
        // test caught on its first run.
        let branch: String = window
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n");

        assert!(
            !branch.contains("DelegateError::Missing"),
            "the backoff branch must not report a throttled request as a \
             missing delegate -- `Missing` means the delegate is not \
             registered, and conflating the two leaves clients unable to \
             tell an app that needs updating from one that should retry \
             (freenet/ghostkeys#21)"
        );
        assert!(
            branch.contains("DelegateError::ExecutionError"),
            "the backoff branch should report ExecutionError naming the cause"
        );
    }

    /// The counterpart: a genuinely unregistered delegate still reports
    /// `Missing`, and still carries its key for failure tracking.
    #[test]
    fn unregistered_delegate_still_reports_missing_with_its_key() {
        let key = DelegateKey::new([9u8; 32], CodeHash::new([9u8; 32]));
        let err = DelegateError::Missing(key.clone());
        assert_eq!(delegate_error_key(&err), Some(key.bytes()));
    }

    #[tokio::test(start_paused = true)]
    async fn test_rate_limiter_escalating_backoff() {
        let mut limiter = DelegateRateLimiter::new();
        let key = [1u8; 32];

        // First failure: failure_count = 1, base 100ms +/-20% -> [80ms, 120ms].
        limiter.record_error(&key);
        assert_eq!(limiter.failure_count_in(&key, BackoffLane::Operations), 1);
        let first_backoff = limiter.check_backoff(&key).unwrap();
        assert!(
            first_backoff >= Duration::from_millis(80)
                && first_backoff <= Duration::from_millis(120),
            "first backoff should be ~100ms (+/-20% jitter), got {first_backoff:?}"
        );

        // Consecutive failures escalate monotonically across non-overlapping
        // exponential rungs: failure 4 -> 800ms (+/-20% = [640ms, 960ms]).
        limiter.record_error(&key);
        limiter.record_error(&key);
        limiter.record_error(&key);
        assert_eq!(limiter.failure_count_in(&key, BackoffLane::Operations), 4);
        let fourth_backoff = limiter.check_backoff(&key).unwrap();
        assert!(
            fourth_backoff >= Duration::from_millis(640)
                && fourth_backoff <= Duration::from_millis(960),
            "fourth backoff should be ~800ms (+/-20% jitter), got {fourth_backoff:?}"
        );
        assert!(
            fourth_backoff > first_backoff,
            "backoff must strictly increase across failure rungs: {first_backoff:?} vs {fourth_backoff:?}"
        );

        // Further failures reach the 30s ceiling (strictly above the old 5s cap):
        // failure 10 -> 100ms * 2^9 = 51.2s, capped at 30s (+/-20% = [24s, 36s]).
        for _ in 0..6 {
            limiter.record_error(&key);
        }
        assert_eq!(limiter.failure_count_in(&key, BackoffLane::Operations), 10);
        let capped_backoff = limiter.check_backoff(&key).unwrap();
        assert!(
            capped_backoff >= Duration::from_secs(24) && capped_backoff <= Duration::from_secs(36),
            "10th failure should hit 30s ceiling (+/-20% jitter), got {capped_backoff:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_rate_limiter_success_decay_and_warn_dedup() {
        let mut limiter = DelegateRateLimiter::new();
        let key = [2u8; 32];

        // Arm Operations backoff to failure_count = 6 and Registration to 4.
        for _ in 0..6 {
            limiter.record_error_in(&key, BackoffLane::Operations);
        }
        for _ in 0..4 {
            limiter.record_error_in(&key, BackoffLane::Registration);
        }
        assert_eq!(limiter.failure_count_in(&key, BackoffLane::Operations), 6);
        assert_eq!(limiter.failure_count_in(&key, BackoffLane::Registration), 4);

        // In-window WARN dedup returns true once per active window, then false.
        assert!(limiter.should_warn_backoff_rejection(&key, BackoffLane::Operations));
        assert!(!limiter.should_warn_backoff_rejection(&key, BackoffLane::Operations));
        assert!(limiter.should_warn_backoff_rejection(&key, BackoffLane::Registration));
        assert!(!limiter.should_warn_backoff_rejection(&key, BackoffLane::Registration));

        // A new failure window resets the WARN flag for that lane only.
        limiter.record_error_in(&key, BackoffLane::Operations);
        assert!(limiter.should_warn_backoff_rejection(&key, BackoffLane::Operations));
        assert!(!limiter.should_warn_backoff_rejection(&key, BackoffLane::Registration));

        // A single success immediately unblocks both lanes while halving
        // consecutive_failures (7 -> 3 on Operations, 4 -> 2 on Registration).
        limiter.record_success(&key);
        assert!(
            limiter
                .check_backoff_in(&key, BackoffLane::Operations)
                .is_none(),
            "record_success must immediately clear Operations retry window"
        );
        assert!(
            limiter
                .check_backoff_in(&key, BackoffLane::Registration)
                .is_none(),
            "record_success must immediately clear Registration retry window"
        );
        assert_eq!(limiter.failure_count_in(&key, BackoffLane::Operations), 3);
        assert_eq!(limiter.failure_count_in(&key, BackoffLane::Registration), 2);

        // An immediate follow-up failure advances from the decayed count (3 -> 4,
        // ~800ms), NOT back to the 100ms base delay.
        limiter.record_error_in(&key, BackoffLane::Operations);
        assert_eq!(limiter.failure_count_in(&key, BackoffLane::Operations), 4);
        let post_decay = limiter
            .check_backoff_in(&key, BackoffLane::Operations)
            .expect("failure after single success must re-arm backoff");
        assert!(
            post_decay >= Duration::from_millis(640),
            "failure after single success during a streak must not reset to 100ms, got {post_decay:?}"
        );

        // Repeated consecutive successes decay both lanes all the way to 0.
        limiter.record_success(&key); // Ops 4 -> 2, Reg 2 -> 1
        assert_eq!(limiter.failure_count_in(&key, BackoffLane::Operations), 2);
        assert_eq!(limiter.failure_count_in(&key, BackoffLane::Registration), 1);
        limiter.record_success(&key); // Ops 2 -> 1, Reg 1 -> 0
        assert_eq!(limiter.failure_count_in(&key, BackoffLane::Operations), 1);
        assert_eq!(limiter.failure_count_in(&key, BackoffLane::Registration), 0);
        limiter.record_success(&key); // Ops 1 -> 0
        assert_eq!(limiter.failure_count_in(&key, BackoffLane::Operations), 0);

        // Idle failure streaks expire via opportunistic cleanup once past max_stale (30s).
        limiter.record_error_in(&key, BackoffLane::Operations);
        assert_eq!(limiter.failure_count_in(&key, BackoffLane::Operations), 1);
        tokio::time::advance(Duration::from_secs(35)).await;
        limiter.cleanup_expired();
        assert_eq!(limiter.failure_count_in(&key, BackoffLane::Operations), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn test_rate_limiter_retains_ceiling_streak_across_retry_grace() {
        let mut limiter = DelegateRateLimiter::new();
        let key = [3u8; 32];

        // Escalate Operations backoff all the way to the 30s ceiling (10 failures:
        // 100ms * 2^9 = 51.2s clamped to 30s, +/-20% jitter -> [24s, 36s]).
        for _ in 0..10 {
            limiter.record_error_in(&key, BackoffLane::Operations);
        }
        assert_eq!(limiter.failure_count_in(&key, BackoffLane::Operations), 10);

        // Advance past the full maximum jittered ceiling window (36s) so a probe
        // runs and fails. `cleanup_after_retry_grace` must retain the ceiling
        // streak across the retry boundary instead of resetting to 1 (100ms).
        tokio::time::advance(Duration::from_secs(37)).await;
        assert!(
            limiter
                .check_backoff_in(&key, BackoffLane::Operations)
                .is_none(),
            "probe must be allowed once ceiling window has elapsed"
        );
        limiter.record_error_in(&key, BackoffLane::Operations);
        assert_eq!(
            limiter.failure_count_in(&key, BackoffLane::Operations),
            11,
            "failing probe right after a 30s ceiling window must keep escalating, not reset to 1"
        );
        let next_window = limiter
            .check_backoff_in(&key, BackoffLane::Operations)
            .expect("11th failure must arm backoff");
        assert!(
            next_window >= Duration::from_secs(24) && next_window <= Duration::from_secs(36),
            "11th failure must stay at 30s (+/-20%) ceiling, got {next_window:?}"
        );

        // Advancing past retry_after + 30s grace (max 36s + 30s + 1s = 67s)
        // still evicts idle entries cleanly.
        tokio::time::advance(Duration::from_secs(67)).await;
        limiter.cleanup_expired();
        assert_eq!(
            limiter.failure_count_in(&key, BackoffLane::Operations),
            0,
            "idle entry past retry_after + max grace must be evicted"
        );
    }

    #[test]
    fn test_delegate_error_key_extraction() {
        use freenet_stdlib::prelude::DelegateKey;

        let code_hash = freenet_stdlib::prelude::CodeHash::new([0u8; 32]);
        let delegate_key = DelegateKey::new([42u8; 32], code_hash);

        // Missing variant carries the key
        let err = DelegateError::Missing(delegate_key.clone());
        let extracted = delegate_error_key(&err);
        assert!(extracted.is_some());
        assert_eq!(extracted.unwrap(), &[42u8; 32]);

        // RegisterError variant carries the key
        let err = DelegateError::RegisterError(delegate_key.clone());
        assert!(delegate_error_key(&err).is_some());

        // MissingSecret variant carries the key
        let err = DelegateError::MissingSecret {
            key: delegate_key,
            secret: freenet_stdlib::prelude::SecretsId::new(b"test".to_vec()),
        };
        assert!(delegate_error_key(&err).is_some());

        // ExecutionError does NOT carry a key
        let err = DelegateError::ExecutionError("test error".into());
        assert!(delegate_error_key(&err).is_none());
    }

    // =========================================================================
    // WebSocket streaming unit tests
    // =========================================================================

    #[test]
    fn above_threshold_always_chunked() {
        // Streaming is always enabled — any payload above CHUNK_THRESHOLD
        // must be chunked regardless of client request parameters.
        let payload = vec![0xAB; CHUNK_THRESHOLD + 100];
        let mut conn = test_conn_state(EncodingProtocol::Native);

        let messages = prepare_response_messages(payload.clone(), &mut conn, None).unwrap();

        assert!(
            messages.len() > 1,
            "payload above threshold must be chunked"
        );
        assert_eq!(conn.next_stream_id, 1, "stream_id must advance");

        // Verify round-trip reassembly
        let mut buf = ReassemblyBuffer::new();
        let mut result = None;
        for msg_bytes in &messages {
            let resp: Result<HostResponse, ClientError> = bincode::deserialize(msg_bytes).unwrap();
            if let Ok(HostResponse::StreamChunk {
                stream_id,
                index,
                total,
                data,
            }) = resp
            {
                if let Ok(Some(complete)) = buf.receive_chunk(stream_id, index, total, data) {
                    result = Some(complete);
                }
            }
        }
        assert_eq!(&result.unwrap()[..], &payload[..]);
    }

    #[test]
    fn payload_at_threshold_not_chunked() {
        let payload = vec![0xCC; CHUNK_THRESHOLD];
        let mut conn = test_conn_state(EncodingProtocol::Native);

        let messages = prepare_response_messages(payload.clone(), &mut conn, None).unwrap();
        assert_eq!(
            messages.len(),
            1,
            "payload exactly at CHUNK_THRESHOLD must not be chunked"
        );
        assert_eq!(conn.next_stream_id, 0);
    }

    #[test]
    fn payload_below_threshold_not_chunked() {
        let payload = vec![0xCC; CHUNK_THRESHOLD - 1];
        let mut conn = test_conn_state(EncodingProtocol::Native);

        let messages = prepare_response_messages(payload, &mut conn, None).unwrap();
        assert_eq!(messages.len(), 1);
    }

    #[test]
    fn payload_above_threshold_is_chunked_and_reassembles() {
        let payload = vec![0xCC; CHUNK_THRESHOLD + 1];
        let mut conn = test_conn_state(EncodingProtocol::Native);

        let messages = prepare_response_messages(payload.clone(), &mut conn, None).unwrap();
        assert!(messages.len() > 1, "must produce multiple chunks");
        assert_eq!(conn.next_stream_id, 1);

        // Reassemble and verify round-trip
        let mut buf = ReassemblyBuffer::new();
        let mut result = None;
        for msg_bytes in &messages {
            let resp: Result<HostResponse, ClientError> = bincode::deserialize(msg_bytes).unwrap();
            if let Ok(HostResponse::StreamChunk {
                stream_id,
                index,
                total,
                data,
            }) = resp
            {
                if let Some(r) = buf.receive_chunk(stream_id, index, total, data).unwrap() {
                    result = Some(r);
                }
            }
        }
        assert_eq!(result.unwrap(), payload);
    }

    // --- Test 3: Flatbuffers encoding ---

    #[test]
    fn flatbuffers_chunked_serialization_succeeds() {
        let payload = vec![0xDD; CHUNK_THRESHOLD + 100];
        let mut conn = test_conn_state(EncodingProtocol::Flatbuffers);

        let messages = prepare_response_messages(payload.clone(), &mut conn, None).unwrap();
        assert!(
            messages.len() > 1,
            "must produce multiple FBS-encoded chunks"
        );
        assert_eq!(conn.next_stream_id, 1);

        // Each message is the output of HostResponse::StreamChunk::into_fbs_bytes()
        // which succeeded (no panic). Verify the total data across all chunks
        // accounts for the original payload.
        let total_fbs_bytes: usize = messages.iter().map(|m| m.len()).sum();
        assert!(
            total_fbs_bytes > payload.len(),
            "FBS-encoded chunks must contain at least as much data as the payload \
                 (plus FBS overhead)"
        );
    }

    #[test]
    fn flatbuffers_no_stream_header_even_with_content() {
        // When stream_content is Some, Flatbuffers path should still NOT
        // produce a StreamHeader (it's Native-only).
        let payload = vec![0xDD; CHUNK_THRESHOLD + 100];
        let mut conn = test_conn_state(EncodingProtocol::Flatbuffers);
        let content = freenet_stdlib::client_api::StreamContent::Raw;

        let messages_with_content =
            prepare_response_messages(payload.clone(), &mut conn, Some(content)).unwrap();

        let mut conn2 = test_conn_state(EncodingProtocol::Flatbuffers);
        let messages_without_content =
            prepare_response_messages(payload, &mut conn2, None).unwrap();

        // Same number of messages: no extra StreamHeader was added
        assert_eq!(
            messages_with_content.len(),
            messages_without_content.len(),
            "Flatbuffers must not add StreamHeader regardless of stream_content"
        );
    }

    #[test]
    fn server_reassembles_chunked_request() {
        let payload = vec![0xFF; CHUNK_SIZE * 3];
        let chunks = chunk_request(payload.clone(), 42);
        assert_eq!(chunks.len(), 3);

        let mut buf = ReassemblyBuffer::new();
        let mut result = None;
        for chunk in &chunks {
            if let ClientRequest::StreamChunk {
                stream_id,
                index,
                total,
                data,
            } = chunk
            {
                if let Some(r) = buf
                    .receive_chunk(*stream_id, *index, *total, data.clone())
                    .unwrap()
                {
                    result = Some(r);
                }
            }
        }
        assert_eq!(result.unwrap(), payload);
    }

    #[test]
    fn server_reassembly_out_of_order() {
        let payload: Vec<u8> = (0..CHUNK_SIZE * 3).map(|i| (i % 256) as u8).collect();
        let chunks = chunk_request(payload.clone(), 7);

        let mut buf = ReassemblyBuffer::new();
        let order = [2, 0, 1];
        let mut result = None;
        for &i in &order {
            if let ClientRequest::StreamChunk {
                stream_id,
                index,
                total,
                data,
            } = &chunks[i]
            {
                if let Some(r) = buf
                    .receive_chunk(*stream_id, *index, *total, data.clone())
                    .unwrap()
                {
                    result = Some(r);
                }
            }
        }
        assert_eq!(result.unwrap(), payload);
    }

    #[test]
    fn server_reassembly_interleaved_streams() {
        let payload_a = vec![0xAA; CHUNK_SIZE * 2];
        let payload_b = vec![0xBB; CHUNK_SIZE * 3];
        let chunks_a = chunk_request(payload_a.clone(), 1);
        let chunks_b = chunk_request(payload_b.clone(), 2);

        let mut buf = ReassemblyBuffer::new();
        let mut result_a = None;
        let mut result_b = None;

        // Interleave: A[0], B[0], B[1], A[1], B[2]
        let interleaved = [
            &chunks_a[0],
            &chunks_b[0],
            &chunks_b[1],
            &chunks_a[1],
            &chunks_b[2],
        ];
        for chunk in interleaved {
            if let ClientRequest::StreamChunk {
                stream_id,
                index,
                total,
                data,
            } = chunk
            {
                if let Some(r) = buf
                    .receive_chunk(*stream_id, *index, *total, data.clone())
                    .unwrap()
                {
                    match *stream_id {
                        1 => result_a = Some(r),
                        _ => result_b = Some(r),
                    }
                }
            }
        }
        assert_eq!(result_a.unwrap(), payload_a);
        assert_eq!(result_b.unwrap(), payload_b);
    }

    // --- Test 5: ReassemblyBuffer bounds ---

    #[test]
    fn reassembly_rejects_too_many_concurrent_streams() {
        use freenet_stdlib::client_api::streaming::{MAX_CONCURRENT_STREAMS, StreamError};

        let mut buf = ReassemblyBuffer::new();
        for i in 0..MAX_CONCURRENT_STREAMS as u32 {
            buf.receive_chunk(i, 0, 2, bytes::Bytes::from_static(&[0xAA]))
                .expect("within limit");
        }
        let err = buf
            .receive_chunk(
                MAX_CONCURRENT_STREAMS as u32,
                0,
                2,
                bytes::Bytes::from_static(&[0xBB]),
            )
            .unwrap_err();
        assert!(matches!(err, StreamError::TooManyConcurrentStreams { .. }));
    }

    #[test]
    fn reassembly_rejects_oversized_total_chunks() {
        use freenet_stdlib::client_api::streaming::{MAX_TOTAL_CHUNKS, StreamError};

        let mut buf = ReassemblyBuffer::new();
        let err = buf
            .receive_chunk(
                1,
                0,
                MAX_TOTAL_CHUNKS + 1,
                bytes::Bytes::from_static(&[0xCC]),
            )
            .unwrap_err();
        assert!(matches!(err, StreamError::TotalChunksTooLarge { .. }));
    }

    #[test]
    fn reassembly_rejects_duplicate_chunk() {
        use freenet_stdlib::client_api::streaming::StreamError;

        let mut buf = ReassemblyBuffer::new();
        buf.receive_chunk(1, 0, 3, bytes::Bytes::from_static(&[0xDD]))
            .unwrap();
        let err = buf
            .receive_chunk(1, 0, 3, bytes::Bytes::from_static(&[0xEE]))
            .unwrap_err();
        assert!(matches!(
            err,
            StreamError::DuplicateChunk {
                stream_id: 1,
                index: 0
            }
        ));
    }

    // --- Bonus: StreamHeader and stream_id behavior ---

    #[test]
    fn native_sends_stream_header_before_chunks() {
        let payload = vec![0xEE; CHUNK_THRESHOLD + 100];
        let payload_len = payload.len();
        let mut conn = test_conn_state(EncodingProtocol::Native);
        let content = freenet_stdlib::client_api::StreamContent::Raw;

        let messages = prepare_response_messages(payload, &mut conn, Some(content)).unwrap();
        assert!(messages.len() >= 2);

        let first: Result<HostResponse, ClientError> = bincode::deserialize(&messages[0]).unwrap();
        match first {
            Ok(HostResponse::StreamHeader {
                stream_id,
                total_bytes,
                ..
            }) => {
                assert_eq!(stream_id, 0);
                assert_eq!(total_bytes, payload_len as u64);
            }
            other => panic!("expected StreamHeader, got: {other:?}"),
        }

        for msg in &messages[1..] {
            let resp: Result<HostResponse, ClientError> = bincode::deserialize(msg).unwrap();
            assert!(matches!(resp, Ok(HostResponse::StreamChunk { .. })));
        }
    }

    #[test]
    fn stream_id_advances_only_for_chunked_sends() {
        let large = vec![0xFF; CHUNK_THRESHOLD + 1];
        let small = vec![0x00; 100];
        let mut conn = test_conn_state(EncodingProtocol::Native);

        assert_eq!(conn.next_stream_id, 0);
        prepare_response_messages(large.clone(), &mut conn, None).unwrap();
        assert_eq!(conn.next_stream_id, 1);
        prepare_response_messages(large, &mut conn, None).unwrap();
        assert_eq!(conn.next_stream_id, 2);
        prepare_response_messages(small, &mut conn, None).unwrap();
        assert_eq!(
            conn.next_stream_id, 2,
            "non-chunked must not advance stream_id"
        );
    }

    // --- NodeUnavailable encoding bugfix test ---

    #[test]
    fn node_unavailable_native_serializes_as_bincode() {
        let error: ClientError = ErrorKind::NodeUnavailable.into();
        let bytes = bincode::serialize(&Err::<HostResponse, ClientError>(error)).unwrap();
        // Must round-trip through bincode
        let result: Result<HostResponse, ClientError> = bincode::deserialize(&bytes).unwrap();
        assert!(result.is_err());
        assert!(
            matches!(result.unwrap_err().kind(), ErrorKind::NodeUnavailable),
            "expected NodeUnavailable error kind"
        );
    }

    #[test]
    fn node_unavailable_flatbuffers_serializes_as_fbs() {
        let error: ClientError = ErrorKind::NodeUnavailable.into();
        let fbs_bytes = error
            .into_fbs_bytes()
            .expect("FBS serialization must succeed");
        // Verify it's valid FBS by attempting to decode
        assert!(!fbs_bytes.is_empty(), "FBS bytes must not be empty");
        // bincode deserialization must fail — this ensures the fix actually
        // dispatches to FBS encoding rather than bincode
        let bincode_result: Result<Result<HostResponse, ClientError>, _> =
            bincode::deserialize(&fbs_bytes);
        assert!(
            bincode_result.is_err(),
            "FBS-encoded error must not be valid bincode"
        );
    }

    // --- Inbound StreamChunk reassembly test ---

    #[test]
    fn server_reassembles_inbound_stream_chunks() {
        // The server must reassemble inbound StreamChunks from clients because
        // freenet-stdlib 0.2.2+ always chunks large requests client-side.
        let payload = vec![0xFF; CHUNK_SIZE * 3];
        let chunks = chunk_request(payload.clone(), 42);
        assert_eq!(chunks.len(), 3);

        let mut conn = test_conn_state(EncodingProtocol::Native);
        let mut result = None;
        for chunk in &chunks {
            if let ClientRequest::StreamChunk {
                stream_id,
                index,
                total,
                data,
            } = chunk
            {
                if let Some(r) = conn
                    .reassembly
                    .receive_chunk(*stream_id, *index, *total, data.clone())
                    .unwrap()
                {
                    result = Some(r);
                }
            }
        }
        assert_eq!(
            result.unwrap(),
            payload,
            "server must reassemble inbound StreamChunks"
        );
    }

    // --- Bounds on chunked request memory ---

    /// Send one chunk through `process_client_request` and return the text of
    /// the error the client gets back, or `None` when the chunk was accepted.
    async fn send_chunk(
        conn: &mut ConnectionState,
        stream_id: u32,
        index: u32,
        total: u32,
        len: usize,
    ) -> Option<String> {
        let msg = encode_req(ClientRequest::StreamChunk {
            stream_id,
            index,
            total,
            data: vec![0u8; len].into(),
        });
        let (tx, _rx) = mpsc::channel::<ClientConnection>(4);
        let reply = process_client_request(
            ClientId::next(),
            Ok(msg),
            &tx,
            None,
            None,
            ConnectionScope::Local,
            None,
            None,
            None,
            ApiVersion::V1,
            &mut DelegateRateLimiter::new(),
            conn,
        )
        .await
        .expect("a chunk must never end the connection")?;
        let Message::Binary(bytes) = reply else {
            panic!("expected a binary error frame");
        };
        Some(
            bincode::deserialize::<Result<HostResponse, ClientError>>(&bytes)
                .expect("native error frame")
                .expect_err("a reply to a chunk is an error")
                .to_string(),
        )
    }

    /// The limit applies to all of a connection's unfinished requests together.
    #[tokio::test]
    async fn unfinished_chunked_requests_on_one_connection_are_limited_by_bytes() {
        let mut conn = test_conn_state(EncodingProtocol::Native);
        let half = WEBSOCKET_MAX_MESSAGE_SIZE / 2;
        assert_eq!(send_chunk(&mut conn, 1, 0, 4, half).await, None);
        assert_eq!(send_chunk(&mut conn, 2, 0, 4, half).await, None);
        let error = send_chunk(&mut conn, 2, 1, 4, 1)
            .await
            .expect("a byte over the connection limit must be refused");
        assert!(
            error.contains("stream reassembly error"),
            "unexpected error: {error}"
        );
    }

    // --- FBS chunked serialization validation ---

    #[test]
    fn flatbuffers_chunked_produces_valid_distinct_messages() {
        // Verify that FBS-encoded chunks produce distinct, non-empty messages
        // with total size exceeding the original payload (FBS overhead).
        // Full round-trip deserialization of HostResponse FBS is not available
        // server-side (FBS decoding is implemented on the client/browser side).
        let payload = vec![0xDD; CHUNK_THRESHOLD + 100];
        let mut conn = test_conn_state(EncodingProtocol::Flatbuffers);

        let messages = prepare_response_messages(payload.clone(), &mut conn, None).unwrap();
        assert!(
            messages.len() > 1,
            "must produce multiple FBS-encoded chunks"
        );

        for msg in &messages {
            assert!(!msg.is_empty(), "FBS chunk must not be empty");
        }

        let total_fbs_bytes: usize = messages.iter().map(|m| m.len()).sum();
        assert!(
            total_fbs_bytes > payload.len(),
            "FBS chunks ({total_fbs_bytes}) must exceed raw payload ({})",
            payload.len()
        );

        // Verify the messages are NOT valid bincode (proves FBS encoding was used)
        let bincode_result: Result<Result<HostResponse, ClientError>, _> =
            bincode::deserialize(&messages[0]);
        assert!(
            bincode_result.is_err(),
            "FBS-encoded message must not be valid bincode"
        );
    }

    // --- stream_id wrapping test ---

    #[test]
    fn stream_id_wraps_at_u32_max() {
        let large = vec![0xFF; CHUNK_THRESHOLD + 1];
        let mut conn = test_conn_state(EncodingProtocol::Native);
        conn.next_stream_id = u32::MAX;

        let messages = prepare_response_messages(large, &mut conn, None).unwrap();
        assert!(messages.len() > 1, "must produce chunks");
        assert_eq!(
            conn.next_stream_id, 0,
            "stream_id must wrap from u32::MAX to 0"
        );
    }

    // --- extract_stream_content tests ---

    #[test]
    fn extract_stream_content_returns_some_for_get_response() {
        use freenet_stdlib::prelude::{ContractCode, Parameters, WrappedState};

        let code = ContractCode::from(vec![1, 2, 3]);
        let key = freenet_stdlib::prelude::ContractKey::from_params_and_code(
            Parameters::from(vec![]),
            &code,
        );
        let result: Result<HostResponse, ClientError> = Ok(HostResponse::ContractResponse(
            ContractResponse::GetResponse {
                key,
                contract: None,
                state: WrappedState::new(vec![0; 100]),
            },
        ));
        let content = extract_stream_content(&result);
        assert!(content.is_some(), "GetResponse must produce StreamContent");
    }

    #[test]
    fn extract_stream_content_returns_none_for_other_responses() {
        let result: Result<HostResponse, ClientError> = Ok(HostResponse::Ok);
        assert!(extract_stream_content(&result).is_none());

        let result: Result<HostResponse, ClientError> = Err(ErrorKind::NodeUnavailable.into());
        assert!(extract_stream_content(&result).is_none());
    }

    // ---- Per-user operation rate limit at the WS boundary (#4561) ----------

    fn encode_req(req: ClientRequest<'_>) -> Message {
        Message::Binary(bincode::serialize(&req).unwrap().into())
    }

    /// A native-encoded `Get` operation message, the cheapest contract op to
    /// drive `process_client_request` with.
    fn encoded_get_op() -> Message {
        encode_req(ClientRequest::ContractOp(ContractRequest::Get {
            key: ContractInstanceId::new([7u8; 32]),
            return_contract_code: false,
            subscribe: false,
            blocking_subscribe: false,
        }))
    }

    /// A native-encoded delegate op (`UnregisterDelegate`, the cheapest variant
    /// to construct). Delegate ops are the primary flood vector the per-user
    /// limit must cover (#4561 review).
    fn encoded_delegate_op() -> Message {
        use freenet_stdlib::prelude::{CodeHash, DelegateKey};
        let key = DelegateKey::new([9u8; 32], CodeHash::new([0u8; 32]));
        encode_req(ClientRequest::DelegateOp(
            freenet_stdlib::client_api::DelegateRequest::UnregisterDelegate(key),
        ))
    }

    /// A native-encoded node query (`ConnectedPeers`). NodeQueries reach the
    /// network loop and must also be counted (#4561 review).
    fn encoded_node_query() -> Message {
        encode_req(ClientRequest::NodeQueries(
            freenet_stdlib::client_api::NodeQuery::ConnectedPeers,
        ))
    }

    /// Drive ONE request through `process_client_request` with the given
    /// optional `user_context` + limiter. Returns:
    /// - `Ok(true)`  => the request was FORWARDED to the node (no rejection),
    /// - `Ok(false)` => the request was REJECTED with an error message,
    ///   and asserts the error decodes to an `OperationError` (the rate-limit
    ///   rejection variant),
    ///   and confirms forward/reject is consistent with whether anything landed
    ///   on the request channel.
    ///
    /// Drive a GET op (the common case for most rate-limit tests).
    async fn drive_one_op(
        user_context: Option<&UserSecretContext>,
        op_rate_limiter: Option<&UserOpRateLimiter>,
    ) -> bool {
        drive_msg(encoded_get_op(), user_context, op_rate_limiter).await
    }

    /// Drive an arbitrary already-encoded request through
    /// `process_client_request`. See `drive_one_op` for the return contract.
    async fn drive_msg(
        msg: Message,
        user_context: Option<&UserSecretContext>,
        op_rate_limiter: Option<&UserOpRateLimiter>,
    ) -> bool {
        // Large channel so forwarding never blocks within the test.
        let (tx, mut rx) = mpsc::channel::<ClientConnection>(64);
        let mut delegate_rate_limiter = DelegateRateLimiter::new();
        let mut conn_state = test_conn_state(EncodingProtocol::Native);

        let out = process_client_request(
            ClientId::next(),
            Ok(msg),
            &tx,
            None,
            None,
            ConnectionScope::Local,
            user_context,
            op_rate_limiter,
            None, // no activity stamping in rate-limit unit tests
            ApiVersion::V1,
            &mut delegate_rate_limiter,
            &mut conn_state,
        )
        .await
        .expect("process_client_request should not error on a valid request");

        match out {
            // No message returned => forwarded to the node. Confirm something
            // actually landed on the request channel.
            None => {
                let forwarded = rx.try_recv().is_ok();
                assert!(forwarded, "forwarded op must reach the request channel");
                true
            }
            // A message returned => a rejection. Confirm it's the rate-limit
            // OperationError and that NOTHING was forwarded.
            Some(Message::Binary(bytes)) => {
                let decoded: Result<HostResponse, ClientError> =
                    bincode::deserialize(&bytes).expect("rejection must be a native error frame");
                match decoded {
                    Err(e) => assert!(
                        matches!(e.kind(), ErrorKind::OperationError { .. }),
                        "rate-limit rejection must be an OperationError, got {:?}",
                        e.kind()
                    ),
                    Ok(_) => panic!("rejection frame must be an Err, not Ok"),
                }
                assert!(
                    rx.try_recv().is_err(),
                    "rejected op must NOT be forwarded to the node"
                );
                false
            }
            Some(other) => panic!("unexpected non-binary response: {other:?}"),
        }
    }

    /// Drive one already-encoded request through `process_client_request` with
    /// a limiter whose bucket is already empty, and return the text of the
    /// rate-limit rejection the client receives.
    async fn rejection_text(msg: Message) -> String {
        let limiter = UserOpRateLimiter::new(10, 1, 0);
        let ctx = test_user_context(b"rejection-text-user");
        // Spend the single burst token so `msg` is the over-rate request.
        assert!(drive_msg(encoded_get_op(), Some(&ctx), Some(&limiter)).await);

        let (tx, _rx) = mpsc::channel::<ClientConnection>(64);
        let mut delegate_rate_limiter = DelegateRateLimiter::new();
        let mut conn_state = test_conn_state(EncodingProtocol::Native);
        let out = process_client_request(
            ClientId::next(),
            Ok(msg),
            &tx,
            None,
            None,
            ConnectionScope::Local,
            Some(&ctx),
            Some(&limiter),
            None,
            ApiVersion::V1,
            &mut delegate_rate_limiter,
            &mut conn_state,
        )
        .await
        .expect("process_client_request should not error on a valid request")
        .expect("an over-rate request must be answered with a rejection");
        let Message::Binary(bytes) = out else {
            panic!("unexpected non-binary response: {out:?}");
        };
        let decoded: Result<HostResponse, ClientError> =
            bincode::deserialize(&bytes).expect("rejection must be a native error frame");
        let err = decoded.expect_err("rejection frame must be an Err");
        assert!(
            matches!(err.kind(), ErrorKind::OperationError { .. }),
            "the rejection stays an OperationError (wire-compatible), got {:?}",
            err.kind()
        );
        err.to_string()
    }

    /// A rate-limit rejection must name the request it refused, or a client with
    /// many requests in flight cannot tell which one to retry (River waited out a
    /// 10 s timeout per rejected request on try.freenet.org). The text keeps the
    /// original `operation rate limit exceeded` prefix, so a prefix or substring
    /// match on that phrase still works (the full old string, which ended
    /// `; retry shortly` directly after it, no longer appears when a target is
    /// named).
    #[tokio::test]
    async fn ws_rate_limit_rejection_names_the_contract_key() {
        let text = rejection_text(encoded_get_op()).await;
        let key = ContractInstanceId::new([7u8; 32]).to_string();
        assert!(text.contains("operation rate limit exceeded"), "{text}");
        assert!(text.contains(&key), "GET rejection must name {key}: {text}");
    }

    #[tokio::test]
    async fn ws_rate_limit_rejection_names_the_delegate_key() {
        use freenet_stdlib::prelude::{CodeHash, DelegateKey};
        let key = DelegateKey::new([9u8; 32], CodeHash::new([0u8; 32]));
        let text = rejection_text(encoded_delegate_op()).await;
        assert!(text.contains("operation rate limit exceeded"), "{text}");
        assert!(
            text.contains(&key.to_string()),
            "delegate rejection must name {key}: {text}"
        );
        assert!(
            text.contains(&bs58::encode([9u8; 32]).into_string()),
            "delegate rejection must carry the key's base58 form: {text}"
        );
    }

    #[tokio::test]
    async fn ws_rate_limit_rejection_names_subscribe_and_update_keys() {
        use freenet_stdlib::prelude::{ContractCode, ContractContainer, ContractWasmAPIVersion};
        let id = ContractInstanceId::new([5u8; 32]);
        let text = rejection_text(encode_req(ClientRequest::ContractOp(
            ContractRequest::Subscribe {
                key: id,
                summary: None,
            },
        )))
        .await;
        assert!(text.contains(&id.to_string()), "SUBSCRIBE: {text}");

        let code = ContractContainer::from(freenet_stdlib::prelude::ContractWasmAPIVersion::V1(
            freenet_stdlib::prelude::WrappedContract::new(
                std::sync::Arc::new(ContractCode::from(vec![1u8, 2, 3])),
                vec![].into(),
            ),
        ));
        let key = code.key();
        let text = rejection_text(encode_req(ClientRequest::ContractOp(
            ContractRequest::Update {
                key,
                data: freenet_stdlib::prelude::UpdateData::State(vec![1u8].into()),
            },
        )))
        .await;
        assert!(
            text.contains(&key.id().to_string()),
            "UPDATE must name {}: {text}",
            key.id()
        );

        let text = rejection_text(encode_req(ClientRequest::ContractOp(
            ContractRequest::Put {
                contract: code,
                state: vec![1u8].into(),
                related_contracts: Default::default(),
                subscribe: false,
                blocking_subscribe: false,
            },
        )))
        .await;
        assert!(
            text.contains(&key.id().to_string()),
            "PUT must name {}: {text}",
            key.id()
        );
        let _ = ContractWasmAPIVersion::V1;
    }

    /// The Flatbuffers path (the default encoding, used by browser clients)
    /// serializes `ClientError` through `encode_client_error_fbs`; the longer,
    /// owned message must come through intact with `HostResponseType::Error` (5).
    #[test]
    fn rate_limit_rejection_text_survives_flatbuffers_encoding() {
        let key = ContractInstanceId::new([7u8; 32]).to_string();
        let error: ClientError = ErrorKind::OperationError {
            cause: std::borrow::Cow::Owned(format!(
                "operation rate limit exceeded for contract {key}; retry shortly"
            )),
        }
        .into();
        let bytes = encode_client_error_fbs(&error);
        let (resp_type, msg) = decode_fbs_host_error(&bytes);
        assert_eq!(resp_type, 5, "must use HostResponseType::Error (5)");
        assert!(
            msg.contains(&key),
            "the key must appear in the Flatbuffers error message: {msg}"
        );
    }

    /// A request with no single target (a node query) is still refused with the
    /// plain message; nothing to name.
    #[tokio::test]
    async fn ws_rate_limit_rejection_of_node_query_is_plain() {
        let text = rejection_text(encoded_node_query()).await;
        assert!(text.contains("operation rate limit exceeded"), "{text}");
        assert!(
            !text.contains("contract ") && !text.contains("delegate "),
            "a node query has no target to name: {text}"
        );
    }

    /// The default burst must admit one normal app load. Measured on
    /// try.freenet.org: a River load sends 135 ops in its first 1.3 s (startup
    /// delegate reads plus a legacy-delegate migration sweep) and the old burst
    /// of 100 rejected 17 of them. Heavier accounts (more rooms, more legacy
    /// delegates) send more, so require generous headroom over the measurement.
    #[tokio::test]
    async fn default_burst_admits_a_normal_app_load() {
        use crate::client_events::user_op_rate_limit::{
            DEFAULT_PER_USER_OP_BURST, DEFAULT_PER_USER_OP_RATE_LIMIT,
        };
        const MEASURED_RIVER_LOAD_OPS: u64 = 135;
        let limiter =
            UserOpRateLimiter::new(DEFAULT_PER_USER_OP_RATE_LIMIT, DEFAULT_PER_USER_OP_BURST, 0);
        let ctx = test_user_context(b"normal-load-user");
        for i in 0..MEASURED_RIVER_LOAD_OPS {
            assert!(
                limiter.try_acquire_op(ctx.user_id()),
                "op {i} of a normal app load was rate limited"
            );
        }
    }

    fn test_user_context(token: &[u8]) -> UserSecretContext {
        UserSecretContext::from_token(token)
    }

    /// Local connections (no `user_context`) are NEVER rate-limited: a flood of
    /// ops far exceeding any burst all forward, even with an aggressive limiter
    /// present. This is the "never break single-user default" invariant.
    #[tokio::test]
    async fn ws_local_flood_is_never_rate_limited() {
        // Tiny burst, so a hosted user would be throttled almost immediately.
        let limiter = UserOpRateLimiter::new(1, 1, 0);
        for i in 0..50 {
            assert!(
                drive_one_op(None, Some(&limiter)).await,
                "Local op {i} must always forward (no user context => no limit)"
            );
        }
        assert_eq!(
            limiter.tracked_op_users(),
            0,
            "Local traffic must never even touch the per-user limiter"
        );
    }

    /// A hosted connection (with `user_context`) is throttled: with burst=3,
    /// the first 3 ops forward and the 4th is rejected as an OperationError.
    #[tokio::test]
    async fn ws_hosted_burst_then_reject() {
        let limiter = UserOpRateLimiter::new(10, 3, 0);
        let ctx = test_user_context(b"alice");
        for i in 0..3 {
            assert!(
                drive_one_op(Some(&ctx), Some(&limiter)).await,
                "hosted op {i} within burst should forward"
            );
        }
        assert!(
            !drive_one_op(Some(&ctx), Some(&limiter)).await,
            "hosted op beyond burst must be rejected"
        );
    }

    /// Hosted, but op limiting DISABLED (rate 0): a hosted flood still forwards.
    #[tokio::test]
    async fn ws_hosted_disabled_limit_forwards_all() {
        let limiter = UserOpRateLimiter::new(0, 3, 0);
        let ctx = test_user_context(b"bob");
        for i in 0..20 {
            assert!(
                drive_one_op(Some(&ctx), Some(&limiter)).await,
                "with op limiting disabled, hosted op {i} should forward"
            );
        }
    }

    /// No limiter Extension at all (standalone/local serve path): hosted-looking
    /// context still forwards, because absence of the limiter means "disabled".
    #[tokio::test]
    async fn ws_no_limiter_extension_forwards_all() {
        let ctx = test_user_context(b"carol");
        for i in 0..20 {
            assert!(
                drive_one_op(Some(&ctx), None).await,
                "no limiter Extension => op {i} forwards (limiting off)"
            );
        }
    }

    /// Two distinct hosted users get independent buckets at the WS boundary:
    /// exhausting user A's burst does not throttle user B.
    #[tokio::test]
    async fn ws_two_users_independent_buckets() {
        let limiter = UserOpRateLimiter::new(10, 2, 0);
        let a = test_user_context(b"user-a");
        let b = test_user_context(b"user-b");
        assert!(drive_one_op(Some(&a), Some(&limiter)).await);
        assert!(drive_one_op(Some(&a), Some(&limiter)).await);
        assert!(!drive_one_op(Some(&a), Some(&limiter)).await, "A exhausted");
        // B is independent.
        assert!(drive_one_op(Some(&b), Some(&limiter)).await);
        assert!(drive_one_op(Some(&b), Some(&limiter)).await);
        assert!(!drive_one_op(Some(&b), Some(&limiter)).await, "B exhausted");
    }

    /// A DelegateOp counts against the SAME per-user bucket as contract ops:
    /// once the burst is spent (here entirely on delegate ops) the next
    /// delegate op is rejected, NOT forwarded. Delegate ops are the primary
    /// flood vector this fix added (#4561 review item #1).
    #[tokio::test]
    async fn ws_hosted_delegate_op_is_rate_limited() {
        let limiter = UserOpRateLimiter::new(10, 2, 0);
        let ctx = test_user_context(b"delegate-user");
        assert!(
            drive_msg(encoded_delegate_op(), Some(&ctx), Some(&limiter)).await,
            "delegate op 1 within burst forwards"
        );
        assert!(
            drive_msg(encoded_delegate_op(), Some(&ctx), Some(&limiter)).await,
            "delegate op 2 within burst forwards"
        );
        assert!(
            !drive_msg(encoded_delegate_op(), Some(&ctx), Some(&limiter)).await,
            "delegate op beyond burst is rejected (not forwarded)"
        );
    }

    /// Contract ops and delegate ops share ONE bucket: a contract op spends a
    /// token that a delegate op then can't, proving they're not counted
    /// separately.
    #[tokio::test]
    async fn ws_contract_and_delegate_share_one_bucket() {
        let limiter = UserOpRateLimiter::new(10, 1, 0); // burst 1
        let ctx = test_user_context(b"shared-bucket-user");
        assert!(
            drive_msg(encoded_get_op(), Some(&ctx), Some(&limiter)).await,
            "the single burst token goes to the contract op"
        );
        assert!(
            !drive_msg(encoded_delegate_op(), Some(&ctx), Some(&limiter)).await,
            "delegate op rejected — it shares the now-empty bucket with the GET"
        );
    }

    /// A NodeQuery counts against the per-user bucket too (we rate-limit rather
    /// than block it for hosted users).
    #[tokio::test]
    async fn ws_hosted_node_query_is_rate_limited() {
        let limiter = UserOpRateLimiter::new(10, 1, 0);
        let ctx = test_user_context(b"nodequery-user");
        assert!(
            drive_msg(encoded_node_query(), Some(&ctx), Some(&limiter)).await,
            "node query within burst forwards"
        );
        assert!(
            !drive_msg(encoded_node_query(), Some(&ctx), Some(&limiter)).await,
            "node query beyond burst is rejected"
        );
    }

    /// Control messages (here Authenticate) are NOT counted: a hosted user with
    /// an exhausted op bucket can still authenticate.
    #[tokio::test]
    async fn ws_control_message_not_rate_limited() {
        let limiter = UserOpRateLimiter::new(10, 1, 0);
        let ctx = test_user_context(b"control-user");
        // Spend the one burst token on a contract op.
        assert!(drive_msg(encoded_get_op(), Some(&ctx), Some(&limiter)).await);
        // An Authenticate must still go through (it doesn't count as an op).
        let auth = encode_req(ClientRequest::Authenticate {
            token: "some-token".to_string(),
        });
        assert!(
            drive_msg(auth, Some(&ctx), Some(&limiter)).await,
            "Authenticate must not be rate-limited even with an empty op bucket"
        );
    }

    /// A WebSocket's final synthetic `Disconnect` is never answered by the
    /// node, so the proxy must drop the client's response channel when it
    /// forwards it. Before the fix every opened-and-closed socket leaked its
    /// entry (~9 KB) until the process exited.
    #[tokio::test]
    async fn disconnect_drops_websocket_response_channel() {
        let (mut proxy, _router) = WebSocketProxy::create_router(axum::Router::new());

        const N: usize = 25;
        let mut keep_open = vec![];
        for _ in 0..N {
            let (cb_tx, mut cb_rx) = mpsc::channel::<HostCallbackResult>(
                crate::server::CLIENT_RESPONSE_CHANNEL_CAPACITY,
            );
            let none = proxy
                .internal_proxy_recv(ClientConnection::NewConnection {
                    callbacks: cb_tx,
                    assigned_token: None,
                    evict: None,
                })
                .await
                .expect("NewConnection must not error");
            assert!(none.is_none());
            let Some(HostCallbackResult::NewId { id }) = cb_rx.recv().await else {
                panic!("NewId must be the first callback");
            };
            assert!(proxy.response_channels.contains_key(&id));
            let open_req = proxy
                .internal_proxy_recv(ClientConnection::Request {
                    client_id: id,
                    req: Box::new(ClientRequest::Disconnect { cause: None }),
                    auth_token: None,
                    origin_contract: None,
                    connection_scope: ConnectionScope::Local,
                    user_context: None,
                    api_version: ApiVersion::V1,
                })
                .await
                .expect("Disconnect must not error")
                .expect("Disconnect must still be forwarded to the node");
            assert!(matches!(
                *open_req.request,
                ClientRequest::Disconnect { .. }
            ));
            keep_open.push(cb_rx);
        }
        assert!(
            proxy.response_channels.is_empty(),
            "{} response channels leaked after {N} disconnected clients",
            proxy.response_channels.len()
        );
    }

    #[tokio::test]
    async fn new_connection_reaps_closed_websocket_response_channels() {
        let (mut proxy, _router) = WebSocketProxy::create_router(axum::Router::new());

        // Pre-existing live client L must remain registered across retain.
        let (cb_tx_l, mut cb_rx_l) =
            mpsc::channel::<HostCallbackResult>(crate::server::CLIENT_RESPONSE_CHANNEL_CAPACITY);
        proxy
            .internal_proxy_recv(ClientConnection::NewConnection {
                callbacks: cb_tx_l,
                assigned_token: None,
                evict: None,
            })
            .await
            .expect("NewConnection L must not error");
        let Some(HostCallbackResult::NewId { id: id_l }) = cb_rx_l.recv().await else {
            panic!("NewId must be delivered to client L");
        };
        assert!(proxy.response_channels.contains_key(&id_l));

        let (cb_tx_a, mut cb_rx_a) =
            mpsc::channel::<HostCallbackResult>(crate::server::CLIENT_RESPONSE_CHANNEL_CAPACITY);
        proxy
            .internal_proxy_recv(ClientConnection::NewConnection {
                callbacks: cb_tx_a,
                assigned_token: None,
                evict: None,
            })
            .await
            .expect("NewConnection A must not error");
        let Some(HostCallbackResult::NewId { id: id_a }) = cb_rx_a.recv().await else {
            panic!("NewId must be delivered to client A");
        };
        assert!(proxy.response_channels.contains_key(&id_a));
        // Client A disconnects without ever sending ClientRequest::Disconnect.
        drop(cb_rx_a);

        let (cb_tx_b, mut cb_rx_b) =
            mpsc::channel::<HostCallbackResult>(crate::server::CLIENT_RESPONSE_CHANNEL_CAPACITY);
        proxy
            .internal_proxy_recv(ClientConnection::NewConnection {
                callbacks: cb_tx_b,
                assigned_token: None,
                evict: None,
            })
            .await
            .expect("NewConnection B must not error");
        let Some(HostCallbackResult::NewId { id: id_b }) = cb_rx_b.recv().await else {
            panic!("NewId must be delivered to client B");
        };

        assert!(
            proxy.response_channels.contains_key(&id_l),
            "pre-existing live client L must survive retain on subsequent NewConnection"
        );
        assert!(
            !proxy.response_channels.contains_key(&id_a),
            "closed response channel for client A must be reaped on subsequent NewConnection"
        );
        assert!(
            proxy.response_channels.contains_key(&id_b),
            "live response channel for client B must remain registered"
        );
        drop(cb_rx_l);
        drop(cb_rx_b);
    }

    /// Regression for #3275 (production WS-proxy wiring).
    ///
    /// A delegate `ApplicationMessages` request from a real client MUST get a
    /// notification channel threaded onto its `OpenRequest`. That channel is the
    /// exact `subscription_listener` `process_open_request` hands to
    /// `delegate_app_registry::register_app` — without it, registration never
    /// fires in production and notification-driven delegate `ApplicationMessage`s
    /// have no app to route to (the inert-fix bug that made the 2nd pass dead).
    ///
    /// Before the wiring fix, `ClientRequest::DelegateOp(_)` fell into the
    /// `None` arm of `internal_proxy_recv`'s `sub_key` match, so the built
    /// `OpenRequest` carried `notification_channel == None` and this test's two
    /// assertions both fail (no `SubscriptionChannel` callback is delivered, and
    /// `notification_channel` is `None`).
    #[tokio::test]
    async fn delegate_app_messages_request_gets_notification_channel() {
        use freenet_stdlib::client_api::DelegateRequest;
        use freenet_stdlib::prelude::{CodeHash, DelegateKey};

        let (mut proxy, _router) = WebSocketProxy::create_router(axum::Router::new());

        // Register a response channel for the client, exactly as a NewConnection
        // does — this is where a delegate app-message subscription callback is
        // delivered so the client's WS reader can forward routed replies.
        let client_id = ClientId::next();
        let (cb_tx, mut cb_rx) =
            mpsc::channel::<HostCallbackResult>(crate::server::CLIENT_RESPONSE_CHANNEL_CAPACITY);
        proxy
            .response_channels
            .insert(client_id, ResponseChannel::new(cb_tx, None));

        let delegate_key = DelegateKey::new([3u8; 32], CodeHash::new([3u8; 32]));
        let req = Box::new(ClientRequest::DelegateOp(
            DelegateRequest::ApplicationMessages {
                key: delegate_key.clone(),
                params: vec![].into(),
                inbound: vec![],
            },
        ));

        let open_req = proxy
            .internal_proxy_recv(ClientConnection::Request {
                client_id,
                req,
                auth_token: None,
                origin_contract: None,
                connection_scope: ConnectionScope::Local,
                user_context: None,
                api_version: ApiVersion::V1,
            })
            .await
            .expect("proxy recv must not error")
            .expect("delegate request must yield an OpenRequest");

        // The core assertion: the WS proxy threaded a notification channel — the
        // one process_open_request will register with the delegate.
        assert!(
            open_req.notification_channel.is_some(),
            "a delegate ApplicationMessages request MUST carry a notification \
             channel so register_app fires in production (#3275)"
        );

        // And the matching subscription callback was delivered to the client's
        // response channel, keyed by the delegate for logging.
        match cb_rx.try_recv() {
            Ok(HostCallbackResult::SubscriptionChannel { id, key, callback }) => {
                assert_eq!(id, client_id);
                assert_eq!(key, delegate_key.to_string());
                // The callback is the receiving end of the very sender the
                // registry will hold: once the connection drops it, the
                // registry's sender reports closed. `delegate_app_registry`'s
                // closed-channel pruning rests on this pairing.
                let registered = open_req.notification_channel.as_ref().unwrap();
                assert!(!registered.is_closed());
                drop(callback);
                assert!(
                    registered.is_closed(),
                    "the registered sender must be paired with the callback \
                     receiver handed to the connection"
                );
            }
            other => panic!(
                "expected a SubscriptionChannel callback for the delegate request, got {other:?}"
            ),
        }
    }

    /// The body of the column-0 free function starting with `signature`, for
    /// source-scrape pins. Panics rather than widening if the function moved,
    /// so a pin cannot match its own text further down this file. Same rules as
    /// `fn_body` in `commands::auto_update`, which is in the binary crate.
    fn fn_body<'a>(src: &'a str, signature: &str) -> &'a str {
        let at = src
            .find(&format!("\n{signature}"))
            .unwrap_or_else(|| panic!("no column-0 definition of `{signature}`"));
        let tests_at = src
            .find("\n#[cfg(test)]\nmod ")
            .expect("test module not located, so this guard cannot verify anything");
        assert!(
            at < tests_at,
            "`{signature}` matched inside the test module"
        );
        let (body, _) = src[at + 1 + signature.len()..]
            .split_once("\n}\n")
            .unwrap_or_else(|| panic!("could not locate the end of `{signature}`"));
        assert!(
            !body.contains("\n#[cfg(test)]\nmod "),
            "the region for `{signature}` escaped into the test module"
        );
        body
    }

    /// GHSA-824h-7x5x-wfmf: the connection's scope must be captured in
    /// `connection_info`, from the kernel-observed peer address.
    ///
    /// It cannot be captured in `websocket_commands`'s `on_upgrade` closure —
    /// that closure takes no extractor, so `ConnectInfo` is not reachable from
    /// it. A refactor that "simplifies" this by moving the classification down
    /// into the upgrade path would have nothing to classify FROM and would have
    /// to invent a default, which is exactly how a fail-open default gets
    /// introduced. Pin the placement and the input.
    #[test]
    fn connection_scope_is_classified_in_connection_info_from_the_peer_address() {
        // Bounded to the function, and code only: a commented-out call must not
        // satisfy the pin.
        let body = crate::contract::source_pin_util::strip_comments(fn_body(
            include_str!("websocket.rs"),
            "async fn connection_info(",
        ));

        assert!(
            body.contains("let connection_scope = ConnectionScope::from_peer(peer);"),
            "connection_info must classify the scope from the kernel-observed \
             ConnectInfo peer address, not from a header or a default"
        );
        assert!(
            body.contains("let peer = ClientPeer::from_extensions(req.extensions());"),
            "the peer the scope is classified from must be the transport's, read \
             from the request extensions"
        );
        assert!(
            body.contains("req.extensions_mut().insert(connection_scope);"),
            "the classified scope must be injected as a request extension so the \
             upgrade path can move it into the connection task"
        );
    }

    // ---- Event-driven subscription delivery (#5795) ------------------------

    /// A notification tagged so tests can tell deliveries apart.
    fn tagged_notification(tag: &str) -> HostNotification {
        HostNotification::unique(Err(ErrorKind::Unhandled {
            cause: tag.to_string().into(),
        }
        .into()))
    }

    fn notification_tag(notification: &HostNotification) -> String {
        match notification.as_result() {
            Err(err) => err.to_string(),
            Ok(resp) => panic!("expected a tagged notification, got Ok({resp})"),
        }
    }

    /// Counts wake-ups, so a test can tell whether a send woke the parked poll.
    #[derive(Default)]
    struct CountingWaker(std::sync::atomic::AtomicUsize);

    impl futures::task::ArcWake for CountingWaker {
        fn wake_by_ref(arc_self: &Arc<Self>) {
            arc_self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    /// The property the 10 ms polling loop lacked: a notification sent to a
    /// parked listener poll WAKES it. The old code's `try_recv` registered no
    /// waker, so delivery waited for its `sleep(10ms)` to fire, and that timer
    /// woke every idle connection ~100x/s.
    ///
    /// The wake count carries the weight here, not timing: a version of
    /// `SubscriptionListener::poll_next` that checks the receiver without
    /// registering the waker leaves the count at zero and fails this test.
    #[test]
    fn notification_wakes_a_parked_listener_poll() {
        let mut listeners = SubscriptionListeners::default();
        let (tx, rx) = mpsc::channel(4);
        listeners.insert("contract-a".to_string(), rx);

        let wakes = Arc::new(CountingWaker::default());
        let waker = futures::task::waker(wakes.clone());
        let mut cx = Context::from_waker(&waker);
        let mut next = std::pin::pin!(listeners.next());

        assert!(next.as_mut().poll(&mut cx).is_pending());
        assert_eq!(wakes.0.load(std::sync::atomic::Ordering::SeqCst), 0);

        tx.try_send(tagged_notification("first"))
            .expect("channel has room");
        assert!(
            wakes.0.load(std::sync::atomic::Ordering::SeqCst) >= 1,
            "a send must wake the parked listener poll, not wait for a timer"
        );
        match next.as_mut().poll(&mut cx) {
            Poll::Ready(Some(n)) => assert!(notification_tag(&n).contains("first")),
            other @ (Poll::Ready(None) | Poll::Pending) => {
                panic!("expected the notification, got {other:?}")
            }
        }
    }

    /// A listener whose sender is gone still delivers what it buffered, in
    /// order, then drops out of the map. The others keep delivering, and only
    /// once every listener is gone does `next()` report `None` (which the
    /// connection loop treats as "disable this branch", not "disconnect").
    #[test]
    fn closed_listener_drains_then_is_removed_without_affecting_others() {
        let mut listeners = SubscriptionListeners::default();
        assert!(listeners.is_empty());
        assert!(
            matches!(listeners.next().now_or_never(), Some(None)),
            "an empty map resolves to None at once, which is why the select! \
             branch is guarded by `!listeners.is_empty()`"
        );

        let (tx_a, rx_a) = mpsc::channel(4);
        let (tx_b, rx_b) = mpsc::channel(4);
        listeners.insert("contract-a".to_string(), rx_a);
        listeners.insert("contract-b".to_string(), rx_b);

        tx_a.try_send(tagged_notification("a-first")).unwrap();
        tx_a.try_send(tagged_notification("a-second")).unwrap();
        drop(tx_a);

        let mut a_seen = Vec::new();
        while let Some(Some(n)) = listeners.next().now_or_never() {
            a_seen.push(notification_tag(&n));
        }
        assert_eq!(a_seen.len(), 2, "both buffered notifications delivered");
        assert!(a_seen[0].contains("a-first") && a_seen[1].contains("a-second"));
        assert_eq!(listeners.len(), 1, "the closed listener is removed");

        // The surviving listener is unaffected.
        tx_b.try_send(tagged_notification("b-first")).unwrap();
        match listeners.next().now_or_never() {
            Some(Some(n)) => assert!(notification_tag(&n).contains("b-first")),
            other => panic!("expected b's notification, got {other:?}"),
        }

        drop(tx_b);
        assert!(matches!(listeners.next().now_or_never(), Some(None)));
        assert!(listeners.is_empty());
    }

    /// The old `VecDeque` held one entry per subscribe request, so two
    /// subscriptions on the same contract from one connection both delivered.
    /// Keying the map by the label would silently replace the first.
    #[test]
    fn listeners_with_the_same_label_all_deliver() {
        let mut listeners = SubscriptionListeners::default();
        let (tx_1, rx_1) = mpsc::channel(4);
        let (tx_2, rx_2) = mpsc::channel(4);
        listeners.insert("same-contract".to_string(), rx_1);
        listeners.insert("same-contract".to_string(), rx_2);
        assert_eq!(listeners.len(), 2);

        tx_1.try_send(tagged_notification("from-one")).unwrap();
        tx_2.try_send(tagged_notification("from-two")).unwrap();

        let mut seen = Vec::new();
        while let Some(Some(n)) = listeners.next().now_or_never() {
            seen.push(notification_tag(&n));
        }
        seen.sort();
        assert_eq!(
            seen.len(),
            2,
            "both same-label listeners delivered: {seen:?}"
        );
        assert!(seen[0].contains("from-one") && seen[1].contains("from-two"));
    }

    type TestWsClient = tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >;

    /// Per-step deadline for the real-socket tests below.
    const WS_STEP: Duration = Duration::from_secs(10);

    /// A real axum WebSocket served with the shipped `configure_upgrade`, in
    /// front of a fake node that assigns an id, hands the connection's callback
    /// sender to the test, and forwards every client request to the test.
    ///
    /// `S` is the client's transport: a loopback TCP socket, or with
    /// [`start_in_memory_ws_harness`] a pipe inside this process.
    struct WsHarness<S = tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>> {
        client: tokio_tungstenite::WebSocketStream<S>,
        client_id: ClientId,
        callbacks: mpsc::Sender<HostCallbackResult>,
        forwarded: mpsc::UnboundedReceiver<ClientRequest<'static>>,
        /// The connection's own queue to the fake node. Reserving all of it
        /// blocks the connection task on its next message to the node.
        requests: mpsc::Sender<ClientConnection>,
        chunk_budget: ReassemblyBudget,
    }

    /// The server half of a [`WsHarness`], before a client connects.
    struct WsHarnessServer {
        app: Router,
        opened: tokio::sync::oneshot::Receiver<(ClientId, mpsc::Sender<HostCallbackResult>)>,
        forwarded: mpsc::UnboundedReceiver<ClientRequest<'static>>,
        requests: mpsc::Sender<ClientConnection>,
        chunk_budget: ReassemblyBudget,
    }

    impl WsHarnessServer {
        /// The harness for `client`, once the fake node has seen it connect.
        async fn connected<S>(self, client: tokio_tungstenite::WebSocketStream<S>) -> WsHarness<S> {
            let (client_id, callbacks) = tokio::time::timeout(WS_STEP, self.opened)
                .await
                .expect("timed out waiting for the connection")
                .expect("backend hands over the callbacks");
            WsHarness {
                client,
                client_id,
                callbacks,
                forwarded: self.forwarded,
                requests: self.requests,
                chunk_budget: self.chunk_budget,
            }
        }
    }

    async fn start_ws_harness() -> WsHarness {
        start_ws_harness_with(EncodingProtocol::Native, TokenCheck::Valid).await
    }

    async fn start_ws_harness_with(
        encoding: EncodingProtocol,
        token_check: TokenCheck,
    ) -> WsHarness {
        let server = ws_harness_server(encoding, token_check, None, None);
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let app = server.app.clone();
        tokio::spawn(async move {
            // Serving ends with the test; its result is teardown noise.
            drop(axum::serve(listener, app).await);
        });
        let (client, _resp) = tokio_tungstenite::connect_async(format!("ws://{addr}/ws"))
            .await
            .expect("ws connect");
        server.connected(client).await
    }

    /// Accepts the one connection it holds and never another.
    struct OneConnection(Option<tokio::io::DuplexStream>);

    impl axum::serve::Listener for OneConnection {
        type Io = tokio::io::DuplexStream;
        type Addr = ();

        async fn accept(&mut self) -> (Self::Io, Self::Addr) {
            match self.0.take() {
                Some(io) => (io, ()),
                None => std::future::pending().await,
            }
        }

        fn local_addr(&self) -> std::io::Result<Self::Addr> {
            Ok(())
        }
    }

    /// [`start_ws_harness`] with client and server joined by an in-memory pipe
    /// rather than a socket, for tests on tokio's paused clock. That clock jumps
    /// ahead whenever every task is idle, and a frame crossing a socket leaves
    /// every task idle, so timers could fire while an answer is on its way. A
    /// frame in the pipe has already woken its reader, so the clock waits.
    async fn start_in_memory_ws_harness(
        live_grant: Option<LiveGrantGuard>,
    ) -> WsHarness<tokio::io::DuplexStream> {
        start_in_memory_ws_harness_for(live_grant, None).await
    }

    async fn start_in_memory_ws_harness_for(
        live_grant: Option<LiveGrantGuard>,
        user_context: Option<UserSecretContext>,
    ) -> WsHarness<tokio::io::DuplexStream> {
        let server = ws_harness_server(
            EncodingProtocol::Native,
            TokenCheck::Valid,
            live_grant,
            user_context,
        );
        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        let app = server.app.clone();
        tokio::spawn(async move {
            // Serving ends with the test; its result is teardown noise.
            drop(axum::serve(OneConnection(Some(server_io)), app).await);
        });
        let (client, _resp) = tokio_tungstenite::client_async("ws://localhost/ws", client_io)
            .await
            .expect("ws connect");
        server.connected(client).await
    }

    /// `live_grant` goes to the first connection.
    fn ws_harness_server(
        encoding: EncodingProtocol,
        token_check: TokenCheck,
        live_grant: Option<LiveGrantGuard>,
        user_context: Option<UserSecretContext>,
    ) -> WsHarnessServer {
        use tokio::sync::oneshot;

        let (req_tx, mut req_rx) = mpsc::channel::<ClientConnection>(4);
        let (callbacks_tx, opened) =
            oneshot::channel::<(ClientId, mpsc::Sender<HostCallbackResult>)>();
        let (forwarded_tx, forwarded) = mpsc::unbounded_channel::<ClientRequest<'static>>();
        tokio::spawn(async move {
            let mut callbacks_tx = Some(callbacks_tx);
            while let Some(conn) = req_rx.recv().await {
                match conn {
                    ClientConnection::NewConnection { callbacks, .. } => {
                        let id = ClientId::next();
                        callbacks
                            .try_send(HostCallbackResult::NewId { id })
                            .expect("connection under test is waiting for its id");
                        if let Some(tx) = callbacks_tx.take() {
                            tx.send((id, callbacks))
                                .expect("test is waiting for the callbacks");
                        }
                    }
                    ClientConnection::Request { req, .. } => {
                        // The test may have finished reading; nothing to do then.
                        drop(forwarded_tx.send(*req));
                    }
                }
            }
        });

        let live_grant = Arc::new(std::sync::Mutex::new(live_grant));
        let requests = req_tx.clone();
        let chunk_budget = ReassemblyBudget::for_host();
        let app = Router::new()
            .route(
                "/ws",
                get(
                    move |ws: WebSocketUpgrade, Extension(rs): Extension<WebSocketRequest>| async move {
                        configure_upgrade(ws).on_upgrade(move |socket| async move {
                            let live_grant = live_grant.lock().unwrap().take();
                            drop(
                                websocket_interface(
                                    rs,
                                    None,
                                    user_context,
                                    ConnectionScope::Local,
                                    None,
                                    None,
                                    token_check,
                                    live_grant,
                                    encoding,
                                    ApiVersion::V1,
                                    socket,
                                )
                                .await,
                            );
                        })
                    },
                ),
            )
            .layer(Extension(WebSocketRequest(req_tx, chunk_budget.clone())));
        WsHarnessServer {
            app,
            opened,
            forwarded,
            requests,
            chunk_budget,
        }
    }

    impl<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin> WsHarness<S> {
        /// Hand the connection a new subscription receiver, as the node does.
        fn subscribe(&self, label: &str) -> mpsc::Sender<HostNotification> {
            let (tx, rx) = mpsc::channel(4);
            self.callbacks
                .try_send(HostCallbackResult::SubscriptionChannel {
                    key: label.to_string(),
                    id: self.client_id,
                    callback: rx,
                })
                .expect("connection task is alive");
            tx
        }

        /// The tag of the next notification the client receives.
        async fn next_notification(&mut self) -> String {
            tokio::time::timeout(WS_STEP, async {
                loop {
                    #[allow(
                        clippy::wildcard_enum_match_arm,
                        reason = "only binary frames carry notifications; pings and every other frame kind are skipped"
                    )]
                    match self
                        .client
                        .next()
                        .await
                        .expect("connection open")
                        .expect("ws frame")
                    {
                        tokio_tungstenite::tungstenite::Message::Binary(bytes) => {
                            let decoded: crate::client_events::HostResult =
                                bincode::deserialize(&bytes).expect("native notification frame");
                            return notification_tag(&HostNotification::unique(decoded));
                        }
                        tokio_tungstenite::tungstenite::Message::Close(frame) => {
                            panic!("connection closed unexpectedly: {frame:?}")
                        }
                        _ => continue,
                    }
                }
            })
            .await
            .expect("timed out waiting for a notification")
        }

        /// Read, and so answer, the pings that arrive within `window`, and
        /// return how many there were. Any other frame is a failure.
        async fn pings_within(&mut self, window: Duration) -> usize {
            let window = tokio::time::sleep(window);
            tokio::pin!(window);
            let mut pings = 0;
            loop {
                tokio::select! {
                    () = &mut window => return pings,
                    frame = self.client.next() => {
                        let frame = frame.expect("connection open").expect("ws frame");
                        assert!(frame.is_ping(), "unexpected frame: {frame:?}");
                        pings += 1;
                    }
                }
            }
        }

        /// Send an `Authenticate` carrying `token_len` bytes as ONE frame and
        /// assert the node receives it intact.
        async fn assert_large_frame_arrives(&mut self, token_len: usize) {
            let big_token = "t".repeat(token_len);
            let frame = bincode::serialize(&ClientRequest::Authenticate {
                token: big_token.clone(),
            })
            .unwrap();
            self.client
                .send(tokio_tungstenite::tungstenite::Message::Binary(
                    frame.into(),
                ))
                .await
                .expect("send large frame");
            match tokio::time::timeout(WS_STEP, self.forwarded.recv())
                .await
                .expect("timed out waiting for the large request")
            {
                Some(ClientRequest::Authenticate { token }) => {
                    assert_eq!(token.len(), big_token.len());
                    assert!(token == big_token, "large frame arrived corrupted");
                }
                other => panic!("expected the large Authenticate request, got {other:?}"),
            }
        }
    }

    /// End to end over a real WebSocket, with the shipped upgrade
    /// configuration: a subscription that arrives while the connection loop is
    /// parked is delivered; a listener closing does not end the connection;
    /// a later subscription on the same connection still delivers; and a
    /// multi-MiB client frame, many times `WEBSOCKET_READ_BUFFER_SIZE`, arrives
    /// intact.
    ///
    /// This test is not the guard for the wake-up property: other branches
    /// waking the loop can mask a listener that registers no waker, so
    /// `notification_wakes_a_parked_listener_poll` carries that.
    #[tokio::test]
    async fn websocket_delivers_subscription_notifications_end_to_end() {
        // Captures the connection task's own `listener removed` event. This is
        // a current-thread runtime, so the spawned connection task is polled
        // on this thread and the thread-local capture sees it.
        let (logs, _log_guard) = crate::util::test_log_capture::install();
        let mut h = start_ws_harness().await;

        // 1. A subscription arriving while the loop is parked (no listeners
        //    yet) is picked up, and its notifications arrive in order.
        let sub = h.subscribe("contract-e2e-first");
        sub.send(tagged_notification("e2e-first")).await.unwrap();
        sub.send(tagged_notification("e2e-second")).await.unwrap();
        assert!(h.next_notification().await.contains("e2e-first"));
        assert!(h.next_notification().await.contains("e2e-second"));

        // 2. The listener closes. Wait until the connection task has actually
        //    seen it close: the `listener removed` event is emitted inside the
        //    same poll in which `next()` then yields `None` to the select!
        //    branch, so once it is logged the branch has already made its
        //    decision. The connection must have survived that decision: a new
        //    subscription still delivers. (A branch that ended the connection
        //    on `None` would have dropped the callback receiver, and
        //    `subscribe` would panic.)
        drop(sub);
        tokio::time::timeout(WS_STEP, async {
            loop {
                let seen = logs.lock().unwrap().iter().any(|line| {
                    line.contains("listener removed") && line.contains("contract-e2e-first")
                });
                if seen {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the connection task never observed the listener closing");
        let sub2 = h.subscribe("contract-e2e-first");
        sub2.send(tagged_notification("e2e-after-close"))
            .await
            .unwrap();
        assert!(h.next_notification().await.contains("e2e-after-close"));

        // 3. A multi-MiB client frame arrives intact through the 16 KiB reads.
        h.assert_large_frame_arrives(4 * 1024 * 1024).await;
    }

    /// Browsers send each WebSocket message as a single frame, so a PUT larger
    /// than tungstenite's 16 MiB default frame limit must still be accepted:
    /// without `max_frame_size` matching `max_message_size`, this frame resets
    /// the connection.
    #[tokio::test]
    async fn websocket_accepts_a_single_frame_over_the_default_frame_limit() {
        const TUNGSTENITE_DEFAULT_MAX_FRAME: usize = 16 * 1024 * 1024;
        let size = 20 * 1024 * 1024;
        assert!(size > TUNGSTENITE_DEFAULT_MAX_FRAME && size < WEBSOCKET_MAX_MESSAGE_SIZE);
        let mut h = start_ws_harness().await;
        h.assert_large_frame_arrives(size).await;
    }

    /// A chunk whose request is never finished is charged to the connection's
    /// user, and is dropped although the client, which keeps answering pings,
    /// sends nothing more. A later one is dropped when the client leaves.
    ///
    /// FALSIFY by removing the `expire` call on the ping tick.
    #[tokio::test(start_paused = true)]
    async fn unfinished_chunked_requests_are_dropped_on_expiry_and_on_close() {
        const LEN: usize = 1000;
        let user = test_user_context(b"chunk-user");
        let mut h = start_in_memory_ws_harness_for(None, Some(user.clone())).await;
        let budget = h.chunk_budget.clone();
        let held_reaches = async |bytes: usize| {
            tokio::time::timeout(WS_STEP, async {
                while budget.held_by(user.user_id()) != bytes {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("the user's held bytes never became {bytes}"));
        };
        let unfinished = |stream_id| {
            let request = ClientRequest::StreamChunk {
                stream_id,
                index: 0,
                total: 2,
                data: vec![0u8; LEN].into(),
            };
            tokio_tungstenite::tungstenite::Message::Binary(
                bincode::serialize(&request).unwrap().into(),
            )
        };

        h.client.send(unfinished(1)).await.unwrap();
        held_reaches(LEN).await;
        h.pings_within(super::super::chunk_reassembly::STREAM_TTL + WEBSOCKET_PING_INTERVAL)
            .await;
        assert_eq!(budget.held_bytes(), 0);

        h.client.send(unfinished(2)).await.unwrap();
        held_reaches(LEN).await;
        h.client.close(None).await.unwrap();
        held_reaches(0).await;
    }

    /// A client that goes away while it holds a subscription: the connection
    /// task tells the node (synthetic `Disconnect`, which is what runs the
    /// node-side subscription cleanup) and drops its listener receivers, so the
    /// node's notification senders observe the channel closed.
    #[tokio::test]
    async fn client_disconnect_drops_listeners_and_notifies_the_node() {
        let mut h = start_ws_harness().await;
        let sub = h.subscribe("contract-disconnect");
        // Prove the listener is live in the connection's map first.
        sub.send(tagged_notification("before-disconnect"))
            .await
            .unwrap();
        assert!(h.next_notification().await.contains("before-disconnect"));

        h.client.close(None).await.expect("client close");

        tokio::time::timeout(WS_STEP, sub.closed())
            .await
            .expect("listener receiver not dropped after client disconnect");
        let disconnect_seen = tokio::time::timeout(WS_STEP, async {
            while let Some(req) = h.forwarded.recv().await {
                if matches!(req, ClientRequest::Disconnect { .. }) {
                    return true;
                }
            }
            false
        })
        .await
        .expect("timed out waiting for the Disconnect");
        assert!(
            disconnect_seen,
            "the node must be told the client disconnected"
        );
    }

    /// Regression for #5922: a client whose TCP connection stays up but which
    /// stops reading, and so never answers a ping, is disconnected once
    /// `WEBSOCKET_CLIENT_IDLE_DEADLINE` has passed: its listeners are dropped,
    /// the node is told, and the socket is closed.
    #[tokio::test]
    async fn client_that_never_answers_pings_is_disconnected() {
        let mut h = start_ws_harness().await;
        let sub = h.subscribe("contract-unresponsive");
        // Prove the listener is live in the connection's map first.
        sub.send(tagged_notification("before-silence"))
            .await
            .unwrap();
        assert!(h.next_notification().await.contains("before-silence"));

        // From here on nobody polls `h.client`, so it reads nothing and answers
        // no ping. Paused only now, because auto-advance could otherwise fire
        // the setup's timeouts while its loopback IO is in flight.
        tokio::time::pause();
        let silent_since = tokio::time::Instant::now();
        tokio::time::timeout(
            WEBSOCKET_CLIENT_IDLE_DEADLINE + 3 * WEBSOCKET_PING_INTERVAL,
            sub.closed(),
        )
        .await
        .expect("a client that answers no pings must be disconnected");
        assert!(
            silent_since.elapsed() >= WEBSOCKET_CLIENT_IDLE_DEADLINE,
            "disconnected too early, after {:?}",
            silent_since.elapsed()
        );
        tokio::time::resume();

        let request = tokio::time::timeout(WS_STEP, h.forwarded.recv())
            .await
            .expect("timed out waiting for the Disconnect");
        assert!(
            matches!(request, Some(ClientRequest::Disconnect { .. })),
            "the node must be told the client is gone, got {request:?}"
        );
        // The client finds the pings it ignored, then the end of the
        // connection. Answering one of those pings can turn that end into a
        // reset, so any kind of end will do.
        tokio::time::timeout(WS_STEP, async {
            while let Some(Ok(frame)) = h.client.next().await {
                if frame.is_close() {
                    break;
                }
            }
        })
        .await
        .expect("the socket must be closed");
    }

    /// Time the connection loop spends busy, reading nothing, does not count
    /// against the client: one that answered while the loop was busy, or that
    /// was never pinged, is not taken for a dead one.
    #[tokio::test(start_paused = true)]
    async fn a_busy_connection_loop_does_not_make_a_live_client_look_idle() {
        let (tx, rx) = mpsc::channel::<&str>(1);
        let mut stream = tokio_stream::wrappers::ReceiverStream::new(rx).peekable();
        let pinged = Some(tokio::time::Instant::now());

        tokio::time::advance(WEBSOCKET_CLIENT_IDLE_DEADLINE - Duration::from_secs(1)).await;
        assert!(!client_ignored_pings(&mut stream, pinged), "too early");

        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(client_ignored_pings(&mut stream, pinged));
        assert!(!client_ignored_pings(&mut stream, None), "never pinged");

        tx.try_send("pong").unwrap();
        assert!(!client_ignored_pings(&mut stream, pinged), "pong unread");
        assert_eq!(stream.next().await, Some("pong"), "the peek ate a frame");
    }

    /// The control for `client_that_never_answers_pings_is_disconnected`: a
    /// client that sends no requests but keeps reading, so its pings are
    /// answered, stays connected well past the deadline.
    ///
    /// FALSIFY by no longer clearing `unanswered_ping` when a frame arrives:
    /// the client is disconnected at the deadline.
    #[tokio::test(start_paused = true)]
    async fn quiet_client_that_answers_pings_stays_connected() {
        let mut h = start_in_memory_ws_harness(None).await;
        let sub = h.subscribe("contract-quiet");
        sub.send(tagged_notification("before-quiet")).await.unwrap();
        assert!(h.next_notification().await.contains("before-quiet"));

        let pings = h.pings_within(3 * WEBSOCKET_CLIENT_IDLE_DEADLINE).await;

        assert!(pings > 20, "the client must have been pinged, got {pings}");
        assert!(
            h.forwarded.try_recv().is_err(),
            "a client that answers pings must not be disconnected"
        );
        sub.send(tagged_notification("after-quiet")).await.unwrap();
        assert!(h.next_notification().await.contains("after-quiet"));
    }

    /// Pings that came due while the connection loop was busy are not made up
    /// for in a burst: the client gets one, and the next an interval later.
    #[tokio::test(start_paused = true)]
    async fn a_busy_connection_loop_sends_no_burst_of_late_pings() {
        let mut h = start_in_memory_ws_harness(None).await;
        // The node takes no more requests, so forwarding one holds the loop up.
        let requests = h.requests.clone();
        let node_busy = requests.reserve_many(requests.max_capacity()).await;
        let request = bincode::serialize(&ClientRequest::Authenticate {
            token: "any".to_string(),
        })
        .unwrap();
        h.client
            .send(tokio_tungstenite::tungstenite::Message::Binary(
                request.into(),
            ))
            .await
            .expect("send a request");
        tokio::time::sleep(5 * WEBSOCKET_PING_INTERVAL + Duration::from_secs(1)).await;
        drop(node_busy);

        assert_eq!(
            h.pings_within(WEBSOCKET_PING_INTERVAL / 2).await,
            1,
            "the pings missed while busy must collapse into one"
        );
        assert!(
            matches!(
                h.forwarded.try_recv(),
                Ok(ClientRequest::Authenticate { .. })
            ),
            "the loop must have been held up by the request"
        );
        assert_eq!(h.pings_within(WEBSOCKET_PING_INTERVAL).await, 1);
    }

    /// A grant revoked while an idle connection is being closed is still given
    /// as the reason, so the client discards the token instead of reconnecting
    /// with it.
    #[tokio::test(start_paused = true)]
    async fn idle_close_reports_a_grant_revoked_meanwhile() {
        use crate::contract::delegate_capabilities::GrantTokenHash;

        let grant = AppGrantState::new(Default::default())
            .register_live(GrantTokenHash::of("revoked-while-idle"));
        let revoked = grant.revoked();
        let mut h = start_in_memory_ws_harness(Some(grant)).await;
        // The node takes no more messages, so once the deadline passes the
        // connection task waits to report the Disconnect. Nobody polls
        // `h.client`, so it answers no ping.
        let requests = h.requests.clone();
        let node_busy = requests.reserve_many(requests.max_capacity()).await;
        tokio::time::sleep(WEBSOCKET_CLIENT_IDLE_DEADLINE + 2 * WEBSOCKET_PING_INTERVAL).await;
        revoked.cancel();
        drop(node_busy);

        let close = tokio::time::timeout(WS_STEP, async {
            loop {
                let frame = h.client.next().await.expect("a close frame");
                if let tokio_tungstenite::tungstenite::Message::Close(close) =
                    frame.expect("ws frame")
                {
                    return close.map(|c| (u16::from(c.code), c.reason.to_string()));
                }
            }
        })
        .await
        .expect("timed out waiting for the close frame");
        assert_eq!(
            close,
            Some((
                AUTH_TOKEN_INVALID_CLOSE_CODE,
                "app grant revoked".to_string()
            ))
        );
    }

    /// The same for a client that vanishes WITHOUT a close frame, as when its
    /// process is killed: the socket is simply dropped. The delegate app
    /// registry relies on this to prune registrations whose connection ended
    /// without a clean disconnect (see `delegate_app_registry`'s module docs).
    #[tokio::test]
    async fn client_vanishing_without_close_frame_drops_listeners() {
        let mut h = start_ws_harness().await;
        let sub = h.subscribe("contract-vanish");
        // Prove the listener is live in the connection's map first.
        sub.send(tagged_notification("before-vanish"))
            .await
            .unwrap();
        assert!(h.next_notification().await.contains("before-vanish"));
        let WsHarness {
            client,
            // Held, so the node side of the connection stays open and only the
            // client's departure can end the task.
            callbacks: _callbacks,
            mut forwarded,
            ..
        } = h;
        drop(client);

        tokio::time::timeout(WS_STEP, sub.closed())
            .await
            .expect("listener receiver not dropped after the client vanished");
        let disconnect_seen = tokio::time::timeout(WS_STEP, async {
            while let Some(req) = forwarded.recv().await {
                if matches!(req, ClientRequest::Disconnect { .. }) {
                    return true;
                }
            }
            false
        })
        .await
        .expect("timed out waiting for the Disconnect");
        assert!(
            disconnect_seen,
            "the node must be told the client went away"
        );
    }

    #[tokio::test]
    async fn slow_reader_full_response_queue_drops_client_without_blocking() {
        let (mut proxy, _router) = WebSocketProxy::create_router(axum::Router::new());

        // Small bounded channel that is never drained (simulating a stalled WS reader).
        let client_id = ClientId::next();
        let (cb_tx, mut cb_rx) = mpsc::channel::<HostCallbackResult>(2);
        let evict_tok = tokio_util::sync::CancellationToken::new();
        proxy.response_channels.insert(
            client_id,
            ResponseChannel::new(cb_tx, Some(evict_tok.clone())),
        );

        // Fill the 2 buffered slots via ClientEventsProxy::send.
        for _ in 0..2 {
            tokio::time::timeout(
                Duration::from_secs(1),
                proxy.send(client_id, Ok(HostResponse::Ok)),
            )
            .await
            .expect("send within capacity must not block")
            .expect("send within capacity must succeed");
            assert!(
                proxy.response_channels.contains_key(&client_id),
                "client should remain registered while queue has room"
            );
            assert!(
                !evict_tok.is_cancelled(),
                "evict token must not fire while queue has room"
            );
        }

        // The 3rd send hits a full channel: it must return immediately without
        // blocking, drop the slow client from response_channels, and cancel its
        // eviction token immediately.
        tokio::time::timeout(
            Duration::from_secs(1),
            proxy.send(client_id, Ok(HostResponse::Ok)),
        )
        .await
        .expect("full response queue must not block proxy send")
        .expect("dropping a slow reader must not error the proxy loop");
        assert!(
            !proxy.response_channels.contains_key(&client_id),
            "slow reader with full response queue must be evicted"
        );
        assert!(
            evict_tok.is_cancelled(),
            "slow reader eviction must cancel its eviction token immediately"
        );

        // Once evicted, non-Disconnect zombie requests from the evicted client
        // must be dropped by internal_proxy_recv, while Disconnect still forwards
        // so node-side cleanup runs.
        let key = ContractInstanceId::new([7u8; 32]);
        let zombie = tokio::time::timeout(
            Duration::from_secs(1),
            proxy.internal_proxy_recv(ClientConnection::Request {
                client_id,
                req: Box::new(ClientRequest::ContractOp(ContractRequest::Get {
                    key,
                    return_contract_code: false,
                    subscribe: false,
                    blocking_subscribe: false,
                })),
                auth_token: None,
                origin_contract: None,
                connection_scope: ConnectionScope::Local,
                user_context: None,
                api_version: ApiVersion::V1,
            }),
        )
        .await
        .expect("dropping zombie request must not block")
        .expect("dropping zombie request must not error proxy");
        assert!(
            zombie.is_none(),
            "non-Disconnect request from evicted client must be dropped"
        );

        let disc = tokio::time::timeout(
            Duration::from_secs(1),
            proxy.internal_proxy_recv(ClientConnection::Request {
                client_id,
                req: Box::new(ClientRequest::Disconnect { cause: None }),
                auth_token: None,
                origin_contract: None,
                connection_scope: ConnectionScope::Local,
                user_context: None,
                api_version: ApiVersion::V1,
            }),
        )
        .await
        .expect("Disconnect must not block")
        .expect("Disconnect must not error proxy")
        .expect("Disconnect from evicted client must still forward for node cleanup");
        assert!(matches!(*disc.request, ClientRequest::Disconnect { .. }));

        // Drain the 2 buffered items and confirm the sender was dropped (channel closed).
        assert!(cb_rx.recv().await.is_some());
        assert!(cb_rx.recv().await.is_some());
        assert!(
            cb_rx.recv().await.is_none(),
            "evicted client receiver must observe closure after draining buffered responses"
        );

        // Verify setup_subscription also drops a slow reader and cancels its token without blocking.
        let sub_client = ClientId::next();
        let (sub_tx, _sub_rx) = mpsc::channel::<HostCallbackResult>(1);
        let sub_evict = tokio_util::sync::CancellationToken::new();
        sub_tx
            .try_send(HostCallbackResult::NewId { id: sub_client })
            .expect("fill single slot");
        proxy.response_channels.insert(
            sub_client,
            ResponseChannel::new(sub_tx, Some(sub_evict.clone())),
        );

        let open_req = tokio::time::timeout(
            Duration::from_secs(1),
            proxy.internal_proxy_recv(ClientConnection::Request {
                client_id: sub_client,
                req: Box::new(ClientRequest::ContractOp(ContractRequest::Subscribe {
                    key,
                    summary: None,
                })),
                auth_token: None,
                origin_contract: None,
                connection_scope: ConnectionScope::Local,
                user_context: None,
                api_version: ApiVersion::V1,
            }),
        )
        .await
        .expect("setup_subscription on full queue must not block")
        .expect("setup_subscription on full queue must not error proxy");
        assert!(
            open_req.is_none(),
            "subscription setup for a slow reader must return None"
        );
        assert!(
            !proxy.response_channels.contains_key(&sub_client),
            "slow reader must be removed when setup_subscription hits a full queue"
        );
        assert!(
            sub_evict.is_cancelled(),
            "setup_subscription Full eviction must cancel the eviction token"
        );

        // Verify setup_subscription also removes closed channels cleanly.
        let closed_client = ClientId::next();
        let (closed_tx, closed_rx) = mpsc::channel::<HostCallbackResult>(1);
        drop(closed_rx);
        proxy
            .response_channels
            .insert(closed_client, ResponseChannel::new(closed_tx, None));
        let closed_req = tokio::time::timeout(
            Duration::from_secs(1),
            proxy.internal_proxy_recv(ClientConnection::Request {
                client_id: closed_client,
                req: Box::new(ClientRequest::ContractOp(ContractRequest::Subscribe {
                    key,
                    summary: None,
                })),
                auth_token: None,
                origin_contract: None,
                connection_scope: ConnectionScope::Local,
                user_context: None,
                api_version: ApiVersion::V1,
            }),
        )
        .await
        .expect("setup_subscription on closed channel must not block")
        .expect("setup_subscription on closed channel must not error proxy");
        assert!(closed_req.is_none());
        assert!(
            !proxy.response_channels.contains_key(&closed_client),
            "closed client must be removed when setup_subscription sees Closed"
        );
    }

    struct ReadySink {
        sent: Vec<Message>,
    }
    impl futures::Sink<Message> for ReadySink {
        type Error = std::io::Error;
        fn poll_ready(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
        fn start_send(mut self: Pin<&mut Self>, item: Message) -> Result<(), Self::Error> {
            self.sent.push(item);
            Ok(())
        }
        fn poll_flush(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
        fn poll_close(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
    }

    struct StalledSink;
    impl futures::Sink<Message> for StalledSink {
        type Error = std::io::Error;
        fn poll_ready(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Poll::Pending
        }
        fn start_send(self: Pin<&mut Self>, _item: Message) -> Result<(), Self::Error> {
            unreachable!("poll_ready never becomes ready")
        }
        fn poll_flush(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Poll::Pending
        }
        fn poll_close(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Poll::Pending
        }
    }

    struct FailingSink;
    impl futures::Sink<Message> for FailingSink {
        type Error = std::io::Error;
        fn poll_ready(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "broken pipe",
            )))
        }
        fn start_send(self: Pin<&mut Self>, _item: Message) -> Result<(), Self::Error> {
            unreachable!("poll_ready returned Err")
        }
        fn poll_flush(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
        fn poll_close(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
    }

    /// Sink that accepts `accept_limit` frames and then stalls forever on subsequent frames.
    struct StallAfterSink {
        accept_limit: usize,
        sent: Vec<Message>,
    }
    impl futures::Sink<Message> for StallAfterSink {
        type Error = std::io::Error;
        fn poll_ready(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            if self.sent.len() < self.accept_limit {
                Poll::Ready(Ok(()))
            } else {
                Poll::Pending
            }
        }
        fn start_send(mut self: Pin<&mut Self>, item: Message) -> Result<(), Self::Error> {
            self.sent.push(item);
            Ok(())
        }
        fn poll_flush(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
        fn poll_close(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
    }

    /// Sink that sleeps `per_frame_delay` on every frame (simulating a slow-drip reader
    /// staying just below `WS_SEND_TIMEOUT` per frame).
    struct SlowDripSink {
        per_frame_delay: Duration,
        sleep: Option<Pin<Box<tokio::time::Sleep>>>,
        sent_count: usize,
    }
    impl futures::Sink<Message> for SlowDripSink {
        type Error = std::io::Error;
        fn poll_ready(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            let delay = self.per_frame_delay;
            let sleep = self
                .sleep
                .get_or_insert_with(|| Box::pin(tokio::time::sleep(delay)));
            match sleep.as_mut().poll(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(()) => {
                    self.sleep = None;
                    Poll::Ready(Ok(()))
                }
            }
        }
        fn start_send(mut self: Pin<&mut Self>, _item: Message) -> Result<(), Self::Error> {
            self.sent_count += 1;
            Ok(())
        }
        fn poll_flush(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
        fn poll_close(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn send_ws_frame_times_out_on_stalled_sink() {
        let mut ready = ReadySink { sent: Vec::new() };
        send_ws_frame_with_timeout(
            &mut ready,
            Message::Binary(vec![1, 2, 3].into()),
            WS_SEND_TIMEOUT,
        )
        .await
        .expect("ready sink must deliver frame");
        assert_eq!(ready.sent.len(), 1);

        // Sink error propagation (Ok(Err(err)) branch).
        let mut failing = FailingSink;
        let err = send_ws_frame_with_timeout(
            &mut failing,
            Message::Binary(vec![7, 8, 9].into()),
            WS_SEND_TIMEOUT,
        )
        .await
        .expect_err("failing sink must propagate error");
        assert!(err.to_string().contains("broken pipe"), "got: {err}");

        // Stalled sink times out after WS_SEND_TIMEOUT.
        let mut stalled = StalledSink;
        let start = tokio::time::Instant::now();
        let err = send_ws_frame_with_timeout(
            &mut stalled,
            Message::Binary(vec![4, 5, 6].into()),
            WS_SEND_TIMEOUT,
        )
        .await
        .expect_err("stalled sink must time out");
        assert!(
            start.elapsed() >= WS_SEND_TIMEOUT,
            "stalled send must wait at least WS_SEND_TIMEOUT, elapsed={:?}",
            start.elapsed()
        );
        assert!(
            err.to_string().contains("WebSocket send timed out"),
            "unexpected timeout error: {err}"
        );
        assert!(
            is_client_disconnect_error(&err),
            "slow-reader send timeout must classify as a client disconnect"
        );

        // Close frame uses the shorter WS_CLOSE_TIMEOUT.
        let start = tokio::time::Instant::now();
        let close_err = send_ws_close(&mut stalled, None)
            .await
            .expect_err("stalled close must time out");
        assert!(
            start.elapsed() >= WS_CLOSE_TIMEOUT && start.elapsed() < WS_SEND_TIMEOUT,
            "close timeout must be WS_CLOSE_TIMEOUT ({WS_CLOSE_TIMEOUT:?}), elapsed={:?}",
            start.elapsed()
        );
        assert!(is_client_disconnect_error(&close_err));
    }

    #[tokio::test(start_paused = true)]
    async fn send_response_message_bounds_chunked_stalls_and_cancellation() {
        use freenet_stdlib::client_api::StreamContent;
        use freenet_stdlib::client_api::streaming::CHUNK_THRESHOLD;

        let evicted = tokio_util::sync::CancellationToken::new();
        let grant_revoked = tokio_util::sync::CancellationToken::new();

        // 1. Mid-stream stall on chunk #2 (after StreamHeader + chunk #1) times out in WS_SEND_TIMEOUT.
        let payload = vec![0xAB; CHUNK_THRESHOLD + 512 * 1024]; // 3+ chunks
        let mut conn_state = test_conn_state(EncodingProtocol::Native);
        let mut stall_after = StallAfterSink {
            accept_limit: 2, // accepts StreamHeader + chunk #1, stalls on chunk #2
            sent: Vec::new(),
        };
        let start = tokio::time::Instant::now();
        let err = send_response_message(
            &mut stall_after,
            payload.clone(),
            &mut conn_state,
            Some(StreamContent::GetResponse {
                key: ContractKey::from_id_and_code(
                    ContractInstanceId::new([1u8; 32]),
                    CodeHash::new([2u8; 32]),
                ),
                includes_contract: false,
            }),
            &evicted,
            &grant_revoked,
        )
        .await
        .expect_err("chunked transfer stalling on chunk #2 must time out");
        assert_eq!(
            stall_after.sent.len(),
            2,
            "StreamHeader and chunk #1 should have been sent before stalling"
        );
        assert!(
            start.elapsed() >= WS_SEND_TIMEOUT && start.elapsed() < WS_STREAM_TIMEOUT,
            "mid-stream stall should time out at WS_SEND_TIMEOUT, elapsed={:?}",
            start.elapsed()
        );
        assert!(is_client_disconnect_error(&err));

        // 2. Slow-drip reader reading 1 chunk every 25s (under WS_SEND_TIMEOUT = 30s)
        // across 16 chunks (400s > WS_STREAM_TIMEOUT = 300s) hits WS_STREAM_TIMEOUT.
        let big_payload = vec![0xCD; 4 * 1024 * 1024]; // 16 chunks at 256 KiB each
        let mut slow_drip = SlowDripSink {
            per_frame_delay: Duration::from_secs(25),
            sleep: None,
            sent_count: 0,
        };
        let start = tokio::time::Instant::now();
        let err = send_response_message(
            &mut slow_drip,
            big_payload.clone(),
            &mut conn_state,
            None,
            &evicted,
            &grant_revoked,
        )
        .await
        .expect_err("slow-drip chunked transfer must hit WS_STREAM_TIMEOUT");
        assert!(
            start.elapsed() >= WS_STREAM_TIMEOUT && start.elapsed() < Duration::from_secs(330),
            "slow-drip stream must time out at WS_STREAM_TIMEOUT, elapsed={:?}",
            start.elapsed()
        );
        assert!(
            slow_drip.sent_count > 0 && slow_drip.sent_count < 16,
            "stream should abort partway through slow-drip transfer, sent={}",
            slow_drip.sent_count
        );
        assert!(is_client_disconnect_error(&err));

        // 3. Grant revocation aborts a stalled chunked transfer immediately (not waiting 30s).
        let revoked_tok = tokio_util::sync::CancellationToken::new();
        let revoke_trigger = revoked_tok.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            revoke_trigger.cancel();
        });
        let mut stalled = StalledSink;
        let start = tokio::time::Instant::now();
        let err = send_response_message(
            &mut stalled,
            payload.clone(),
            &mut conn_state,
            None,
            &evicted,
            &revoked_tok,
        )
        .await
        .expect_err("grant revocation must abort in-flight chunked send");
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "grant revocation must abort immediately, elapsed={:?}",
            start.elapsed()
        );
        assert!(err.to_string().contains("app grant revoked"), "got: {err}");
        assert!(is_client_disconnect_error(&err));

        // 4. Slow-reader eviction aborts a stalled send immediately.
        let evict_tok = tokio_util::sync::CancellationToken::new();
        let evict_trigger = evict_tok.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            evict_trigger.cancel();
        });
        let start = tokio::time::Instant::now();
        let err = send_response_message(
            &mut stalled,
            vec![1, 2, 3],
            &mut conn_state,
            None,
            &evict_tok,
            &grant_revoked,
        )
        .await
        .expect_err("eviction must abort in-flight send");
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "eviction must abort immediately, elapsed={:?}",
            start.elapsed()
        );
        assert!(
            err.to_string().contains("client evicted as slow reader"),
            "got: {err}"
        );
        assert!(is_client_disconnect_error(&err));
    }

    #[tokio::test(start_paused = true)]
    async fn process_host_response_none_uses_short_teardown_timeout() {
        let evicted = tokio_util::sync::CancellationToken::new();
        let grant_revoked = tokio_util::sync::CancellationToken::new();
        let mut rate_limiter = DelegateRateLimiter::new();
        let mut conn_state = test_conn_state(EncodingProtocol::Native);

        // 1. Live sink receives NodeUnavailable + Close frame and returns disconnect error.
        let mut ready = ReadySink { sent: Vec::new() };
        let err = process_host_response(
            None,
            ClientId::next(),
            &mut ready,
            &mut rate_limiter,
            &mut conn_state,
            &evicted,
            &grant_revoked,
        )
        .await
        .expect_err("closed response channel must return Err");
        assert!(
            is_client_disconnect_error(&err),
            "closed response channel must classify as client disconnect: {err}"
        );
        assert_eq!(
            ready.sent.len(),
            2,
            "live sink should receive NodeUnavailable binary frame plus Close frame"
        );
        assert!(matches!(ready.sent[0], Message::Binary(_)));
        assert!(matches!(ready.sent[1], Message::Close(None)));

        // 2. Stalled sink times out in WS_CLOSE_TIMEOUT (5s, not 30s) and skips Close.
        let mut stalled = StalledSink;
        let start = tokio::time::Instant::now();
        let err = process_host_response(
            None,
            ClientId::next(),
            &mut stalled,
            &mut rate_limiter,
            &mut conn_state,
            &evicted,
            &grant_revoked,
        )
        .await
        .expect_err("closed response channel on stalled sink must return Err");
        assert!(
            start.elapsed() >= WS_CLOSE_TIMEOUT && start.elapsed() < 2 * WS_CLOSE_TIMEOUT,
            "stalled teardown must use a single WS_CLOSE_TIMEOUT ({WS_CLOSE_TIMEOUT:?}) and skip Close, elapsed={:?}",
            start.elapsed()
        );
        assert!(is_client_disconnect_error(&err));
    }

    #[tokio::test(start_paused = true)]
    async fn finish_send_error_preserves_4401_close_frame_on_grant_revocation() {
        let evicted = tokio_util::sync::CancellationToken::new();
        let grant_revoked = tokio_util::sync::CancellationToken::new();
        grant_revoked.cancel();

        let mut ready = ReadySink { sent: Vec::new() };
        finish_send_error(
            &mut ready,
            &evicted,
            &grant_revoked,
            anyhow::anyhow!("WebSocket send aborted: app grant revoked"),
        )
        .await
        .expect("grant revocation close must return Ok(())");
        assert_eq!(ready.sent.len(), 1);
        let Message::Close(Some(frame)) = &ready.sent[0] else {
            panic!(
                "expected 4401 grant-revoked CloseFrame, got {:?}",
                ready.sent[0]
            );
        };
        assert_eq!(frame.code, AUTH_TOKEN_INVALID_CLOSE_CODE);
        assert_eq!(frame.reason.as_str(), "app grant revoked");

        // Evicted-only cancellation sends a bare Close(None) and returns Ok(()).
        let evicted_only = tokio_util::sync::CancellationToken::new();
        evicted_only.cancel();
        let unrevoked = tokio_util::sync::CancellationToken::new();
        let mut ready_evict = ReadySink { sent: Vec::new() };
        finish_send_error(
            &mut ready_evict,
            &evicted_only,
            &unrevoked,
            anyhow::anyhow!("WebSocket send aborted: client evicted as slow reader"),
        )
        .await
        .expect("eviction close must return Ok(())");
        assert_eq!(ready_evict.sent.len(), 1);
        assert!(matches!(ready_evict.sent[0], Message::Close(None)));

        // Plain send error without cancellation propagates Err without writing Close.
        let mut ready2 = ReadySink { sent: Vec::new() };
        let err = finish_send_error(
            &mut ready2,
            &evicted,
            &unrevoked,
            anyhow::anyhow!("WebSocket send timed out after 30s (slow reader)"),
        )
        .await
        .expect_err("non-cancelled send error must propagate Err");
        assert!(err.to_string().contains("timed out"));
        assert!(ready2.sent.is_empty());
    }

    fn decode_fbs_host_error(bytes: &[u8]) -> (u8, String) {
        assert!(bytes.len() >= 8, "Flatbuffers frame too short");
        let root_off = u32::from_le_bytes(bytes[0..4].try_into().unwrap()) as usize;
        assert!(root_off < bytes.len(), "invalid Flatbuffers root offset");
        // SAFETY: Test-only helper reading a Flatbuffers HostResponse frame
        // generated in-process (`HostResponse::VT_RESPONSE_TYPE = 4`,
        // `HostResponse::VT_RESPONSE = 6`, `Error::VT_MSG = 4`), whose root
        // offset was checked against `bytes.len()`.
        unsafe {
            let root = flatbuffers::Table::new(bytes, root_off);
            let response_type = root.get::<u8>(4, Some(0)).unwrap();
            let err_table = root
                .get::<flatbuffers::ForwardsUOffset<flatbuffers::Table<'_>>>(6, None)
                .expect("HostResponse must carry response table");
            let msg = err_table
                .get::<flatbuffers::ForwardsUOffset<&str>>(4, None)
                .expect("Error table must carry msg string");
            (response_type, msg.to_string())
        }
    }

    fn build_fbs_stream_chunk(stream_id: u32, index: u32, total: u32, payload: &[u8]) -> Vec<u8> {
        let mut fbb = flatbuffers::FlatBufferBuilder::new();
        let data = fbb.create_vector(payload);
        let chunk_start = fbb.start_table();
        fbb.push_slot::<u32>(4, stream_id, 0);
        fbb.push_slot::<u32>(6, index, 0);
        fbb.push_slot::<u32>(8, total, 0);
        fbb.push_slot_always::<flatbuffers::WIPOffset<_>>(10, data);
        let chunk = fbb.end_table(chunk_start);

        let req_start = fbb.start_table();
        fbb.push_slot::<u8>(4, 5, 0); // ClientRequestType::StreamChunk = 5
        fbb.push_slot_always::<flatbuffers::WIPOffset<_>>(6, chunk);
        let req = fbb.end_table(req_start);
        fbb.finish(req, None);
        fbb.finished_data().to_vec()
    }

    #[tokio::test]
    async fn stream_chunk_reassembly_error_matches_negotiated_encoding() {
        // Cross-check our Flatbuffers HostResponse decoder against stdlib's WsApiError.
        let stdlib_probe =
            freenet_stdlib::client_api::WsApiError::deserialization("probe".to_string())
                .into_fbs_bytes();
        let (probe_type, probe_msg) = decode_fbs_host_error(&stdlib_probe);
        assert_eq!(
            probe_type, 5,
            "HostResponseType::Error discriminant must be 5"
        );
        assert!(
            probe_msg.contains("probe"),
            "unexpected probe msg: {probe_msg}"
        );

        let malformed_chunk = ClientRequest::StreamChunk {
            stream_id: 42,
            index: 0,
            total: 0, // invalid: total must be >= 1
            data: vec![1, 2, 3].into(),
        };

        // 1. Native encoding returns a bincode-encoded ClientError.
        let (tx, mut rx) = mpsc::channel::<ClientConnection>(4);
        let mut delegate_rl = DelegateRateLimiter::new();
        let mut native_state = test_conn_state(EncodingProtocol::Native);
        let native_raw = bincode::serialize(&malformed_chunk).unwrap();
        let native_resp = process_client_request(
            ClientId::next(),
            Ok(Message::Binary(native_raw.into())),
            &tx,
            None,
            None,
            ConnectionScope::Local,
            None,
            None,
            None,
            ApiVersion::V1,
            &mut delegate_rl,
            &mut native_state,
        )
        .await
        .expect("malformed chunk must return an error message, not kill connection")
        .expect("malformed chunk must yield a response frame");
        let Message::Binary(native_bytes) = native_resp else {
            panic!("expected binary error frame for native encoding");
        };
        let native_err = bincode::deserialize::<Result<HostResponse, ClientError>>(&native_bytes)
            .expect("native reassembly error must be valid bincode")
            .expect_err("native reassembly response must be Err");
        assert!(
            native_err.to_string().contains("stream reassembly error"),
            "unexpected native error: {native_err}"
        );
        assert!(rx.try_recv().is_err(), "malformed chunk must not forward");

        // 2. Flatbuffers encoding returns a Flatbuffers HostResponse with
        // HostResponseType::Error (5) and the error message, NOT bincode.
        let mut fbs_state = test_conn_state(EncodingProtocol::Flatbuffers);
        let fbs_raw = build_fbs_stream_chunk(42, 0, 0, &[1, 2, 3]);
        assert!(
            matches!(
                ClientRequest::try_decode_fbs(&fbs_raw),
                Ok(ClientRequest::StreamChunk {
                    stream_id: 42,
                    index: 0,
                    total: 0,
                    ..
                })
            ),
            "test fixture must decode as a valid Flatbuffers StreamChunk"
        );
        let fbs_resp = process_client_request(
            ClientId::next(),
            Ok(Message::Binary(fbs_raw.into())),
            &tx,
            None,
            None,
            ConnectionScope::Local,
            None,
            None,
            None,
            ApiVersion::V1,
            &mut delegate_rl,
            &mut fbs_state,
        )
        .await
        .expect("malformed chunk must return an error message, not kill connection")
        .expect("malformed chunk must yield a response frame");
        let Message::Binary(fbs_bytes) = fbs_resp else {
            panic!("expected binary error frame for Flatbuffers encoding");
        };
        assert!(
            bincode::deserialize::<Result<HostResponse, ClientError>>(&fbs_bytes).is_err(),
            "Flatbuffers reassembly error must not be bincode-encoded"
        );
        let (fbs_type, fbs_msg) = decode_fbs_host_error(&fbs_bytes);
        assert_eq!(
            fbs_type, 5,
            "Flatbuffers reassembly error must use HostResponseType::Error (5), not Ok (4)"
        );
        assert!(
            fbs_msg.contains("stream reassembly error"),
            "Flatbuffers reassembly error message mismatch: {fbs_msg}"
        );
        assert!(rx.try_recv().is_err(), "malformed chunk must not forward");

        // 3. Reassembled payload that fails inner decoding also matches encoding.
        let corrupt_native_chunk = ClientRequest::StreamChunk {
            stream_id: 99,
            index: 0,
            total: 1,
            data: vec![0xFF, 0xFF, 0xFF, 0xFF].into(),
        };
        let corrupt_native_resp = process_client_request(
            ClientId::next(),
            Ok(Message::Binary(
                bincode::serialize(&corrupt_native_chunk).unwrap().into(),
            )),
            &tx,
            None,
            None,
            ConnectionScope::Local,
            None,
            None,
            None,
            ApiVersion::V1,
            &mut delegate_rl,
            &mut native_state,
        )
        .await
        .expect("corrupt inner payload must not kill connection")
        .expect("corrupt inner payload must yield error frame");
        let Message::Binary(corrupt_native_bytes) = corrupt_native_resp else {
            panic!("expected binary error frame");
        };
        let corrupt_native_err =
            bincode::deserialize::<Result<HostResponse, ClientError>>(&corrupt_native_bytes)
                .expect("corrupt inner native error must be valid bincode")
                .expect_err("must be Err");
        assert!(matches!(
            corrupt_native_err.kind(),
            ErrorKind::DeserializationError { .. }
        ));

        let corrupt_fbs_raw = build_fbs_stream_chunk(99, 0, 1, &[0xFF, 0xFF, 0xFF, 0xFF]);
        let corrupt_fbs_resp = process_client_request(
            ClientId::next(),
            Ok(Message::Binary(corrupt_fbs_raw.into())),
            &tx,
            None,
            None,
            ConnectionScope::Local,
            None,
            None,
            None,
            ApiVersion::V1,
            &mut delegate_rl,
            &mut fbs_state,
        )
        .await
        .expect("corrupt inner FBS payload must not kill connection")
        .expect("corrupt inner FBS payload must yield error frame");
        let Message::Binary(corrupt_fbs_bytes) = corrupt_fbs_resp else {
            panic!("expected binary error frame");
        };
        let (corrupt_type, corrupt_msg) = decode_fbs_host_error(&corrupt_fbs_bytes);
        assert_eq!(
            corrupt_type, 5,
            "decode error must carry HostResponseType::Error"
        );
        assert!(!corrupt_msg.is_empty());
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn authenticate_request_does_not_overwrite_connection_auth_token() {
        let (tx, mut rx) = mpsc::channel::<ClientConnection>(4);
        let mut delegate_rl = DelegateRateLimiter::new();
        let mut conn_state = test_conn_state(EncodingProtocol::Native);

        let original_token = AuthToken::generate();
        let forged = bincode::serialize(&ClientRequest::Authenticate {
            token: "forged-in-band-token".to_string(),
        })
        .unwrap();

        let out = process_client_request(
            ClientId::next(),
            Ok(Message::Binary(forged.clone().into())),
            &tx,
            Some(&original_token),
            None,
            ConnectionScope::Local,
            None,
            None,
            None,
            ApiVersion::V1,
            &mut delegate_rl,
            &mut conn_state,
        )
        .await
        .expect("Authenticate must not fail");
        assert!(out.is_none());

        match rx.try_recv().expect("Authenticate must be forwarded") {
            ClientConnection::Request { auth_token, .. } => {
                assert_eq!(
                    auth_token.as_ref(),
                    Some(&original_token),
                    "in-band Authenticate must not replace the connection's verified auth token"
                );
            }
            other => panic!("unexpected ClientConnection: {other:?}"),
        }

        // Tokenless connection must stay tokenless after in-band Authenticate.
        let out = process_client_request(
            ClientId::next(),
            Ok(Message::Binary(forged.into())),
            &tx,
            None,
            None,
            ConnectionScope::Local,
            None,
            None,
            None,
            ApiVersion::V1,
            &mut delegate_rl,
            &mut conn_state,
        )
        .await
        .expect("Authenticate must not fail");
        assert!(out.is_none());

        match rx.try_recv().expect("Authenticate must be forwarded") {
            ClientConnection::Request { auth_token, .. } => {
                assert!(
                    auth_token.is_none(),
                    "in-band Authenticate must not inject an auth token on a tokenless connection"
                );
            }
            other => panic!("unexpected ClientConnection: {other:?}"),
        }
    }

    /// End-to-end WebSocket regression test covering:
    /// 1. In-band `ClientRequest::Authenticate` does not alter `auth_token` or
    ///    `origin_contract` on subsequent requests in `websocket_interface`
    ///    (both for an upgrade-bound token and a tokenless connection).
    /// 2. Slow-reader eviction via the connection's `evict` CancellationToken
    ///    terminates `websocket_interface` immediately even with unread items
    ///    still buffered in `callbacks`, emitting `Disconnect` for cleanup.
    #[tokio::test]
    async fn ws_interface_preserves_upgrade_identity_and_closes_immediately_on_eviction() {
        use axum::{Extension, Router, response::IntoResponse, routing::get};
        use tokio::sync::oneshot;

        type ObservedReq = (
            ClientRequest<'static>,
            Option<AuthToken>,
            Option<ContractInstanceId>,
        );

        async fn spawn_conn(
            upgrade_auth: Option<(AuthToken, ContractInstanceId)>,
        ) -> (
            TestWsClient,
            ClientId,
            mpsc::Sender<HostCallbackResult>,
            tokio_util::sync::CancellationToken,
            mpsc::UnboundedReceiver<ObservedReq>,
        ) {
            let (req_tx, mut req_rx) = mpsc::channel::<ClientConnection>(8);
            let (meta_tx, meta_rx) = oneshot::channel::<(
                ClientId,
                mpsc::Sender<HostCallbackResult>,
                tokio_util::sync::CancellationToken,
            )>();
            let (obs_tx, obs_rx) = mpsc::unbounded_channel::<ObservedReq>();

            tokio::spawn(async move {
                let mut meta_tx = Some(meta_tx);
                while let Some(conn) = req_rx.recv().await {
                    match conn {
                        ClientConnection::NewConnection {
                            callbacks, evict, ..
                        } => {
                            let id = ClientId::next();
                            callbacks
                                .try_send(HostCallbackResult::NewId { id })
                                .expect("connection waiting for id");
                            if let Some(tx) = meta_tx.take() {
                                tx.send((
                                    id,
                                    callbacks,
                                    evict.expect("WS must supply evict token"),
                                ))
                                .expect("test waiting for meta");
                            }
                        }
                        ClientConnection::Request {
                            req,
                            auth_token,
                            origin_contract,
                            ..
                        } => {
                            drop(obs_tx.send((*req, auth_token, origin_contract)));
                        }
                    }
                }
            });

            async fn ws_handler(
                ws: WebSocketUpgrade,
                Extension(rs): Extension<WebSocketRequest>,
                Extension(auth): Extension<Option<(AuthToken, ContractInstanceId)>>,
            ) -> impl IntoResponse {
                configure_upgrade(ws).on_upgrade(move |socket| async move {
                    drop(
                        websocket_interface(
                            rs,
                            auth,
                            None,
                            ConnectionScope::Local,
                            None,
                            None,
                            TokenCheck::Valid,
                            None,
                            EncodingProtocol::Native,
                            ApiVersion::V1,
                            socket,
                        )
                        .await,
                    );
                })
            }

            let app = Router::new()
                .route("/ws", get(ws_handler))
                .layer(Extension(WebSocketRequest(
                    req_tx,
                    ReassemblyBudget::for_host(),
                )))
                .layer(Extension(upgrade_auth));
            let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
                .await
                .unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                drop(axum::serve(listener, app).await);
            });

            let (client, _resp) = tokio_tungstenite::connect_async(format!("ws://{addr}/ws"))
                .await
                .expect("ws connect");
            let (id, callbacks, evict) = tokio::time::timeout(WS_STEP, meta_rx)
                .await
                .expect("meta timeout")
                .expect("meta channel");
            (client, id, callbacks, evict, obs_rx)
        }

        let forged_auth = bincode::serialize(&ClientRequest::Authenticate {
            token: "forged-token".to_string(),
        })
        .unwrap();
        let follow_up_get = bincode::serialize(&ClientRequest::ContractOp(ContractRequest::Get {
            key: ContractInstanceId::new([9u8; 32]),
            return_contract_code: false,
            subscribe: false,
            blocking_subscribe: false,
        }))
        .unwrap();

        // Case 1: Upgrade-bound (AuthToken, ContractInstanceId) persists across Authenticate + Get.
        let orig_token = AuthToken::generate();
        let orig_contract = ContractInstanceId::new([3u8; 32]);
        let (mut client, id, callbacks, evict, mut obs_rx) =
            spawn_conn(Some((orig_token.clone(), orig_contract))).await;

        client
            .send(tokio_tungstenite::tungstenite::Message::Binary(
                forged_auth.clone().into(),
            ))
            .await
            .unwrap();
        client
            .send(tokio_tungstenite::tungstenite::Message::Binary(
                follow_up_get.clone().into(),
            ))
            .await
            .unwrap();

        let (req1, tok1, origin1) = tokio::time::timeout(WS_STEP, obs_rx.recv())
            .await
            .expect("recv auth")
            .expect("auth forwarded");
        assert!(matches!(req1, ClientRequest::Authenticate { .. }));
        assert_eq!(tok1.as_ref(), Some(&orig_token));
        assert_eq!(origin1, Some(orig_contract));

        let (req2, tok2, origin2) = tokio::time::timeout(WS_STEP, obs_rx.recv())
            .await
            .expect("recv get")
            .expect("get forwarded");
        assert!(matches!(
            req2,
            ClientRequest::ContractOp(ContractRequest::Get { .. })
        ));
        assert_eq!(
            tok2.as_ref(),
            Some(&orig_token),
            "subsequent Get must keep the upgrade-bound auth token"
        );
        assert_eq!(
            origin2,
            Some(orig_contract),
            "subsequent Get must keep the upgrade-bound origin contract"
        );

        // Buffer unread responses in `callbacks` and cancel `evict` (without draining):
        // websocket_interface must still tear down immediately and emit Disconnect.
        for _ in 0..4 {
            callbacks
                .try_send(HostCallbackResult::Result {
                    id,
                    result: Ok(HostResponse::Ok),
                    delegate_origin: None,
                })
                .expect("buffer responses");
        }
        evict.cancel();
        let saw_disconnect = tokio::time::timeout(WS_STEP, async {
            while let Some((req, _, _)) = obs_rx.recv().await {
                if matches!(req, ClientRequest::Disconnect { .. }) {
                    return true;
                }
            }
            false
        })
        .await
        .expect("eviction must emit Disconnect promptly");
        assert!(saw_disconnect, "eviction must notify node of Disconnect");
        drop(client);

        // Case 2: Tokenless upgrade stays tokenless after in-band Authenticate + Get.
        let (mut client2, _id2, _callbacks2, evict2, mut obs_rx2) = spawn_conn(None).await;
        client2
            .send(tokio_tungstenite::tungstenite::Message::Binary(
                forged_auth.into(),
            ))
            .await
            .unwrap();
        client2
            .send(tokio_tungstenite::tungstenite::Message::Binary(
                follow_up_get.into(),
            ))
            .await
            .unwrap();
        let (_r1, tok1, origin1) = tokio::time::timeout(WS_STEP, obs_rx2.recv())
            .await
            .expect("recv auth")
            .expect("auth forwarded");
        assert!(tok1.is_none() && origin1.is_none());
        let (_r2, tok2, origin2) = tokio::time::timeout(WS_STEP, obs_rx2.recv())
            .await
            .expect("recv get")
            .expect("get forwarded");
        assert!(
            tok2.is_none() && origin2.is_none(),
            "tokenless connection must remain tokenless after Authenticate"
        );
        evict2.cancel();
        drop(client2);
    }

    fn build_fbs_delegate_app_msg(key_bytes: [u8; 32]) -> Vec<u8> {
        let mut fbb = flatbuffers::FlatBufferBuilder::new();
        let key_vec = fbb.create_vector(&key_bytes);
        let code_hash_vec = fbb.create_vector(&[0xABu8; 32]);
        let dk_start = fbb.start_table();
        fbb.push_slot_always::<flatbuffers::WIPOffset<_>>(4, key_vec); // DelegateKey::VT_KEY
        fbb.push_slot_always::<flatbuffers::WIPOffset<_>>(6, code_hash_vec); // DelegateKey::VT_CODE_HASH
        let dk = fbb.end_table(dk_start);

        let params_vec = fbb.create_vector::<u8>(&[]);
        let inbound_vec =
            fbb.create_vector::<flatbuffers::WIPOffset<flatbuffers::UnionWIPOffset>>(&[]);
        let app_start = fbb.start_table();
        fbb.push_slot_always::<flatbuffers::WIPOffset<_>>(4, dk); // ApplicationMessages::VT_KEY
        fbb.push_slot_always::<flatbuffers::WIPOffset<_>>(6, params_vec); // ApplicationMessages::VT_PARAMS
        fbb.push_slot_always::<flatbuffers::WIPOffset<_>>(8, inbound_vec); // ApplicationMessages::VT_INBOUND
        let app = fbb.end_table(app_start);

        let dreq_start = fbb.start_table();
        fbb.push_slot::<u8>(4, 1, 0); // DelegateRequestType::ApplicationMessages = 1
        fbb.push_slot_always::<flatbuffers::WIPOffset<_>>(6, app); // DelegateRequest::VT_DELEGATE_REQUEST
        let dreq = fbb.end_table(dreq_start);

        let req_start = fbb.start_table();
        fbb.push_slot::<u8>(4, 2, 0); // ClientRequestType::DelegateRequest = 2
        fbb.push_slot_always::<flatbuffers::WIPOffset<_>>(6, dreq); // ClientRequest::VT_CLIENT_REQUEST
        let req = fbb.end_table(req_start);
        fbb.finish(req, None);
        fbb.finished_data().to_vec()
    }

    #[tokio::test(start_paused = true)]
    async fn flatbuffers_client_errors_use_error_union_tag_and_dedup_blocked_node_queries() {
        let key_bytes = [0x42u8; 32];
        let fbs_delegate_raw = build_fbs_delegate_app_msg(key_bytes);
        assert!(
            matches!(
                ClientRequest::try_decode_fbs(&fbs_delegate_raw),
                Ok(ClientRequest::DelegateOp(
                    freenet_stdlib::client_api::DelegateRequest::ApplicationMessages { .. }
                ))
            ),
            "test fixture must decode as a Flatbuffers DelegateOp"
        );

        let (tx, mut rx) = mpsc::channel::<ClientConnection>(8);
        let mut delegate_rl = DelegateRateLimiter::new();
        let mut fbs_state = test_conn_state(EncodingProtocol::Flatbuffers);

        // 1. Flatbuffers delegate backoff rejection must emit HostResponseType::Error (5),
        // NOT slide failure_count during the active window, and WARN once per window.
        let (backoff_logs, backoff_log_guard) = crate::util::test_log_capture::install();
        delegate_rl.record_error_in(&key_bytes, BackoffLane::Operations);
        assert_eq!(
            delegate_rl.failure_count_in(&key_bytes, BackoffLane::Operations),
            1
        );
        for _ in 0..3 {
            let backoff_resp = process_client_request(
                ClientId::next(),
                Ok(Message::Binary(fbs_delegate_raw.clone().into())),
                &tx,
                None,
                None,
                ConnectionScope::Local,
                None,
                None,
                None,
                ApiVersion::V1,
                &mut delegate_rl,
                &mut fbs_state,
            )
            .await
            .expect("backed-off request returns error frame")
            .expect("backed-off request yields binary error frame");
            let Message::Binary(backoff_bytes) = backoff_resp else {
                panic!("expected binary frame for Flatbuffers backoff rejection");
            };
            let (resp_type, msg) = decode_fbs_host_error(&backoff_bytes);
            assert_eq!(
                resp_type, 5,
                "Flatbuffers backoff rejection must use HostResponseType::Error (5), not Ok (4)"
            );
            assert!(
                msg.contains("rate limited"),
                "unexpected backoff error msg: {msg}"
            );
        }
        drop(backoff_log_guard);
        assert_eq!(
            delegate_rl.failure_count_in(&key_bytes, BackoffLane::Operations),
            1,
            "in-window rejections must not slide/escalate failure_count before a probe runs"
        );
        {
            let captured_backoff = backoff_logs.lock().unwrap();
            let backoff_warns = captured_backoff
                .iter()
                .filter(|l| {
                    l.starts_with("WARN ")
                        && l.contains("Rejecting delegate request due to repeated failures")
                })
                .count();
            let backoff_debugs = captured_backoff
                .iter()
                .filter(|l| {
                    l.starts_with("DEBUG ")
                        && l.contains("Rejecting delegate request due to repeated failures")
                })
                .count();
            assert_eq!(backoff_warns, 1, "expected 1 WARN per backoff window");
            assert_eq!(backoff_debugs, 2, "expected 2 DEBUG logs for repeats");
        }
        assert!(rx.try_recv().is_err());

        // 2. Flatbuffers per-user op rate-limit rejection must emit HostResponseType::Error (5).
        let user_ctx = test_user_context(b"fbs-rate-limit-user");
        let op_limiter = UserOpRateLimiter::new(1, 1, 0);
        assert!(op_limiter.try_acquire_op(user_ctx.user_id())); // exhaust burst
        let mut fresh_rl = DelegateRateLimiter::new();
        let rl_resp = process_client_request(
            ClientId::next(),
            Ok(Message::Binary(fbs_delegate_raw.into())),
            &tx,
            None,
            None,
            ConnectionScope::Local,
            Some(&user_ctx),
            Some(&op_limiter),
            None,
            ApiVersion::V1,
            &mut fresh_rl,
            &mut fbs_state,
        )
        .await
        .expect("rate-limited request returns error frame")
        .expect("rate-limited request yields binary error frame");
        let Message::Binary(rl_bytes) = rl_resp else {
            panic!("expected binary frame for Flatbuffers op rate-limit rejection");
        };
        let (rl_type, rl_msg) = decode_fbs_host_error(&rl_bytes);
        assert_eq!(
            rl_type, 5,
            "Flatbuffers op rate-limit rejection must use HostResponseType::Error (5)"
        );
        assert!(
            rl_msg.contains("operation rate limit exceeded"),
            "unexpected rate-limit msg: {rl_msg}"
        );

        // 3. Flatbuffers process_host_response Err and channel-closed (None) both emit tag 5.
        let mut sink = ReadySink { sent: Vec::new() };
        let evicted = tokio_util::sync::CancellationToken::new();
        let grant_revoked = tokio_util::sync::CancellationToken::new();
        let cid = ClientId::next();
        process_host_response(
            Some(HostCallbackResult::Result {
                id: cid,
                result: Err(ErrorKind::OperationError {
                    cause: "deser_failed".into(),
                }
                .into()),
                delegate_origin: None,
            }),
            cid,
            &mut sink,
            &mut fresh_rl,
            &mut fbs_state,
            &evicted,
            &grant_revoked,
        )
        .await
        .expect("process_host_response Err must send frame");
        let Message::Binary(err_frame) = sink.sent.pop().expect("error frame sent") else {
            panic!("expected binary error frame");
        };
        let (err_type, err_msg) = decode_fbs_host_error(&err_frame);
        assert_eq!(
            err_type, 5,
            "Flatbuffers host response Err must use HostResponseType::Error (5)"
        );
        assert!(
            err_msg.contains("deser_failed"),
            "unexpected msg: {err_msg}"
        );

        let closed_res = process_host_response(
            None,
            cid,
            &mut sink,
            &mut fresh_rl,
            &mut fbs_state,
            &evicted,
            &grant_revoked,
        )
        .await;
        assert!(closed_res.is_err(), "channel closure must return Err");
        // First frame written by the None arm is the binary NodeUnavailable error frame
        // (followed by a Close frame).
        let Message::Binary(unavail_frame) = sink
            .sent
            .iter()
            .find(|m| matches!(m, Message::Binary(_)))
            .expect("NodeUnavailable binary frame sent")
        else {
            unreachable!();
        };
        let (unavail_type, _) = decode_fbs_host_error(unavail_frame);
        assert_eq!(
            unavail_type, 5,
            "Flatbuffers NodeUnavailable frame must use HostResponseType::Error (5)"
        );

        // 4. encode_client_error_fbs produces HostResponseType::Error (5) for Blocked NodeQueries.
        let blocked_err: ClientError = ErrorKind::Unhandled {
            cause: std::borrow::Cow::Borrowed(
                "NodeQueries is not available to contract web applications",
            ),
        }
        .into();
        let blocked_fbs = encode_client_error_fbs(&blocked_err);
        let (blocked_type, blocked_msg) = decode_fbs_host_error(&blocked_fbs);
        assert_eq!(blocked_type, 5);
        assert!(blocked_msg.contains("NodeQueries is not available to contract web applications"));

        // 5. Repeated blocked NodeQueries on one ConnectionState emit WARN once and DEBUG
        // thereafter, while a second ConnectionState emits its own fresh WARN.
        let (logs, log_guard) = crate::util::test_log_capture::install();
        let mut native_state = test_conn_state(EncodingProtocol::Native);
        let origin = Some(ContractInstanceId::new([9u8; 32]));
        for _ in 0..3 {
            let resp = process_client_request(
                cid,
                Ok(encoded_node_query()),
                &tx,
                None,
                origin,
                ConnectionScope::Local,
                None,
                None,
                None,
                ApiVersion::V1,
                &mut fresh_rl,
                &mut native_state,
            )
            .await
            .expect("blocked NodeQueries returns error frame")
            .expect("blocked NodeQueries yields binary error frame");
            let Message::Binary(raw) = resp else {
                panic!("expected binary error frame for blocked NodeQueries");
            };
            let err = bincode::deserialize::<Result<HostResponse, ClientError>>(&raw)
                .expect("native error frame decodes")
                .expect_err("blocked NodeQueries must be Err");
            assert!(
                err.to_string()
                    .contains("NodeQueries is not available to contract web applications")
            );
        }
        let mut second_conn_state = test_conn_state(EncodingProtocol::Native);
        let _ = process_client_request(
            ClientId::next(),
            Ok(encoded_node_query()),
            &tx,
            None,
            origin,
            ConnectionScope::Local,
            None,
            None,
            None,
            ApiVersion::V1,
            &mut fresh_rl,
            &mut second_conn_state,
        )
        .await
        .expect("blocked NodeQueries on 2nd connection returns error frame")
        .expect("blocked NodeQueries on 2nd connection yields binary frame");
        drop(log_guard);
        let captured = logs.lock().unwrap();
        let warn_count = captured
            .iter()
            .filter(|line| {
                line.starts_with("WARN ")
                    && line.contains("Blocked NodeQueries from contract web app")
            })
            .count();
        let debug_count = captured
            .iter()
            .filter(|line| {
                line.starts_with("DEBUG ")
                    && line.contains("Blocked NodeQueries from contract web app")
            })
            .count();
        assert_eq!(
            warn_count, 2,
            "expected 1 WARN per ConnectionState (2 total across 2 connections): {captured:?}"
        );
        assert_eq!(
            debug_count, 2,
            "subsequent blocked NodeQueries on the same connection must log at DEBUG: {captured:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn process_host_response_records_delegate_backoff_for_flattened_errors() {
        let key_bytes = [0x77u8; 32];
        let cid = ClientId::next();
        let mut rl = DelegateRateLimiter::new();
        let mut state = test_conn_state(EncodingProtocol::Flatbuffers);
        let mut sink = ReadySink { sent: Vec::new() };
        let evicted = tokio_util::sync::CancellationToken::new();
        let grant_revoked = tokio_util::sync::CancellationToken::new();

        // 1. Flattened OperationError (e.g. deser_failed / MissingSecret / queue-full)
        // on a DelegateOp arms Operations backoff via delegate_origin.
        process_host_response(
            Some(HostCallbackResult::Result {
                id: cid,
                result: Err(ErrorKind::OperationError {
                    cause: "deser_failed: invalid message".into(),
                }
                .into()),
                delegate_origin: Some(Box::new((key_bytes, false))),
            }),
            cid,
            &mut sink,
            &mut rl,
            &mut state,
            &evicted,
            &grant_revoked,
        )
        .await
        .unwrap();
        assert_eq!(rl.failure_count_in(&key_bytes, BackoffLane::Operations), 1);
        assert!(
            rl.check_backoff_in(&key_bytes, BackoffLane::Operations)
                .is_some()
        );
        assert!(
            rl.check_backoff_in(&key_bytes, BackoffLane::Registration)
                .is_none(),
            "Operations failure must not arm Registration lane"
        );

        // 2. Keyless DelegateError::ExecutionError also escalates Operations backoff.
        process_host_response(
            Some(HostCallbackResult::Result {
                id: cid,
                result: Err(ErrorKind::RequestError(RequestError::DelegateError(
                    DelegateError::ExecutionError("delegate wasm trap".into()),
                ))
                .into()),
                delegate_origin: Some(Box::new((key_bytes, false))),
            }),
            cid,
            &mut sink,
            &mut rl,
            &mut state,
            &evicted,
            &grant_revoked,
        )
        .await
        .unwrap();
        assert_eq!(rl.failure_count_in(&key_bytes, BackoffLane::Operations), 2);

        // 3. Flattened OperationError on RegisterDelegate arms Registration lane only.
        process_host_response(
            Some(HostCallbackResult::Result {
                id: cid,
                result: Err(ErrorKind::OperationError {
                    cause: "delegate registration failed".into(),
                }
                .into()),
                delegate_origin: Some(Box::new((key_bytes, true))),
            }),
            cid,
            &mut sink,
            &mut rl,
            &mut state,
            &evicted,
            &grant_revoked,
        )
        .await
        .unwrap();
        assert_eq!(
            rl.failure_count_in(&key_bytes, BackoffLane::Registration),
            1
        );
        assert_eq!(rl.failure_count_in(&key_bytes, BackoffLane::Operations), 2);

        // 4. Non-delegate OperationError (delegate_origin == None) must NOT affect backoff.
        process_host_response(
            Some(HostCallbackResult::Result {
                id: cid,
                result: Err(ErrorKind::OperationError {
                    cause: "contract get failed".into(),
                }
                .into()),
                delegate_origin: None,
            }),
            cid,
            &mut sink,
            &mut rl,
            &mut state,
            &evicted,
            &grant_revoked,
        )
        .await
        .unwrap();
        assert_eq!(rl.failure_count_in(&key_bytes, BackoffLane::Operations), 2);
        assert_eq!(
            rl.failure_count_in(&key_bytes, BackoffLane::Registration),
            1
        );

        // 5. Keyless DelegateError::ExecutionError on a RegisterDelegate arms Registration lane.
        process_host_response(
            Some(HostCallbackResult::Result {
                id: cid,
                result: Err(ErrorKind::RequestError(RequestError::DelegateError(
                    DelegateError::ExecutionError("register wasm trap".into()),
                ))
                .into()),
                delegate_origin: Some(Box::new((key_bytes, true))),
            }),
            cid,
            &mut sink,
            &mut rl,
            &mut state,
            &evicted,
            &grant_revoked,
        )
        .await
        .unwrap();
        assert_eq!(
            rl.failure_count_in(&key_bytes, BackoffLane::Registration),
            2
        );
        assert_eq!(rl.failure_count_in(&key_bytes, BackoffLane::Operations), 2);

        // 6. ErrorKind::Disconnect with delegate_origin must NOT arm backoff.
        let other_key = [0x88u8; 32];
        process_host_response(
            Some(HostCallbackResult::Result {
                id: cid,
                result: Err(ErrorKind::Disconnect.into()),
                delegate_origin: Some(Box::new((other_key, false))),
            }),
            cid,
            &mut sink,
            &mut rl,
            &mut state,
            &evicted,
            &grant_revoked,
        )
        .await
        .unwrap();
        assert_eq!(rl.failure_count_in(&other_key, BackoffLane::Operations), 0);
    }

    #[tokio::test]
    async fn flatbuffers_auth_token_rejection_and_subscription_error_use_error_tag() {
        // 1. Auth token rejection in Flatbuffers mode emits HostResponseType::Error (5).
        let mut bad_auth =
            start_ws_harness_with(EncodingProtocol::Flatbuffers, TokenCheck::Invalid).await;
        let auth_bytes = tokio::time::timeout(WS_STEP, async {
            loop {
                #[allow(clippy::wildcard_enum_match_arm)]
                match bad_auth.client.next().await.expect("open").expect("frame") {
                    tokio_tungstenite::tungstenite::Message::Binary(b) => return b,
                    _ => continue,
                }
            }
        })
        .await
        .expect("timed out waiting for auth error frame");
        let (auth_type, auth_msg) = decode_fbs_host_error(&auth_bytes);
        assert_eq!(
            auth_type, 5,
            "Flatbuffers auth rejection must use HostResponseType::Error (5)"
        );
        assert!(
            auth_msg.contains(AUTH_TOKEN_INVALID_ERROR),
            "unexpected auth rejection message: {auth_msg}"
        );

        // 2. Subscription notification Err in Flatbuffers mode emits HostResponseType::Error (5).
        let mut h = start_ws_harness_with(EncodingProtocol::Flatbuffers, TokenCheck::Valid).await;
        let sub = h.subscribe("fbs-err-sub");
        sub.send(HostNotification::unique(Err(ErrorKind::OperationError {
            cause: "notification failed".into(),
        }
        .into())))
            .await
            .unwrap();
        let sub_bytes = tokio::time::timeout(WS_STEP, async {
            loop {
                #[allow(clippy::wildcard_enum_match_arm)]
                match h.client.next().await.expect("open").expect("frame") {
                    tokio_tungstenite::tungstenite::Message::Binary(b) => return b,
                    _ => continue,
                }
            }
        })
        .await
        .expect("timed out waiting for subscription error frame");
        let (sub_type, sub_msg) = decode_fbs_host_error(&sub_bytes);
        assert_eq!(
            sub_type, 5,
            "Flatbuffers notification error must use HostResponseType::Error (5)"
        );
        assert!(
            sub_msg.contains("notification failed"),
            "unexpected notification error message: {sub_msg}"
        );
    }

    #[tokio::test]
    async fn listeners_delegate_response_success_clears_and_decays_backoff() {
        let mut h = start_ws_harness().await;
        let sub = h.subscribe("delegate-listener");
        let key_bytes = [0x55u8; 32];
        let key = DelegateKey::new(key_bytes, CodeHash::new([0x66u8; 32]));

        // Arm Operations backoff to 8 failures (100ms * 2^7 = 12.8s, +/-20% ->
        // 10.24s..15.36s window) so the window cannot expire naturally under CI load.
        for _ in 0..8 {
            h.callbacks
                .try_send(HostCallbackResult::Result {
                    id: h.client_id,
                    result: Err(ErrorKind::OperationError {
                        cause: "delegate error".into(),
                    }
                    .into()),
                    delegate_origin: Some(Box::new((key_bytes, false))),
                })
                .expect("send delegate error");
            // Drain the error frame on the client side so the WS task has processed it.
            let _ = tokio::time::timeout(WS_STEP, h.client.next())
                .await
                .expect("receive error frame")
                .expect("open")
                .expect("frame");
        }

        // While backed off, a DelegateOp is rejected locally (not forwarded to node).
        let delegate_req = ClientRequest::DelegateOp(
            freenet_stdlib::client_api::DelegateRequest::ApplicationMessages {
                key: key.clone(),
                params: Parameters::from(vec![]),
                inbound: vec![],
            },
        );
        let raw_req = bincode::serialize(&delegate_req).unwrap();
        h.client
            .send(tokio_tungstenite::tungstenite::Message::Binary(
                raw_req.clone().into(),
            ))
            .await
            .unwrap();
        let rejected = tokio::time::timeout(WS_STEP, h.client.next())
            .await
            .expect("receive backoff rejection")
            .expect("open")
            .expect("frame");
        let tokio_tungstenite::tungstenite::Message::Binary(rej_bytes) = rejected else {
            panic!("expected binary rejection frame");
        };
        let rej_err = bincode::deserialize::<crate::client_events::HostResult>(&rej_bytes)
            .unwrap()
            .expect_err("backed-off request must be rejected");
        assert!(rej_err.to_string().contains("rate limited"));
        assert!(h.forwarded.try_recv().is_err());

        // Deliver a successful DelegateResponse via the subscription listener
        // (the exact path ApplicationMessages successes take in production).
        sub.send(HostNotification::unique(Ok(
            HostResponse::DelegateResponse {
                key: key.clone(),
                values: vec![],
            },
        )))
        .await
        .unwrap();
        let ok_frame = tokio::time::timeout(WS_STEP, h.client.next())
            .await
            .expect("receive listener DelegateResponse")
            .expect("open")
            .expect("frame");
        let tokio_tungstenite::tungstenite::Message::Binary(ok_bytes) = ok_frame else {
            panic!("expected binary DelegateResponse frame");
        };
        assert!(matches!(
            bincode::deserialize::<crate::client_events::HostResult>(&ok_bytes).unwrap(),
            Ok(HostResponse::DelegateResponse { .. })
        ));

        // Immediately send the same DelegateOp again: the listener success must
        // have cleared the active backoff window so it forwards to the node.
        h.client
            .send(tokio_tungstenite::tungstenite::Message::Binary(
                raw_req.into(),
            ))
            .await
            .unwrap();
        let forwarded = tokio::time::timeout(WS_STEP, h.forwarded.recv())
            .await
            .expect("post-success delegate op must forward immediately")
            .expect("forwarded request");
        assert!(matches!(forwarded, ClientRequest::DelegateOp(_)));
    }

    #[tokio::test]
    async fn websocket_proxy_send_with_delegate_origin_forwards_metadata() {
        let (_req_tx, req_rx) = mpsc::channel(4);
        let mut proxy = WebSocketProxy {
            proxy_server_request: req_rx,
            response_channels: HashMap::new(),
            server_aborts: None,
        };
        let client_id = ClientId::next();
        let (tx, mut rx) = mpsc::channel(4);
        proxy
            .response_channels
            .insert(client_id, ResponseChannel::new(tx, None));

        let origin = ([0xCCu8; 32], true);
        proxy
            .send_with_delegate_origin(
                client_id,
                Err(ErrorKind::OperationError {
                    cause: "register err".into(),
                }
                .into()),
                Some(origin),
            )
            .await
            .unwrap();

        let delivered = rx.recv().await.expect("callback delivered");
        match delivered {
            HostCallbackResult::Result {
                id,
                result,
                delegate_origin,
            } => {
                assert_eq!(id, client_id);
                assert!(result.is_err());
                assert_eq!(delegate_origin, Some(Box::new(origin)));
            }
            other @ (HostCallbackResult::NewId { .. }
            | HostCallbackResult::SubscriptionChannel { .. }) => {
                panic!("expected HostCallbackResult::Result, got {other:?}")
            }
        }
    }

    /// Production `send_response_message` chunk framing must produce the exact
    /// same wire frames as stdlib's `chunk_response` (via `prepare_response_messages`)
    /// at all boundary sizes, for both Native and Flatbuffers encodings, with and
    /// without a `StreamHeader`, and for chunked Native payloads above
    /// `CHUNK_THRESHOLD` reassemble byte-for-byte via `ReassemblyBuffer`.
    #[tokio::test(flavor = "current_thread")]
    async fn send_response_message_chunked_frames_match_stdlib_chunk_response() {
        use freenet_stdlib::client_api::StreamContent;
        use freenet_stdlib::client_api::streaming::{
            CHUNK_SIZE, CHUNK_THRESHOLD, ReassemblyBuffer,
        };

        let evicted = tokio_util::sync::CancellationToken::new();
        let grant_revoked = tokio_util::sync::CancellationToken::new();

        let make_payload = |len: usize| -> Vec<u8> {
            (0..len)
                .map(|i| ((i as u8) ^ ((i >> 8) as u8) ^ ((i >> 16) as u8)).wrapping_add(0x3D))
                .collect()
        };

        let sizes = [
            CHUNK_THRESHOLD,
            CHUNK_THRESHOLD + 1,
            3 * CHUNK_SIZE,
            3 * CHUNK_SIZE + 1,
        ];

        for encoding in [EncodingProtocol::Native, EncodingProtocol::Flatbuffers] {
            for &size in &sizes {
                let payload = make_payload(size);
                for with_header in [false, true] {
                    let stream_content = with_header.then(|| StreamContent::GetResponse {
                        key: ContractKey::from_id_and_code(
                            ContractInstanceId::new([0x11; 32]),
                            CodeHash::new([0x22; 32]),
                        ),
                        includes_contract: false,
                    });

                    let mut prod_conn = test_conn_state(encoding);
                    let mut ref_conn = test_conn_state(encoding);
                    let mut sink = StallAfterSink {
                        accept_limit: usize::MAX,
                        sent: Vec::new(),
                    };

                    send_response_message(
                        &mut sink,
                        bytes::Bytes::from(payload.clone()),
                        &mut prod_conn,
                        stream_content.clone(),
                        &evicted,
                        &grant_revoked,
                    )
                    .await
                    .expect("send_response_message must succeed");

                    let expected =
                        prepare_response_messages(payload.clone(), &mut ref_conn, stream_content)
                            .expect("prepare_response_messages must succeed");

                    let actual: Vec<Vec<u8>> = sink
                        .sent
                        .into_iter()
                        .map(|m| match m {
                            Message::Binary(b) => b.to_vec(),
                            other @ (Message::Text(_)
                            | Message::Ping(_)
                            | Message::Pong(_)
                            | Message::Close(_)) => {
                                panic!("expected Binary frame, got {other:?}")
                            }
                        })
                        .collect();

                    assert_eq!(
                        prod_conn.next_stream_id, ref_conn.next_stream_id,
                        "stream_id mismatch for {encoding:?}, size={size}, header={with_header}"
                    );
                    assert_eq!(
                        actual.len(),
                        expected.len(),
                        "frame count mismatch for {encoding:?}, size={size}, header={with_header}"
                    );
                    for (idx, (a, e)) in actual.iter().zip(expected.iter()).enumerate() {
                        assert_eq!(
                            a, e,
                            "wire frame {idx} mismatch vs chunk_response for {encoding:?}, size={size}, header={with_header}"
                        );
                    }

                    // For Native chunked responses, also verify full ReassemblyBuffer round-trip.
                    if encoding == EncodingProtocol::Native && size > CHUNK_THRESHOLD {
                        let expected_chunks = size.div_ceil(CHUNK_SIZE);
                        let chunk_frames = if with_header {
                            let hdr: crate::client_events::HostResult =
                                bincode::deserialize(&actual[0]).expect("decode StreamHeader");
                            assert!(matches!(
                                hdr,
                                Ok(HostResponse::StreamHeader {
                                    stream_id: 0,
                                    total_bytes,
                                    ..
                                }) if total_bytes == size as u64
                            ));
                            &actual[1..]
                        } else {
                            &actual[..]
                        };
                        assert_eq!(chunk_frames.len(), expected_chunks);

                        let mut buf = ReassemblyBuffer::new();
                        let mut complete = None;
                        for (i, frame) in chunk_frames.iter().enumerate() {
                            let resp: crate::client_events::HostResult =
                                bincode::deserialize(frame).expect("decode StreamChunk");
                            match resp {
                                Ok(HostResponse::StreamChunk {
                                    stream_id,
                                    index,
                                    total,
                                    data,
                                }) => {
                                    assert_eq!(stream_id, 0);
                                    assert_eq!(index, i as u32);
                                    assert_eq!(total, expected_chunks as u32);
                                    if let Some(full) = buf
                                        .receive_chunk(stream_id, index, total, data)
                                        .expect("reassemble chunk")
                                    {
                                        complete = Some(full);
                                    }
                                }
                                other => panic!("expected StreamChunk, got {other:?}"),
                            }
                        }
                        assert_eq!(
                            complete.expect("all chunks must reassemble"),
                            payload,
                            "reassembled payload mismatch for size={size}"
                        );
                    }
                }
            }
        }
    }

    /// Delivering one `Arc<SharedNotification>` (both `Ok(UpdateNotification)` and
    /// `Err(ClientError)`) across multiple live WebSocket connections in both
    /// `EncodingProtocol::Flatbuffers` and `EncodingProtocol::Native` must emit
    /// wire frames byte-for-byte identical across connections and identical to
    /// `HostNotification::unique`.
    #[tokio::test]
    async fn shared_notification_delivers_identical_wire_frames_across_connections_fbs_and_native()
    {
        use crate::client_events::SharedNotification;
        use freenet_stdlib::client_api::ContractResponse;
        use freenet_stdlib::prelude::{UpdateData, WrappedState};

        async fn recv_binary_frame(h: &mut WsHarness) -> Vec<u8> {
            tokio::time::timeout(WS_STEP, async {
                loop {
                    #[allow(clippy::wildcard_enum_match_arm)]
                    match h.client.next().await.expect("open").expect("frame") {
                        tokio_tungstenite::tungstenite::Message::Binary(b) => return b.to_vec(),
                        _ => continue,
                    }
                }
            })
            .await
            .expect("timed out waiting for binary frame")
        }

        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([0x33; 32]),
            CodeHash::new([0x44; 32]),
        );
        let state_bytes = vec![0x5Au8; 128];
        let ok_result: crate::client_events::HostResult = Ok(HostResponse::ContractResponse(
            ContractResponse::UpdateNotification {
                key,
                update: UpdateData::State(WrappedState::new(state_bytes.clone()).into()),
            },
        ));
        let err_result: crate::client_events::HostResult = Err(ErrorKind::OperationError {
            cause: "shared notification error".into(),
        }
        .into());

        for encoding in [EncodingProtocol::Flatbuffers, EncodingProtocol::Native] {
            let mut h1 = start_ws_harness_with(encoding, TokenCheck::Valid).await;
            let mut h2 = start_ws_harness_with(encoding, TokenCheck::Valid).await;
            let sub1 = h1.subscribe("shared-ok-err");
            let sub2 = h2.subscribe("shared-ok-err");

            // 1. Shared Ok delivered to both connections + Unique baseline on h1.
            let shared_ok = SharedNotification::new(ok_result.clone());
            sub1.send(HostNotification::Shared(Arc::clone(&shared_ok)))
                .await
                .unwrap();
            sub2.send(HostNotification::Shared(Arc::clone(&shared_ok)))
                .await
                .unwrap();

            let f1 = recv_binary_frame(&mut h1).await;
            let f2 = recv_binary_frame(&mut h2).await;
            assert_eq!(
                f1, f2,
                "{encoding:?}: both connections must receive identical Shared Ok wire frames"
            );

            sub1.send(HostNotification::unique(ok_result.clone()))
                .await
                .unwrap();
            let unique_ok_frame = recv_binary_frame(&mut h1).await;
            assert_eq!(
                f1, unique_ok_frame,
                "{encoding:?}: Shared Ok wire frame must match Unique Ok byte-for-byte"
            );

            match encoding {
                EncodingProtocol::Flatbuffers => {
                    let expected_fbs = ok_result.clone().unwrap().into_fbs_bytes().unwrap();
                    assert_eq!(
                        f1, expected_fbs,
                        "Flatbuffers Shared Ok frame must match HostResponse::into_fbs_bytes"
                    );
                }
                EncodingProtocol::Native => {
                    let decoded: crate::client_events::HostResult =
                        bincode::deserialize(&f1).expect("decode Native Shared Ok");
                    match decoded {
                        Ok(HostResponse::ContractResponse(
                            ContractResponse::UpdateNotification {
                                key: got_key,
                                update: UpdateData::State(got_state),
                            },
                        )) => {
                            assert_eq!(got_key, key);
                            assert_eq!(got_state.as_ref(), state_bytes.as_slice());
                        }
                        other => panic!("unexpected decoded Native Shared Ok: {other:?}"),
                    }
                }
            }

            // 2. Shared Err delivered to both connections + Unique Err baseline on h1.
            let shared_err = SharedNotification::new(err_result.clone());
            sub1.send(HostNotification::Shared(Arc::clone(&shared_err)))
                .await
                .unwrap();
            sub2.send(HostNotification::Shared(Arc::clone(&shared_err)))
                .await
                .unwrap();

            let e1 = recv_binary_frame(&mut h1).await;
            let e2 = recv_binary_frame(&mut h2).await;
            assert_eq!(
                e1, e2,
                "{encoding:?}: both connections must receive identical Shared Err wire frames"
            );

            sub1.send(HostNotification::unique(err_result.clone()))
                .await
                .unwrap();
            let unique_err_frame = recv_binary_frame(&mut h1).await;
            assert_eq!(
                e1, unique_err_frame,
                "{encoding:?}: Shared Err wire frame must match Unique Err byte-for-byte"
            );

            match encoding {
                EncodingProtocol::Flatbuffers => {
                    let (resp_type, msg) = decode_fbs_host_error(&e1);
                    assert_eq!(
                        resp_type, 5,
                        "Flatbuffers Shared Err must carry HostResponseType::Error (5)"
                    );
                    assert!(
                        msg.contains("shared notification error"),
                        "unexpected Flatbuffers Shared Err message: {msg}"
                    );
                }
                EncodingProtocol::Native => {
                    let decoded: crate::client_events::HostResult =
                        bincode::deserialize(&e1).expect("decode Native Shared Err");
                    let err = decoded.expect_err("Native Shared Err must decode as Err");
                    assert!(
                        err.to_string().contains("shared notification error"),
                        "unexpected Native Shared Err message: {err}"
                    );
                }
            }
        }
    }

    /// Source pin: no production `ClientError` send path in `websocket.rs` may
    /// call `.into_fbs_bytes()` directly (stdlib 0.12.x tags `ClientError` with
    /// `HostResponseType::Ok` instead of `Error`); every `ClientError` must go
    /// through `encode_client_error_fbs`.
    #[test]
    fn no_production_client_error_uses_into_fbs_bytes_in_websocket() {
        const SRC: &str = include_str!("websocket.rs");
        let (prod, _) = SRC
            .split_once("\n#[cfg(test)]\nmod tests {")
            .or_else(|| SRC.split_once("\nmod tests {"))
            .expect("websocket.rs must have a tests module");

        // Strip `//` line comments so prose mentions do not trigger.
        let code: Vec<&str> = prod
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect();

        // Allowed production `.into_fbs_bytes()` sites in websocket.rs:
        // - `HostResponse` (`res.into_fbs_bytes()`, `chunk.into_fbs_bytes()`)
        // - `WsApiError` in `decode_client_request` (`err.into_fbs_bytes()`),
        //   which stdlib already tags with `HostResponseType::Error` (5).
        let mut into_fbs_hits = Vec::new();
        for (idx, line) in code.iter().enumerate() {
            if line.contains(".into_fbs_bytes()") {
                let window_start = idx.saturating_sub(2);
                let context = code[window_start..idx]
                    .iter()
                    .map(|l| l.trim())
                    .collect::<Vec<_>>()
                    .join(" ");
                let cur = line.trim();
                let is_allowed = cur.contains("res.into_fbs_bytes()")
                    || cur.contains("chunk.into_fbs_bytes()")
                    || (cur.contains("err.into_fbs_bytes()")
                        && context.contains("ClientRequest::try_decode_fbs"));
                if !is_allowed {
                    into_fbs_hits.push(format!("{context} | {cur}"));
                }
            }
        }
        assert!(
            into_fbs_hits.is_empty(),
            "unexpected production `.into_fbs_bytes()` call(s) in websocket.rs \
             (use `encode_client_error_fbs` for ClientError): {into_fbs_hits:?}"
        );
    }
}
