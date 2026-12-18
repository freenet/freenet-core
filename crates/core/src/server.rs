//! Handles external client connections (HTTP/WebSocket).
//!
//! This module acts as the bridge between external clients and the Freenet node's core logic.
//! It parses `ClientRequest`s, sends them to the main node event loop (`node::Node`) via an
//! internal channel, and forwards `HostResponse`s back to the clients.
//!
//! See [`../architecture.md`](../architecture.md) for its place in the overall architecture.

pub(crate) mod app_packaging;
pub(crate) mod client_api;
pub(crate) mod custom_domains;
pub(crate) mod errors;
mod home_page;
pub(crate) mod identity_handoff;
pub(crate) mod path_handlers;

use std::collections::HashSet;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

#[cfg(test)]
use dashmap::DashMap;

use freenet_stdlib::{
    client_api::{ClientError, ClientRequest, HostResponse},
    prelude::*,
};

use axum::{Extension, response::IntoResponse};
use client_api::HttpClientApi;
use tower_http::trace::TraceLayer;

use crate::{
    client_events::{AuthToken, BoxedClient, ClientId, HostResult, websocket::WebSocketProxy},
    config::{GlobalExecutor, WebsocketApiConfig},
    wasm_runtime::UserSecretContext,
};

pub use app_packaging::{MAX_DECOMPRESSED_STREAM_BYTES, MAX_XZ_DECODER_MEM_BYTES, WebApp};

// Export types needed for integration testing
pub use client_api::{FREENET_NODE_HEADER, OriginContract, OriginContractMap};

/// API version for websocket and HTTP client API **routing**.
///
/// This controls URL path prefixes (`/v1/...` vs `/v2/...`) and is used by
/// the HTTP client API and WebSocket proxy to version client-facing endpoints.
///
/// It has nothing to do with delegate WASM. freenet-stdlib's
/// `DelegateWasmAPIVersion` has a single variant, and core no longer keeps a
/// delegate "version" of its own (it was removed in #5637).
///
/// V1 is the default for backwards compatibility. V2 currently behaves
/// identically but provides a routing seam for future protocol changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum ApiVersion {
    #[default]
    V1,
    V2,
}

impl ApiVersion {
    /// Returns the URL path prefix for this version (e.g. `"v1"` or `"v2"`).
    pub fn prefix(self) -> &'static str {
        match self {
            Self::V1 => "v1",
            Self::V2 => "v2",
        }
    }
}

/// Capacity of the bounded per-connection response channel carrying
/// [`HostCallbackResult`]s from the node event loop to a client handler.
///
/// Sized at 1024 to absorb legitimate client startup bursts (for example,
/// `DEFAULT_PER_USER_OP_BURST = 500` where each subscribed/delegate request
/// enqueues both a `SubscriptionChannel` and a `Result`, totaling up to 1000
/// messages) while staying bounded below `ClientEventsCombinator`'s 2048-slot
/// channel. When full, the proxy evicts the stalled client via non-blocking
/// `try_send` rather than blocking the event loop.
pub(crate) const CLIENT_RESPONSE_CHANNEL_CAPACITY: usize = 1024;

#[allow(clippy::large_enum_variant)]
pub(crate) enum ClientConnection {
    NewConnection {
        callbacks: tokio::sync::mpsc::Sender<HostCallbackResult>,
        assigned_token: Option<(AuthToken, ContractInstanceId)>,
        /// Optional cancellation signal cancelled by the proxy if this client
        /// is evicted (for example, a slow reader whose bounded response queue
        /// filled), so the connection task terminates immediately rather than
        /// waiting for buffered callbacks to drain.
        evict: Option<tokio_util::sync::CancellationToken>,
    },
    Request {
        client_id: ClientId,
        req: Box<ClientRequest<'static>>,
        auth_token: Option<AuthToken>,
        origin_contract: Option<ContractInstanceId>,
        /// Whether the issuing connection may receive an ATTESTED application
        /// identity (GHSA-824h-7x5x-wfmf). Classified once at the HTTP layer
        /// from the kernel-observed peer address, carried on the connection
        /// like `user_context` so nothing in the request body can forge it.
        connection_scope: crate::client_events::ConnectionScope,
        /// Per-connection per-user secret namespace (hosted mode, P2 of #4381),
        /// derived once at WS upgrade from the connection's user token. `None`
        /// outside hosted mode. Carried on the connection, never from the
        /// request body, so a client cannot forge another user's namespace.
        user_context: Option<UserSecretContext>,
        /// Plumbing for future V2-specific dispatch; not yet read.
        #[allow(dead_code)]
        api_version: ApiVersion,
    },
}

impl std::fmt::Debug for ClientConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use crate::util::bounded_debug::ClientRequestSummary;
        match self {
            Self::NewConnection {
                callbacks,
                assigned_token,
                evict,
            } => f
                .debug_struct("NewConnection")
                .field("callbacks", callbacks)
                .field("assigned_token", assigned_token)
                .field("evict", evict)
                .finish(),
            Self::Request {
                client_id,
                req,
                auth_token,
                origin_contract,
                connection_scope,
                user_context,
                api_version,
            } => f
                .debug_struct("Request")
                .field("client_id", client_id)
                .field("req", &ClientRequestSummary(req))
                .field("auth_token", auth_token)
                .field("origin_contract", origin_contract)
                .field("connection_scope", connection_scope)
                .field("user_context", user_context)
                .field("api_version", api_version)
                .finish(),
        }
    }
}

// `Result` is the dominant variant (>99% of messages on this channel), so
// keeping `result` inline avoids a heap allocation on every response frame.
// `delegate_origin` is boxed so non-delegate responses pay only 8 bytes.
#[allow(clippy::large_enum_variant)]
pub(crate) enum HostCallbackResult {
    NewId {
        id: ClientId,
    },
    Result {
        id: ClientId,
        result: Result<HostResponse, ClientError>,
        /// Originating `(delegate_key_bytes, is_register)` when this response
        /// answers a `ClientRequest::DelegateOp`, so the WebSocket layer can
        /// arm and escalate `DelegateRateLimiter` even for errors flattened to
        /// `OperationError` or keyless `DelegateError::ExecutionError`.
        delegate_origin: Option<Box<([u8; 32], bool)>>,
    },
    SubscriptionChannel {
        id: ClientId,
        /// Display label for the notification source (a contract instance id, or
        /// a delegate key for delegate app-message routing — #3275). Used only
        /// for logging; the callback receiver is what actually delivers messages.
        key: String,
        callback: tokio::sync::mpsc::Receiver<HostResult>,
    },
}

impl std::fmt::Debug for HostCallbackResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use crate::util::bounded_debug::HostResultSummary;
        match self {
            Self::NewId { id } => f.debug_struct("NewId").field("id", id).finish(),
            Self::Result {
                id,
                result,
                delegate_origin,
            } => f
                .debug_struct("Result")
                .field("id", id)
                .field("result", &HostResultSummary(result))
                .field("has_delegate_origin", &delegate_origin.is_some())
                .finish(),
            Self::SubscriptionChannel { id, key, callback } => f
                .debug_struct("SubscriptionChannel")
                .field("id", id)
                .field("key", key)
                .field("callback", callback)
                .finish(),
        }
    }
}

/// Typed error attached as the inner source of an `io::Error` when binding or
/// listening on the HTTP/WebSocket client API fails because the port is
/// already occupied (on either the primary or dual-stack companion address).
///
/// `bin/freenet.rs` inspects `anyhow::Error::chain()` for this marker so a
/// bind conflict can classify the live occupant on [`ClientApiPortInUse::addr`]
/// and choose the matching exit code (`EXIT_CODE_ALREADY_RUNNING`,
/// `EXIT_CODE_PORT_IN_USE`, or generic exit 1).
#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct ClientApiPortInUse {
    addr: SocketAddr,
    error_kind: std::io::ErrorKind,
    message: String,
}

impl ClientApiPortInUse {
    /// The socket address whose bind/listen failed with a port conflict.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Underlying `std::io::ErrorKind` (`AddrInUse`, or `PermissionDenied` for
    /// Windows `WSAEACCES` / excluded port ranges).
    pub fn error_kind(&self) -> std::io::ErrorKind {
        self.error_kind
    }

    /// Returns the first [`ClientApiPortInUse`] in `err`'s cause chain, whether
    /// present directly or wrapped as a custom `std::io::Error` payload
    /// (`std::io::Error::source()` delegates past its custom inner error, so a
    /// plain `downcast_ref::<ClientApiPortInUse>()` on `chain()` misses it).
    pub fn find_in_chain(err: &anyhow::Error) -> Option<&Self> {
        err.chain().find_map(|cause| {
            cause.downcast_ref::<Self>().or_else(|| {
                cause
                    .downcast_ref::<std::io::Error>()
                    .and_then(std::io::Error::get_ref)
                    .and_then(|inner| inner.downcast_ref::<Self>())
            })
        })
    }

    /// Returns `true` if `err` (or any cause in its `anyhow::Error::chain()`)
    /// carries a [`ClientApiPortInUse`] marker.
    pub fn is_in_chain(err: &anyhow::Error) -> bool {
        Self::find_in_chain(err).is_some()
    }
}

/// Whether a `bind()` or `listen()` error indicates the client API port is
/// already occupied by another listener rather than an unsupported/unavailable
/// address family.
///
/// On Windows, `WSAEACCES` (`ErrorKind::PermissionDenied`) is returned when
/// another process holds the port with `SO_EXCLUSIVEADDRUSE` or when the port
/// falls in a Hyper-V / WinNAT excluded port range, so it is treated as a bind
/// conflict there. On Unix, `EACCES` on a low port is a privilege error, not a
/// port conflict.
fn is_port_conflict_io_error(e: &std::io::Error) -> bool {
    #[cfg(windows)]
    {
        matches!(
            e.kind(),
            std::io::ErrorKind::AddrInUse | std::io::ErrorKind::PermissionDenied
        )
    }
    #[cfg(not(windows))]
    {
        e.kind() == std::io::ErrorKind::AddrInUse
    }
}

fn wrap_port_conflict(e: std::io::Error, socket: SocketAddr) -> std::io::Error {
    if !is_port_conflict_io_error(&e) {
        return e;
    }
    let kind = e.kind();
    let message = if kind == std::io::ErrorKind::PermissionDenied {
        let family = if socket.is_ipv6() { "ipv6" } else { "ipv4" };
        format!(
            "Port {} ({}) cannot be bound (permission denied). On Windows this can mean another process holds it exclusively or the port is in a Hyper-V/WinNAT excluded range (check `netsh int {family} show excludedportrange protocol=tcp`). Stop that process or specify a different port with --ws-api-port.",
            socket.port(),
            socket
        )
    } else {
        format!(
            "Port {} ({}) is already in use. Another process (or another freenet instance) may be using it. Stop that process or specify a different port with --ws-api-port.",
            socket.port(),
            socket
        )
    };
    std::io::Error::new(
        kind,
        ClientApiPortInUse {
            addr: socket,
            error_kind: kind,
            message,
        },
    )
}

/// For a wildcard or loopback bind address, returns the equivalent address in
/// the other IP family so the client API can be served on a second, explicit
/// socket and thus be reachable over both IPv4 and IPv6.
///
/// This is what makes `http://127.0.0.1:7509/` AND `http://[::1]:7509/` (and
/// `localhost`, which resolves to either) work on every OS. A single IPv6
/// socket is not enough: IPv4-mapped acceptance (`IPV6_V6ONLY=false`) applies
/// only to the `::` wildcard (never to a specific address like `::1`) and is
/// unreliable on Windows even for `::`, so the literal IPv4 loopback is refused
/// there. See issue #4330.
///
/// Returns `None` for any specific (non-wildcard, non-loopback) address: an
/// operator who binds the API to a particular interface IP gets exactly that
/// one socket, with no companion in the other family.
pub fn companion_bind_addr(addr: IpAddr) -> Option<IpAddr> {
    match addr {
        IpAddr::V6(v6) if v6 == Ipv6Addr::UNSPECIFIED => Some(IpAddr::V4(Ipv4Addr::UNSPECIFIED)),
        IpAddr::V6(v6) if v6 == Ipv6Addr::LOCALHOST => Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
        IpAddr::V4(v4) if v4 == Ipv4Addr::UNSPECIFIED => Some(IpAddr::V6(Ipv6Addr::UNSPECIFIED)),
        IpAddr::V4(v4) if v4 == Ipv4Addr::LOCALHOST => Some(IpAddr::V6(Ipv6Addr::LOCALHOST)),
        // A specific (non-wildcard, non-loopback) interface address is bound
        // as-is, with no companion. Enumerate variants rather than `_` to
        // satisfy `clippy::wildcard_enum_match_arm`.
        IpAddr::V4(_) | IpAddr::V6(_) => None,
    }
}

fn bind_tcp_listener(
    socket: SocketAddr,
    pre_bound: Option<std::net::TcpListener>,
) -> std::io::Result<tokio::net::TcpListener> {
    match pre_bound {
        Some(std_listener) => {
            std_listener.set_nonblocking(true)?;
            tokio::net::TcpListener::from_std(std_listener)
        }
        None => {
            let std_listener = {
                let is_ipv6 = socket.is_ipv6();
                let sock = socket2::Socket::new(
                    if is_ipv6 {
                        socket2::Domain::IPV6
                    } else {
                        socket2::Domain::IPV4
                    },
                    socket2::Type::STREAM,
                    Some(socket2::Protocol::TCP),
                )
                .map_err(|e| {
                    std::io::Error::new(e.kind(), format!("Failed to create socket: {e}"))
                })?;
                // Bind IPv6 sockets v6-only. We do NOT rely on single-socket
                // dual-stack (IPV6_V6ONLY=false / IPv4-mapped addresses) for the
                // client API: that only delivers IPv4 to a socket bound to the
                // `::` wildcard (never to a specific address like `::1`), and is
                // unreliable on Windows even for `::`. Instead, `serve_client_api`
                // binds an explicit companion socket in the other family (see
                // `companion_bind_addr`) so literal `127.0.0.1` AND `::1` /
                // `localhost` are reachable on every OS. v6-only here keeps the
                // two sockets from contending for the IPv4 space (a v4-mapped
                // `::` socket would make the companion `0.0.0.0` bind fail with
                // AddrInUse on Linux).
                if is_ipv6 {
                    sock.set_only_v6(true)?;
                }
                // On Unix, SO_REUSEADDR allows immediate rebind over TIME_WAIT
                // while still rejecting a second simultaneous listener on the
                // same address and port. On Windows, SO_REUSEADDR permits
                // co-binding an actively listening port and suppresses
                // AddrInUse when another non-exclusive listener holds the port,
                // so never enable it on Windows.
                #[cfg(unix)]
                sock.set_reuse_address(true)?;
                sock.set_nonblocking(true)?;
                sock.bind(&socket.into())
                    .map_err(|e| wrap_port_conflict(e, socket))?;
                sock.listen(128)
                    .map_err(|e| wrap_port_conflict(e, socket))?;
                std::net::TcpListener::from(sock)
            };
            tokio::net::TcpListener::from_std(std_listener)
        }
    }
}

fn spawn_http_server(
    socket: SocketAddr,
    listener: tokio::net::TcpListener,
    router: axum::Router,
) -> tokio::task::AbortHandle {
    tracing::info!("HTTP client API listening on {}", socket);
    // Retain the spawn's AbortHandle so the node can tear the server down on
    // graceful shutdown (issue #4401). Dropping the JoinHandle alone does NOT
    // abort the task, so without this the server keeps serving on the bound
    // port after the node has shut down.
    let handle = GlobalExecutor::spawn(async move {
        axum::serve(
            listener,
            router.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
        .map_err(|e| {
            tracing::error!("Error while running HTTP client API server: {e}");
        })
    });
    handle.abort_handle()
}

/// Returns `true` if the IP is a private/local address suitable for LAN access.
///
/// Accepted ranges:
/// - **IPv4**: loopback (127/8), RFC 1918 (10/8, 172.16/12, 192.168/16),
///   link-local (169.254/16), unspecified (0.0.0.0)
/// - **IPv6**: loopback (::1), link-local (fe80::/10), ULA (fc00::/7),
///   unspecified (::), IPv4-mapped (::ffff:x.x.x.x) delegated to IPv4 checks
pub fn is_private_ip(ip: &IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            v4.is_loopback() || v4.is_private() || v4.is_link_local() || v4.is_unspecified()
        }
        IpAddr::V6(v6) => {
            // IPv4-mapped addresses (::ffff:x.x.x.x) from dual-stack sockets
            if let Some(v4) = v6.to_ipv4_mapped() {
                return is_private_ip(&IpAddr::V4(v4));
            }
            v6.is_loopback() || v6.is_unspecified() || is_ipv6_link_local(v6) || is_ipv6_ula(v6)
        }
    }
}

/// fe80::/10 — IPv6 link-local
fn is_ipv6_link_local(addr: &std::net::Ipv6Addr) -> bool {
    (addr.segments()[0] & 0xffc0) == 0xfe80
}

/// fc00::/7 — IPv6 Unique Local Address (ULA)
fn is_ipv6_ula(addr: &std::net::Ipv6Addr) -> bool {
    (addr.segments()[0] & 0xfe00) == 0xfc00
}

// `local_node::run_local_node` (a second, standalone client-API serve loop
// that predated `node::run_local_node`) was DELETED with the
// GHSA-824h-7x5x-wfmf fix. It was unreachable — `bin/freenet.rs` runs
// `node::run_local_node` — and it carried a duplicate origin-resolution path
// that re-derived a request's `origin_contract` by looking the connection's
// auth token up in `HttpClientApi::origin_contracts`. That re-derivation read
// the token and NOTHING about the connection it arrived on, so it could not
// have honored the connection-scope gate; leaving it in place would have left
// a second, silently-ungated way to obtain an attested identity for whoever
// revived the entry point. `node::run_local_node` passes `OpenRequest`'s
// `origin_contract` (and now its `connection_scope`) straight through instead.

pub async fn serve_client_api(config: WebsocketApiConfig) -> std::io::Result<[BoxedClient; 2]> {
    let (gw, ws_proxy) = serve_client_api_in_impl(config, None).await?;
    Ok([Box::new(gw), Box::new(ws_proxy)])
}

/// Like [`serve_client_api`] but reuses a pre-bound TCP listener, avoiding the
/// release-then-rebind race window that causes port conflicts in parallel tests.
pub async fn serve_client_api_with_listener(
    config: WebsocketApiConfig,
    listener: std::net::TcpListener,
) -> std::io::Result<[BoxedClient; 2]> {
    let (gw, ws_proxy) = serve_client_api_in_impl(config, Some(listener)).await?;
    Ok([Box::new(gw), Box::new(ws_proxy)])
}

/// Like [`serve_client_api_with_listener`] but also returns the `OriginContractMap`.
///
/// Use this in integration tests that need to pre-populate auth token → contract
/// mappings in order to test delegate attestation behaviour (issue #1523).
pub async fn serve_client_api_with_listener_and_contracts(
    config: WebsocketApiConfig,
    listener: std::net::TcpListener,
) -> std::io::Result<([BoxedClient; 2], OriginContractMap)> {
    let (gw, ws_proxy) = serve_client_api_in_impl(config, Some(listener)).await?;
    let origin_contracts = gw.origin_contracts.clone();
    Ok(([Box::new(gw), Box::new(ws_proxy)], origin_contracts))
}

/// Serves the client API and returns the concrete types (for integration testing).
/// This allows tests to access internal state like the origin_contracts map.
pub async fn serve_client_api_for_test(
    config: WebsocketApiConfig,
) -> std::io::Result<(
    client_api::HttpClientApi,
    crate::client_events::websocket::WebSocketProxy,
)> {
    serve_client_api_in_impl(config, None).await
}

/// [`serve_client_api_in_impl`] on a pre-bound listener, returning the concrete
/// types, for unit tests that drive the real router composition.
#[cfg(test)]
pub(crate) async fn serve_client_api_with_listener_for_unit_test(
    config: WebsocketApiConfig,
    listener: std::net::TcpListener,
) -> std::io::Result<(HttpClientApi, WebSocketProxy)> {
    serve_client_api_in_impl(config, Some(listener)).await
}

pub(crate) async fn serve_client_api_in(
    config: WebsocketApiConfig,
) -> std::io::Result<(HttpClientApi, WebSocketProxy)> {
    serve_client_api_in_impl(config, None).await
}

pub(crate) async fn serve_client_api_in_with_listener(
    config: WebsocketApiConfig,
    listener: std::net::TcpListener,
) -> std::io::Result<(HttpClientApi, WebSocketProxy)> {
    serve_client_api_in_impl(config, Some(listener)).await
}

/// Hostnames and IPs accepted in the HTTP `Host` header.
///
/// The static allowlist (localhost, the bound IP, `allowed-host` entries) plus,
/// when the operator configured `custom-domain-targets`, the custom-domain
/// resolver: a custom domain with a verified, unexpired DNS mapping is accepted
/// exactly like an `allowed-host` entry. Every Host-trust decision goes through
/// [`crate::client_events::websocket::is_allowed_host`], which consults both.
///
/// Deliberately not `Deref<Target = HashSet<String>>`: a caller that tested the
/// set directly would silently skip the custom-domain half (and anything added
/// here later), so the only ways in are [`Self::contains`] and
/// [`Self::contains_static`].
#[derive(Clone, Default, Debug)]
pub(crate) struct AllowedHosts {
    static_hosts: Arc<HashSet<String>>,
    custom: Option<Arc<custom_domains::CustomDomains>>,
}

impl AllowedHosts {
    pub(crate) fn new(static_hosts: HashSet<String>) -> Self {
        Self {
            static_hosts: Arc::new(static_hosts),
            custom: None,
        }
    }

    pub(crate) fn with_custom_domains(
        mut self,
        custom: Arc<custom_domains::CustomDomains>,
    ) -> Self {
        self.custom = Some(custom);
        self
    }

    /// The static allowlist, for building the custom-domain resolver's
    /// exclusion set.
    pub(crate) fn static_hosts(&self) -> &Arc<HashSet<String>> {
        &self.static_hosts
    }

    /// Exact match (lowercase) against the static allowlist only.
    pub(crate) fn contains_static(&self, host_lower: &str) -> bool {
        self.static_hosts.contains(host_lower)
    }

    /// Static allowlist, or a verified custom domain.
    pub(crate) fn contains(&self, host_lower: &str) -> bool {
        self.contains_static(host_lower)
            || self
                .custom
                .as_ref()
                .is_some_and(|c| c.is_verified(host_lower))
    }
}

impl From<HashSet<String>> for AllowedHosts {
    fn from(set: HashSet<String>) -> Self {
        Self::new(set)
    }
}

/// Whether this node runs in hosted mode (P2 of #4381). Injected as an axum
/// `Extension` so the `connection_info` middleware can decide whether to honor
/// a connection's `userToken` and derive a per-user secret namespace. Defaults
/// to `false`; only `--hosted-mode` / `hosted-mode = true` turns it on.
#[derive(Clone, Copy, Default)]
pub(crate) struct HostedMode(pub bool);

/// The node's secrets dir, injected as an axum `Extension` so the WS hook can
/// stamp per-user last-activity markers (#4561, P5 of #4381, inactive-user
/// TTL). `Arc<PathBuf>` so cloning it onto every connection is cheap. An EMPTY
/// path means "no secrets tree to mark" (the standalone / non-hosted test
/// composition) and disables stamping; the real node serve path carries the
/// resolved `config.secrets_dir`. Stamping is additionally gated on
/// `user_context.is_some()` in the hook, so a Local connection never writes a
/// marker even if a path is present.
#[derive(Clone, Default)]
pub(crate) struct ActivitySecretsDir(pub Arc<std::path::PathBuf>);

/// User-supplied source CIDRs that extend the built-in private-IP allowlist.
///
/// The filter accepts a request if the source IP is private (loopback / RFC1918 /
/// link-local / IPv6 ULA) **or** matches any of these ranges. Empty by default;
/// populated via `--allowed-source-cidrs` or `allowed-source-cidrs` in config.toml.
#[derive(Clone, Default)]
pub(crate) struct AllowedSourceCidrs(pub Arc<Vec<ipnet::IpNet>>);

impl AllowedSourceCidrs {
    pub(crate) fn contains_ip(&self, ip: &IpAddr) -> bool {
        self.0.iter().any(|net| net.contains(ip))
    }
}

/// Minimum IPv4 CIDR prefix length the operator allowlist will accept.
///
/// `/8` is the broadest reasonable range: it still covers `10.0.0.0/8`
/// (RFC1918) and `100.64.0.0/10` (CGNAT / Tailscale). Anything shorter
/// (`/7` through `/0`) would span enormous public space — `0.0.0.0/0`
/// would expose the fully-privileged client API to the entire internet
/// — so we refuse to load such configs at all rather than trust the
/// operator typed what they meant.
const MIN_IPV4_PREFIX_LEN: u8 = 8;

/// Minimum IPv6 CIDR prefix length accepted for the same reason.
/// `/16` still accommodates a /48 tailnet, /56 Hurricane Electric subnet,
/// or /64 home LAN while refusing `::/0`-sized footguns.
const MIN_IPV6_PREFIX_LEN: u8 = 16;

/// Validates a single operator-supplied CIDR for the local-API allowlist.
///
/// Returns an error if the prefix length is shorter than
/// [`MIN_IPV4_PREFIX_LEN`] / [`MIN_IPV6_PREFIX_LEN`], which would widen the
/// trust boundary past anything the operator could plausibly own. This is a
/// safety net, not a substitute for good judgment: a user can still pass
/// `8.8.0.0/16` and reach the public internet on purpose. We just refuse to
/// silently accept whole-internet footguns like `0.0.0.0/0`.
pub fn validate_source_cidr(net: &ipnet::IpNet) -> Result<(), String> {
    let (prefix, min) = match net {
        ipnet::IpNet::V4(v4) => (v4.prefix_len(), MIN_IPV4_PREFIX_LEN),
        ipnet::IpNet::V6(v6) => (v6.prefix_len(), MIN_IPV6_PREFIX_LEN),
    };
    if prefix < min {
        return Err(format!(
            "CIDR `{net}` has prefix /{prefix}; minimum accepted is /{min}. \
             Shorter prefixes would trust too large a range for a \
             fully-privileged local API."
        ));
    }
    Ok(())
}

/// Pure decision function for the source-IP filter.
///
/// Extracted from [`private_network_filter`] so the boolean composition can
/// be unit-tested directly — catching inverted-operator regressions that
/// would turn a security bypass into a silent test pass.
///
/// The filter accepts traffic when the source IP is private (loopback,
/// RFC1918, IPv6 ULA / link-local) **or** when it matches an operator-
/// supplied CIDR. IPv4-mapped IPv6 sources (`::ffff:a.b.c.d`) are normalized
/// to IPv4 before the CIDR check so operators can write CIDRs in natural v4
/// notation even on a dual-stack socket. (`is_private_ip` already handles
/// mapped-v6 internally.)
pub(crate) fn is_source_allowed(ip: IpAddr, allowed: &AllowedSourceCidrs) -> bool {
    if is_private_ip(&ip) {
        return true;
    }
    let match_ip = match ip {
        IpAddr::V6(v6) => v6
            .to_ipv4_mapped()
            .map(IpAddr::V4)
            .unwrap_or(IpAddr::V6(v6)),
        v4 => v4,
    };
    allowed.contains_ip(&match_ip)
}

/// Whether a client could reach this bind address directly at the machine's
/// own IPs (and so whether the machine hostname is allowed at all; see
/// `HostAllowlistBuilder::add_hostname`).
///
/// A loopback listener cannot be reached at a LAN address, so resolving the
/// machine's hostname to allow those addresses as `Host` values gains nothing
/// for a direct client. A forwarder that keeps the original `Host` needs
/// `--allowed-host` instead. The lookup also costs a blocking `getaddrinfo`
/// before the API starts listening, which took about 35 s on a macOS 26 CI
/// runner and left the node unreachable for all of it (see #5956).
fn hostname_ips_are_reachable(bind_addr: IpAddr) -> bool {
    // `::ffff:127.0.0.1` is loopback too, though `Ipv6Addr::is_loopback`
    // says otherwise.
    let bind_addr = match bind_addr {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map(IpAddr::V4).unwrap_or(bind_addr),
        v4 => v4,
    };
    !bind_addr.is_loopback()
}

fn resolve_hostname_ips(hostname: &str, port: u16) -> Vec<IpAddr> {
    std::net::ToSocketAddrs::to_socket_addrs(&(hostname, port))
        .map(|addrs| addrs.map(|addr| addr.ip()).collect())
        .unwrap_or_default()
}

/// Builds the allowlist of hostnames/IPs for WebSocket `Host` header validation.
///
/// Each entry is stored with and without the port suffix so both
/// `Host: myhost` and `Host: myhost:7509` are accepted.
pub(crate) fn build_allowed_hosts(
    bind_addr: IpAddr,
    port: u16,
    extra_allowed_hosts: &[String],
) -> HashSet<String> {
    build_allowed_hosts_with(bind_addr, port, extra_allowed_hosts, resolve_hostname_ips)
}

fn build_allowed_hosts_with(
    bind_addr: IpAddr,
    port: u16,
    extra_allowed_hosts: &[String],
    resolve: impl FnOnce(&str, u16) -> Vec<IpAddr>,
) -> HashSet<String> {
    let mut hosts = HostAllowlistBuilder::new(port);

    hosts.add_localhost();
    hosts.add_machine_hostname(bind_addr, resolve);

    if !bind_addr.is_unspecified() {
        // Bracket IPv6 literals. A `Host` header carries `[::1]:7509`, never
        // `::1:7509`, so the unbracketed forms `add` would otherwise insert are
        // one dead entry plus one malformed one. Harmless (add_localhost has
        // already inserted the bracketed `[::1]`), but this branch became the
        // DEFAULT path when the client API moved to a loopback bind
        // (GHSA-824h-7x5x-wfmf), so the junk now shows up in the
        // `allowed_hosts` startup log on every node.
        match bind_addr {
            IpAddr::V6(v6) => hosts.add(&format!("[{v6}]")),
            IpAddr::V4(v4) => hosts.add(&v4.to_string()),
        }
    }

    for host in extra_allowed_hosts {
        hosts.add(host);
    }

    hosts.build()
}

struct HostAllowlistBuilder {
    hosts: HashSet<String>,
    port: u16,
}

impl HostAllowlistBuilder {
    fn new(port: u16) -> Self {
        Self {
            hosts: HashSet::new(),
            port,
        }
    }

    fn add(&mut self, host: &str) {
        let host_lower = host.to_lowercase();
        self.hosts.insert(format!("{host_lower}:{}", self.port));
        self.hosts.insert(host_lower);
    }

    fn add_localhost(&mut self) {
        self.add("localhost");
        self.add("127.0.0.1");
        self.add("[::1]");
    }

    fn add_machine_hostname(
        &mut self,
        bind_addr: IpAddr,
        resolve: impl FnOnce(&str, u16) -> Vec<IpAddr>,
    ) {
        let Ok(name) = hostname::get() else { return };
        let Some(name_str) = name.to_str() else {
            return;
        };

        self.add_hostname(name_str, bind_addr, resolve);
    }

    /// Allows the machine's hostname, and the IPs it resolves to, as `Host`
    /// values, but only for a bind reachable at those IPs.
    ///
    /// A loopback bind gets neither; local browsers use `localhost` or
    /// `127.0.0.1`. Use `--allowed-host` to add the name.
    fn add_hostname(
        &mut self,
        hostname: &str,
        bind_addr: IpAddr,
        resolve: impl FnOnce(&str, u16) -> Vec<IpAddr>,
    ) {
        if !hostname_ips_are_reachable(bind_addr) {
            return;
        }
        self.add(hostname);
        for ip in resolve(hostname, self.port) {
            self.add(&ip.to_string());
        }
    }

    fn build(self) -> HashSet<String> {
        self.hosts
    }
}

async fn serve_client_api_in_impl(
    config: WebsocketApiConfig,
    pre_bound: Option<std::net::TcpListener>,
) -> std::io::Result<(HttpClientApi, WebSocketProxy)> {
    let ws_socket = (config.address, config.port).into();

    // Collects the AbortHandles of every detached task this function spawns
    // (token cleanup + the `axum::serve` server socket(s)) so they are torn
    // down when the returned `WebSocketProxy` is dropped. The proxy is one of
    // the node's `BoxedClient`s, so aborting the node's client-events task on
    // shutdown drops the proxy and, with it, these server tasks — releasing the
    // bound ports instead of leaving a stale server answering requests meant
    // for a restarted node. See issue #4401.
    let mut server_aborts = crate::util::AbortOnDrop::new();

    // Create a shared origin_contracts map with token expiration support
    let origin_contracts: OriginContractMap = Arc::new(crate::util::compact_dashmap());

    // Spawn background task to clean up expired tokens
    server_aborts.push(spawn_token_cleanup_task(
        origin_contracts.clone(),
        config.token_ttl_seconds,
        config.token_cleanup_interval_seconds,
    ));

    // Pass the shared map to both the HTTP client API and WebSocketProxy
    let (gw, gw_router) = HttpClientApi::as_router_with_origin_contracts(
        &ws_socket,
        origin_contracts.clone(),
        crate::contract::user_input::pending_prompts(),
        config.webapp_cache_dir.clone(),
    );
    let (ws_proxy, ws_router) =
        WebSocketProxy::create_router_with_origin_contracts(gw_router, origin_contracts);

    let mut allowed_hosts = AllowedHosts::new(build_allowed_hosts(
        config.address,
        config.port,
        &config.allowed_hosts,
    ));
    tracing::info!(?allowed_hosts, "WebSocket Host header allowlist built");
    let custom_domains = build_custom_domains(
        &config.custom_domain_targets,
        config.hosted_mode,
        &allowed_hosts,
        &config.secrets_dir,
    );
    if let Some(custom) = &custom_domains {
        allowed_hosts = allowed_hosts.with_custom_domains(custom.clone());
    }

    let allowed_source_cidrs = AllowedSourceCidrs(Arc::new(config.allowed_source_cidrs.clone()));
    // Log each range on its own line so ops journald/grep output stays
    // legible. `warn!` because granting non-private access to a fully-
    // privileged API is a posture change the operator should see on every
    // boot, not a silent tweak buried in info.
    for cidr in allowed_source_cidrs.0.iter() {
        tracing::warn!(
            %cidr,
            "Local API source CIDR enabled: ensure this range is fully under \
             your control. Anything reachable in it can access contract \
             state and keys."
        );
    }

    // When bound to a non-loopback address, reject connections from non-private
    // source IPs. Users may extend the allowlist with --allowed-source-cidrs
    // (e.g. for a Tailscale tailnet range).
    let hosted_mode = HostedMode(config.hosted_mode);
    if hosted_mode.0 {
        // Posture change the operator should see on every boot: hosted mode
        // lets untrusted connections claim per-user secret namespaces via the
        // `userToken` parameter. warn! (not info!) so it stands out in logs.
        tracing::warn!(
            "Hosted mode ENABLED: WebSocket connections presenting a `userToken` \
             get a per-user delegate-secret namespace. Only run this on a node \
             intended as a shared public proxy."
        );
    }

    // Per-user operation + export rate limiter (#4561, P5 of #4381). Built once
    // here (the only place the operator config is in scope) and injected as an
    // `Extension` on BOTH the WS path (`process_client_request` consults it for
    // contract ops) and the HTTP export handler (per-user export throttle). The
    // SAME `Arc` is shared across every connection, so one user's many
    // connections share their bucket; nodes don't collide because each node
    // owns its own router Extension. Op rate limiting only ever fires for a
    // connection that derives a `UserSecretContext` (hosted mode), so the
    // single-user / non-hosted path is never throttled even though the
    // Extension is present.
    let op_rate_limiter = crate::client_events::user_op_rate_limit::UserOpRateLimitConfig {
        op_rate: config.per_user_op_rate_limit,
        op_burst: config.per_user_op_burst,
        export_min_interval_secs: config.per_user_export_min_interval_secs,
    }
    .build();
    if hosted_mode.0 && op_rate_limiter.op_limiting_enabled() {
        tracing::info!(
            op_rate = config.per_user_op_rate_limit,
            op_burst = config.per_user_op_burst,
            export_min_interval_secs = config.per_user_export_min_interval_secs,
            "Hosted per-user operation rate limiting enabled"
        );
    }

    // Per-user last-activity marker root (#4561, P5 of #4381, inactive-user
    // TTL). Injected as an `Extension` so the WS hook can stamp
    // `<secrets_dir>/users/<user_id>/.last_seen` on connect + each request,
    // keeping the activity record the reclaim sweep reads up to date. An empty
    // path (the standalone/test composition default) disables stamping; only
    // the real node serve path carries a resolved `secrets_dir`. Stamping is
    // ALSO gated on `user_context.is_some()` in the hook, so a non-hosted
    // connection never writes a marker even if a path is present.
    let activity_secrets_dir = ActivitySecretsDir(Arc::new(config.secrets_dir.clone()));

    // Native app grants (#5264): the WebSocket routes need the same state the
    // HTTP grant routes use, to resolve a grant token on upgrade and to be
    // closed on revocation. The gw router has it already; this outer layer
    // covers the WebSocket routes merged on top of it.
    let ws_router = ws_router.layer(Extension(gw.app_grants()));

    let router = ws_router
        .layer(Extension(hosted_mode))
        .layer(Extension(op_rate_limiter))
        .layer(Extension(activity_secrets_dir))
        .layer(Extension(allowed_hosts));
    // Active-user cap (#5773): installed only on a hosted node with the cap
    // on. Absent, the shell is always served and every connection admitted,
    // which is the single-user node's behaviour.
    let router =
        match client_api::hosted_admission::for_node(hosted_mode.0, config.hosted_max_active_users)
        {
            Some(admission) => {
                tracing::info!(
                    max_active_users = config.hosted_max_active_users,
                    "Hosted active-user cap enabled: new visitors past it get the busy page"
                );
                router.layer(Extension(admission))
            }
            None => {
                if config.hosted_max_active_users > 0 {
                    tracing::warn!(
                        max_active_users = config.hosted_max_active_users,
                        "hosted-max-active-users is set but this node is not in hosted mode, \
                         so it has no effect"
                    );
                }
                router
            }
        };
    // Present only when the identity handoff is configured and valid; the
    // handoff page and the shell read it tolerantly (absent = off).
    let identity_handoff = identity_handoff::build(
        config.identity_handoff_source.as_deref(),
        &config.identity_handoff_origins,
        config.hosted_mode,
    );
    let router = match identity_handoff {
        Some(handoff) => router.layer(Extension(handoff)),
        None => router,
    };
    // Custom domains wrap the router so their host-based rewrite runs before
    // route matching, which an ordinary `.layer` cannot do. The source filter
    // and the trace layer go on OUTSIDE that wrapper, so they still see every
    // request first, custom host or not.
    let router = match custom_domains {
        Some(custom) => custom_domains::wrap_router(router, custom),
        None => router,
    };
    let router = apply_outer_layers(router, !config.address.is_loopback(), allowed_source_cidrs);

    serve_dual_stack(ws_socket, router, pre_bound, &mut server_aborts).await?;

    // Hand ownership of the server tasks' abort guard to the proxy so they are
    // torn down when the proxy is dropped on node shutdown (issue #4401).
    let ws_proxy = ws_proxy.with_server_aborts(server_aborts);
    Ok((gw, ws_proxy))
}

/// The layers that must see every request before anything else: the source
/// filter (non-loopback binds only), the source-CIDR extension it and
/// `connection_info` read, and request tracing.
///
/// Layer ordering matters: axum executes layers bottom-to-top per
/// `Router::layer` docs, so the LAST `.layer(..)` call is the OUTERMOST and
/// runs first in request flow. `private_network_filter` uses an
/// `Extension<AllowedSourceCidrs>` extractor, so that Extension layer must be
/// applied AFTER the `from_fn` layer here — otherwise the extension is
/// injected after the filter runs and every request 500s because the
/// extractor finds nothing. Docker NAT tests caught this (see regression in
/// this module's `tests` submodule, `middleware_has_extension_injected`).
///
/// `connection_info` (inside the WebSocket router) also extracts
/// `Extension<AllowedSourceCidrs>` for the Host-header CIDR check, so loopback
/// binds still inject an (empty) one; missing it would 500 every WS upgrade.
pub(crate) fn apply_outer_layers(
    router: axum::Router,
    needs_lan_filter: bool,
    allowed_source_cidrs: AllowedSourceCidrs,
) -> axum::Router {
    let router = if needs_lan_filter {
        router.layer(axum::middleware::from_fn(private_network_filter))
    } else {
        router
    };
    router
        .layer(Extension(allowed_source_cidrs))
        .layer(TraceLayer::new_for_http().make_span_with(client_api::app_grants::make_request_span))
}

/// Build the custom-domain resolver when `custom-domain-targets` is set.
/// `None` (feature off) when it is empty, and also when hosted mode is off,
/// the targets are invalid or the system DNS configuration cannot be read:
/// refusing every custom domain is the safe failure, and it is logged at
/// `error!`.
///
/// Hosted mode is required because the security model assumes it: each
/// custom domain is its own browser origin with its own per-user secret
/// namespace. Without hosted mode every origin shares the node's one
/// identity, so a domain owner (or a DNS rebinding) could act as the node's
/// user.
///
/// `secrets_dir` is where hosted-mode state lives; the approved certificate
/// names are kept there. Empty (test composition) keeps them in memory only.
fn build_custom_domains(
    targets: &[String],
    hosted_mode: bool,
    allowed_hosts: &AllowedHosts,
    secrets_dir: &std::path::Path,
) -> Option<Arc<custom_domains::CustomDomains>> {
    if targets.is_empty() {
        return None;
    }
    if !hosted_mode {
        tracing::error!(
            targets = ?targets,
            "Custom domains DISABLED: custom-domain-targets requires hosted mode"
        );
        return None;
    }
    let dns: Arc<dyn custom_domains::DnsResolver> = match custom_domains_test_dns() {
        Some(dns) => dns,
        None => match custom_domains::HickoryDns::from_system_config() {
            Ok(dns) => Arc::new(dns),
            Err(e) => {
                tracing::error!(error = %e, "Custom domains DISABLED: no DNS resolver");
                return None;
            }
        },
    };
    match custom_domains::CustomDomains::new(targets, allowed_hosts.static_hosts().clone(), dns) {
        Ok(custom) => {
            let custom = if secrets_dir.as_os_str().is_empty() {
                custom
            } else {
                custom
                    .with_approved_names_file(secrets_dir.join(custom_domains::APPROVED_NAMES_FILE))
            };
            if !custom
                .targets()
                .first()
                .is_some_and(|t| allowed_hosts.static_hosts().contains(t))
            {
                // Not fatal: the verification page and cross-contract links are
                // served for the targets anyway (see `is_own_host`), but the
                // public host's own requests are refused by the Host checks.
                tracing::error!(
                    target_host = ?custom.targets().first(),
                    "Custom domains: the first custom-domain-target is not an allowed \
                     host, so the node's own pages refuse requests for it; add it \
                     with --allowed-host"
                );
            }
            tracing::warn!(
                targets = ?custom.targets(),
                "Custom domains ENABLED: any hostname whose `_freenet` TXT record \
                 names a contract and that resolves to a target address is served \
                 that contract"
            );
            Some(Arc::new(custom))
        }
        Err(e) => {
            tracing::error!(error = %e, "Custom domains DISABLED: invalid configuration");
            None
        }
    }
}

/// The browser tests' static DNS, when one is installed. Only debug builds
/// with the `testing` feature can have one.
#[cfg(all(debug_assertions, feature = "testing"))]
fn custom_domains_test_dns() -> Option<Arc<dyn custom_domains::DnsResolver>> {
    let dns = custom_domains::test_dns::installed()?;
    tracing::warn!("Custom domains: using the TEST DNS installed by the test harness");
    Some(dns)
}

#[cfg(not(all(debug_assertions, feature = "testing")))]
fn custom_domains_test_dns() -> Option<Arc<dyn custom_domains::DnsResolver>> {
    None
}

/// Serve `router` on `primary`, and (when `primary` is a wildcard/loopback
/// address whose bind we own) also on a companion socket in the other IP
/// family (see [`companion_bind_addr`]). This is what makes the client API
/// reachable over both `127.0.0.1` and `::1`/`localhost` on every OS (#4330).
///
/// A caller-provided `pre_bound` listener is used as-is, with no companion: the
/// caller chose that exact socket. Binding the primary is always fatal.
/// For the companion socket, `AddrInUse` is also fatal (another process holds
/// this port on the other IP family, so continuing would silently break
/// `http://127.0.0.1:<port>/` or `http://[::1]:<port>/`); the primary listener
/// is dropped synchronously before returning the error. Other companion bind
/// errors (such as `EAFNOSUPPORT` or `EADDRNOTAVAIL` when IPv6 or IPv4 is
/// disabled on the host) remain best-effort so the node still serves on the
/// primary family.
async fn serve_dual_stack(
    primary: SocketAddr,
    router: axum::Router,
    pre_bound: Option<std::net::TcpListener>,
    aborts: &mut crate::util::AbortOnDrop,
) -> std::io::Result<()> {
    let companion = if pre_bound.is_none() {
        companion_bind_addr(primary.ip()).map(|ip| SocketAddr::from((ip, primary.port())))
    } else {
        None
    };
    let primary_listener = bind_tcp_listener(primary, pre_bound)?;
    match companion {
        Some(companion) => match bind_tcp_listener(companion, None) {
            Ok(companion_listener) => {
                aborts.push(spawn_http_server(primary, primary_listener, router.clone()));
                aborts.push(spawn_http_server(companion, companion_listener, router));
            }
            Err(e) if is_port_conflict_io_error(&e) => {
                drop(primary_listener);
                return Err(e);
            }
            Err(e) => {
                tracing::warn!(
                    %companion,
                    primary = %primary,
                    error = %e,
                    "Could not bind companion {} listener for the client API; \
                     continuing with the primary listener only",
                    if companion.is_ipv4() { "IPv4" } else { "IPv6" },
                );
                aborts.push(spawn_http_server(primary, primary_listener, router));
            }
        },
        None => {
            aborts.push(spawn_http_server(primary, primary_listener, router));
        }
    }
    Ok(())
}

/// Middleware that rejects requests from non-private IP addresses unless the
/// source IP matches an operator-supplied CIDR in [`AllowedSourceCidrs`].
async fn private_network_filter(
    connect_info: axum::extract::ConnectInfo<SocketAddr>,
    Extension(allowed_source_cidrs): Extension<AllowedSourceCidrs>,
    req: axum::http::Request<axum::body::Body>,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let ip = connect_info.0.ip();
    if !is_source_allowed(ip, &allowed_source_cidrs) {
        tracing::warn!(
            remote_ip = %ip,
            "Rejected connection from non-private IP"
        );
        return (
            axum::http::StatusCode::FORBIDDEN,
            "Only local network connections are allowed",
        )
            .into_response();
    }
    next.run(req).await
}

/// Removes authentication tokens from `origin_contracts` whose `last_accessed`
/// age at `now` is at least `token_ttl`. Returns the exact number of removed
/// entries. Safe under concurrent insertions: uses `saturating_duration_since`
/// (an entry inserted concurrently after `now` was sampled has elapsed `0`) and
/// counts removals inside `retain` rather than subtracting map lengths.
fn cleanup_expired_origin_contracts(
    origin_contracts: &OriginContractMap,
    token_ttl: Duration,
    now: Instant,
) -> usize {
    let mut removed_count = 0usize;
    origin_contracts.retain(|token, origin| {
        let elapsed = now.saturating_duration_since(origin.last_accessed);
        let should_keep = elapsed < token_ttl;

        if !should_keep {
            removed_count += 1;
            tracing::info!(
                ?token,
                contract_id = ?origin.contract_id,
                client_id = ?origin.client_id,
                elapsed_hours = elapsed.as_secs() / 3600,
                "Removing expired authentication token"
            );
        }

        should_keep
    });
    removed_count
}

/// Upper bound on `token_cleanup_interval_seconds` (1 year) so an extreme
/// misconfiguration like `u64::MAX` cannot overflow `Instant + Duration`
/// inside `tokio::time::interval`.
const MAX_TOKEN_CLEANUP_INTERVAL_SECS: u64 = 365 * 24 * 3600;

/// Spawns a background task that periodically removes expired authentication tokens.
///
/// Tokens that haven't been used for the specified TTL duration will be removed from the map.
/// This prevents memory leaks and ensures old tokens don't remain valid indefinitely.
///
/// # Arguments
/// * `origin_contracts` - The shared map of authentication tokens
/// * `token_ttl_seconds` - How long tokens remain valid without activity (in seconds)
/// * `cleanup_interval_seconds` - How often to run the cleanup task (in seconds; clamped to `1..=1 year`)
fn spawn_token_cleanup_task(
    origin_contracts: OriginContractMap,
    token_ttl_seconds: u64,
    cleanup_interval_seconds: u64,
) -> tokio::task::AbortHandle {
    let token_ttl = Duration::from_secs(token_ttl_seconds);
    let effective_interval_secs = if cleanup_interval_seconds == 0 {
        tracing::warn!("token_cleanup_interval_seconds was 0; clamping to 1 second");
        1
    } else if cleanup_interval_seconds > MAX_TOKEN_CLEANUP_INTERVAL_SECS {
        tracing::warn!(
            configured = cleanup_interval_seconds,
            clamped = MAX_TOKEN_CLEANUP_INTERVAL_SECS,
            "token_cleanup_interval_seconds exceeded maximum; clamping to 1 year"
        );
        MAX_TOKEN_CLEANUP_INTERVAL_SECS
    } else {
        cleanup_interval_seconds
    };
    let cleanup_interval = Duration::from_secs(effective_interval_secs);

    GlobalExecutor::spawn(async move {
        let mut interval = tokio::time::interval(cleanup_interval);
        interval.tick().await; // Skip the first immediate tick

        loop {
            interval.tick().await;

            let now = Instant::now();
            let removed_count = cleanup_expired_origin_contracts(&origin_contracts, token_ttl, now);
            if removed_count > 0 {
                tracing::debug!(
                    removed_count,
                    remaining_count = origin_contracts.len(),
                    "Token cleanup completed"
                );
            }
        }
    })
    .abort_handle()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, Ipv6Addr};

    /// Custom domains assume hosted mode's per-origin user namespaces, so
    /// targets without hosted mode leave the feature off (fail closed).
    #[tokio::test]
    async fn custom_domains_require_hosted_mode() {
        let allowed = AllowedHosts::new(build_allowed_hosts(
            Ipv4Addr::LOCALHOST.into(),
            7530,
            &["try.freenet.org".to_string()],
        ));
        let targets = ["try.freenet.org".to_string()];
        assert!(
            build_custom_domains(&targets, false, &allowed, std::path::Path::new("")).is_none()
        );
        assert!(build_custom_domains(&[], true, &allowed, std::path::Path::new("")).is_none());
        // The same configuration with hosted mode on starts the feature,
        // where the machine has a usable DNS configuration.
        if custom_domains::HickoryDns::from_system_config().is_ok() {
            assert!(
                build_custom_domains(&targets, true, &allowed, std::path::Path::new("")).is_some()
            );
        }
    }

    #[test]
    fn test_is_private_ip_v4() {
        // Loopback
        assert!(is_private_ip(&IpAddr::V4(Ipv4Addr::LOCALHOST)));
        assert!(is_private_ip(&IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2))));

        // RFC 1918
        assert!(is_private_ip(&IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1))));
        assert!(is_private_ip(&IpAddr::V4(Ipv4Addr::new(172, 16, 0, 1))));
        assert!(is_private_ip(&IpAddr::V4(Ipv4Addr::new(172, 31, 255, 255))));
        assert!(is_private_ip(&IpAddr::V4(Ipv4Addr::new(192, 168, 1, 2))));

        // Link-local
        assert!(is_private_ip(&IpAddr::V4(Ipv4Addr::new(169, 254, 1, 1))));

        // Unspecified (bind address)
        assert!(is_private_ip(&IpAddr::V4(Ipv4Addr::UNSPECIFIED)));

        // Public IPs — must be rejected
        assert!(!is_private_ip(&IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8))));
        assert!(!is_private_ip(&IpAddr::V4(Ipv4Addr::new(1, 1, 1, 1))));
        assert!(!is_private_ip(&IpAddr::V4(Ipv4Addr::new(172, 32, 0, 1))));
        assert!(!is_private_ip(&IpAddr::V4(Ipv4Addr::new(192, 169, 0, 1))));
    }

    #[test]
    fn test_is_private_ip_v6() {
        // Loopback
        assert!(is_private_ip(&IpAddr::V6(Ipv6Addr::LOCALHOST)));

        // Unspecified
        assert!(is_private_ip(&IpAddr::V6(Ipv6Addr::UNSPECIFIED)));

        // Link-local (fe80::/10)
        assert!(is_private_ip(&IpAddr::V6(Ipv6Addr::new(
            0xfe80, 0, 0, 0, 0, 0, 0, 1
        ))));
        assert!(is_private_ip(&IpAddr::V6(Ipv6Addr::new(
            0xfebf, 0xffff, 0, 0, 0, 0, 0, 1
        ))));
        // fe40:: is NOT link-local
        assert!(!is_private_ip(&IpAddr::V6(Ipv6Addr::new(
            0xfe40, 0, 0, 0, 0, 0, 0, 1
        ))));

        // ULA (fc00::/7 — includes fd00::/8)
        assert!(is_private_ip(&IpAddr::V6(Ipv6Addr::new(
            0xfd00, 0, 0, 0, 0, 0, 0, 1
        ))));
        assert!(is_private_ip(&IpAddr::V6(Ipv6Addr::new(
            0xfc00, 0, 0, 0, 0, 0, 0, 1
        ))));
        assert!(is_private_ip(&IpAddr::V6(Ipv6Addr::new(
            0xfdff, 0xffff, 0, 0, 0, 0, 0, 1
        ))));

        // Public IPv6 — must be rejected
        assert!(!is_private_ip(&IpAddr::V6(Ipv6Addr::new(
            0x2001, 0xdb8, 0, 0, 0, 0, 0, 1
        ))));
        assert!(!is_private_ip(&IpAddr::V6(Ipv6Addr::new(
            0x2607, 0xf8b0, 0, 0, 0, 0, 0, 1
        ))));

        // IPv4-mapped IPv6 addresses (::ffff:x.x.x.x) — appear when IPv4 clients
        // connect to dual-stack sockets. Must delegate to IPv4 private checks.
        assert!(is_private_ip(
            &"::ffff:127.0.0.1".parse::<IpAddr>().unwrap()
        )); // loopback
        assert!(is_private_ip(&"::ffff:10.0.0.1".parse::<IpAddr>().unwrap())); // RFC 1918
        assert!(is_private_ip(
            &"::ffff:192.168.1.1".parse::<IpAddr>().unwrap()
        )); // RFC 1918
        assert!(!is_private_ip(&"::ffff:8.8.8.8".parse::<IpAddr>().unwrap())); // public
    }

    #[test]
    fn test_build_allowed_hosts_always_includes_localhost() {
        let hosts = build_allowed_hosts(IpAddr::V4(Ipv4Addr::LOCALHOST), 7509, &[]);
        assert!(hosts.contains("localhost"));
        assert!(hosts.contains("localhost:7509"));
        assert!(hosts.contains("127.0.0.1"));
        assert!(hosts.contains("127.0.0.1:7509"));
        assert!(hosts.contains("[::1]"));
        assert!(hosts.contains("[::1]:7509"));
    }

    #[test]
    fn test_build_allowed_hosts_includes_machine_hostname() {
        let hosts = build_allowed_hosts(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 7509, &[]);
        if let Ok(name) = hostname::get() {
            if let Some(name_str) = name.to_str() {
                assert!(hosts.contains(&name_str.to_lowercase()));
            }
        }
    }

    #[test]
    fn hostname_ips_are_only_resolved_for_a_bind_reachable_at_them() {
        for loopback in [
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2)),
            IpAddr::V6(std::net::Ipv6Addr::LOCALHOST),
            // IPv4-mapped loopback.
            IpAddr::V6(Ipv4Addr::LOCALHOST.to_ipv6_mapped()),
        ] {
            assert!(!hostname_ips_are_reachable(loopback), "{loopback}");
        }
        for reachable in [
            IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            IpAddr::V6(std::net::Ipv6Addr::UNSPECIFIED),
            IpAddr::V4(Ipv4Addr::new(192, 168, 1, 2)),
            IpAddr::V6(Ipv4Addr::new(192, 168, 1, 2).to_ipv6_mapped()),
        ] {
            assert!(hostname_ips_are_reachable(reachable), "{reachable}");
        }
    }

    #[test]
    fn a_mapped_loopback_bind_does_not_allow_the_machine_hostname() {
        let mut hosts = HostAllowlistBuilder::new(7509);
        hosts.add_hostname(
            "myhost",
            IpAddr::V6(Ipv4Addr::LOCALHOST.to_ipv6_mapped()),
            |_, _| panic!("a loopback bind must not resolve the hostname"),
        );
        let hosts = hosts.build();
        assert!(!hosts.contains("myhost"));
        assert!(!hosts.contains("myhost:7509"));
    }

    #[test]
    fn a_loopback_bind_does_not_look_up_the_machine_hostname() {
        // The guard is what keeps a slow resolver from delaying the API.
        let mut hosts = HostAllowlistBuilder::new(7509);
        hosts.add_hostname("myhost", IpAddr::V4(Ipv4Addr::LOCALHOST), |_, _| {
            panic!("a loopback bind must not resolve the hostname")
        });
        let hosts = hosts.build();
        assert!(!hosts.contains("myhost"));
        assert!(!hosts.contains("myhost:7509"));
    }

    #[test]
    fn the_allowlist_passes_the_real_bind_address_to_the_hostname_check() {
        // Through the same function production uses, so that passing the wrong
        // address, or dropping the guard's input, fails here.
        let hosts = build_allowed_hosts_with(IpAddr::V4(Ipv4Addr::LOCALHOST), 7509, &[], |_, _| {
            panic!("a loopback bind must not resolve the hostname")
        });
        assert!(hosts.contains("localhost"));
    }

    #[test]
    fn the_allowlist_resolves_the_hostname_for_a_wildcard_bind() {
        // The other direction: LAN clients of a wildcard bind need these IPs.
        if hostname::get().is_err() {
            return;
        }
        let hosts =
            build_allowed_hosts_with(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 7509, &[], |_, _| {
                vec![IpAddr::V4(Ipv4Addr::new(192, 168, 1, 2))]
            });
        assert!(hosts.contains("192.168.1.2"));
    }

    #[test]
    fn a_wildcard_bind_allows_the_machine_hostnames_ips() {
        let lan_ip = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 2));
        let mut hosts = HostAllowlistBuilder::new(7509);
        hosts.add_hostname("myhost", IpAddr::V4(Ipv4Addr::UNSPECIFIED), |name, port| {
            assert_eq!((name, port), ("myhost", 7509));
            vec![lan_ip]
        });
        let hosts = hosts.build();
        assert!(hosts.contains("myhost"));
        assert!(hosts.contains("192.168.1.2"));
        assert!(hosts.contains("192.168.1.2:7509"));
    }

    #[test]
    fn a_loopback_bind_does_not_allow_the_machine_hostname() {
        // Through the production builder with the real hostname: a loopback
        // bind allows only the loopback names.
        let hosts = build_allowed_hosts(IpAddr::V4(Ipv4Addr::LOCALHOST), 7509, &[]);
        if let Ok(name) = hostname::get() {
            if let Some(name_str) = name.to_str() {
                let name = name_str.to_lowercase();
                if !matches!(name.as_str(), "localhost" | "127.0.0.1" | "[::1]") {
                    assert!(!hosts.contains(&name), "{name}");
                    assert!(!hosts.contains(&format!("{name}:7509")), "{name}");
                }
            }
        }
    }

    /// The allowlist on a loopback bind excludes the hostname for every
    /// consumer: the shell's Host check and the WebSocket / permission
    /// Origin check.
    #[test]
    fn a_loopback_bind_allowlist_excludes_the_hostname() {
        let mut builder = HostAllowlistBuilder::new(7509);
        builder.add_localhost();
        builder.add_hostname(
            "foo-macbook.local",
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            |_, _| panic!("a loopback bind must not resolve the hostname"),
        );
        let hosts = builder.build();
        let cidrs = AllowedSourceCidrs::default();
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            axum::http::header::HOST,
            "foo-macbook.local:7509".parse().unwrap(),
        );
        let hosts: AllowedHosts = crate::server::AllowedHosts::from(hosts);
        assert!(!crate::client_events::websocket::is_host_acceptable(
            &headers, &hosts, &cidrs
        ));
        assert!(!crate::server::client_api::is_origin_trusted(
            &headers,
            "http://foo-macbook.local:7509",
            Some(&hosts),
            Some(&cidrs),
        ));

        // Control: on a wildcard bind (LAN-reachable by design) the name is
        // allowed, so the refusal above comes from the bind check.
        let mut builder = HostAllowlistBuilder::new(7509);
        builder.add_hostname(
            "foo-macbook.local",
            IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            |_, _| vec![],
        );
        let hosts = AllowedHosts::from(builder.build());
        assert!(crate::client_events::websocket::is_host_acceptable(
            &headers, &hosts, &cidrs
        ));
    }

    #[test]
    fn test_build_allowed_hosts_custom_hostname() {
        let hosts = build_allowed_hosts(
            IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            7509,
            &["mynode.example.com".to_string()],
        );
        assert!(hosts.contains("mynode.example.com"));
        assert!(hosts.contains("mynode.example.com:7509"));
        assert!(hosts.contains("localhost"));
    }

    #[test]
    fn test_build_allowed_hosts_specific_bind_addr() {
        let hosts = build_allowed_hosts(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 50)), 7509, &[]);
        assert!(hosts.contains("192.168.1.50"));
        assert!(hosts.contains("192.168.1.50:7509"));
        assert!(hosts.contains("localhost"));
    }

    #[test]
    fn test_build_allowed_hosts_excludes_unspecified() {
        let hosts = build_allowed_hosts(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 7509, &[]);
        assert!(!hosts.contains("0.0.0.0"));
        assert!(!hosts.contains("0.0.0.0:7509"));
    }

    fn cidrs(list: &[&str]) -> AllowedSourceCidrs {
        AllowedSourceCidrs(Arc::new(list.iter().map(|s| s.parse().unwrap()).collect()))
    }

    /// Regression test for a layer-ordering bug that was only caught by the
    /// Docker NAT CI job: axum executes `.layer(..)` calls bottom-to-top, so
    /// the LAST `.layer(..)` call is the OUTERMOST and runs FIRST. If
    /// `Extension(AllowedSourceCidrs)` is applied before `from_fn(filter)`
    /// in the builder chain, the filter's `Extension<AllowedSourceCidrs>`
    /// extractor runs before the extension is injected and every request
    /// 500s — silently breaking every HTTP client including the in-test
    /// connectivity probe. The test below builds the exact layer stack from
    /// `serve_client_api_in_impl` and drives it with a synthetic request
    /// from both an allowlisted source and a public one; if someone
    /// reorders the layers again, the allowlisted request will stop
    /// returning 200 and this test fails.
    #[tokio::test]
    async fn middleware_layer_stack_allows_configured_source() {
        use axum::{Router, routing::get};
        use tower::ServiceExt;

        async fn handler() -> &'static str {
            "ok"
        }

        let allowed = cidrs(&["100.64.0.0/10"]);
        let app: Router = Router::new()
            .route("/", get(handler))
            .layer(axum::middleware::from_fn(private_network_filter))
            .layer(Extension(allowed));

        // A request with a ConnectInfo from inside the allowlist must
        // pass through the middleware and reach the handler.
        let req = axum::http::Request::builder()
            .uri("/")
            .extension(axum::extract::ConnectInfo(SocketAddr::from((
                [100, 64, 0, 1],
                12345,
            ))))
            .body(axum::body::Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(
            resp.status(),
            axum::http::StatusCode::OK,
            "allowlisted CGNAT source must reach the handler; \
             500 here means the middleware failed to extract the Extension \
             (check layer ordering in serve_client_api_in_impl)"
        );

        // Public source outside the allowlist must be rejected with 403.
        let req = axum::http::Request::builder()
            .uri("/")
            .extension(axum::extract::ConnectInfo(SocketAddr::from((
                [8, 8, 8, 8],
                12345,
            ))))
            .body(axum::body::Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), axum::http::StatusCode::FORBIDDEN);

        // Loopback with empty allowlist (separate router) must still pass
        // via the private-IP branch — the OR composition guard.
        let empty_app: Router = Router::new()
            .route("/", get(handler))
            .layer(axum::middleware::from_fn(private_network_filter))
            .layer(Extension(AllowedSourceCidrs::default()));
        let req = axum::http::Request::builder()
            .uri("/")
            .extension(axum::extract::ConnectInfo(SocketAddr::from((
                [127, 0, 0, 1],
                12345,
            ))))
            .body(axum::body::Body::empty())
            .unwrap();
        let resp = empty_app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), axum::http::StatusCode::OK);
    }

    #[test]
    fn allowed_source_cidrs_empty_rejects_public() {
        let allow = AllowedSourceCidrs::default();
        assert!(!allow.contains_ip(&IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8))));
        // Empty list means default-deny. Private IPs still pass via is_private_ip
        // at the call site, so we only assert the CIDR layer here.
        assert!(!allow.contains_ip(&IpAddr::V4(Ipv4Addr::LOCALHOST)));
    }

    #[test]
    fn allowed_source_cidrs_tailscale_cgnat() {
        let allow = cidrs(&["100.64.0.0/10"]);
        // Tailscale tailnet IPs
        assert!(allow.contains_ip(&IpAddr::V4(Ipv4Addr::new(100, 64, 0, 1))));
        assert!(allow.contains_ip(&IpAddr::V4(Ipv4Addr::new(100, 100, 50, 1))));
        assert!(allow.contains_ip(&IpAddr::V4(Ipv4Addr::new(100, 127, 255, 254))));
        // Outside CGNAT
        assert!(!allow.contains_ip(&IpAddr::V4(Ipv4Addr::new(100, 128, 0, 1))));
        assert!(!allow.contains_ip(&IpAddr::V4(Ipv4Addr::new(100, 63, 255, 255))));
        assert!(!allow.contains_ip(&IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8))));
    }

    #[test]
    fn allowed_source_cidrs_narrow_tailnet() {
        // A user pinning to their assigned tailnet subnet only
        let allow = cidrs(&["100.64.1.0/24"]);
        assert!(allow.contains_ip(&IpAddr::V4(Ipv4Addr::new(100, 64, 1, 5))));
        assert!(!allow.contains_ip(&IpAddr::V4(Ipv4Addr::new(100, 64, 2, 5))));
    }

    #[test]
    fn allowed_source_cidrs_ipv6() {
        let allow = cidrs(&["fd7a:115c:a1e0::/48"]);
        assert!(allow.contains_ip(&IpAddr::V6(Ipv6Addr::new(
            0xfd7a, 0x115c, 0xa1e0, 0, 0, 0, 0, 1
        ))));
        assert!(!allow.contains_ip(&IpAddr::V6(Ipv6Addr::new(
            0xfd7a, 0x115c, 0xa1e1, 0, 0, 0, 0, 1
        ))));
    }

    // Middleware decision tests: exercise the full boolean composition of
    // `is_source_allowed`, not just `AllowedSourceCidrs::contains`. An
    // inverted operator in the middleware would still pass the bare
    // `contains` tests above, so these are the regression guards that
    // actually prevent a security bypass.

    #[test]
    fn is_source_allowed_accepts_private_with_empty_allowlist() {
        let empty = AllowedSourceCidrs::default();
        assert!(is_source_allowed(IpAddr::V4(Ipv4Addr::LOCALHOST), &empty));
        assert!(is_source_allowed(
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)),
            &empty
        ));
        assert!(is_source_allowed(
            IpAddr::V4(Ipv4Addr::new(192, 168, 1, 5)),
            &empty
        ));
        assert!(is_source_allowed(IpAddr::V6(Ipv6Addr::LOCALHOST), &empty));
    }

    #[test]
    fn is_source_allowed_rejects_public_with_empty_allowlist() {
        let empty = AllowedSourceCidrs::default();
        assert!(!is_source_allowed(
            IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8)),
            &empty
        ));
        assert!(!is_source_allowed(
            IpAddr::V4(Ipv4Addr::new(100, 64, 0, 1)),
            &empty
        ));
        assert!(!is_source_allowed(
            IpAddr::V4(Ipv4Addr::new(203, 0, 113, 42)),
            &empty
        ));
    }

    #[test]
    fn is_source_allowed_accepts_configured_tailscale_range() {
        let tailnet = cidrs(&["100.64.0.0/10"]);
        assert!(is_source_allowed(
            IpAddr::V4(Ipv4Addr::new(100, 64, 0, 1)),
            &tailnet
        ));
        assert!(is_source_allowed(
            IpAddr::V4(Ipv4Addr::new(100, 127, 0, 1)),
            &tailnet
        ));
        // Outside the tailnet range, not private: must still reject.
        assert!(!is_source_allowed(
            IpAddr::V4(Ipv4Addr::new(100, 128, 0, 1)),
            &tailnet
        ));
        assert!(!is_source_allowed(
            IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8)),
            &tailnet
        ));
        // Private IPs still pass alongside the CIDR.
        assert!(is_source_allowed(
            IpAddr::V4(Ipv4Addr::new(192, 168, 1, 5)),
            &tailnet
        ));
    }

    #[test]
    fn is_source_allowed_normalizes_ipv4_mapped_ipv6_for_cidr_match() {
        // An IPv4 client arriving on a dual-stack socket presents as
        // ::ffff:a.b.c.d. Operators expect their v4 CIDRs to still match.
        let tailnet = cidrs(&["100.64.0.0/10"]);
        let mapped = IpAddr::V6(Ipv4Addr::new(100, 64, 0, 1).to_ipv6_mapped());
        assert!(is_source_allowed(mapped, &tailnet));

        // And the same normalization must NOT accidentally promote a
        // public mapped v4 into the private set: ::ffff:8.8.8.8 stays
        // rejected with an empty allowlist, and public with an unrelated
        // allowlist.
        let public_mapped = IpAddr::V6(Ipv4Addr::new(8, 8, 8, 8).to_ipv6_mapped());
        assert!(!is_source_allowed(
            public_mapped,
            &AllowedSourceCidrs::default()
        ));
        assert!(!is_source_allowed(public_mapped, &tailnet));
    }

    #[test]
    fn is_source_allowed_accepts_configured_ipv6_range() {
        let tailnet_v6 = cidrs(&["fd7a:115c:a1e0::/48"]);
        // fd7a:115c:a1e0::/48 is inside fc00::/7 (ULA) so is_private_ip
        // already accepts it — the allowlist is a no-op for this case but
        // the test documents the intent and guards against a future change
        // that narrows `is_private_ip` and breaks this invariant.
        let inside = IpAddr::V6(Ipv6Addr::new(0xfd7a, 0x115c, 0xa1e0, 0x0001, 0, 0, 0, 1));
        assert!(is_source_allowed(inside, &tailnet_v6));
    }

    #[test]
    fn validate_source_cidr_rejects_overly_broad_ipv4() {
        // Whole-internet footguns must be rejected at parse time.
        assert!(validate_source_cidr(&"0.0.0.0/0".parse().unwrap()).is_err());
        assert!(validate_source_cidr(&"0.0.0.0/7".parse().unwrap()).is_err());
        // /8 is the minimum accepted (covers 10.0.0.0/8 RFC1918).
        assert!(validate_source_cidr(&"10.0.0.0/8".parse().unwrap()).is_ok());
        // /10 allows Tailscale CGNAT.
        assert!(validate_source_cidr(&"100.64.0.0/10".parse().unwrap()).is_ok());
        // /32 (single host) is fine.
        assert!(validate_source_cidr(&"203.0.113.5/32".parse().unwrap()).is_ok());
    }

    #[test]
    fn validate_source_cidr_rejects_overly_broad_ipv6() {
        assert!(validate_source_cidr(&"::/0".parse().unwrap()).is_err());
        assert!(validate_source_cidr(&"::/15".parse().unwrap()).is_err());
        assert!(validate_source_cidr(&"::/16".parse().unwrap()).is_ok());
        assert!(validate_source_cidr(&"fd7a:115c:a1e0::/48".parse().unwrap()).is_ok());
        assert!(validate_source_cidr(&"::1/128".parse().unwrap()).is_ok());
    }

    #[test]
    fn validate_source_cidr_error_message_is_actionable() {
        let err = validate_source_cidr(&"0.0.0.0/0".parse().unwrap()).unwrap_err();
        assert!(err.contains("0.0.0.0/0"), "should quote the offending CIDR");
        assert!(err.contains("/0"), "should state the offending prefix");
        assert!(err.contains("/8"), "should state the minimum accepted");
    }

    #[test]
    fn allowed_source_cidrs_multiple_ranges() {
        let allow = cidrs(&["100.64.0.0/10", "10.100.0.0/16"]);
        assert!(allow.contains_ip(&IpAddr::V4(Ipv4Addr::new(100, 64, 1, 1))));
        assert!(allow.contains_ip(&IpAddr::V4(Ipv4Addr::new(10, 100, 5, 5))));
        assert!(!allow.contains_ip(&IpAddr::V4(Ipv4Addr::new(10, 101, 0, 1))));
    }

    #[test]
    fn allowed_source_cidrs_does_not_accept_public_by_default() {
        // Regression guard: the default (no CIDRs configured) MUST NOT
        // trust CGNAT or any public space. Users must opt in explicitly.
        let allow = AllowedSourceCidrs::default();
        for ip in [
            Ipv4Addr::new(100, 64, 0, 1),   // CGNAT
            Ipv4Addr::new(8, 8, 8, 8),      // Public
            Ipv4Addr::new(203, 0, 113, 42), // Public (TEST-NET-3)
        ] {
            assert!(
                !allow.contains_ip(&IpAddr::V4(ip)),
                "{ip} must not be trusted by default",
            );
        }
    }

    #[test]
    fn test_build_allowed_hosts_excludes_ipv6_unspecified() {
        // `::` is a wildcard bind (an explicit --ws-api-address, or the compat
        // auto-widen; it stopped being the network-mode default in
        // GHSA-824h-7x5x-wfmf). It must still be excluded from the Host
        // allowlist — a wildcard names no host — while the localhost variants
        // stay included.
        let hosts = build_allowed_hosts(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 7509, &[]);
        assert!(!hosts.contains("::"));
        assert!(!hosts.contains("[::]:7509"));
        assert!(hosts.contains("localhost"));
        assert!(hosts.contains("[::1]"));
        assert!(hosts.contains("127.0.0.1"));
    }

    #[test]
    fn companion_bind_addr_maps_loopback_and_wildcard_across_families() {
        // Loopback and wildcard get a companion in the other family so the API
        // is reachable over both IPv4 and IPv6.
        assert_eq!(
            companion_bind_addr(IpAddr::V6(Ipv6Addr::LOCALHOST)),
            Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
        );
        assert_eq!(
            companion_bind_addr(IpAddr::V6(Ipv6Addr::UNSPECIFIED)),
            Some(IpAddr::V4(Ipv4Addr::UNSPECIFIED)),
        );
        assert_eq!(
            companion_bind_addr(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            Some(IpAddr::V6(Ipv6Addr::LOCALHOST)),
        );
        assert_eq!(
            companion_bind_addr(IpAddr::V4(Ipv4Addr::UNSPECIFIED)),
            Some(IpAddr::V6(Ipv6Addr::UNSPECIFIED)),
        );

        // A specific interface address gets no companion: the operator chose
        // exactly that socket.
        assert_eq!(
            companion_bind_addr(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 50))),
            None,
        );
        assert_eq!(
            companion_bind_addr(IpAddr::V6(Ipv6Addr::new(
                0xfd7a, 0x115c, 0xa1e0, 0, 0, 0, 0, 1
            ))),
            None,
        );
    }

    /// Regression test for #4330: when the client API binds the local-mode
    /// default (`::1`), the literal IPv4 loopback `127.0.0.1` must ALSO be
    /// reachable. A single IPv6 socket bound to the *specific* address `::1`
    /// never accepts IPv4 (IPv4-mapped acceptance is wildcard-only), so before
    /// the dual-family bind a Windows browser opening `http://127.0.0.1:7509/`
    /// got "can't access this site". This asserts both families connect on the
    /// same port; it fails if the companion bind is dropped OR if the IPv6
    /// socket reverts to relying on `IPV6_V6ONLY=false`.
    #[tokio::test]
    async fn client_api_reachable_on_both_ipv4_and_ipv6_loopback() {
        use axum::{Router, routing::get};

        // Distinctive marker so the assertion confirms OUR server answered, not
        // some unrelated process that happens to hold the port.
        const MARKER: &str = "dual-stack-marker-4330";
        async fn handler() -> &'static str {
            MARKER
        }

        // Grab an OS-assigned port on the IPv6 loopback, then reuse it for the
        // dual-family bind (bind_tcp_listener sets SO_REUSEADDR on Unix).
        let probe = std::net::TcpListener::bind((Ipv6Addr::LOCALHOST, 0)).unwrap();
        let port = probe.local_addr().unwrap().port();
        drop(probe);

        let primary = SocketAddr::from((Ipv6Addr::LOCALHOST, port));
        let router = Router::new().route("/", get(handler));
        let mut aborts = crate::util::AbortOnDrop::new();
        serve_dual_stack(primary, router, None, &mut aborts)
            .await
            .expect("binding the IPv6 loopback primary must succeed");
        // Keep the servers alive for the duration of the assertions below; the
        // guard would otherwise abort them as soon as this scope's locals drop.
        std::mem::forget(aborts);

        // GET over BOTH families and assert OUR handler answered. Checking the
        // body (not just a TCP connect) rules out a false pass where an
        // unrelated process holds 127.0.0.1:port and the best-effort companion
        // bind silently failed: only our companion socket returns MARKER.
        // `127.0.0.1` is the #4330 regression surface — connection refused (or a
        // wrong body) here means the dual-family bind regressed.
        for url in [
            format!("http://127.0.0.1:{port}/"),
            format!("http://[::1]:{port}/"),
        ] {
            let body = reqwest::get(&url)
                .await
                .unwrap_or_else(|e| panic!("GET {url} must connect ({e}); see #4330"))
                .text()
                .await
                .unwrap();
            assert_eq!(body, MARKER, "wrong server answered {url}");
        }
    }

    /// When a non-Freenet process already holds the companion loopback address
    /// (e.g. `127.0.0.1:7509` while the primary default is `[::1]:7509`),
    /// `serve_dual_stack` must fail fatally with `AddrInUse` instead of
    /// logging a warning and leaving the node running with a broken IPv4
    /// dashboard endpoint. It must also release the primary listener so the
    /// primary port is not leaked.
    #[tokio::test]
    async fn serve_dual_stack_fails_fatally_on_companion_addr_in_use() {
        use axum::{Router, routing::get};

        // Hold an IPv4 loopback port with an unrelated listener whose port
        // number is free on IPv6 loopback, simulating another service occupying
        // 127.0.0.1:7509 while [::1]:7509 is free. Retry a few times in case a
        // parallel test happens to hold the same ephemeral port on [::1].
        let (ipv4_holder, port) = (0..16)
            .find_map(|_| {
                let holder = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).ok()?;
                let p = holder.local_addr().ok()?.port();
                let v6_check = std::net::TcpListener::bind((Ipv6Addr::LOCALHOST, p)).ok()?;
                drop(v6_check);
                Some((holder, p))
            })
            .expect("should find an ephemeral port free on IPv6 loopback");

        let primary = SocketAddr::from((Ipv6Addr::LOCALHOST, port));
        let router = Router::new().route("/", get(|| async { "ok" }));
        let mut aborts = crate::util::AbortOnDrop::new();

        let err = serve_dual_stack(primary, router, None, &mut aborts)
            .await
            .expect_err("companion AddrInUse must fail serve_dual_stack fatally");
        assert_eq!(
            err.kind(),
            std::io::ErrorKind::AddrInUse,
            "expected AddrInUse, got: {err:?}"
        );
        let wrapped = anyhow::Error::from(err).context("failed to start HTTP/WebSocket client API");
        assert!(
            ClientApiPortInUse::is_in_chain(&wrapped),
            "companion AddrInUse must carry ClientApiPortInUse marker in error chain"
        );

        // The primary listener must have been released synchronously on error
        // (not leaked onto [::1]:port while `aborts` is still alive).
        let rebound = std::net::TcpListener::bind((Ipv6Addr::LOCALHOST, port));
        assert!(
            rebound.is_ok(),
            "primary listener should be released when companion fails with AddrInUse: {:?}",
            rebound.err()
        );
        drop(ipv4_holder);
    }

    /// Symmetric check: primary on IPv4 loopback, companion on IPv6 loopback
    /// already held by another listener.
    #[tokio::test]
    async fn serve_dual_stack_fails_fatally_on_ipv6_companion_addr_in_use() {
        use axum::{Router, routing::get};

        let (ipv6_holder, port) = (0..16)
            .find_map(|_| {
                let holder = std::net::TcpListener::bind((Ipv6Addr::LOCALHOST, 0)).ok()?;
                let p = holder.local_addr().ok()?.port();
                let v4_check = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, p)).ok()?;
                drop(v4_check);
                Some((holder, p))
            })
            .expect("should find an ephemeral port free on IPv4 loopback");

        let primary = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
        let router = Router::new().route("/", get(|| async { "ok" }));
        let mut aborts = crate::util::AbortOnDrop::new();

        let err = serve_dual_stack(primary, router, None, &mut aborts)
            .await
            .expect_err("IPv6 companion AddrInUse must fail serve_dual_stack fatally");
        assert_eq!(
            err.kind(),
            std::io::ErrorKind::AddrInUse,
            "expected AddrInUse, got: {err:?}"
        );
        let wrapped = anyhow::Error::from(err).context("failed to start HTTP/WebSocket client API");
        assert!(
            ClientApiPortInUse::is_in_chain(&wrapped),
            "IPv6 companion AddrInUse must carry ClientApiPortInUse marker in error chain"
        );

        let rebound = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, port));
        assert!(
            rebound.is_ok(),
            "IPv4 primary listener should be released when IPv6 companion fails with AddrInUse: {:?}",
            rebound.err()
        );
        drop(ipv6_holder);
    }

    /// Primary-address and companion-address bind conflicts must carry
    /// `ClientApiPortInUse` with the exact conflicting address and propagate
    /// cleanly through `serve_client_api_in` into `anyhow::Error`.
    #[tokio::test]
    async fn serve_client_api_in_preserves_client_api_port_in_use_on_primary_and_companion() {
        // 1. Primary bind conflict on 127.0.0.1:<port>
        let primary_holder = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let primary_addr = primary_holder.local_addr().unwrap();
        let primary_cfg = WebsocketApiConfig {
            address: IpAddr::V4(Ipv4Addr::LOCALHOST),
            port: primary_addr.port(),
            ..Default::default()
        };
        let primary_err: anyhow::Error = serve_client_api_in(primary_cfg)
            .await
            .err()
            .expect("primary AddrInUse must fail serve_client_api_in")
            .into();
        let found_primary = ClientApiPortInUse::find_in_chain(&primary_err)
            .expect("primary bind conflict must preserve ClientApiPortInUse through anyhow");
        assert_eq!(found_primary.addr(), primary_addr);
        drop(primary_holder);

        // 2. Companion bind conflict: primary [::1]:<port> free, companion 127.0.0.1:<port> held
        let companion_holder = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let companion_addr = companion_holder.local_addr().unwrap();
        let v6_check = std::net::TcpListener::bind((Ipv6Addr::LOCALHOST, companion_addr.port()))
            .expect("IPv6 loopback port should be free for this test");
        drop(v6_check);

        let companion_cfg = WebsocketApiConfig {
            address: IpAddr::V6(Ipv6Addr::LOCALHOST),
            port: companion_addr.port(),
            ..Default::default()
        };
        let companion_err: anyhow::Error = serve_client_api_in(companion_cfg)
            .await
            .err()
            .expect("companion AddrInUse must fail serve_client_api_in")
            .into();
        let found_companion = ClientApiPortInUse::find_in_chain(&companion_err)
            .expect("companion bind conflict must preserve ClientApiPortInUse through anyhow");
        assert_eq!(found_companion.addr(), companion_addr);
        drop(companion_holder);
    }

    #[test]
    fn is_port_conflict_io_error_matches_only_bind_conflicts() {
        assert!(is_port_conflict_io_error(&std::io::Error::from(
            std::io::ErrorKind::AddrInUse
        )));
        assert!(!is_port_conflict_io_error(&std::io::Error::from(
            std::io::ErrorKind::AddrNotAvailable
        )));
        assert!(!ClientApiPortInUse::is_in_chain(&anyhow::Error::from(
            std::io::Error::from(std::io::ErrorKind::AddrInUse)
        )));
        assert!(!is_port_conflict_io_error(&std::io::Error::from(
            std::io::ErrorKind::Unsupported
        )));
        assert_eq!(
            is_port_conflict_io_error(&std::io::Error::from(std::io::ErrorKind::PermissionDenied)),
            cfg!(windows)
        );
    }

    /// The router must be built from the NODE'S configured webapp cache root.
    ///
    /// This one line is what makes every production node and every
    /// `#[freenet_test]` node sweep its own directory. Substituting
    /// `crate::config::default_webapp_cache_dir()` for
    /// `config.webapp_cache_dir` here compiles, type-checks, and leaves the
    /// whole suite green while silently reinstating a bug this change has
    /// already fixed twice: `cargo test -p freenet` would go back to
    /// LRU-EVICTING the developer's real `~/.cache/freenet/webapp_cache`, via
    /// `tests/playwright_shell.rs`, which boots a real node and fetches a shell
    /// page on a plain `cargo test`. A ready-made template for exactly that
    /// substitution sits in `client_api.rs::as_router`, where the same call is
    /// legitimate (standalone router composition).
    ///
    /// The threading is a compile-time guarantee against OMISSION only: the
    /// parameter is required and has no default anywhere in the chain, so a
    /// caller that supplies nothing does not build. It says nothing about
    /// SUBSTITUTION, and substitution is the mutation that matters, so the call
    /// site needs a pin of its own. Nothing else can catch it: a test that
    /// observed the wrong root would be observing the developer's real cache,
    /// which is precisely what must not happen.
    #[test]
    fn serve_client_api_builds_the_router_with_the_configured_webapp_cache_dir() {
        let src = production_source();

        let call = concat!("as_router_with_origin", "_contracts(");
        assert_eq!(
            src.matches(call).count(),
            1,
            "pin guard: expected exactly one router-construction call in this \
             file, so this test is asserting against the wrong thing"
        );
        let args = call_arguments(&src, call);
        assert!(
            args.contains(concat!("config.webapp", "_cache_dir")),
            "the router must be built from the node's configured cache root; \
             found arguments `{args}`"
        );

        // And the substitution template must not exist in this file at all.
        // `as_router` (client_api.rs) legitimately resolves the process-wide
        // default; nothing on the node's serve path may.
        assert!(
            !src.contains(concat!("default_webapp", "_cache_dir")),
            "server.rs must never resolve the process-wide webapp cache \
             default: the node's serve path owns a directory it DELETES from, \
             and its root has to come from the config so test nodes sweep their \
             own temp dirs"
        );
    }

    /// Production half of this file, comment-stripped and whitespace-collapsed,
    /// for the source pin above.
    ///
    /// Cut at `mod tests {`, NOT at `#[cfg(test)]`: that attribute also sits on
    /// individual test-only items (`path_handlers.rs` has three above its test
    /// module), so cutting there lands wherever the first one happens to be and
    /// silently truncates the slice a pin reads, which turns the pin vacuous
    /// rather than red. Comments are dropped before collapsing so a `//` line
    /// cannot run into the code below it, and whitespace is collapsed so
    /// rustfmt re-wrapping a call's arguments cannot rot a needle. The needle
    /// for the cut is split so it cannot match its own source through
    /// `include_str!`.
    fn production_source() -> String {
        const FULL: &str = include_str!("server.rs");
        let cutoff = FULL
            .find(concat!("mod ", "tests {"))
            .expect("server.rs must have a test module");
        FULL[..cutoff]
            .lines()
            .map(|line| line.split("//").next().unwrap_or(""))
            .collect::<String>()
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect()
    }

    /// The balanced-parenthesis argument list of the (single) call to
    /// `call_prefix` within `src`.
    fn call_arguments(src: &str, call_prefix: &str) -> String {
        let start = src
            .find(call_prefix)
            .unwrap_or_else(|| panic!("could not find {call_prefix}"))
            + call_prefix.len();
        let mut depth: i32 = 1;
        for (offset, ch) in src[start..].char_indices() {
            match ch {
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if depth == 0 {
                        return src[start..start + offset].to_string();
                    }
                }
                _ => {}
            }
        }
        panic!("unterminated call to {call_prefix}");
    }

    #[tokio::test(start_paused = true)]
    async fn cleanup_expired_origin_contracts_handles_future_timestamps_and_exact_count() {
        let map: OriginContractMap = Arc::new(DashMap::new());
        let t0 = Instant::now();
        let contract = ContractInstanceId::new([7u8; 32]);

        let expired_tok = AuthToken::generate();
        let mut expired = OriginContract::new(contract, ClientId::next());
        expired.last_accessed = t0;
        map.insert(expired_tok.clone(), expired);

        let fresh_tok = AuthToken::generate();
        let mut fresh = OriginContract::new(contract, ClientId::next());
        fresh.last_accessed = t0 + Duration::from_secs(50);
        map.insert(fresh_tok.clone(), fresh);

        // Simulate a concurrent insert whose `last_accessed` is slightly ahead
        // of the `now` captured at the start of the cleanup sweep.
        let future_tok = AuthToken::generate();
        let mut future = OriginContract::new(contract, ClientId::next());
        future.last_accessed = t0 + Duration::from_secs(120);
        map.insert(future_tok.clone(), future);

        // Exact boundary `elapsed == token_ttl` must also expire.
        let boundary_tok = AuthToken::generate();
        let mut boundary = OriginContract::new(contract, ClientId::next());
        boundary.last_accessed = t0 + Duration::from_secs(5);
        map.insert(boundary_tok.clone(), boundary);

        let removed = cleanup_expired_origin_contracts(
            &map,
            Duration::from_secs(60),
            t0 + Duration::from_secs(65),
        );
        assert_eq!(removed, 2);
        assert!(!map.contains_key(&expired_tok));
        assert!(!map.contains_key(&boundary_tok));
        assert!(map.contains_key(&fresh_tok));
        assert!(map.contains_key(&future_tok));
    }

    /// Concurrent inserts during `cleanup_expired_origin_contracts` must never
    /// underflow the removed count (the previous `initial_count - map.len()`
    /// panicked in debug builds whenever concurrent inserts outpaced removals).
    #[test]
    fn cleanup_expired_origin_contracts_safe_under_concurrent_inserts() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let map: OriginContractMap = Arc::new(DashMap::new());
        let contract = ContractInstanceId::new([11u8; 32]);
        let stop = Arc::new(AtomicBool::new(false));

        std::thread::scope(|scope| {
            for _ in 0..4 {
                let map = map.clone();
                let stop = stop.clone();
                scope.spawn(move || {
                    while !stop.load(Ordering::Relaxed) {
                        map.insert(
                            AuthToken::generate(),
                            OriginContract::new(contract, ClientId::next()),
                        );
                    }
                });
            }

            // Run many cleanup passes while inserters are actively growing `map`.
            for _ in 0..200 {
                let _ =
                    cleanup_expired_origin_contracts(&map, Duration::from_secs(60), Instant::now());
            }
            stop.store(true, Ordering::Relaxed);
        });
    }

    #[tokio::test(start_paused = true)]
    async fn spawn_token_cleanup_task_clamps_zero_and_extreme_intervals_without_panicking() {
        let map: OriginContractMap = Arc::new(DashMap::new());
        let contract = ContractInstanceId::new([9u8; 32]);
        let tok = AuthToken::generate();
        map.insert(tok.clone(), OriginContract::new(contract, ClientId::next()));

        let handle = spawn_token_cleanup_task(map.clone(), 1, 0);
        // Yield so the spawned task creates its interval and awaits the first tick;
        // previously `Duration::from_secs(0)` panicked inside `tokio::time::interval`.
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(2)).await;
        tokio::task::yield_now().await;
        handle.abort();

        assert!(
            !map.contains_key(&tok),
            "clamped cleanup task should still run and expire old tokens"
        );

        // Extreme interval (`u64::MAX`) must also clamp instead of overflowing
        // `Instant + Duration` inside `tokio::time::interval`.
        let extreme_handle = spawn_token_cleanup_task(map, 60, u64::MAX);
        tokio::task::yield_now().await;
        extreme_handle.abort();
    }

    #[test]
    fn wrap_port_conflict_formats_clean_single_spaced_messages() {
        let addr_v4: SocketAddr = "127.0.0.1:7509".parse().unwrap();
        let addr_v6: SocketAddr = "[::1]:7509".parse().unwrap();

        let in_use = wrap_port_conflict(
            std::io::Error::new(std::io::ErrorKind::AddrInUse, "in use"),
            addr_v4,
        );
        let in_use_msg = in_use.to_string();
        assert!(
            !in_use_msg.contains("  "),
            "AddrInUse message must not contain runs of spaces: {in_use_msg:?}"
        );
        assert!(in_use_msg.contains("--ws-api-port"));

        #[cfg(windows)]
        {
            let denied = wrap_port_conflict(
                std::io::Error::new(std::io::ErrorKind::PermissionDenied, "denied"),
                addr_v6,
            );
            let denied_msg = denied.to_string();
            assert!(
                !denied_msg.contains("  "),
                "PermissionDenied message must not contain runs of spaces: {denied_msg:?}"
            );
            assert!(denied_msg.contains("netsh int ipv6 show excludedportrange"));
        }
        #[cfg(not(windows))]
        let _ = addr_v6;
    }
}
