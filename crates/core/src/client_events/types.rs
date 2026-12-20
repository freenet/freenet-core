use std::cell::Cell;
use std::fmt::Display;
use std::ops::Deref;
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use freenet_stdlib::{
    client_api::{ClientError, ClientRequest, HostResponse},
    prelude::ContractInstanceId,
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::config::GlobalRng;
use crate::wasm_runtime::UserSecretContext;

pub type HostResult = Result<HostResponse, ClientError>;

/// A notification payload shared across multiple subscribers via `Arc`.
///
/// The inner wire encodings (Flatbuffers and Native bincode) are computed lazily
/// at most once per fan-out and cached as reference-counted [`Bytes`], so
/// fan-outs to up to `MAX_HOSTED_SUBSCRIBERS_PER_CONTRACT` (4096) subscribers do
/// not clone contract state or re-serialize the inner payload per recipient.
/// Payloads larger than `CHUNK_THRESHOLD` (512 KiB) still encode `StreamChunk`
/// envelopes per connection because `stream_id` is connection-local.
///
/// Because both cached encodings live inside the `Arc` until every recipient
/// drops it, a single stalled client on a mixed-encoding node can retain the
/// original `HostResult` plus both cached wire buffers per distinct queued
/// update, while aggregate memory across many subscribers stays O(1) per update.
#[derive(Debug)]
pub struct SharedNotification {
    result: HostResult,
    fbs_bytes: OnceLock<Result<Bytes, Box<ClientError>>>,
    native_bytes: OnceLock<Result<Bytes, String>>,
}

impl SharedNotification {
    /// Wrap a [`HostResult`] in a shared notification with empty wire caches.
    pub fn new(result: HostResult) -> Arc<Self> {
        Arc::new(Self {
            result,
            fbs_bytes: OnceLock::new(),
            native_bytes: OnceLock::new(),
        })
    }

    /// Borrow the underlying [`HostResult`].
    pub fn result(&self) -> &HostResult {
        &self.result
    }

    /// Return the Flatbuffers wire encoding for this notification, computing
    /// and caching it on first access.
    ///
    /// Only the first caller's `encode_err` closure runs when `self.result` is
    /// `Err`; all callers must pass the same deterministic error encoder
    /// (`encode_client_error_fbs`).
    pub fn fbs_bytes(
        &self,
        encode_err: impl FnOnce(&ClientError) -> Vec<u8>,
    ) -> Result<Bytes, Box<ClientError>> {
        self.fbs_bytes
            .get_or_init(|| match &self.result {
                Ok(res) => res.clone().into_fbs_bytes().map(Bytes::from),
                Err(err) => Ok(Bytes::from(encode_err(err))),
            })
            .clone()
    }

    /// Return the Native (bincode) wire encoding for this notification,
    /// computing and caching it on first access.
    pub fn native_bytes(&self) -> Result<Bytes, String> {
        self.native_bytes
            .get_or_init(|| {
                bincode::serialize(&self.result)
                    .map(Bytes::from)
                    .map_err(|err| err.to_string())
            })
            .clone()
    }
}

/// Message carried over a subscriber notification channel.
///
/// Both variants are pointer-sized (`Box` and `Arc`) so bounded notification
/// channels stay compact while full-state fan-outs share one allocation across
/// every full-state subscriber.
#[derive(Debug, Clone)]
pub enum HostNotification {
    /// Per-subscriber notification (computed delta, error, or single recipient).
    Unique(Box<HostResult>),
    /// Shared notification across a multi-subscriber fan-out.
    Shared(Arc<SharedNotification>),
}

impl HostNotification {
    /// Wrap a per-recipient notification without shared wire caching.
    pub fn unique(result: HostResult) -> Self {
        Self::Unique(Box::new(result))
    }

    /// Wrap a notification in a fresh [`Arc<SharedNotification>`].
    pub fn shared(result: HostResult) -> Self {
        Self::Shared(SharedNotification::new(result))
    }

    /// Construct a notification from an existing [`Arc<SharedNotification>`].
    pub fn from_shared(shared: Arc<SharedNotification>) -> Self {
        Self::Shared(shared)
    }

    /// Borrow the underlying [`HostResult`].
    pub fn as_result(&self) -> &HostResult {
        match self {
            Self::Unique(res) => res,
            Self::Shared(shared) => shared.result(),
        }
    }

    /// Consume this notification and return the owned [`HostResult`], cloning
    /// only if other [`Arc`] handles still reference a shared payload.
    pub fn into_result(self) -> HostResult {
        match self {
            Self::Unique(res) => *res,
            Self::Shared(shared) => match Arc::try_unwrap(shared) {
                Ok(inner) => inner.result,
                Err(arc) => arc.result.clone(),
            },
        }
    }
}

impl From<HostResult> for HostNotification {
    fn from(result: HostResult) -> Self {
        Self::unique(result)
    }
}

impl Deref for HostNotification {
    type Target = HostResult;

    fn deref(&self) -> &Self::Target {
        self.as_result()
    }
}

/// Request correlation ID for end-to-end tracing
#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[repr(transparent)]
pub struct RequestId(u64);

use crate::util::id_block::IdBlock;

thread_local! {
    static REQUEST_ID_COUNTER: Cell<IdBlock> =
        Cell::new(IdBlock::for_thread(crate::config::GlobalRng::thread_index(), 1));
}

impl RequestId {
    pub fn new() -> Self {
        Self(REQUEST_ID_COUNTER.with(|c| {
            let mut block = c.get();
            let v = block.take();
            c.set(block);
            v
        }))
    }

    /// Reset the request ID counter to initial state for this thread.
    /// Thread-local, so safe for parallel test execution.
    pub fn reset_counter() {
        let idx = crate::config::GlobalRng::thread_index();
        REQUEST_ID_COUNTER.with(|c| c.set(IdBlock::for_thread(idx, 1)));
    }
}

impl Default for RequestId {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Display for RequestId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "req-{}", self.0)
    }
}

#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[repr(transparent)]
// Field is `pub(crate)` rather than private because the sibling module
// `client_events::combinator` reads `client_id.0` for tracing fields. Before
// this type was split out of `client_events.rs`, `combinator` was a child of
// the module that defined `ClientId` and could see the private field; as a
// sibling it cannot. `pub(crate)` restores exactly that crate-internal access
// with no widening beyond the crate boundary.
pub struct ClientId(pub(crate) usize);

impl From<ClientId> for usize {
    fn from(val: ClientId) -> Self {
        val.0
    }
}

thread_local! {
    static CLIENT_ID_COUNTER: Cell<IdBlock> =
        Cell::new(IdBlock::for_thread(crate::config::GlobalRng::thread_index(), 1));
}

impl ClientId {
    pub const FIRST: Self = ClientId(0);

    pub fn next() -> Self {
        ClientId(CLIENT_ID_COUNTER.with(|c| {
            let mut block = c.get();
            let v = block.take();
            c.set(block);
            v as usize
        }))
    }

    /// Reset the client ID counter to initial state for this thread.
    /// Thread-local, so safe for parallel test execution.
    pub fn reset_counter() {
        let idx = crate::config::GlobalRng::thread_index();
        CLIENT_ID_COUNTER.with(|c| c.set(IdBlock::for_thread(idx, 1)));
    }
}

impl Display for ClientId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

pub(crate) type HostIncomingMsg = Result<OpenRequest<'static>, ClientError>;

/// A client-API auth token: either the ephemeral token a shell page is minted
/// with, or a durable native app grant token (#5264).
///
/// `Debug` is redacted. Requests carry the token through `tracing` fields as
/// `?token`, and a durable grant token in a log would be a usable credential.
#[derive(Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AuthToken(#[serde(deserialize_with = "AuthToken::deser_auth_token")] Arc<str>);

impl std::fmt::Debug for AuthToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AuthToken(<redacted>)")
    }
}

impl AuthToken {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn generate() -> AuthToken {
        let mut token = [0u8; 32];
        GlobalRng::fill_bytes(&mut token);
        let token_str = bs58::encode(token).into_string();
        AuthToken::from(token_str)
    }
}

impl std::ops::Deref for AuthToken {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl AuthToken {
    fn deser_auth_token<'de, D>(deser: D) -> Result<Arc<str>, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = <String as Deserialize>::deserialize(deser)?;
        Ok(value.into())
    }
}

impl From<String> for AuthToken {
    fn from(value: String) -> Self {
        Self(value.into())
    }
}

/// Where the client connection that issued a request reached the node from.
///
/// This is the trust boundary for **attested application identity**: the node
/// hands a delegate a [`freenet_stdlib::prelude::MessageOrigin`] naming the web
/// app on whose behalf a request runs, and delegates authorize on that name. The
/// client API has no authentication, so the only non-forgeable signal available
/// at the connection boundary is the peer address the kernel recorded for the
/// accepted socket (`ConnectInfo<SocketAddr>`) — the same anchor
/// `decide_user_token` (`client_events::websocket`) already uses to gate the durable
/// per-user token.
///
/// `Local` therefore means "this HOST", not "this user" — see the security
/// notes on [`Self::from_peer`].
///
/// **Fail closed:** anything that cannot be *proven* loopback is [`Self::Remote`],
/// including a missing `ConnectInfo`. [`Default`] is `Remote` for the same
/// reason: a construction site that forgets to set the scope loses attestation
/// (a visible functional failure) rather than granting it (a silent
/// vulnerability).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ConnectionScope {
    /// The kernel observed the peer address of this connection as loopback.
    Local,
    /// Off-host, or not provably loopback.
    #[default]
    Remote,
}

impl ConnectionScope {
    pub fn is_local(self) -> bool {
        matches!(self, Self::Local)
    }

    /// Classify a connection from its peer ([`ClientPeer::scope`]).
    ///
    /// # Security scope — read before relying on this
    ///
    /// A loopback peer address proves the connection was accepted over the
    /// loopback interface of THIS HOST. It does **not** prove:
    ///
    /// - **the same user.** A different local user account, or an app confined
    ///   from `$HOME` (Flatpak/Snap/container) but able to open a localhost
    ///   socket, is loopback and passes this check. (A same-user *unconfined*
    ///   process is out of scope entirely: it can read `secrets_dir/node_kek`
    ///   and decrypt directly, so no client-API gate could help it.)
    /// - **the same machine as the human.** Behind a colocated reverse proxy
    ///   every client presents the proxy's loopback address, so this classifies
    ///   every request as `Local` and the gate is a no-op for that deployment.
    ///
    /// `None` (no `ConnectInfo` on the request — only reachable from unit tests
    /// that omit it) is `Remote`: we cannot prove loopback, so we must not
    /// attest.
    ///
    /// [`ClientPeer::scope`]: super::client_peer::ClientPeer::scope
    pub(crate) fn from_peer(peer: Option<super::client_peer::ClientPeer>) -> Self {
        match peer {
            Some(peer) => peer.scope(),
            None => Self::Remote,
        }
    }
}

/// Whether a source IP is loopback (`127.0.0.0/8`, `::1`), after normalizing an
/// IPv4-mapped IPv6 source (`::ffff:127.0.0.1`) from a dual-stack socket.
///
/// Loopback is the trust anchor for two distinct per-connection decisions —
/// honoring a durable per-user token (`decide_user_token` (`client_events::websocket`))
/// and attesting an application identity ([`ConnectionScope::from_peer`]).
/// Both live on this ONE definition on purpose: two copies of "is this local"
/// would be free to drift, and a normalization fixed in one (the IPv4-mapped
/// case) would silently not reach the other.
///
/// Anything off-host cannot forge a loopback source — the kernel sets it from
/// the accepted socket (`ConnectInfo<SocketAddr>`) — so it is a sound,
/// non-spoofable signal that the connection did not cross the network.
pub(crate) fn is_loopback_source(ip: std::net::IpAddr) -> bool {
    match ip {
        std::net::IpAddr::V4(v4) => v4.is_loopback(),
        std::net::IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => v4.is_loopback(),
            None => v6.is_loopback(),
        },
    }
}

#[non_exhaustive]
pub struct OpenRequest<'a> {
    pub client_id: ClientId,
    pub request_id: RequestId,
    pub request: Box<ClientRequest<'a>>,
    pub notification_channel: Option<mpsc::Sender<HostNotification>>,
    pub token: Option<AuthToken>,
    pub origin_contract: Option<ContractInstanceId>,
    /// Whether the issuing connection is entitled to an *attested* application
    /// identity (see [`ConnectionScope`]). Like `user_context` this rides
    /// alongside the request and is never read from the request body, so a
    /// client cannot forge it.
    pub connection_scope: ConnectionScope,
    /// Per-connection per-user secret namespace (hosted mode, P2 of #4381),
    /// derived once at the WS connection boundary from the connection's user
    /// token. `None` outside hosted mode or when no token was presented. This
    /// is carried alongside the request — never read from the request body —
    /// so it cannot be forged by a client.
    pub user_context: Option<UserSecretContext>,
}

impl Display for OpenRequest<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "client request {{ client: {}, request_id: {}, req: {} }}",
            self.client_id,
            self.request_id,
            crate::util::bounded_debug::ClientRequestSummary(&self.request)
        )
    }
}

impl<'a> OpenRequest<'a> {
    pub fn into_owned(self) -> OpenRequest<'static> {
        OpenRequest {
            request: Box::new(self.request.into_owned()),
            ..self
        }
    }

    pub fn new(id: ClientId, request: Box<ClientRequest<'a>>) -> Self {
        Self {
            client_id: id,
            request_id: RequestId::new(),
            request,
            notification_channel: None,
            token: None,
            origin_contract: None,
            connection_scope: ConnectionScope::default(),
            user_context: None,
        }
    }

    pub fn with_notification(mut self, ch: mpsc::Sender<HostNotification>) -> Self {
        self.notification_channel = Some(ch);
        self
    }

    pub fn with_token(mut self, token: Option<AuthToken>) -> Self {
        self.token = token;
        self
    }

    pub fn with_origin_contract(mut self, contract: Option<ContractInstanceId>) -> Self {
        self.origin_contract = contract;
        self
    }

    pub fn with_connection_scope(mut self, scope: ConnectionScope) -> Self {
        self.connection_scope = scope;
        self
    }

    pub fn with_user_context(mut self, user_context: Option<UserSecretContext>) -> Self {
        self.user_context = user_context;
        self
    }
}

#[cfg(test)]
mod connection_scope_tests {
    use super::*;
    use crate::client_events::client_peer::ClientPeer;
    use std::net::IpAddr;

    fn tcp(ip: IpAddr) -> ClientPeer {
        ClientPeer::Tcp(std::net::SocketAddr::new(ip, 40000))
    }

    /// GHSA-824h-7x5x-wfmf: the whole gate rests on this classification, so it
    /// must fail CLOSED. A missing `ConnectInfo` cannot prove loopback and must
    /// not be read as local — the same fail-closed rule `decide_user_token`
    /// applies to the durable per-user token.
    #[test]
    fn missing_source_ip_is_remote() {
        assert_eq!(ConnectionScope::from_peer(None), ConnectionScope::Remote);
        assert!(!ConnectionScope::from_peer(None).is_local());
    }

    #[test]
    fn loopback_sources_are_local_including_ipv4_mapped() {
        for ip in [
            "127.0.0.1",
            // Anywhere in 127.0.0.0/8, not just .1.
            "127.4.5.6",
            "::1",
            // A dual-stack socket reports an IPv4 loopback peer in this form;
            // failing to normalize it would misclassify every local browser on
            // a dual-stack bind as Remote and break the shell outright.
            "::ffff:127.0.0.1",
        ] {
            let parsed: IpAddr = ip.parse().expect("test address must parse");
            assert_eq!(
                ConnectionScope::from_peer(Some(tcp(parsed))),
                ConnectionScope::Local,
                "{ip} must classify as Local"
            );
        }
    }

    #[test]
    fn off_host_sources_are_remote() {
        for ip in [
            // LAN — the case this fix deliberately breaks (see the PR's
            // limitations): a browser on another machine no longer gets an
            // attested identity.
            "192.168.1.50",
            "10.0.0.7",
            "5.9.111.215",
            "2001:db8::1",
            // An IPv4-mapped NON-loopback address must not be waved through by
            // the normalization above.
            "::ffff:192.168.1.50",
        ] {
            let parsed: IpAddr = ip.parse().expect("test address must parse");
            assert_eq!(
                ConnectionScope::from_peer(Some(tcp(parsed))),
                ConnectionScope::Remote,
                "{ip} must classify as Remote"
            );
        }
    }

    /// A construction site that forgets to set the scope must lose attestation
    /// (a visible functional failure), never grant it (a silent hole).
    #[test]
    fn default_scope_is_remote() {
        assert_eq!(ConnectionScope::default(), ConnectionScope::Remote);
        assert!(
            !OpenRequest::new(
                ClientId::FIRST,
                Box::new(freenet_stdlib::client_api::ClientRequest::Close),
            )
            .connection_scope
            .is_local()
        );
    }
}

/// ANT-2026-8LFV3MG8: a thread's id block used to run into the next thread's
/// block after 1M allocations, so two clients (or requests) could be handed
/// the same id and replies were cross-delivered.
#[cfg(test)]
mod id_block_overflow_tests {
    use super::*;
    use std::collections::HashSet;

    const BLOCK: usize = crate::util::id_block::ID_BLOCK as usize;

    /// Allocate `n` client ids on a fresh thread pinned to index `idx`.
    fn client_ids_on_thread(idx: u64, n: usize) -> Vec<usize> {
        std::thread::spawn(move || {
            crate::config::GlobalRng::pin_thread_index_for_test(idx);
            (0..n).map(|_| ClientId::next().0).collect()
        })
        .join()
        .unwrap()
    }

    fn request_ids_on_thread(idx: u64, n: usize) -> Vec<u64> {
        std::thread::spawn(move || {
            crate::config::GlobalRng::pin_thread_index_for_test(idx);
            (0..n).map(|_| RequestId::new().0).collect()
        })
        .join()
        .unwrap()
    }

    #[test]
    fn client_ids_stay_unique_after_a_thread_exhausts_its_block() {
        // Thread 3000007000 allocates past the end of its block; thread 3000007001's first
        // ids must not be among them.
        let overflowing = client_ids_on_thread(3000007000, BLOCK + 10);
        let neighbour = client_ids_on_thread(3000007001, 10);
        let seen: HashSet<_> = overflowing.iter().copied().collect();
        assert_eq!(seen.len(), overflowing.len(), "ids repeated on one thread");
        for id in neighbour {
            assert!(!seen.contains(&id), "client id {id} handed out twice");
        }
    }

    #[test]
    fn request_ids_stay_unique_after_a_thread_exhausts_its_block() {
        let overflowing = request_ids_on_thread(3000007100, BLOCK + 10);
        let neighbour = request_ids_on_thread(3000007101, 10);
        let seen: HashSet<_> = overflowing.iter().copied().collect();
        assert_eq!(seen.len(), overflowing.len(), "ids repeated on one thread");
        for id in neighbour {
            assert!(!seen.contains(&id), "request id {id} handed out twice");
        }
    }

    /// Two threads that both exhaust their blocks must not be given the same
    /// replacement block.
    #[test]
    fn two_overflowing_threads_get_distinct_replacement_blocks() {
        let a = client_ids_on_thread(3000007200, BLOCK + 10);
        let b = client_ids_on_thread(3000007300, BLOCK + 10);
        let seen: HashSet<_> = a.iter().copied().collect();
        for id in b {
            assert!(!seen.contains(&id), "client id {id} handed out twice");
        }
    }

    /// Ids below the first block boundary are unchanged, so simulations that
    /// pin their thread index keep their existing, deterministic ids.
    #[test]
    fn first_block_ids_are_unchanged() {
        let ids = client_ids_on_thread(3000007400, 3);
        assert_eq!(
            ids,
            vec![
                3000007400 * BLOCK + 1,
                3000007400 * BLOCK + 2,
                3000007400 * BLOCK + 3
            ]
        );
        let reqs = request_ids_on_thread(3000007500, 3);
        let base = 3000007500 * crate::util::id_block::ID_BLOCK;
        assert_eq!(reqs, vec![base + 1, base + 2, base + 3]);
    }

    #[test]
    fn shared_notification_caches_fbs_and_native_wire_bytes() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use freenet_stdlib::client_api::{ContractResponse, ErrorKind};
        use freenet_stdlib::prelude::{
            ContractCode, ContractKey, Parameters, UpdateData, WrappedState,
        };

        let key = ContractKey::from_params_and_code(
            Parameters::from(vec![1u8, 2, 3]),
            ContractCode::from(vec![4u8; 32]),
        );
        let shared = SharedNotification::new(Ok(HostResponse::ContractResponse(
            ContractResponse::UpdateNotification {
                key,
                update: UpdateData::State(WrappedState::new(vec![7u8; 64]).into()),
            },
        )));

        // Native (bincode) encoding is computed once and returns shared Bytes.
        let n1 = shared.native_bytes().expect("native encode 1");
        let n2 = shared.native_bytes().expect("native encode 2");
        assert_eq!(n1, n2);
        assert_eq!(
            n1.as_ptr(),
            n2.as_ptr(),
            "native_bytes must reuse cached Bytes allocation"
        );

        // Flatbuffers encoding is computed once and returns shared Bytes.
        let f1 = shared
            .fbs_bytes(|_| unreachable!("Ok variant must not invoke encode_err"))
            .expect("fbs encode 1");
        let f2 = shared
            .fbs_bytes(|_| unreachable!("Ok variant must not invoke encode_err"))
            .expect("fbs encode 2");
        assert_eq!(f1, f2);
        assert_eq!(
            f1.as_ptr(),
            f2.as_ptr(),
            "fbs_bytes must reuse cached Bytes allocation"
        );

        // Err variant invokes encode_err at most once and caches the Bytes.
        let err_shared = SharedNotification::new(Err(ClientError::from(ErrorKind::Unhandled {
            cause: "test error".into(),
        })));
        let calls = AtomicUsize::new(0);
        let e1 = err_shared
            .fbs_bytes(|_| {
                calls.fetch_add(1, Ordering::Relaxed);
                vec![0xDE, 0xAD, 0xBE, 0xEF]
            })
            .expect("err fbs encode 1");
        let e2 = err_shared
            .fbs_bytes(|_| {
                calls.fetch_add(1, Ordering::Relaxed);
                vec![0x00]
            })
            .expect("err fbs encode 2");
        assert_eq!(calls.load(Ordering::Relaxed), 1, "encode_err must run once");
        assert_eq!(e1, e2);
        assert_eq!(e1.as_ptr(), e2.as_ptr());
    }
}
