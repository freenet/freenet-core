//! Connection identity telemetry and bookkeeping, driven through the real
//! `P2pConnManager` handlers: `handle_handshake_action`,
//! `handle_successful_connection`, `handle_transport_event` and
//! `handle_connect_peer`.
//!
//! Each test watches its own remote addresses on the process-global
//! `TRANSPORT_METRICS` (see `watch_conn_identity`), so tests running in
//! parallel in one process do not see each other's decisions. Addresses
//! are unique per test for the same reason.

use super::*;
use crate::message::Transaction;
use crate::operations::VisitedPeers;
use crate::operations::connect::ConnectRequest;
use crate::transport::{StreamId, TransportKeypair};
use freenet_stdlib::prelude::ContractInstanceId;

/// A connection that never delivers anything and accepts every send.
struct IdleConnection {
    addr: SocketAddr,
    receipt: Option<crate::transport::ReceiptStamp>,
    /// A gateway's native joiner's proven key (#5940, phase B).
    native_joiner: Option<TransportPublicKey>,
}

impl IdleConnection {
    /// A connection that reports no receipt stamp, so a dial over it holds
    /// its key for as long as it is open.
    fn new(addr: SocketAddr) -> Self {
        Self {
            addr,
            receipt: None,
            native_joiner: None,
        }
    }

    /// A native join a gateway's transport handed over, from a joiner that
    /// proved `key`.
    fn native_join(addr: SocketAddr, key: TransportPublicKey) -> Self {
        Self {
            native_joiner: Some(key),
            ..Self::new(addr)
        }
    }
}

impl PeerConnectionApi for IdleConnection {
    fn remote_addr(&self) -> SocketAddr {
        self.addr
    }

    fn receipt_stamp(&self) -> Option<crate::transport::ReceiptStamp> {
        self.receipt.clone()
    }

    fn native_joiner_key(&self) -> Option<TransportPublicKey> {
        self.native_joiner.clone()
    }

    fn remote_version(&self) -> Option<(u8, u8, u16)> {
        None
    }

    fn send_bytes(
        &mut self,
        _data: Vec<u8>,
    ) -> Pin<Box<dyn Future<Output = Result<(), TransportError>> + Send + '_>> {
        Box::pin(async { Ok(()) })
    }

    fn recv(
        &mut self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, TransportError>> + Send + '_>> {
        Box::pin(std::future::pending())
    }

    fn set_inbound_stream_registry(
        &mut self,
        _registry: Arc<dyn crate::transport::InboundStreamRegistry>,
    ) {
    }

    fn set_peer_identity(&mut self, key: TransportPublicKey) {
        TRANSPORT_KEYS
            .lock()
            .unwrap()
            .entry(self.addr)
            .or_default()
            .push(key);
    }

    fn send_stream_data(
        &mut self,
        _stream_id: StreamId,
        _data: bytes::Bytes,
        _metadata: Option<bytes::Bytes>,
        _completion_tx: Option<tokio::sync::oneshot::Sender<crate::transport::StreamSendOutcome>>,
        _progress: Option<Arc<dyn crate::transport::StreamProgressObserver>>,
    ) -> Pin<Box<dyn Future<Output = Result<(), TransportError>> + Send + '_>> {
        Box::pin(async { Ok(()) })
    }

    fn pipe_stream_data(
        &mut self,
        _outbound_stream_id: StreamId,
        _inbound_handle: crate::transport::IncomingStream,
        _metadata: Option<bytes::Bytes>,
        _progress: Option<Arc<dyn crate::transport::StreamProgressObserver>>,
    ) -> Pin<Box<dyn Future<Output = Result<(), TransportError>> + Send + '_>> {
        Box::pin(async { Ok(()) })
    }
}

/// The keys each `IdleConnection` was given through `set_peer_identity`, by
/// remote address (unique per test, see [`Harness::use_addr`]).
static TRANSPORT_KEYS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<SocketAddr, Vec<TransportPublicKey>>>,
> = std::sync::LazyLock::new(Default::default);

/// A `P2pConnManager` built the way the node builds it, with the channels
/// its handlers need kept alive.
struct Harness {
    mgr: P2pConnManager,
    state: EventListenerState,
    handshake: HandshakeCommandSender,
    handshake_rx: mpsc::Receiver<HandshakeCommand>,
    notification_rx: crate::node::EventLoopNotificationsReceiver,
    _conn_events_rx: mpsc::Receiver<ConnEvent>,
    /// Identifies this harness in [`ADDRESS_OWNERS`].
    token: u64,
}

/// Which harness uses each remote address. Identity telemetry is recorded
/// per remote address, process-wide, so two tests using one address see
/// each other's records when they run in one process (plain `cargo test`).
/// [`Harness::use_addr`] refuses an address another harness already used.
static ADDRESS_OWNERS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<SocketAddr, u64>>,
> = std::sync::LazyLock::new(Default::default);
static NEXT_HARNESS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

impl Harness {
    async fn new(id: &str) -> Self {
        Self::with_config(id, |_| {}).await
    }

    /// As [`Self::new`], with `adjust` applied to the node config first.
    async fn with_config(id: &str, adjust: impl FnOnce(&mut crate::node::NodeConfig)) -> Self {
        Self::build(id, adjust, true).await
    }

    /// As [`Self::new`], with a ring that is not a gateway's. The bridge is
    /// still built as a gateway's, since it needs no configured remote gateway
    /// that way.
    async fn with_non_gateway_ring(id: &str) -> Self {
        Self::build(id, |_| {}, false).await
    }

    async fn build(
        id: &str,
        adjust: impl FnOnce(&mut crate::node::NodeConfig),
        ring_is_gateway: bool,
    ) -> Self {
        Self::build_with_register(
            id,
            adjust,
            ring_is_gateway,
            crate::tracing::DynamicRegister::new(vec![]),
        )
        .await
    }

    /// As [`Self::new`], with the ring's events going to `register`.
    async fn with_register(id: &str, register: crate::tracing::DynamicRegister) -> Self {
        Self::build_with_register(id, |_| {}, true, register).await
    }

    async fn build_with_register(
        id: &str,
        adjust: impl FnOnce(&mut crate::node::NodeConfig),
        ring_is_gateway: bool,
        register: crate::tracing::DynamicRegister,
    ) -> Self {
        let config_args = crate::config::ConfigArgs {
            id: Some(id.to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let mut node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        // A gateway needs no configured remote gateway to build, and accepts
        // unidentified inbound connections, which is the path under test.
        node_config.is_gateway = true;
        adjust(&mut node_config);
        let (notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, _ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        node_config.is_gateway = ring_is_gateway;
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        node_config.is_gateway = true;
        let (result_router_tx, _result_router_rx) = mpsc::channel(100);
        let task_monitor = crate::node::background_task_monitor::BackgroundTaskMonitor::new();
        let op_manager = Arc::new(
            crate::node::OpManager::new(
                notification_tx,
                ops_ch_channel,
                &node_config,
                register,
                connection_manager,
                result_router_tx,
                &task_monitor,
            )
            .expect("build OpManager"),
        );
        op_manager.ring.attach_op_manager(&op_manager);
        let mut mgr = P2pConnManager::build(
            &node_config,
            op_manager,
            crate::tracing::DynamicRegister::new(vec![]),
            &task_monitor,
        )
        .await
        .expect("build P2pConnManager");
        let (conn_events_tx, conn_events_rx) = mpsc::channel(64);
        mgr.conn_event_tx = Some(conn_events_tx);
        // As a node whose transport has a QUIC endpoint, so promotions give
        // the transport its key; `quic_off_gives_no_transport_a_key` turns it
        // off.
        mgr.transport_has_quic = true;
        let (handshake_tx, handshake_rx) = mpsc::channel(128);
        Self {
            token: NEXT_HARNESS.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            mgr,
            state: EventListenerState::new(),
            handshake: HandshakeCommandSender::for_test(handshake_tx),
            handshake_rx,
            notification_rx,
            _conn_events_rx: conn_events_rx,
        }
    }

    /// [`Self::use_addr`] for the remote address of a handshake event.
    fn use_event_addr(&self, event: &HandshakeEvent) {
        match event {
            HandshakeEvent::InboundConnection { connection, .. }
            | HandshakeEvent::OutboundEstablished { connection, .. } => {
                self.use_addr(connection.remote_addr())
            }
            HandshakeEvent::OutboundFailed { peer, .. } => {
                if let Some(addr) = peer.socket_addr() {
                    self.use_addr(addr)
                }
            }
        }
    }

    /// Record that this harness uses `addr`, panicking if another harness
    /// in this process already did (see [`ADDRESS_OWNERS`]).
    fn use_addr(&self, addr: SocketAddr) {
        let owner = *ADDRESS_OWNERS
            .lock()
            .unwrap()
            .entry(addr)
            .or_insert(self.token);
        assert_eq!(
            owner, self.token,
            "{addr} is already used by another test; give this test its own address"
        );
    }

    /// Wait until the task of the open connection at `addr`, if any, has
    /// handled every event sent to it so far: a barrier sent through the same
    /// channel is acknowledged after them.
    async fn settle(&self, addr: SocketAddr) {
        let Some(entry) = self.mgr.connections.get(&addr) else {
            return;
        };
        let (ack, acked) = tokio::sync::oneshot::channel();
        entry
            .sender
            .send(Right(ConnEvent::Barrier(ack)))
            .await
            .expect("the connection's task is running");
        acked
            .await
            .expect("the connection's task acknowledges the barrier");
    }

    /// The keys the transport of the connection at `addr` (an
    /// `IdleConnection`) has been given, once its task has handled
    /// everything sent to it.
    async fn transport_keys(&self, addr: SocketAddr) -> Vec<TransportPublicKey> {
        self.settle(addr).await;
        TRANSPORT_KEYS
            .lock()
            .unwrap()
            .get(&addr)
            .cloned()
            .unwrap_or_default()
    }

    /// The key decisions recorded for `addr` ([`is_transport_kind`]), once
    /// the connection's task has handled everything sent to it, so a real
    /// transport has recorded what it took.
    async fn transport_seen(&self, addr: SocketAddr) -> Vec<ConnIdentity> {
        self.settle(addr).await;
        TRANSPORT_METRICS
            .conn_identity_from(addr)
            .into_iter()
            .filter(|kind| is_transport_kind(*kind))
            .collect()
    }

    fn own_key(&self) -> TransportPublicKey {
        (*self.mgr.bridge.op_manager.ring.connection_manager.pub_key).clone()
    }

    /// A connection established by the transport. `peer` is `Some` for a
    /// dial, `None` for an inbound connection.
    async fn establish(
        &mut self,
        addr: SocketAddr,
        peer: Option<PeerKeyLocation>,
        transient: bool,
    ) {
        self.use_addr(addr);
        self.mgr
            .handle_successful_connection(
                peer,
                Box::new(IdleConnection::new(addr)),
                &mut self.state,
                transient,
                &self.handshake,
                IdentitySource::Dialled,
                None,
            )
            .await
            .expect("handle_successful_connection");
        assert!(self.mgr.connections.contains_key(&addr), "connection kept");
        self.assert_open_transports_match();
    }

    /// The outbound dial path: `HandshakeEvent::OutboundEstablished`.
    async fn dial(&mut self, addr: SocketAddr, key: &TransportPublicKey) {
        self.establish(addr, Some(PeerKeyLocation::new(key.clone(), addr)), false)
            .await;
    }

    /// The gateway inbound path: an inbound connection with no expectation.
    async fn accept(&mut self, addr: SocketAddr) {
        self.establish(addr, None, true).await;
    }

    /// A ConnectRequest from the connection at `remote` naming `joiner`,
    /// which the handler passes on.
    async fn connect_request(&mut self, remote: SocketAddr, joiner: PeerKeyLocation) {
        assert!(
            self.try_connect_request(remote, joiner).await,
            "message is passed on"
        );
    }

    /// As [`Self::connect_request`], for a request the handler drops.
    async fn refused_connect_request(&mut self, remote: SocketAddr, joiner: PeerKeyLocation) {
        assert!(
            !self.try_connect_request(remote, joiner).await,
            "message is dropped"
        );
    }

    /// A ConnectRequest from the connection at `remote` naming `joiner`;
    /// returns whether the handler passed it on.
    async fn try_connect_request(&mut self, remote: SocketAddr, joiner: PeerKeyLocation) -> bool {
        self.use_addr(remote);
        let tx = Transaction::new::<ConnectMsg>();
        let msg = NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request {
            id: tx,
            payload: ConnectRequest {
                desired_location: Location::new(0.5),
                joiner,
                ttl: 4,
                visited: VisitedPeers::new(&tx),
                uphill_budget: 8,
                native_offer: None,
            },
        }));
        let result = self
            .mgr
            .handle_transport_event(
                Some(ConnEvent::InboundMessage(IncomingMessage::with_remote(
                    msg, remote,
                ))),
                &mut self.state,
                &self.handshake,
            )
            .await
            .expect("handle_transport_event");
        match result {
            EventResult::Event(_) => true,
            EventResult::Continue => false,
        }
    }

    /// A ConnectPeer (connect op accepted `peer`) for an existing connection.
    async fn connect_peer(&mut self, peer: PeerKeyLocation) {
        assert!(
            self.try_connect_peer(peer).await,
            "the existing connection must be reused"
        );
    }

    /// As [`Self::connect_peer`], returning whether the callback got `Ok`.
    async fn try_connect_peer(&mut self, peer: PeerKeyLocation) -> bool {
        if let Some(addr) = peer.socket_addr() {
            self.use_addr(addr);
        }
        let (callback, mut result_rx) = mpsc::channel::<crate::message::ConnectResult>(1);
        self.mgr
            .handle_connect_peer(
                peer,
                Box::new(callback),
                Transaction::new::<ConnectMsg>(),
                &self.handshake,
                &mut self.state,
                false,
                crate::transport::NatAttemptOrigin::ConnectAcceptor,
                crate::operations::connect::native::DialTransport::Udp,
            )
            .await
            .expect("handle_connect_peer");
        matches!(result_rx.try_recv(), Ok(Ok(_)))
    }

    /// An inbound connection matched to an expected-inbound registration
    /// (`NodeEvent::ExpectPeerConnection`) for the peer the connect op dialled
    /// under `dialled`, as the handshake driver reports it: not transient.
    async fn accept_expected(&mut self, addr: SocketAddr, dialled: &TransportPublicKey) {
        self.accept_matched(addr, HandshakeInboundMatch::Expected(Some(dialled.clone())))
            .await;
    }

    /// As [`Self::accept_expected`], for a registration that carried no key.
    async fn accept_expected_unkeyed(&mut self, addr: SocketAddr) {
        self.accept_matched(addr, HandshakeInboundMatch::Expected(None))
            .await;
    }

    async fn accept_matched(&mut self, addr: SocketAddr, matched: HandshakeInboundMatch) {
        self.handshake_event(HandshakeEvent::InboundConnection {
            transaction: None,
            matched,
            connection: Box::new(IdleConnection::new(addr)),
            transient: false,
        })
        .await;
        assert!(self.mgr.connections.contains_key(&addr), "connection kept");
        self.assert_open_transports_match();
    }

    /// A handshake event, handled by the event loop's handler.
    /// Stands in for the listener's first-frame report of the native
    /// connection at `addr`: the entry's own, or the one held beside it.
    fn prove_native(&mut self, addr: SocketAddr) {
        let id = match self.mgr.held_native.get(&addr) {
            Some(held) => held.connection_id,
            None => self.mgr.connections[&addr].connection_id,
        };
        self.mgr.on_native_first_frame(addr, id);
    }

    async fn handshake_event(&mut self, event: HandshakeEvent) {
        self.use_event_addr(&event);
        self.mgr
            .handle_handshake_action(event, &mut self.state, &self.handshake)
            .await
            .expect("handle_handshake_action");
    }

    /// Nothing this node holds is keyed by its own key: not the
    /// key-to-address map, not a connection entry, not the ring.
    fn assert_own_key_absent(&self) {
        let own = self.own_key();
        assert!(
            !self.mgr.addr_by_pub_key.contains_key(&own),
            "addr_by_pub_key holds this node's key"
        );
        assert!(
            self.mgr
                .connections
                .values()
                .all(|entry| entry.pub_key() != Some(&own)),
            "a connection is recorded under this node's key"
        );
        assert!(
            self.mgr
                .bridge
                .op_manager
                .ring
                .connection_manager
                .get_peer_by_pub_key(&own)
                .is_none(),
            "the ring holds a connection under this node's key"
        );
    }

    fn ring_key_at(&self, addr: SocketAddr) -> Option<TransportPublicKey> {
        self.mgr
            .bridge
            .op_manager
            .ring
            .connection_manager
            .get_peer_by_addr(addr)
            .map(|peer| peer.pub_key().clone())
    }

    async fn transport_closed(&mut self, addr: SocketAddr) {
        let connection_id = self.mgr.connections[&addr].connection_id;
        self.mgr
            .handle_transport_event(
                Some(ConnEvent::TransportClosed {
                    remote_addr: addr,
                    error: TransportError::ConnectionClosed(addr),
                    connection_id,
                    reason: crate::tracing::DisconnectReason::Timeout,
                }),
                &mut self.state,
                &self.handshake,
            )
            .await
            .expect("handle_transport_event");
        assert!(!self.mgr.connections.contains_key(&addr));
        self.assert_open_transports_match();
    }

    /// The connection manager's open-transport set, which the relay reads
    /// for its QUIC-native decision, holds exactly the bridge's connection
    /// map's addresses.
    fn assert_open_transports_match(&self) {
        let map: std::collections::BTreeSet<SocketAddr> =
            self.mgr.connections.keys().copied().collect();
        assert_eq!(
            self.mgr
                .bridge
                .op_manager
                .ring
                .connection_manager
                .open_transport_addrs(),
            map
        );
    }
}

fn key() -> TransportPublicKey {
    TransportKeypair::new().public().clone()
}

impl Harness {
    /// Record the identity decisions for `addrs`, which this test then owns
    /// (see [`Harness::use_addr`]).
    fn watch(&self, addrs: &[SocketAddr]) {
        for addr in addrs {
            self.use_addr(*addr);
            TRANSPORT_METRICS.watch_conn_identity(*addr);
        }
    }
}

/// The identity decisions the node made for `addr`. Leaves out the counts
/// of a key given to the transport ([`is_transport_kind`]), which
/// [`Harness::transport_seen`] reads: a real transport records its part from
/// the connection's task, after the handler returns.
fn seen(addr: SocketAddr) -> Vec<ConnIdentity> {
    TRANSPORT_METRICS
        .conn_identity_from(addr)
        .into_iter()
        .filter(|kind| !is_transport_kind(*kind))
        .collect()
}

fn is_transport_kind(kind: ConnIdentity) -> bool {
    matches!(
        kind,
        ConnIdentity::TransportKeySent
            | ConnIdentity::TransportKeyUndelivered
            | ConnIdentity::TransportKeySet
            | ConnIdentity::TransportKeySame
            | ConnIdentity::TransportKeyRefused
    )
}

fn is_set(kind: ConnIdentity) -> bool {
    match kind {
        ConnIdentity::SetDialed
        | ConnIdentity::SetProven
        | ConnIdentity::ExpectedInboundBound
        | ConnIdentity::ExpectedInboundUnbound
        | ConnIdentity::SetConnectRequest
        | ConnIdentity::SetConnectPeer
        | ConnIdentity::SameConnectRequest
        | ConnIdentity::SameConnectPeer
        | ConnIdentity::PendingClaimBound => true,
        ConnIdentity::ChangedConnectRequest
        | ConnIdentity::ConnectRequestKnownAddr
        | ConnIdentity::ChangedConnectPeer
        | ConnIdentity::ClaimHeld
        | ConnIdentity::QuietHolderReplaced
        | ConnIdentity::ClaimHeldLong
        | ConnIdentity::OwnKey
        | ConnIdentity::DuplicateKey
        | ConnIdentity::ChangedRingPromotion
        | ConnIdentity::TeardownKeyElsewhere
        | ConnIdentity::TeardownUnidentified
        | ConnIdentity::TeardownKeyUnmapped
        | ConnIdentity::PromotionKeyMismatch
        | ConnIdentity::TransportKeySet
        | ConnIdentity::TransportKeySame
        | ConnIdentity::TransportKeyRefused
        | ConnIdentity::TransportKeySent
        | ConnIdentity::TransportKeyUndelivered => false,
    }
}

/// Ordinary establishment gives the field data a known baseline: a dial, a
/// gateway accepting an unidentified inbound connection that identifies
/// itself and is then accepted by the connect op, and a peer restarting at
/// the same address produce only `set_*` and `same_*` decisions.
#[tokio::test]
async fn ordinary_establishment_counts_only_set_and_same() {
    let mut h = Harness::new("conn-identity-baseline").await;
    let dialed: SocketAddr = "203.0.113.10:4101".parse().unwrap();
    let joiner: SocketAddr = "203.0.113.11:4102".parse().unwrap();
    h.watch(&[dialed, joiner]);
    let (dialed_key, joiner_key) = (key(), key());

    h.dial(dialed, &dialed_key).await;
    assert_eq!(seen(dialed), vec![ConnIdentity::SetDialed]);

    // A joiner reaches the gateway: unidentified until its ConnectRequest.
    // A CONNECT round sends several Requests on one connection.
    h.accept(joiner).await;
    assert!(seen(joiner).is_empty(), "nothing is known at accept");
    h.connect_request(
        joiner,
        PeerKeyLocation::with_unknown_addr(joiner_key.clone()),
    )
    .await;
    h.connect_request(
        joiner,
        PeerKeyLocation::with_unknown_addr(joiner_key.clone()),
    )
    .await;
    h.connect_peer(PeerKeyLocation::new(joiner_key.clone(), joiner))
        .await;
    assert_eq!(
        seen(joiner),
        vec![
            ConnIdentity::SetConnectRequest,
            ConnIdentity::SameConnectRequest,
            ConnIdentity::SameConnectPeer,
        ]
    );

    // The joiner restarts at the same address: the transport hands over a
    // new connection, which replaces the old entry, then identifies itself.
    h.accept(joiner).await;
    h.connect_request(
        joiner,
        PeerKeyLocation::with_unknown_addr(joiner_key.clone()),
    )
    .await;

    for addr in [dialed, joiner] {
        let kinds = seen(addr);
        assert!(
            kinds.iter().all(|k| is_set(*k)),
            "ordinary establishment at {addr} counted {kinds:?}"
        );
    }
    assert_eq!(
        seen(joiner).last(),
        Some(&ConnIdentity::SetConnectRequest),
        "the restarted connection is identified afresh"
    );
}

/// A second ConnectRequest naming another key does not change the
/// connection's key: it counts `changed_connect_request`, the request is
/// dropped, and the connection is closed. Nothing is recorded under the new
/// key, and the first key's mapping goes with the connection.
#[tokio::test]
async fn connect_request_naming_another_key_closes_the_connection() {
    let mut h = Harness::new("conn-identity-changed-request").await;
    let remote: SocketAddr = "203.0.113.20:4201".parse().unwrap();
    h.watch(&[remote]);
    let (first, second) = (key(), key());

    h.accept(remote).await;
    h.connect_request(remote, PeerKeyLocation::with_unknown_addr(first.clone()))
        .await;
    assert_eq!(h.mgr.connections[&remote].pub_key(), Some(&first));
    h.refused_connect_request(remote, PeerKeyLocation::with_unknown_addr(second.clone()))
        .await;

    assert_eq!(
        seen(remote),
        vec![
            ConnIdentity::SetConnectRequest,
            ConnIdentity::ChangedConnectRequest
        ]
    );
    assert!(
        !h.mgr.connections.contains_key(&remote),
        "the connection is closed"
    );
    assert!(!h.mgr.addr_by_pub_key.contains_key(&second));
    assert!(!h.mgr.addr_by_pub_key.contains_key(&first));
}

/// A ConnectRequest that carries the connection's own address, or an
/// unspecified one, next to another key is not the peer naming itself: the
/// request is dropped, and the connection keeps its key and stays open.
#[tokio::test]
async fn relayed_connect_request_carrying_the_relays_address_keeps_the_connection() {
    let mut h = Harness::new("conn-identity-relayed-own-addr").await;
    let relay: SocketAddr = "203.0.113.142:4411".parse().unwrap();
    let (bound, other) = (key(), key());

    h.accept(relay).await;
    h.connect_request(relay, PeerKeyLocation::with_unknown_addr(bound.clone()))
        .await;
    assert_eq!(h.mgr.connections[&relay].pub_key(), Some(&bound));

    h.refused_connect_request(relay, PeerKeyLocation::new(other.clone(), relay))
        .await;
    let unspecified: SocketAddr = "0.0.0.0:1".parse().unwrap();
    h.refused_connect_request(relay, PeerKeyLocation::new(other.clone(), unspecified))
        .await;

    assert!(
        h.mgr.connections.contains_key(&relay),
        "the connection stays open"
    );
    assert_eq!(h.mgr.connections[&relay].pub_key(), Some(&bound));
    assert!(!h.mgr.addr_by_pub_key.contains_key(&other));
}

/// A ConnectRequest with the connection's own address naming the key already
/// bound to the connection is passed on, and the connection keeps that key. An
/// unspecified address is dropped even with the bound key, and on an unbound
/// connection both forms are dropped and bind nothing.
#[tokio::test]
async fn own_addr_connect_request_passes_only_with_the_bound_key() {
    let mut h = Harness::new("conn-identity-known-addr-same-key").await;
    let remote: SocketAddr = "203.0.113.143:4412".parse().unwrap();
    let unbound: SocketAddr = "203.0.113.143:4413".parse().unwrap();
    let unspecified: SocketAddr = "0.0.0.0:1".parse().unwrap();
    let peer = key();

    h.accept(remote).await;
    h.connect_request(remote, PeerKeyLocation::with_unknown_addr(peer.clone()))
        .await;
    h.connect_request(remote, PeerKeyLocation::new(peer.clone(), remote))
        .await;
    h.refused_connect_request(remote, PeerKeyLocation::new(peer.clone(), unspecified))
        .await;
    assert_eq!(h.mgr.connections[&remote].pub_key(), Some(&peer));

    let other = key();
    h.accept(unbound).await;
    h.refused_connect_request(unbound, PeerKeyLocation::new(other.clone(), unspecified))
        .await;
    h.refused_connect_request(unbound, PeerKeyLocation::new(other.clone(), unbound))
        .await;
    assert!(h.mgr.connections.contains_key(&unbound), "kept");
    assert_eq!(h.mgr.connections[&unbound].pub_key(), None, "nothing bound");
    assert!(!h.mgr.addr_by_pub_key.contains_key(&other));
}

/// A ConnectRequest whose joiner address is given as the connection's own
/// remote address counts `connect_request_known_addr` and is not an identity
/// claim: a joiner never knows its own address, so it came from a relay. It
/// binds nothing and, naming a key the connection does not have, is dropped.
/// An unspecified joiner address counts the same and is dropped. One whose
/// joiner address is another known address counts nothing.
#[tokio::test]
async fn connect_request_with_known_addr_counts_known_addr() {
    let mut h = Harness::new("conn-identity-known-addr").await;
    let remote: SocketAddr = "203.0.113.30:4301".parse().unwrap();
    let elsewhere: SocketAddr = "203.0.113.31:4302".parse().unwrap();
    h.watch(&[remote]);

    h.accept(remote).await;
    h.connect_request(remote, PeerKeyLocation::new(key(), elsewhere))
        .await;
    assert!(
        seen(remote).is_empty(),
        "a forwarded request is not a claim"
    );

    h.refused_connect_request(remote, PeerKeyLocation::new(key(), remote))
        .await;
    assert_eq!(seen(remote), vec![ConnIdentity::ConnectRequestKnownAddr]);
    assert_eq!(h.mgr.connections[&remote].pub_key(), None, "nothing bound");

    let unspecified: SocketAddr = "0.0.0.0:1".parse().unwrap();
    h.refused_connect_request(remote, PeerKeyLocation::new(key(), unspecified))
        .await;
    assert_eq!(
        seen(remote),
        vec![
            ConnIdentity::ConnectRequestKnownAddr,
            ConnIdentity::ConnectRequestKnownAddr
        ]
    );
    assert_eq!(h.mgr.connections[&remote].pub_key(), None, "nothing bound");
}

/// A ConnectPeer for an unidentified connection sets its key.
#[tokio::test]
async fn connect_peer_on_unidentified_connection_counts_set() {
    let mut h = Harness::new("conn-identity-set-connect-peer").await;
    let remote: SocketAddr = "203.0.113.40:4401".parse().unwrap();
    h.watch(&[remote]);
    let peer_key = key();

    h.accept(remote).await;
    h.connect_peer(PeerKeyLocation::new(peer_key.clone(), remote))
        .await;

    assert_eq!(seen(remote), vec![ConnIdentity::SetConnectPeer]);
    assert_eq!(h.mgr.connections[&remote].pub_key(), Some(&peer_key));
}

/// A ConnectPeer naming a key other than the connection's is refused: the
/// connect op is told it failed, the connection keeps its key and is not
/// promoted into the ring, and nothing is recorded under the other key.
#[tokio::test]
async fn connect_peer_naming_another_key_is_refused() {
    let mut h = Harness::new("conn-identity-changed-connect-peer").await;
    let remote: SocketAddr = "203.0.113.50:4501".parse().unwrap();
    h.watch(&[remote]);
    let (recorded, other) = (key(), key());

    h.accept(remote).await;
    h.connect_request(remote, PeerKeyLocation::with_unknown_addr(recorded.clone()))
        .await;
    assert!(
        !h.try_connect_peer(PeerKeyLocation::new(other.clone(), remote))
            .await,
        "the ConnectPeer is refused"
    );

    assert_eq!(
        seen(remote),
        vec![
            ConnIdentity::SetConnectRequest,
            ConnIdentity::ChangedConnectPeer,
        ]
    );
    assert_eq!(
        h.mgr.connections[&remote].pub_key(),
        Some(&recorded),
        "the connection keeps its key"
    );
    assert_eq!(h.ring_key_at(remote), None, "nothing is promoted");
    assert!(!h.mgr.addr_by_pub_key.contains_key(&other));

    // The ConnectPeer naming the connection's own key still promotes it.
    h.connect_peer(PeerKeyLocation::new(recorded.clone(), remote))
        .await;
    assert_eq!(h.ring_key_at(remote).as_ref(), Some(&recorded));
}

/// An inbound connection matched to an expected-inbound registration that
/// carried no key starts without a peer identity, exactly like an unexpected
/// one: no key on the connection, nothing in the key-to-address map, nothing
/// in the ring. Only the match is counted.
#[tokio::test]
async fn expected_inbound_without_a_key_starts_without_a_peer_identity() {
    let mut h = Harness::new("conn-identity-expected-no-key").await;
    let remote: SocketAddr = "203.0.113.60:4601".parse().unwrap();
    h.watch(&[remote]);
    h.accept_expected_unkeyed(remote).await;

    assert_eq!(seen(remote), vec![ConnIdentity::ExpectedInboundUnbound]);
    assert_eq!(h.mgr.connections[&remote].pub_key(), None);
    assert!(h.mgr.addr_by_pub_key.is_empty(), "nothing is mapped");
    assert_eq!(h.ring_key_at(remote), None, "not in the ring");
    h.assert_own_key_absent();

    // Its close is the close of an unidentified connection.
    h.transport_closed(remote).await;
    assert_eq!(
        seen(remote),
        vec![
            ConnIdentity::ExpectedInboundUnbound,
            ConnIdentity::TeardownUnidentified
        ]
    );
}

/// Dropping a connection that never identified itself counts
/// `teardown_unidentified`.
#[tokio::test]
async fn dropping_an_unidentified_connection_counts_teardown_unidentified() {
    let mut h = Harness::new("conn-identity-teardown-unidentified").await;
    let remote: SocketAddr = "203.0.113.80:4801".parse().unwrap();
    h.watch(&[remote]);

    h.accept(remote).await;
    let handshake = h.handshake.clone();
    assert!(
        h.mgr
            .drop_connection_by_addr(
                remote,
                &handshake,
                crate::tracing::DisconnectReason::Pruned,
                &mut h.state,
            )
            .await
    );

    assert_eq!(seen(remote), vec![ConnIdentity::TeardownUnidentified]);
}

/// A matched inbound connection whose registration carried no key is named
/// by the ConnectPeer for its address or by the peer's ConnectRequest,
/// whichever comes first; the ConnectPeer promotes it into the ring under
/// the peer's key, and at no point is anything recorded or promoted under
/// this node's own key. Several such connections can be open at once.
#[tokio::test]
async fn expected_inbound_without_a_key_is_identified_by_the_named_peer() {
    let mut h = Harness::new("conn-identity-expected-named").await;
    let by_connect_peer: SocketAddr = "203.0.113.90:4901".parse().unwrap();
    let by_request: SocketAddr = "203.0.113.91:4902".parse().unwrap();
    h.watch(&[by_connect_peer, by_request]);
    let (first, second) = (key(), key());

    h.accept_expected_unkeyed(by_connect_peer).await;
    h.accept_expected_unkeyed(by_request).await;
    h.assert_own_key_absent();

    // ConnectPeer first: it records the key and promotes under it.
    h.connect_peer(PeerKeyLocation::new(first.clone(), by_connect_peer))
        .await;
    h.assert_own_key_absent();
    h.connect_request(
        by_connect_peer,
        PeerKeyLocation::with_unknown_addr(first.clone()),
    )
    .await;
    assert_eq!(
        seen(by_connect_peer),
        vec![
            ConnIdentity::ExpectedInboundUnbound,
            ConnIdentity::SetConnectPeer,
            ConnIdentity::SameConnectRequest,
        ]
    );

    // ConnectRequest first: it records the key; the ConnectPeer that
    // follows promotes under the same key.
    h.connect_request(
        by_request,
        PeerKeyLocation::with_unknown_addr(second.clone()),
    )
    .await;
    assert_eq!(
        h.ring_key_at(by_request),
        None,
        "a request does not promote"
    );
    h.connect_peer(PeerKeyLocation::new(second.clone(), by_request))
        .await;
    assert_eq!(
        seen(by_request),
        vec![
            ConnIdentity::ExpectedInboundUnbound,
            ConnIdentity::SetConnectRequest,
            ConnIdentity::SameConnectPeer,
        ]
    );

    for (addr, peer_key) in [(by_connect_peer, &first), (by_request, &second)] {
        assert_eq!(h.mgr.connections[&addr].pub_key(), Some(peer_key));
        assert_eq!(h.mgr.addr_by_pub_key.get(peer_key), Some(&addr));
        assert_eq!(
            h.ring_key_at(addr).as_ref(),
            Some(peer_key),
            "promoted under the peer's key"
        );
        let kinds = seen(addr);
        assert!(
            kinds.iter().all(|k| is_set(*k)),
            "the expected-inbound path at {addr} counted {kinds:?}"
        );
    }
    h.assert_own_key_absent();

    // A close of one counts nothing: its key is mapped to it.
    h.transport_closed(by_connect_peer).await;
    assert_eq!(
        seen(by_connect_peer).len(),
        3,
        "{:?}",
        seen(by_connect_peer)
    );
    h.assert_own_key_absent();
}

/// A ConnectRequest naming this node's own key counts `own_key` too.
#[tokio::test]
async fn connect_request_naming_own_key_counts_own_key() {
    let mut h = Harness::new("conn-identity-own-key-request").await;
    let remote: SocketAddr = "203.0.113.100:5001".parse().unwrap();
    h.watch(&[remote]);

    h.accept(remote).await;
    let own = h.own_key();
    h.connect_request(remote, PeerKeyLocation::with_unknown_addr(own))
        .await;

    assert_eq!(
        seen(remote),
        vec![ConnIdentity::OwnKey, ConnIdentity::SetConnectRequest]
    );
}

/// A ConnectPeer naming this node's own key counts `own_key` too.
#[tokio::test]
async fn connect_peer_naming_own_key_counts_own_key() {
    let mut h = Harness::new("conn-identity-own-key-connect-peer").await;
    let remote: SocketAddr = "203.0.113.110:5101".parse().unwrap();
    h.watch(&[remote]);

    h.accept(remote).await;
    let own = h.own_key();
    h.connect_peer(PeerKeyLocation::new(own, remote)).await;

    assert_eq!(
        seen(remote),
        vec![ConnIdentity::OwnKey, ConnIdentity::SetConnectPeer]
    );
}

/// A matched inbound connection is recorded and promoted under the key the
/// connect op dialled, as the dial would be. The ConnectPeer that follows
/// (the order when the inbound connection completes first) finds it already
/// in the ring and promotes nothing again; the peer's own ConnectRequest
/// naming the same key changes nothing.
#[tokio::test]
async fn expected_inbound_is_promoted_under_the_dialled_key_once() {
    let mut h = Harness::new("conn-identity-expected-keyed").await;
    let in_order: SocketAddr = "203.0.113.130:5301".parse().unwrap();
    h.watch(&[in_order]);
    let peer = key();

    h.accept_expected(in_order, &peer).await;
    assert_eq!(h.mgr.connections[&in_order].pub_key(), Some(&peer));
    assert_eq!(h.mgr.addr_by_pub_key.get(&peer), Some(&in_order));
    assert_eq!(
        h.ring_key_at(in_order).as_ref(),
        Some(&peer),
        "promoted on arrival"
    );
    assert_eq!(h_count(&h), 1);
    let age = aged_ring_entry(&h, in_order).await;

    h.connect_peer(PeerKeyLocation::new(peer.clone(), in_order))
        .await;
    assert_eq!(h_count(&h), 1, "the ConnectPeer does not add it again");
    assert!(
        ring_age_ms(&h, in_order) >= age,
        "the ConnectPeer added the connection again (its age restarted)"
    );
    h.connect_request(in_order, PeerKeyLocation::with_unknown_addr(peer.clone()))
        .await;
    assert_eq!(
        seen(in_order),
        vec![
            ConnIdentity::ExpectedInboundBound,
            ConnIdentity::SameConnectPeer,
            ConnIdentity::SameConnectRequest,
        ]
    );
    h.assert_own_key_absent();
}

/// How long the ring has held its connection at `addr`. The ring
/// deduplicates by address, so adding a connection again leaves the count
/// unchanged and is visible only as a fresh entry whose age restarts.
fn ring_age_ms(h: &Harness, addr: SocketAddr) -> u64 {
    h.mgr
        .bridge
        .op_manager
        .ring
        .connection_manager
        .get_connection_duration_ms(addr)
        .expect("a ring connection")
}

/// Lets the ring connection at `addr` age, and returns its age.
async fn aged_ring_entry(h: &Harness, addr: SocketAddr) -> u64 {
    tokio::time::sleep(Duration::from_millis(50)).await;
    let age = ring_age_ms(h, addr);
    assert!(age >= 50, "premise: the entry has aged ({age} ms)");
    age
}

fn h_count(h: &Harness) -> usize {
    h.mgr
        .bridge
        .op_manager
        .ring
        .connection_manager
        .connection_count()
}

/// Expected-inbound connections, bound to a dialled key or not, put
/// nothing under this node's key into the key-to-address map, so they do not
/// make a later claim of this node's own key on another connection a
/// duplicate: that claim counts `own_key` alone, and a later claim of another
/// key is refused.
#[tokio::test]
async fn own_key_claim_beside_expected_inbound_connections_is_not_a_duplicate() {
    let mut h = Harness::new("conn-identity-own-key-beside-expected").await;
    let remote: SocketAddr = "203.0.113.140:5401".parse().unwrap();
    let keyed: SocketAddr = "203.0.113.141:5402".parse().unwrap();
    let unkeyed: SocketAddr = "203.0.113.142:5403".parse().unwrap();
    h.watch(&[remote]);

    h.accept_expected(keyed, &key()).await;
    h.accept_expected_unkeyed(unkeyed).await;
    h.assert_own_key_absent();
    h.accept(remote).await;
    let own = h.own_key();
    h.connect_request(remote, PeerKeyLocation::with_unknown_addr(own))
        .await;
    h.refused_connect_request(remote, PeerKeyLocation::with_unknown_addr(key()))
        .await;

    assert_eq!(
        seen(remote),
        vec![
            ConnIdentity::OwnKey,
            ConnIdentity::SetConnectRequest,
            ConnIdentity::ChangedConnectRequest,
        ]
    );
}

/// A ConnectPeer for the peer, as the event loop handles it, with no
/// connection at the address yet: it waits for the dial. Returns the
/// callback's receiver.
async fn pending_connect_peer(
    h: &mut Harness,
    peer: PeerKeyLocation,
) -> mpsc::Receiver<crate::message::ConnectResult> {
    pending_connect_peer_over(
        h,
        peer,
        crate::operations::connect::native::DialTransport::Udp,
    )
    .await
}

/// As [`pending_connect_peer`], dialling over `transport`.
async fn pending_connect_peer_over(
    h: &mut Harness,
    peer: PeerKeyLocation,
    transport: crate::operations::connect::native::DialTransport,
) -> mpsc::Receiver<crate::message::ConnectResult> {
    connect_peer_for(h, peer, transport, false).await
}

/// As [`pending_connect_peer_over`]. `transient` is the ConnectPeer's `is_gw`:
/// whether the requester needs only a transport, not a ring connection.
async fn connect_peer_for(
    h: &mut Harness,
    peer: PeerKeyLocation,
    transport: crate::operations::connect::native::DialTransport,
    transient: bool,
) -> mpsc::Receiver<crate::message::ConnectResult> {
    if let Some(addr) = peer.socket_addr() {
        h.use_addr(addr);
    }
    let (callback, result_rx) = mpsc::channel(1);
    let handshake = h.handshake.clone();
    h.mgr
        .handle_connect_peer(
            peer,
            Box::new(callback),
            Transaction::new::<ConnectMsg>(),
            &handshake,
            &mut h.state,
            transient,
            crate::transport::NatAttemptOrigin::ConnectAcceptor,
            transport,
        )
        .await
        .expect("handle_connect_peer");
    result_rx
}

/// A ConnectPeer whose dial is still pending is answered `Ok` by the matched
/// inbound connection from its address, as by the dial: the connection is
/// the one it asked for, under its key.
#[tokio::test]
async fn pending_connect_peer_is_answered_by_the_matched_inbound_connection() {
    let mut h = Harness::new("conn-identity-expected-answers-pending").await;
    let remote: SocketAddr = "203.0.113.160:5601".parse().unwrap();
    h.watch(&[remote]);
    let peer = key();

    let mut result = pending_connect_peer(&mut h, PeerKeyLocation::new(peer.clone(), remote)).await;
    assert!(result.try_recv().is_err(), "premise: the dial is pending");
    h.accept_expected(remote, &peer).await;

    assert_eq!(result.try_recv(), Ok(Ok((remote, None))));
    assert!(
        !h.state.awaiting_connection.contains_key(&remote),
        "the pending ConnectPeer is cleared"
    );
    assert_eq!(h.ring_key_at(remote).as_ref(), Some(&peer));
    assert_eq!(seen(remote), vec![ConnIdentity::ExpectedInboundBound]);
}

/// At the ring's connection cap a matched inbound connection is refused as a
/// successful dial would be: a pending ConnectPeer gets the same answer, and
/// the connection is dropped with nothing left under its key in the
/// connection map, the key-to-address map or the ring.
#[tokio::test]
async fn matched_inbound_at_the_cap_is_refused_like_a_dial() {
    let mut h = Harness::with_config("conn-identity-expected-at-cap", |config| {
        config.min_number_conn = Some(1);
        config.max_number_conn = Some(2);
    })
    .await;
    for port in [5701, 5702] {
        let addr: SocketAddr = format!("203.0.113.170:{port}").parse().unwrap();
        h.dial(addr, &key()).await;
    }
    assert_eq!(h_count(&h), 2, "premise: at the cap");

    let mut answers = Vec::new();
    for (port, matched) in [(5703, true), (5704, false)] {
        let addr: SocketAddr = format!("203.0.113.171:{port}").parse().unwrap();
        let peer = key();
        let mut result =
            pending_connect_peer(&mut h, PeerKeyLocation::new(peer.clone(), addr)).await;
        let connection = Box::new(IdleConnection::new(addr));
        h.handshake_event(if matched {
            HandshakeEvent::InboundConnection {
                transaction: None,
                matched: HandshakeInboundMatch::Expected(Some(peer.clone())),
                connection,
                transient: false,
            }
        } else {
            HandshakeEvent::OutboundEstablished {
                transaction: Transaction::new::<ConnectMsg>(),
                peer: PeerKeyLocation::new(peer.clone(), addr),
                connection,
                transient: false,
                transport: crate::operations::connect::native::DialTransport::Udp,
                origin: crate::transport::NatAttemptOrigin::ConnectJoiner,
            }
        })
        .await;
        answers.push(result.try_recv());
        assert!(!h.mgr.connections.contains_key(&addr), "dropped");
        assert!(!h.mgr.addr_by_pub_key.contains_key(&peer));
        assert_eq!(h.ring_key_at(addr), None, "not in the ring");
        assert_eq!(h_count(&h), 2);
    }
    assert_eq!(
        answers[0], answers[1],
        "the matched inbound is answered as the dial"
    );
    h.assert_own_key_absent();
}

/// The mock gateway transport's accepted connections, offered to the
/// handshake driver as `InboundConnectionHandler` offers the real ones.
struct MockAcceptor(
    mpsc::Receiver<crate::transport::PeerConnection<crate::transport::mock_transport::MockSocket>>,
);

impl crate::transport::InboundAcceptor for MockAcceptor {
    fn next_connection(&mut self) -> crate::transport::NextConnection<'_> {
        Box::pin(async move {
            self.0
                .recv()
                .await
                .map(|conn| Box::new(conn) as Box<dyn PeerConnectionApi>)
        })
    }
}

/// This node as a gateway on a mock-socket transport, run through the real
/// handshake driver, and one remote peer on the same mock network.
struct DriverRig {
    driver: HandshakeHandler,
    commands: HandshakeCommandSender,
    channels: crate::transport::mock_transport::Channels,
    gw_key: TransportPublicKey,
    gw_addr: SocketAddr,
    peer_key: TransportPublicKey,
    peer_addr: SocketAddr,
    peer_outbound: crate::transport::connection_handler::OutboundConnectionHandler<
        crate::transport::mock_transport::MockSocket,
    >,
    /// For a peer run as a gateway: its accepted connections, kept open so
    /// its listener keeps running.
    _peer_accepted: Option<
        mpsc::Receiver<
            crate::transport::PeerConnection<crate::transport::mock_transport::MockSocket>,
        >,
    >,
}

impl DriverRig {
    async fn new(h: &Harness) -> Self {
        Self::with_clock(h, Arc::new(crate::util::time_source::InstantTimeSrc::new())).await
    }

    async fn with_clock(h: &Harness, clock: crate::util::time_source::DynTimeSource) -> Self {
        Self::build(h, clock, false).await
    }

    /// The remote peer runs as a gateway, so a dial to it succeeds without
    /// it dialling back.
    async fn with_gateway_peer(h: &Harness) -> Self {
        Self::build(
            h,
            Arc::new(crate::util::time_source::InstantTimeSrc::new()),
            true,
        )
        .await
    }

    async fn build(
        h: &Harness,
        clock: crate::util::time_source::DynTimeSource,
        peer_is_gateway: bool,
    ) -> Self {
        use crate::transport::mock_transport::{
            PacketDropPolicy, create_mock_gateway, create_mock_peer,
        };
        let channels: crate::transport::mock_transport::Channels = Default::default();
        let (gw_key, (gw_outbound, gw_accepted), gw_addr) =
            create_mock_gateway(PacketDropPolicy::ReceiveAll, channels.clone())
                .await
                .expect("mock gateway");
        let (peer_key, peer_outbound, peer_addr, peer_accepted) = if peer_is_gateway {
            let (key, (outbound, accepted), addr) =
                create_mock_gateway(PacketDropPolicy::ReceiveAll, channels.clone())
                    .await
                    .expect("mock peer gateway");
            (key, outbound, addr, Some(accepted))
        } else {
            let (key, outbound, addr) =
                create_mock_peer(PacketDropPolicy::ReceiveAll, channels.clone())
                    .await
                    .expect("mock peer");
            (key, outbound, addr, None)
        };
        let (driver, commands) = HandshakeHandler::new(
            Box::new(MockAcceptor(gw_accepted)),
            Arc::new(gw_outbound),
            h.mgr.bridge.op_manager.ring.connection_manager.clone(),
            h.mgr.bridge.op_manager.ring.router.clone(),
            None,
            true,
            None,
            clock,
        );
        Self {
            driver,
            commands,
            channels,
            gw_key,
            gw_addr,
            peer_key,
            peer_addr,
            peer_outbound,
            _peer_accepted: peer_accepted,
        }
    }

    /// The next handshake event, not yet handled.
    async fn next_event(&mut self) -> HandshakeEvent {
        use futures::StreamExt;
        tokio::time::timeout(Duration::from_secs(20), self.driver.next())
            .await
            .expect("the driver reports an event")
            .expect("the driver is running")
    }

    /// The connect op expects the peer, through the event loop's handler,
    /// and the driver has processed the registration when this returns.
    async fn expect_peer(&self) {
        P2pConnManager::handle_expect_peer_connection(
            self.peer_addr,
            self.peer_key.clone(),
            &self.commands,
        );
        let (done, processed) = tokio::sync::oneshot::channel();
        assert!(self.commands.try_send(HandshakeCommand::Barrier(done)));
        tokio::time::timeout(Duration::from_secs(5), processed)
            .await
            .expect("the driver processes commands")
            .expect("the driver is running");
    }

    /// The peer dials this node; returns the dial, which completes once the
    /// transport handshake does.
    fn peer_dials(&self) -> tokio::task::JoinHandle<bool> {
        let outbound = self.peer_outbound.clone();
        let (gw_key, gw_addr) = (self.gw_key.clone(), self.gw_addr);
        tokio::spawn(async move {
            let pending = OutboundConnector::connect(
                &outbound,
                gw_key,
                gw_addr,
                crate::transport::NatAttemptOrigin::ConnectJoiner,
            )
            .await;
            matches!(
                tokio::time::timeout(Duration::from_secs(10), pending).await,
                Ok(Ok(_))
            )
        })
    }

    /// The next handshake event, handled by the event loop's handler.
    async fn handle_next_event(&mut self, h: &mut Harness) -> &'static str {
        use futures::StreamExt;
        let event = tokio::time::timeout(Duration::from_secs(20), self.driver.next())
            .await
            .expect("the driver reports an event")
            .expect("the driver is running");
        let kind = match &event {
            HandshakeEvent::InboundConnection { .. } => "inbound",
            HandshakeEvent::OutboundEstablished { .. } => "outbound_established",
            HandshakeEvent::OutboundFailed { .. } => "outbound_failed",
        };
        h.use_event_addr(&event);
        h.mgr
            .handle_handshake_action(event, &mut h.state, &self.commands)
            .await
            .expect("handle_handshake_action");
        kind
    }

    /// The connect op's ConnectPeer for the peer, as the event loop handles
    /// it; returns the callback's receiver.
    async fn connect_peer(&self, h: &mut Harness) -> mpsc::Receiver<crate::message::ConnectResult> {
        h.use_addr(self.peer_addr);
        let (callback, result_rx) = mpsc::channel(1);
        h.mgr
            .handle_connect_peer(
                PeerKeyLocation::new(self.peer_key.clone(), self.peer_addr),
                Box::new(callback),
                Transaction::new::<ConnectMsg>(),
                &self.commands,
                &mut h.state,
                false,
                crate::transport::NatAttemptOrigin::ConnectAcceptor,
                crate::operations::connect::native::DialTransport::Udp,
            )
            .await
            .expect("handle_connect_peer");
        result_rx
    }
}

/// End to end through the real handshake driver and a mock-socket
/// transport, in the order where the peer's handshake reaches us before we
/// dial it: the transport accepts it as an inbound connection, the driver
/// matches it to the expectation, and it is recorded and promoted under the
/// key the connect op dialled. The ConnectPeer that follows reuses it and
/// promotes nothing again. This node's key is never stored or promoted.
///
/// The simulation rarely takes the matched path: its hole punches complete
/// on the dialling side, and the other way in, a reconnection accepted from
/// an address with a live session while an expectation for it is live, needs
/// a restart inside the expectation window (see
/// `restart_accept_with_a_live_expectation_binds_a_claim`). So this test and
/// that one cover it. The watched
/// `expected_inbound_bound` record is counted only when the driver reported
/// the connection as matched with a key, so it proves the matched path ran.
#[tokio::test]
async fn expected_inbound_matched_by_the_handshake_driver_gets_the_peer_key() {
    let mut h = Harness::new("conn-identity-expected-driver").await;
    let mut rig = DriverRig::new(&h).await;
    h.watch(&[rig.peer_addr]);

    rig.expect_peer().await;
    let dial = rig.peer_dials();
    assert_eq!(rig.handle_next_event(&mut h).await, "inbound");
    assert!(dial.await.expect("dial task"), "the peer's dial completes");

    let peer_addr = rig.peer_addr;
    assert_eq!(
        seen(peer_addr),
        vec![ConnIdentity::ExpectedInboundBound],
        "the driver matched the connection to the expectation"
    );
    assert_eq!(h.mgr.connections[&peer_addr].pub_key(), Some(&rig.peer_key));
    assert_eq!(h.mgr.addr_by_pub_key.get(&rig.peer_key), Some(&peer_addr));
    assert_eq!(
        h.ring_key_at(peer_addr).as_ref(),
        Some(&rig.peer_key),
        "promoted under the dialled key"
    );
    assert_eq!(h_count(&h), 1);
    h.assert_own_key_absent();
    let age = aged_ring_entry(&h, peer_addr).await;

    let mut result = rig.connect_peer(&mut h).await;
    assert!(
        matches!(result.try_recv(), Ok(Ok(_))),
        "ConnectPeer reuses the inbound connection"
    );
    assert_eq!(h_count(&h), 1, "the ConnectPeer does not add it again");
    assert!(
        ring_age_ms(&h, peer_addr) >= age,
        "the ConnectPeer added the connection again (its age restarted)"
    );
    assert_eq!(
        seen(peer_addr),
        vec![
            ConnIdentity::ExpectedInboundBound,
            ConnIdentity::SameConnectPeer
        ]
    );
    assert_eq!(
        h.transport_seen(peer_addr).await,
        vec![
            ConnIdentity::TransportKeySent,
            ConnIdentity::TransportKeySet
        ],
        "the inbound transport learned the dialled key once, at the promotion \
         on arrival, and not again for the ConnectPeer"
    );
    h.assert_own_key_absent();
}

/// The order the connect op normally produces: the expectation, then the
/// ConnectPeer, whose dial is handled first. Here that dial fails (the peer
/// is unreachable until after the NAT deadline), and then the peer's own
/// handshake reaches us. The matched inbound connection must still be linked
/// in the ring under the key the connect op dialled; the ConnectPeer's
/// callback has already reported the failed dial, as before.
#[tokio::test]
async fn expected_inbound_after_a_failed_dial_is_promoted_under_the_dialled_key() {
    let mut h = Harness::new("conn-identity-expected-failed-dial").await;
    let mut rig = DriverRig::new(&h).await;
    h.watch(&[rig.peer_addr]);
    let peer_addr = rig.peer_addr;

    // Our dial cannot reach the peer: its socket is off the mock network.
    let (_, peer_socket) = rig
        .channels
        .remove(&peer_addr)
        .expect("the peer is on the mock network");

    rig.expect_peer().await;
    let mut result = rig.connect_peer(&mut h).await;
    assert_eq!(rig.handle_next_event(&mut h).await, "outbound_failed");
    assert!(
        matches!(result.try_recv(), Ok(Err(None))),
        "the ConnectPeer callback reports the failed dial"
    );
    assert!(!h.mgr.connections.contains_key(&peer_addr));
    assert!(
        failed_addrs(&h).contains(&peer_addr),
        "premise: the failed dial is recorded for CONNECT routing"
    );

    // The peer comes back and dials us; the expectation still holds.
    rig.channels.insert(peer_addr, peer_socket);
    let dial = rig.peer_dials();
    assert_eq!(rig.handle_next_event(&mut h).await, "inbound");
    assert!(dial.await.expect("dial task"), "the peer's dial completes");

    assert_eq!(seen(peer_addr), vec![ConnIdentity::ExpectedInboundBound]);
    assert_eq!(h.mgr.connections[&peer_addr].pub_key(), Some(&rig.peer_key));
    assert_eq!(
        h.ring_key_at(peer_addr).as_ref(),
        Some(&rig.peer_key),
        "linked in the ring under the dialled key"
    );
    assert!(
        !failed_addrs(&h).contains(&peer_addr),
        "a connected peer is no longer avoided, as after a successful dial"
    );
    assert_eq!(h_count(&h), 1);
    assert_eq!(
        h.transport_seen(peer_addr).await,
        vec![
            ConnIdentity::TransportKeySent,
            ConnIdentity::TransportKeySet
        ],
        "the inbound transport learned the dialled key at promotion"
    );
    h.assert_own_key_absent();
}

fn failed_addrs(h: &Harness) -> Vec<SocketAddr> {
    h.mgr
        .bridge
        .op_manager
        .ring
        .connection_manager
        .recently_failed_addrs()
}

/// A handshake from the expected address that arrives after
/// `EXPECTED_INBOUND_WINDOW` is not the connection the connect op asked for
/// (the address may since be someone else's): it is matched, counted as
/// `expected_inbound_unbound`, starts without a key and is not promoted.
#[tokio::test]
async fn expected_inbound_after_the_window_is_not_bound_to_the_key() {
    let mut h = Harness::new("conn-identity-expected-window").await;
    let clock = crate::util::time_source::SharedMockTimeSource::new();
    let mut rig = DriverRig::with_clock(&h, Arc::new(clock.clone())).await;
    h.watch(&[rig.peer_addr]);
    let peer_addr = rig.peer_addr;

    rig.expect_peer().await;
    clock.advance_time(
        crate::node::network_bridge::handshake::EXPECTED_INBOUND_WINDOW + Duration::from_secs(1),
    );
    let dial = rig.peer_dials();
    assert_eq!(rig.handle_next_event(&mut h).await, "inbound");
    assert!(dial.await.expect("dial task"), "the peer's dial completes");

    assert_eq!(seen(peer_addr), vec![ConnIdentity::ExpectedInboundUnbound]);
    assert_eq!(h.mgr.connections[&peer_addr].pub_key(), None);
    assert!(!h.mgr.addr_by_pub_key.contains_key(&rig.peer_key));
    assert_eq!(h.ring_key_at(peer_addr), None, "not promoted");
    h.assert_own_key_absent();

    // The unmatched connection is then named by the remote with a key other
    // than the one the connect op dialled: the remote's key is bound, and
    // the connect op's ConnectPeer for the dialled key is refused.
    let named = key();
    h.connect_request(peer_addr, PeerKeyLocation::with_unknown_addr(named.clone()))
        .await;
    assert!(
        !h.try_connect_peer(PeerKeyLocation::new(rig.peer_key.clone(), peer_addr))
            .await,
        "the ConnectPeer for the dialled key is refused"
    );
    assert_eq!(
        seen(peer_addr),
        vec![
            ConnIdentity::ExpectedInboundUnbound,
            ConnIdentity::SetConnectRequest,
            ConnIdentity::ChangedConnectPeer,
        ]
    );
    assert_eq!(h.mgr.connections[&peer_addr].pub_key(), Some(&named));
    assert!(!h.mgr.addr_by_pub_key.contains_key(&rig.peer_key));
    assert_eq!(h.ring_key_at(peer_addr), None, "not promoted");
}

/// End to end through the real driver: the driver matches an inbound
/// connection to an expectation for a key that a dialled connection at
/// another address still holds. The claim is held back, and bound and
/// promoted when the dialled connection closes.
#[tokio::test]
async fn driver_matched_claim_held_by_a_dial_is_bound_when_the_dial_closes() {
    let mut h = Harness::new("conn-identity-driver-held").await;
    let mut rig = DriverRig::new(&h).await;
    let dialled_at: SocketAddr = "203.0.113.192:5813".parse().unwrap();
    let peer_addr = rig.peer_addr;
    h.watch(&[peer_addr]);

    h.dial(dialled_at, &rig.peer_key).await;
    rig.expect_peer().await;
    let dial = rig.peer_dials();
    assert_eq!(rig.handle_next_event(&mut h).await, "inbound");
    assert!(dial.await.expect("dial task"), "the peer's dial completes");

    assert_eq!(seen(peer_addr), vec![ConnIdentity::ClaimHeld]);
    assert_eq!(h.mgr.connections[&peer_addr].pub_key(), None);
    assert_eq!(h.ring_key_at(peer_addr), None);
    assert_eq!(h.mgr.addr_by_pub_key.get(&rig.peer_key), Some(&dialled_at));

    h.transport_closed(dialled_at).await;
    assert_eq!(
        seen(peer_addr),
        vec![ConnIdentity::ClaimHeld, ConnIdentity::PendingClaimBound]
    );
    assert_eq!(h.mgr.addr_by_pub_key.get(&rig.peer_key), Some(&peer_addr));
    assert_eq!(h.ring_key_at(peer_addr).as_ref(), Some(&rig.peer_key));
    h.assert_own_key_absent();
}

/// End to end: once our dial to the expected peer succeeds, its expectation
/// is gone, so a later inbound connection from the same address (here the
/// peer reconnecting) reaches the driver as unexpected and is not bound to
/// the dialled key.
#[tokio::test]
async fn inbound_after_a_successful_dial_is_unexpected() {
    let mut h = Harness::new("conn-identity-dial-then-inbound").await;
    let mut rig = DriverRig::with_gateway_peer(&h).await;
    let peer_addr = rig.peer_addr;

    h.watch(&[peer_addr]);

    rig.expect_peer().await;
    let mut result = rig.connect_peer(&mut h).await;
    assert_eq!(rig.handle_next_event(&mut h).await, "outbound_established");
    assert!(matches!(result.try_recv(), Ok(Ok(_))), "the dial succeeded");
    assert_eq!(
        h.transport_seen(peer_addr).await,
        vec![
            ConnIdentity::TransportKeySent,
            ConnIdentity::TransportKeySame
        ],
        "the dialled transport already held the key it is promoted under"
    );
    // The drop the dial sent reaches the driver before what follows.
    let (done, processed) = tokio::sync::oneshot::channel();
    assert!(rig.commands.try_send(HandshakeCommand::Barrier(done)));
    processed.await.expect("the driver is running");

    let dial = rig.peer_dials();
    let event = rig.next_event().await;
    let HandshakeEvent::InboundConnection { matched, .. } = &event else {
        panic!("expected the peer's inbound connection, got {event:?}");
    };
    assert_eq!(
        *matched,
        HandshakeInboundMatch::Unexpected,
        "the expectation for {peer_addr} was dropped"
    );
    drop(event);
    assert!(dial.await.expect("dial task"), "the peer's dial completes");
}

/// A successful dial to an address drops that address's expectation, so a
/// later inbound connection from it is not bound to the dialled key.
#[tokio::test]
async fn successful_dial_drops_the_expectation_for_its_address() {
    let mut h = Harness::new("conn-identity-dial-drops-expectation").await;
    let addr: SocketAddr = "203.0.113.180:5801".parse().unwrap();
    while h.handshake_rx.try_recv().is_ok() {}
    h.handshake_event(HandshakeEvent::OutboundEstablished {
        transaction: Transaction::new::<ConnectMsg>(),
        peer: PeerKeyLocation::new(key(), addr),
        connection: Box::new(IdleConnection::new(addr)),
        transient: false,
        transport: crate::operations::connect::native::DialTransport::Udp,
        origin: crate::transport::NatAttemptOrigin::ConnectJoiner,
    })
    .await;
    let mut dropped = false;
    while let Ok(command) = h.handshake_rx.try_recv() {
        if matches!(command, HandshakeCommand::DropConnection { addr: a } if a == addr) {
            dropped = true;
        }
    }
    assert!(
        dropped,
        "the driver is told to drop the expectation for {addr}"
    );
}

/// A contract hosting entry for `peer`, as a neighbour's announcement
/// records it, so teardown's per-peer cleanup is observable.
fn seed_neighbour_hosting(h: &Harness, peer: &TransportPublicKey) -> ContractInstanceId {
    let id = ContractInstanceId::new([7u8; 32]);
    h.mgr.bridge.op_manager.neighbor_hosting.handle_message(
        peer,
        crate::message::NeighborHostingMessage::HostingAnnounce {
            added: vec![id],
            removed: vec![],
            is_response: true,
        },
    );
    assert!(
        neighbour_hosts(h, peer, &id),
        "premise: the entry is recorded"
    );
    id
}

fn neighbour_hosts(h: &Harness, peer: &TransportPublicKey, id: &ContractInstanceId) -> bool {
    h.mgr
        .bridge
        .op_manager
        .neighbor_hosting
        .contracts_for_peer(peer)
        .contains(id)
}

/// The teardown paths of a connection, so one test can drive each.
#[derive(Debug, Clone, Copy)]
enum Teardown {
    TransportClosed,
    ExplicitDrop,
    UnpromotedSweep,
    Replacement,
}

impl Teardown {
    const ALL: [Self; 4] = [
        Self::TransportClosed,
        Self::ExplicitDrop,
        Self::UnpromotedSweep,
        Self::Replacement,
    ];

    async fn run(self, h: &mut Harness, addr: SocketAddr) {
        let handshake = h.handshake.clone();
        match self {
            Self::TransportClosed => h.transport_closed(addr).await,
            Self::ExplicitDrop => {
                assert!(
                    h.mgr
                        .drop_connection_by_addr(
                            addr,
                            &handshake,
                            crate::tracing::DisconnectReason::Pruned,
                            &mut h.state,
                        )
                        .await
                );
            }
            Self::UnpromotedSweep => {
                h.mgr
                    .drop_zombie_connection(addr, &handshake, &mut h.state)
                    .await
            }
            Self::Replacement => {
                // A transient connection's replacement only releases its
                // slot; the per-peer cleanup runs for one that is not (an
                // expired transient, or a ring connection). A dial replaces
                // it: an inbound replacement registers a transient slot for
                // the address first.
                h.mgr
                    .bridge
                    .op_manager
                    .ring
                    .connection_manager
                    .drop_transient(addr);
                h.dial(addr, &key()).await;
            }
        }
    }
}

/// Teardown of a connection with no key runs no per-peer cleanup, so state
/// held under this node's own key survives it on every path; teardown of a
/// keyed connection still clears that peer's state.
#[tokio::test]
async fn teardown_of_an_unkeyed_connection_runs_no_per_peer_cleanup() {
    let mut h = Harness::new("conn-identity-teardown-own-key").await;
    let own = h.own_key();
    for (i, path) in Teardown::ALL.into_iter().enumerate() {
        let unkeyed: SocketAddr = format!("203.0.113.150:{}", 5500 + i).parse().unwrap();
        let id = seed_neighbour_hosting(&h, &own);
        h.accept(unkeyed).await;
        path.run(&mut h, unkeyed).await;
        assert!(
            neighbour_hosts(&h, &own, &id),
            "{path:?} of an unkeyed connection cleared state held under this node's key"
        );

        let keyed: SocketAddr = format!("203.0.113.151:{}", 5500 + i).parse().unwrap();
        let peer = key();
        h.dial(keyed, &peer).await;
        let id = seed_neighbour_hosting(&h, &peer);
        path.run(&mut h, keyed).await;
        assert!(
            !neighbour_hosts(&h, &peer, &id),
            "{path:?} of a keyed connection must clear that peer's state"
        );
    }
}

/// A zombie-sweep cap eviction of a QUIC-native transport ends it with a
/// CONNECTION_CLOSE (`NODE_DROPPED_PEER`) that the remote receives, so a peer
/// whose link was evicted learns at once instead of sending into a dead link
/// until its own idle timeout. Driven through the real sweep (plan, reap, the
/// real per-connection task and native connection) and asserted on what the
/// remote sees.
#[test]
fn zombie_sweep_reap_of_a_native_transport_closes_it_for_the_remote() {
    crate::transport::native_pair_testing::run_native_pair(
        "zombie-sweep-native-close",
        |conn, peer| async move {
            tokio::time::pause();
            // max_connections 4: the global cap is 2.
            let mut h = Harness::with_config("zombie-sweep-native-close", |config| {
                config.max_number_of_connections(4);
            })
            .await;
            let native = conn.remote_addr();
            h.use_addr(native);
            h.mgr
                .handle_successful_connection(
                    None,
                    conn,
                    &mut h.state,
                    true,
                    &h.handshake,
                    IdentitySource::Dialled,
                    None,
                )
                .await
                .expect("handle_successful_connection");
            assert!(h.mgr.connections.contains_key(&native), "connection kept");
            let busy_a: SocketAddr = "198.51.100.71:7001".parse().unwrap();
            let busy_b: SocketAddr = "198.51.100.72:7001".parse().unwrap();
            h.accept(busy_a).await;
            h.accept(busy_b).await;
            peer.settle(Duration::from_millis(200)).await;
            assert!(peer.is_open(), "premise: the link is open before the sweep");

            // All three are past the zombie age and in use; the native one is
            // the least recently used, so the cap evicts it.
            tokio::time::advance(Duration::from_secs(1000)).await;
            let now = tokio::time::Instant::now();
            for (addr, idle_secs) in [(native, 50), (busy_a, 1), (busy_b, 2)] {
                h.mgr.connections[&addr]
                    .link_use
                    .record(now - Duration::from_secs(idle_secs));
            }
            let handshake = h.handshake.clone();
            let mut state = zombie_sweep::ZombieSweepState::new(now);
            h.mgr
                .sweep_zombie_transports(&handshake, &mut state, &mut h.state, true)
                .await;
            assert_eq!(state.cap_evictions_total, 1, "the sweep cap-evicted it");
            assert!(!h.mgr.connections.contains_key(&native));
            assert!(h.mgr.connections.contains_key(&busy_a));
            assert!(h.mgr.connections.contains_key(&busy_b));

            peer.settle(Duration::from_secs(1)).await;
            assert_eq!(
                peer.close_code_from_node(),
                Some(u64::from(
                    crate::transport::metrics::QuicCloseCode::NodeDroppedPeer.code()
                )),
                "the remote must receive CONNECTION_CLOSE when the sweep evicts its link"
            );
        },
    );
}

/// The sweep applied to a real connection map (cap 2, from
/// `max_connections` 4): of four in-use unpromoted transports, the two least
/// recently used are cap-evicted, EXCEPT one whose remote sent a
/// ConnectRequest (stamped through the listener's own
/// `record_link_use_request`) within the protection window, which survives
/// although it is the least recently used. Evicted transports leave the map
/// and each logs its eviction line.
#[tokio::test(start_paused = true)]
async fn sweep_cap_evicts_least_recent_but_spares_a_transport_mid_join() {
    let mut h = Harness::with_config("zombie-sweep-cap-mid-join", |config| {
        config.max_number_of_connections(4);
    })
    .await;
    let fresh: SocketAddr = "198.51.100.61:7001".parse().unwrap();
    let recent: SocketAddr = "198.51.100.62:7001".parse().unwrap();
    let stale: SocketAddr = "198.51.100.63:7001".parse().unwrap();
    let mid_join: SocketAddr = "198.51.100.64:7001".parse().unwrap();
    for addr in [fresh, recent, stale, mid_join] {
        h.accept(addr).await;
    }
    // Past the zombie age threshold, so all four are candidates for the cap.
    tokio::time::advance(Duration::from_secs(1000)).await;
    let now = tokio::time::Instant::now();
    let stamp = |addr: SocketAddr, idle_secs: u64| {
        h.mgr.connections[&addr]
            .link_use
            .record(now - Duration::from_secs(idle_secs));
    };
    stamp(fresh, 1);
    stamp(recent, 20);
    stamp(stale, 40);
    // The least recently used, but its remote sent a ConnectRequest 60 s ago:
    // stamped by the function the listener calls on every inbound message.
    let tx = Transaction::new::<ConnectMsg>();
    let request = NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request {
        id: tx,
        payload: ConnectRequest {
            desired_location: Location::new(0.5),
            joiner: PeerKeyLocation::new(key(), mid_join),
            ttl: 4,
            visited: VisitedPeers::new(&tx),
            uphill_budget: 8,
            native_offer: None,
        },
    }));
    assert!(zombie_sweep::record_link_use_request(
        &h.mgr.connections[&mid_join].link_use,
        &request,
        now - Duration::from_secs(60),
    ));

    let handshake = h.handshake.clone();
    let mut state = zombie_sweep::ZombieSweepState::new(now);
    h.mgr
        .sweep_zombie_transports(&handshake, &mut state, &mut h.state, true)
        .await;

    assert!(h.mgr.connections.contains_key(&mid_join), "mid-join spared");
    assert!(h.mgr.connections.contains_key(&fresh), "most recent kept");
    assert!(!h.mgr.connections.contains_key(&recent), "evicted by cap");
    assert!(!h.mgr.connections.contains_key(&stale), "evicted by cap");
    assert_eq!(state.cap_evictions_total, 2);
    assert_eq!(
        state.eviction_lines_logged_total(),
        2,
        "each cap eviction logs its info line"
    );
}

/// The source a connection's identity was bound from, if it has one.
fn bound_source(h: &Harness, addr: SocketAddr) -> Option<IdentitySource> {
    h.mgr.connections[&addr].identity.source()
}

/// A connection the node dialled keeps the dialled key: the remote's
/// ConnectRequest naming another key is dropped and the connection closed,
/// and nothing is recorded or promoted under the named key.
#[tokio::test]
async fn dialled_connection_is_closed_when_its_peer_names_another_key() {
    let mut h = Harness::new("conn-identity-dialled-renamed").await;
    let remote: SocketAddr = "198.51.100.150:5501".parse().unwrap();
    h.watch(&[remote]);
    let (dialled, named) = (key(), key());

    h.dial(remote, &dialled).await;
    assert_eq!(bound_source(&h, remote), Some(IdentitySource::Dialled));
    assert_eq!(h.ring_key_at(remote).as_ref(), Some(&dialled));
    h.refused_connect_request(remote, PeerKeyLocation::with_unknown_addr(named.clone()))
        .await;

    assert_eq!(
        seen(remote),
        vec![ConnIdentity::SetDialed, ConnIdentity::ChangedConnectRequest]
    );
    assert!(!h.mgr.connections.contains_key(&remote), "closed");
    assert!(!h.mgr.addr_by_pub_key.contains_key(&named));
    assert!(!h.mgr.addr_by_pub_key.contains_key(&dialled));
    assert_eq!(h.ring_key_at(remote), None, "pruned from the ring");
    assert!(
        h.mgr
            .bridge
            .op_manager
            .ring
            .connection_manager
            .get_peer_by_pub_key(&named)
            .is_none()
    );
}

/// A matched expected-inbound binding is a claim: the address matched, and
/// the key is the one the connect op dialled, not one the remote named. When
/// the remote then names another key in its own ConnectRequest (another
/// peer reached us from the address inside the expectation window), the
/// connection is closed, and nothing stays recorded or promoted under either
/// key.
#[tokio::test]
async fn matched_claim_is_closed_when_the_peer_names_another_key() {
    let mut h = Harness::new("conn-identity-matched-renamed").await;
    let remote: SocketAddr = "198.51.100.202:7201".parse().unwrap();
    h.watch(&[remote]);
    let (expected, named) = (key(), key());

    h.accept_expected(remote, &expected).await;
    assert_eq!(bound_source(&h, remote), Some(IdentitySource::Claimed));
    assert_eq!(h.ring_key_at(remote).as_ref(), Some(&expected));
    h.refused_connect_request(remote, PeerKeyLocation::with_unknown_addr(named.clone()))
        .await;

    assert_eq!(
        seen(remote),
        vec![
            ConnIdentity::ExpectedInboundBound,
            ConnIdentity::ChangedConnectRequest
        ]
    );
    assert!(!h.mgr.connections.contains_key(&remote), "closed");
    assert!(!h.mgr.addr_by_pub_key.contains_key(&expected));
    assert!(!h.mgr.addr_by_pub_key.contains_key(&named));
    assert_eq!(h.ring_key_at(remote), None);
    h.assert_own_key_absent();
}

/// The same two claims in the other order, on an unmatched connection: the
/// remote names itself first, then the connect op's ConnectPeer names the key
/// it dialled for the address. The connection keeps the remote's key, the
/// ConnectPeer is refused, and nothing is promoted.
#[tokio::test]
async fn self_named_connection_refuses_a_connect_peer_for_another_key() {
    let mut h = Harness::new("conn-identity-named-then-connect-peer").await;
    let remote: SocketAddr = "198.51.100.170:5701".parse().unwrap();
    h.watch(&[remote]);
    let (named, dialled) = (key(), key());

    h.accept(remote).await;
    h.connect_request(remote, PeerKeyLocation::with_unknown_addr(named.clone()))
        .await;
    assert!(
        !h.try_connect_peer(PeerKeyLocation::new(dialled.clone(), remote))
            .await
    );

    assert_eq!(
        seen(remote),
        vec![
            ConnIdentity::SetConnectRequest,
            ConnIdentity::ChangedConnectPeer
        ]
    );
    assert_eq!(h.mgr.connections[&remote].pub_key(), Some(&named));
    assert_eq!(h.ring_key_at(remote), None);
    assert!(!h.mgr.addr_by_pub_key.contains_key(&dialled));
}

/// A matched expected-inbound claim for a key that a dialled connection at
/// another address still holds is not bound: the new connection continues
/// unidentified and unpromoted, with the claim pending, and the dialled
/// connection keeps the key's address. When the dialled connection closes
/// (a peer that restarted at a new address, whose old session times out),
/// the pending claim is bound and the connection promoted under the key,
/// and the peer's state is not lost in between.
#[tokio::test]
async fn matched_claim_held_by_a_dial_is_bound_when_the_dial_closes() {
    let mut h = Harness::new("conn-identity-matched-held").await;
    let dialled_at: SocketAddr = "198.51.100.203:7202".parse().unwrap();
    let claimed_at: SocketAddr = "203.0.113.181:5802".parse().unwrap();
    h.watch(&[dialled_at, claimed_at]);
    let peer = key();

    h.dial(dialled_at, &peer).await;
    h.accept_expected(claimed_at, &peer).await;

    assert_eq!(seen(claimed_at), vec![ConnIdentity::ClaimHeld]);
    assert_eq!(h.mgr.connections[&claimed_at].pub_key(), None);
    assert!(h.mgr.connections[&claimed_at].identity.pending().is_some());
    assert_eq!(h.ring_key_at(claimed_at), None, "not promoted");
    assert_eq!(h.mgr.addr_by_pub_key.get(&peer), Some(&dialled_at));
    assert_eq!(h.ring_key_at(dialled_at).as_ref(), Some(&peer));

    let hosted = seed_neighbour_hosting(&h, &peer);
    h.transport_closed(dialled_at).await;
    assert!(
        neighbour_hosts(&h, &peer, &hosted),
        "the peer stays in the ring through the bound claim, so its state is kept"
    );
    assert_eq!(
        seen(claimed_at),
        vec![ConnIdentity::ClaimHeld, ConnIdentity::PendingClaimBound]
    );
    assert_eq!(h.mgr.connections[&claimed_at].pub_key(), Some(&peer));
    assert_eq!(bound_source(&h, claimed_at), Some(IdentitySource::Claimed));
    assert_eq!(h.mgr.addr_by_pub_key.get(&peer), Some(&claimed_at));
    assert_eq!(
        h.ring_key_at(claimed_at).as_ref(),
        Some(&peer),
        "promoted, as the match would have been"
    );
    h.assert_own_key_absent();
}

/// A ConnectRequest claim held back by a dial outside the ring is bound when
/// the dial closes, so the restarted peer's later requests are passed on; it
/// is not promoted, since a request does not promote and the dial had no
/// ring place to take.
#[tokio::test]
async fn connect_request_claim_held_by_a_dial_is_bound_when_the_dial_closes() {
    let mut h = Harness::new("conn-identity-request-held-released").await;
    let dialled_at: SocketAddr = "203.0.113.183:5804".parse().unwrap();
    let claimed_at: SocketAddr = "203.0.113.184:5805".parse().unwrap();
    h.watch(&[claimed_at]);
    let peer = key();

    h.dial(dialled_at, &peer).await;
    h.mgr
        .bridge
        .op_manager
        .ring
        .connection_manager
        .prune_alive_connection(dialled_at);
    h.accept(claimed_at).await;
    h.refused_connect_request(claimed_at, PeerKeyLocation::with_unknown_addr(peer.clone()))
        .await;
    h.transport_closed(dialled_at).await;

    assert_eq!(h.mgr.connections[&claimed_at].pub_key(), Some(&peer));
    assert_eq!(
        h.ring_key_at(claimed_at),
        None,
        "a request does not promote"
    );
    h.connect_request(claimed_at, PeerKeyLocation::with_unknown_addr(peer.clone()))
        .await;
    assert_eq!(
        seen(claimed_at),
        vec![
            ConnIdentity::ClaimHeld,
            ConnIdentity::PendingClaimBound,
            ConnIdentity::SameConnectRequest,
        ]
    );
}

/// Two dials of one key at two addresses: the second waits while the first
/// is heard from, and is bound and promoted when the first closes.
#[tokio::test]
async fn a_second_dial_of_a_key_waits_for_the_first() {
    let mut h = Harness::new("conn-identity-dial-dial").await;
    let first: SocketAddr = "203.0.113.190:5811".parse().unwrap();
    let second: SocketAddr = "203.0.113.191:5812".parse().unwrap();
    h.watch(&[first, second]);
    let peer = key();

    h.dial(first, &peer).await;
    h.dial(second, &peer).await;
    assert_eq!(seen(first), vec![ConnIdentity::SetDialed]);
    assert_eq!(seen(second), vec![ConnIdentity::ClaimHeld]);
    assert_eq!(h.mgr.addr_by_pub_key.get(&peer), Some(&first));
    let hosted = seed_neighbour_hosting(&h, &peer);

    h.transport_closed(first).await;
    assert_eq!(h.mgr.addr_by_pub_key.get(&peer), Some(&second));
    assert_eq!(h.ring_addr_of(&peer), Some(second));
    assert!(
        neighbour_hosts(&h, &peer, &hosted),
        "the peer stays in the ring"
    );
}

/// A retry pass does at most `MAX_PENDING_CLAIM_WORK_PER_PASS` replacements,
/// reports that work is left, and keeps the pending-claim flag set; the next
/// pass finishes the rest.
#[tokio::test]
async fn a_retry_pass_does_bounded_work() {
    let mut h = Harness::new("conn-identity-retry-bounded").await;
    let total = MAX_PENDING_CLAIM_WORK_PER_PASS + 3;
    let mut pairs = Vec::new();
    let mut clocks = Vec::new();
    for i in 0..total {
        let holder: SocketAddr = format!("198.51.100.28:{}", 7000 + 2 * i).parse().unwrap();
        let claimant: SocketAddr = format!("198.51.100.28:{}", 7001 + 2 * i).parse().unwrap();
        let peer = key();
        clocks.push(h.dial_with_receipt(holder, &peer).await);
        h.accept_expected(claimant, &peer).await;
        pairs.push((holder, claimant, peer));
    }
    for clock in &clocks {
        clock.go_quiet(identity::HOLD_WINDOW + Duration::from_secs(1));
    }
    let handshake = h.handshake.clone();
    let replaced = |h: &Harness| {
        pairs
            .iter()
            .filter(|(holder, _, _)| !h.mgr.connections.contains_key(holder))
            .count()
    };

    assert!(
        h.mgr.retry_pending_claims(&handshake, &mut h.state).await,
        "work is left"
    );
    assert_eq!(replaced(&h), MAX_PENDING_CLAIM_WORK_PER_PASS);
    assert!(h.mgr.addr_by_pub_key.may_have_pending_claims());

    assert!(!h.mgr.retry_pending_claims(&handshake, &mut h.state).await);
    assert_eq!(replaced(&h), total);
    for (_, claimant, peer) in &pairs {
        assert_eq!(h.ring_addr_of(peer), Some(*claimant));
    }
    assert!(!h.mgr.addr_by_pub_key.may_have_pending_claims());
}

/// A ConnectRequest naming a key that a dialled connection at another address
/// holds is dropped and leaves the requesting connection unidentified; the
/// dialled connection keeps the key's address.
#[tokio::test]
async fn connect_request_claim_of_a_key_held_by_a_dial_is_dropped() {
    let mut h = Harness::new("conn-identity-request-held").await;
    let dialled_at: SocketAddr = "203.0.113.190:5901".parse().unwrap();
    let claimed_at: SocketAddr = "203.0.113.191:5902".parse().unwrap();
    h.watch(&[claimed_at]);
    let peer = key();

    h.dial(dialled_at, &peer).await;
    h.accept(claimed_at).await;
    h.refused_connect_request(claimed_at, PeerKeyLocation::with_unknown_addr(peer.clone()))
        .await;

    assert_eq!(seen(claimed_at), vec![ConnIdentity::ClaimHeld]);
    assert!(h.mgr.connections.contains_key(&claimed_at), "left open");
    assert_eq!(h.mgr.connections[&claimed_at].pub_key(), None);
    assert_eq!(h.mgr.addr_by_pub_key.get(&peer), Some(&dialled_at));
}

/// One connection per key applies to dials too. An outbound dial for a key
/// that a live claimed connection holds in the ring waits: it is not bound
/// or promoted, so the ring keeps the key at one address. When the holder
/// closes, the dial is bound (as a key bound after waiting) and promoted.
#[tokio::test]
async fn a_dial_waits_for_a_live_holder_of_its_key() {
    let mut h = Harness::new("conn-identity-dial-after-claim").await;
    let claimed_at: SocketAddr = "203.0.113.200:6001".parse().unwrap();
    let dialled_at: SocketAddr = "203.0.113.201:6002".parse().unwrap();
    h.watch(&[claimed_at, dialled_at]);
    let peer = key();

    h.accept_expected(claimed_at, &peer).await;
    let ring_before = h_count(&h);
    h.dial(dialled_at, &peer).await;

    assert_eq!(seen(dialled_at), vec![ConnIdentity::ClaimHeld]);
    assert_eq!(h.mgr.connections[&dialled_at].pub_key(), None);
    assert_eq!(h.ring_key_at(dialled_at), None);
    assert_eq!(
        h_count(&h),
        ring_before,
        "the key stays in the ring at one address"
    );
    assert_eq!(h.ring_addr_of(&peer), Some(claimed_at));
    assert_eq!(h.mgr.addr_by_pub_key.get(&peer), Some(&claimed_at));

    h.transport_closed(claimed_at).await;
    assert_eq!(h.mgr.connections[&dialled_at].pub_key(), Some(&peer));
    assert_eq!(bound_source(&h, dialled_at), Some(IdentitySource::Claimed));
    assert_eq!(h.ring_addr_of(&peer), Some(dialled_at));
}

/// This node as a NON-gateway on a mock-socket transport with the real
/// handshake driver, and a remote gateway at a fixed address that this node
/// dials. The remote can then be stopped and a new node started at its
/// address, with the same key or another one, which reconnects to this
/// node. A non-gateway accepts that reconnection only on its restart path
/// (an intro from an address with an established session).
struct RestartRig {
    driver: HandshakeHandler,
    commands: HandshakeCommandSender,
    channels: crate::transport::mock_transport::Channels,
    node_key: TransportPublicKey,
    node_addr: SocketAddr,
    remote_addr: SocketAddr,
    remote: Option<(
        crate::transport::connection_handler::OutboundConnectionHandler<
            crate::transport::mock_transport::MockSocket,
        >,
        mpsc::Receiver<
            crate::transport::PeerConnection<crate::transport::mock_transport::MockSocket>,
        >,
    )>,
}

impl RestartRig {
    /// `ports` are this node's and the remote's, unique per test: identity
    /// telemetry is watched per address, process-wide.
    async fn new(h: &Harness, ports: (u16, u16), remote_keypair: TransportKeypair) -> Self {
        use crate::transport::mock_transport::create_mock_node_at_addr;
        let channels: crate::transport::mock_transport::Channels = Default::default();
        let node_addr: SocketAddr = (Ipv4Addr::LOCALHOST, ports.0).into();
        let remote_addr: SocketAddr = (Ipv4Addr::LOCALHOST, ports.1).into();
        let node_keypair = TransportKeypair::new();
        let node_key = node_keypair.public().clone();
        let (node_outbound, node_accepted) =
            create_mock_node_at_addr(false, node_addr, node_keypair, channels.clone())
                .await
                .expect("mock node");
        let remote = create_mock_node_at_addr(true, remote_addr, remote_keypair, channels.clone())
            .await
            .expect("mock remote");
        let (driver, commands) = HandshakeHandler::new(
            Box::new(MockAcceptor(node_accepted)),
            Arc::new(node_outbound),
            h.mgr.bridge.op_manager.ring.connection_manager.clone(),
            h.mgr.bridge.op_manager.ring.router.clone(),
            None,
            false,
            None,
            Arc::new(crate::util::time_source::InstantTimeSrc::new()),
        );
        Self {
            driver,
            commands,
            channels,
            node_key,
            node_addr,
            remote_addr,
            remote: Some(remote),
        }
    }

    /// The next handshake event, handled by the event loop's handler.
    async fn handle_next_event(&mut self, h: &mut Harness) -> &'static str {
        use futures::StreamExt;
        let event = tokio::time::timeout(Duration::from_secs(20), self.driver.next())
            .await
            .expect("the driver reports an event")
            .expect("the driver is running");
        let kind = match &event {
            HandshakeEvent::InboundConnection {
                matched: HandshakeInboundMatch::Expected(Some(_)),
                ..
            } => "inbound_matched",
            HandshakeEvent::InboundConnection { .. } => "inbound",
            HandshakeEvent::OutboundEstablished { .. } => "outbound_established",
            HandshakeEvent::OutboundFailed { .. } => "outbound_failed",
        };
        h.use_event_addr(&event);
        h.mgr
            .handle_handshake_action(event, &mut h.state, &self.commands)
            .await
            .expect("handle_handshake_action");
        kind
    }

    /// The connect op dials the remote under `key`, and the dial completes.
    async fn dial_remote(&mut self, h: &mut Harness, key: &TransportPublicKey) {
        let (callback, mut result_rx) = mpsc::channel(1);
        h.mgr
            .handle_connect_peer(
                PeerKeyLocation::new(key.clone(), self.remote_addr),
                Box::new(callback),
                Transaction::new::<ConnectMsg>(),
                &self.commands,
                &mut h.state,
                false,
                crate::transport::NatAttemptOrigin::ConnectJoiner,
                crate::operations::connect::native::DialTransport::Udp,
            )
            .await
            .expect("handle_connect_peer");
        assert_eq!(self.handle_next_event(h).await, "outbound_established");
        assert!(
            matches!(result_rx.try_recv(), Ok(Ok(_))),
            "the dial succeeded"
        );
    }

    /// A connect op expects the remote's address under `key`; the driver has
    /// processed the registration when this returns.
    async fn expect_remote(&self, key: &TransportPublicKey) {
        P2pConnManager::handle_expect_peer_connection(
            self.remote_addr,
            key.clone(),
            &self.commands,
        );
        let (done, processed) = tokio::sync::oneshot::channel();
        assert!(self.commands.try_send(HandshakeCommand::Barrier(done)));
        tokio::time::timeout(Duration::from_secs(5), processed)
            .await
            .expect("the driver processes commands")
            .expect("the driver is running");
    }

    /// Stops the remote and starts a new node at its address with `keypair`,
    /// which dials this node. Returns the dial, which yields whether it
    /// completed and the restarted node, kept so its transport stays up
    /// while the test inspects. The old remote's socket only removes its own
    /// registration when it is dropped (see `MockSocket::registered`), so the
    /// new node can start at the address at once.
    async fn restart_remote(
        &mut self,
        keypair: TransportKeypair,
    ) -> tokio::task::JoinHandle<RestartedRemote> {
        use crate::transport::mock_transport::create_mock_node_at_addr;
        drop(self.remote.take());
        let (outbound, accepted) =
            create_mock_node_at_addr(false, self.remote_addr, keypair, self.channels.clone())
                .await
                .expect("restarted remote");
        let (node_key, node_addr) = (self.node_key.clone(), self.node_addr);
        tokio::spawn(async move {
            let pending = OutboundConnector::connect(
                &outbound,
                node_key,
                node_addr,
                crate::transport::NatAttemptOrigin::ConnectJoiner,
            )
            .await;
            let connection = tokio::time::timeout(Duration::from_secs(10), pending)
                .await
                .ok()
                .and_then(Result::ok);
            RestartedRemote {
                connected: connection.is_some(),
                _connection: connection,
                _node: (outbound, accepted),
            }
        })
    }
}

/// A restarted remote from [`RestartRig::restart_remote`].
struct RestartedRemote {
    connected: bool,
    _connection: Option<Box<dyn PeerConnectionApi>>,
    _node: (
        crate::transport::connection_handler::OutboundConnectionHandler<
            crate::transport::mock_transport::MockSocket,
        >,
        mpsc::Receiver<
            crate::transport::PeerConnection<crate::transport::mock_transport::MockSocket>,
        >,
    ),
}

/// A non-gateway accepts a reconnection from an address it has an
/// established session with (the remote restarted there), and the handshake
/// driver matches it to an expectation for that address that is still live.
/// The connection is bound to the expected key as a claim, replacing the
/// dialled connection at the address, and `expected_inbound_bound` is
/// counted on a node that is not a gateway.
#[tokio::test]
async fn restart_accept_with_a_live_expectation_binds_a_claim() {
    let mut h = Harness::new("conn-identity-restart-accept").await;
    let remote_keypair = TransportKeypair::new();
    let remote_key = remote_keypair.public().clone();
    let mut rig = RestartRig::new(&h, (49311, 49321), remote_keypair.clone()).await;
    let remote_addr = rig.remote_addr;
    h.watch(&[remote_addr]);

    rig.dial_remote(&mut h, &remote_key).await;
    assert_eq!(bound_source(&h, remote_addr), Some(IdentitySource::Dialled));
    rig.expect_remote(&remote_key).await;

    let dial = rig.restart_remote(remote_keypair).await;
    assert_eq!(
        rig.handle_next_event(&mut h).await,
        "inbound_matched",
        "the reconnection is accepted and matched to the live expectation"
    );

    assert_eq!(
        seen(remote_addr),
        vec![ConnIdentity::SetDialed, ConnIdentity::ExpectedInboundBound]
    );
    assert_eq!(h.mgr.connections[&remote_addr].pub_key(), Some(&remote_key));
    assert_eq!(bound_source(&h, remote_addr), Some(IdentitySource::Claimed));
    assert_eq!(h.mgr.addr_by_pub_key.get(&remote_key), Some(&remote_addr));
    assert_eq!(h.ring_key_at(remote_addr).as_ref(), Some(&remote_key));
    h.assert_own_key_absent();
    let restarted = dial.await.expect("dial task");
    assert!(restarted.connected, "the restarted node's dial completes");
}

/// As above, but another peer, with another key, reconnects from the address
/// inside the expectation window. The match binds the expected key as a
/// claim; when the peer names its own key in a ConnectRequest, the connection
/// is closed and nothing stays recorded or promoted under either key.
#[tokio::test]
async fn restart_accept_by_another_peer_is_closed_when_it_names_itself() {
    let mut h = Harness::new("conn-identity-restart-other-peer").await;
    let first_keypair = TransportKeypair::new();
    let first_key = first_keypair.public().clone();
    let mut rig = RestartRig::new(&h, (49312, 49322), first_keypair).await;
    let remote_addr = rig.remote_addr;
    h.watch(&[remote_addr]);

    rig.dial_remote(&mut h, &first_key).await;
    rig.expect_remote(&first_key).await;

    let other_keypair = TransportKeypair::new();
    let other_key = other_keypair.public().clone();
    let dial = rig.restart_remote(other_keypair).await;
    assert_eq!(rig.handle_next_event(&mut h).await, "inbound_matched");
    assert_eq!(h.mgr.connections[&remote_addr].pub_key(), Some(&first_key));
    assert_eq!(bound_source(&h, remote_addr), Some(IdentitySource::Claimed));

    h.refused_connect_request(
        remote_addr,
        PeerKeyLocation::with_unknown_addr(other_key.clone()),
    )
    .await;
    assert_eq!(
        seen(remote_addr),
        vec![
            ConnIdentity::SetDialed,
            ConnIdentity::ExpectedInboundBound,
            ConnIdentity::ChangedConnectRequest,
        ]
    );
    assert!(!h.mgr.connections.contains_key(&remote_addr), "closed");
    assert!(!h.mgr.addr_by_pub_key.contains_key(&first_key));
    assert!(!h.mgr.addr_by_pub_key.contains_key(&other_key));
    assert_eq!(h.ring_key_at(remote_addr), None);
    let restarted = dial.await.expect("dial task");
    assert!(restarted.connected, "the other peer's dial completed");
}

/// A clock for a dial's receipt stamp: the time now and the last receipt.
#[derive(Clone, Default)]
struct ReceiptClock {
    now: Arc<std::sync::atomic::AtomicU64>,
    last: Arc<std::sync::atomic::AtomicU64>,
}

impl ReceiptClock {
    fn stamp(&self) -> crate::transport::ReceiptStamp {
        let now = self.now.clone();
        crate::transport::ReceiptStamp::new(
            self.last.clone(),
            Arc::new(std::sync::atomic::AtomicU64::new(0)),
            Arc::new(move || now.load(std::sync::atomic::Ordering::Relaxed)),
        )
    }

    /// Time passes with nothing received.
    fn go_quiet(&self, for_: Duration) {
        self.now
            .fetch_add(for_.as_nanos() as u64, std::sync::atomic::Ordering::Relaxed);
    }

    /// A packet arrives now.
    fn receive(&self) {
        self.last.store(
            self.now.load(std::sync::atomic::Ordering::Relaxed),
            std::sync::atomic::Ordering::Relaxed,
        );
    }
}

impl Harness {
    /// A dial whose transport reports receipt on `clock`.
    async fn dial_with_receipt(
        &mut self,
        addr: SocketAddr,
        key: &TransportPublicKey,
    ) -> ReceiptClock {
        self.use_addr(addr);
        let clock = ReceiptClock::default();
        let connection = IdleConnection {
            addr,
            receipt: Some(clock.stamp()),
            native_joiner: None,
        };
        self.mgr
            .handle_successful_connection(
                Some(PeerKeyLocation::new(key.clone(), addr)),
                Box::new(connection),
                &mut self.state,
                false,
                &self.handshake,
                IdentitySource::Dialled,
                None,
            )
            .await
            .expect("handle_successful_connection");
        clock
    }

    /// An unexpected inbound connection whose transport reports receipt on
    /// the returned clock.
    async fn accept_with_receipt(&mut self, addr: SocketAddr) -> ReceiptClock {
        self.use_addr(addr);
        let clock = ReceiptClock::default();
        let connection = IdleConnection {
            addr,
            receipt: Some(clock.stamp()),
            native_joiner: None,
        };
        self.mgr
            .handle_successful_connection(
                None,
                Box::new(connection),
                &mut self.state,
                true,
                &self.handshake,
                IdentitySource::Claimed,
                None,
            )
            .await
            .expect("handle_successful_connection");
        clock
    }

    /// The address the ring routes `key` to, if any.
    fn ring_addr_of(&self, key: &TransportPublicKey) -> Option<SocketAddr> {
        self.mgr
            .bridge
            .op_manager
            .ring
            .connection_manager
            .get_peer_by_pub_key(key)
            .and_then(|peer| peer.socket_addr())
    }

    fn pending_on(&self, addr: SocketAddr) -> Option<bool> {
        self.mgr.connections[&addr]
            .identity
            .pending()
            .map(|claim| claim.promote)
    }
}

/// A peer that restarted at a new port while this node's dial to its old
/// address is still open: the old dial holds the key only while it is heard
/// from. Once it has been quiet for `HOLD_WINDOW`, the next retry closes it,
/// and its release binds and promotes the new connection, well before the
/// old session's idle timeout. The peer's state is kept, since the peer is
/// back in the ring through the new connection.
#[tokio::test]
async fn restart_at_a_new_port_replaces_the_old_dial_once_it_goes_quiet() {
    let mut h = Harness::new("conn-identity-restart-quiet").await;
    let old: SocketAddr = "198.51.100.1:6001".parse().unwrap();
    let new: SocketAddr = "198.51.100.1:6002".parse().unwrap();
    h.watch(&[old, new]);
    let peer = key();

    let clock = h.dial_with_receipt(old, &peer).await;
    let hosted = seed_neighbour_hosting(&h, &peer);
    h.accept_expected(new, &peer).await;
    assert_eq!(seen(new), vec![ConnIdentity::ClaimHeld]);
    assert_eq!(h.pending_on(new), Some(true));

    clock.go_quiet(identity::HOLD_WINDOW);
    let handshake = h.handshake.clone();
    h.mgr.retry_pending_claims(&handshake, &mut h.state).await;
    assert_eq!(h.pending_on(new), Some(true), "still within the window");
    assert!(h.mgr.connections.contains_key(&old));

    let old_connection_id = h.mgr.connections[&old].connection_id;
    clock.go_quiet(Duration::from_secs(1));
    h.mgr.retry_pending_claims(&handshake, &mut h.state).await;
    assert!(
        !h.mgr.connections.contains_key(&old),
        "the quiet dial is closed"
    );
    assert_eq!(
        seen(old),
        vec![ConnIdentity::SetDialed, ConnIdentity::QuietHolderReplaced]
    );
    assert_eq!(
        seen(new),
        vec![ConnIdentity::ClaimHeld, ConnIdentity::PendingClaimBound]
    );
    assert_eq!(h.mgr.connections[&new].pub_key(), Some(&peer));
    assert_eq!(h.mgr.addr_by_pub_key.get(&peer), Some(&new));
    assert_eq!(
        h.ring_addr_of(&peer),
        Some(new),
        "the ring routes to the new connection only"
    );
    assert!(
        neighbour_hosts(&h, &peer, &hosted),
        "the peer's state is kept"
    );
    assert!(!h.mgr.addr_by_pub_key.may_have_pending_claims());

    // The old session's own close arrives later; it changes nothing.
    let handshake = h.handshake.clone();
    h.mgr
        .handle_transport_event(
            Some(ConnEvent::TransportClosed {
                remote_addr: old,
                error: TransportError::ConnectionClosed(old),
                connection_id: old_connection_id,
                reason: crate::tracing::DisconnectReason::Timeout,
            }),
            &mut h.state,
            &handshake,
        )
        .await
        .expect("handle_transport_event");
    assert_eq!(h.mgr.addr_by_pub_key.get(&peer), Some(&new));
    assert_eq!(h.ring_addr_of(&peer), Some(new));
    assert!(neighbour_hosts(&h, &peer, &hosted));
}

/// A dial that keeps receiving keeps holding its key, however long it has
/// been open.
#[tokio::test]
async fn a_dial_that_keeps_receiving_keeps_holding_its_key() {
    let mut h = Harness::new("conn-identity-dial-receiving").await;
    let old: SocketAddr = "198.51.100.2:6001".parse().unwrap();
    let new: SocketAddr = "198.51.100.2:6002".parse().unwrap();
    let peer = key();

    let clock = h.dial_with_receipt(old, &peer).await;
    h.accept_expected(new, &peer).await;
    let handshake = h.handshake.clone();
    for _ in 0..4 {
        clock.go_quiet(Duration::from_secs(20));
        clock.receive();
        h.mgr.retry_pending_claims(&handshake, &mut h.state).await;
    }
    assert_eq!(h.pending_on(new), Some(true));
    assert_eq!(h.mgr.addr_by_pub_key.get(&peer), Some(&old));
}

/// A restarted joiner's ConnectRequest is passed on, and binds its key, as
/// soon as this node's old dial to it has gone quiet: the quiet dial is
/// replaced on the spot, so the joiner's requests are not dropped for the
/// rest of the old session.
#[tokio::test]
async fn connect_request_replaces_a_quiet_dial() {
    let mut h = Harness::new("conn-identity-request-quiet").await;
    let old: SocketAddr = "198.51.100.3:6001".parse().unwrap();
    let new: SocketAddr = "198.51.100.3:6002".parse().unwrap();
    h.watch(&[new]);
    let peer = key();

    let clock = h.dial_with_receipt(old, &peer).await;
    h.accept(new).await;
    h.refused_connect_request(new, PeerKeyLocation::with_unknown_addr(peer.clone()))
        .await;
    clock.go_quiet(identity::HOLD_WINDOW + Duration::from_secs(1));
    h.connect_request(new, PeerKeyLocation::with_unknown_addr(peer.clone()))
        .await;
    assert_eq!(
        seen(new),
        vec![ConnIdentity::ClaimHeld, ConnIdentity::PendingClaimBound]
    );
    assert!(!h.mgr.connections.contains_key(&old));
    assert_eq!(h.mgr.addr_by_pub_key.get(&peer), Some(&new));
}

/// A pending claim whose connection closes first leaves the dialled holder
/// as it was: its mapping, its ring entry and the peer's state.
#[tokio::test]
async fn closing_a_pending_claimant_leaves_the_holder_untouched() {
    let mut h = Harness::new("conn-identity-claimant-closes").await;
    let holder: SocketAddr = "198.51.100.4:6001".parse().unwrap();
    let claimant: SocketAddr = "198.51.100.4:6002".parse().unwrap();
    let peer = key();

    h.dial(holder, &peer).await;
    let hosted = seed_neighbour_hosting(&h, &peer);
    h.accept_expected(claimant, &peer).await;
    h.transport_closed(claimant).await;

    assert_eq!(h.mgr.addr_by_pub_key.get(&peer), Some(&holder));
    assert_eq!(h.ring_addr_of(&peer), Some(holder));
    assert!(neighbour_hosts(&h, &peer, &hosted));
}

/// Two claims held back by one dial: when the dial closes, the newer
/// connection's claim is bound and promoted, and the older one waits; when
/// the newer connection closes in turn, the older claim is bound.
#[tokio::test]
async fn two_pending_claims_bind_newest_first() {
    let mut h = Harness::new("conn-identity-two-claims").await;
    let holder: SocketAddr = "198.51.100.5:6001".parse().unwrap();
    // The older claim has the higher port, so neither map order nor address
    // order picks the newer one.
    let older: SocketAddr = "198.51.100.5:6003".parse().unwrap();
    let newer: SocketAddr = "198.51.100.5:6002".parse().unwrap();
    let peer = key();

    h.dial(holder, &peer).await;
    h.accept_expected(older, &peer).await;
    h.accept_expected(newer, &peer).await;
    h.transport_closed(holder).await;
    assert_eq!(h.mgr.connections[&newer].pub_key(), Some(&peer));
    assert_eq!(h.ring_key_at(newer).as_ref(), Some(&peer));
    assert_eq!(h.pending_on(older), Some(true), "the older claim waits");

    h.transport_closed(newer).await;
    assert_eq!(h.mgr.connections[&older].pub_key(), Some(&peer));
    assert_eq!(h.ring_addr_of(&peer), Some(older));
}

/// A claimed connection outside the ring holds a key, and a dial and a
/// matched claim for the key both wait behind it. When the dial closes, the
/// holder is unchanged, so the other claim keeps waiting; when the holder
/// closes, the remaining claim is bound and promoted.
#[tokio::test]
async fn a_pending_claim_waits_for_every_holder_of_its_key() {
    let mut h = Harness::new("conn-identity-moved-pending").await;
    let claimed: SocketAddr = "198.51.100.6:6001".parse().unwrap();
    let dialled: SocketAddr = "198.51.100.6:6002".parse().unwrap();
    let pending: SocketAddr = "198.51.100.6:6003".parse().unwrap();
    let peer = key();

    h.accept(claimed).await;
    h.connect_request(claimed, PeerKeyLocation::with_unknown_addr(peer.clone()))
        .await;
    h.dial(dialled, &peer).await;
    h.accept_expected(pending, &peer).await;
    assert_eq!(h.pending_on(pending), Some(true));
    assert!(h.pending_on(dialled).is_some(), "the dial waits");
    assert_eq!(h.mgr.connections[&dialled].pub_key(), None);

    h.transport_closed(dialled).await;
    assert_eq!(
        h.pending_on(pending),
        Some(true),
        "the claimed connection still holds it"
    );
    assert_eq!(h.mgr.addr_by_pub_key.get(&peer), Some(&claimed));

    h.transport_closed(claimed).await;
    assert_eq!(h.mgr.connections[&pending].pub_key(), Some(&peer));
    assert_eq!(h.ring_key_at(pending).as_ref(), Some(&peer));
    assert_eq!(h.ring_addr_of(&peer), Some(pending));
}

/// A claim made pending by an expected-inbound match keeps `promote` when a
/// ConnectRequest on the same connection is also held back, so binding it
/// later promotes the connection.
#[tokio::test]
async fn a_pending_claim_keeps_promote_across_a_later_request() {
    let mut h = Harness::new("conn-identity-promote-merge").await;
    let holder: SocketAddr = "198.51.100.9:6001".parse().unwrap();
    let claimant: SocketAddr = "198.51.100.9:6002".parse().unwrap();
    let peer = key();

    h.dial(holder, &peer).await;
    h.accept_expected(claimant, &peer).await;
    h.refused_connect_request(claimant, PeerKeyLocation::with_unknown_addr(peer.clone()))
        .await;
    assert_eq!(h.pending_on(claimant), Some(true));
    h.transport_closed(holder).await;
    assert_eq!(h.ring_key_at(claimant).as_ref(), Some(&peer));
}

/// A pending claim bound while the ring is at its cap is bound but not
/// promoted, like any promotion at the cap. Here the dial holding the key
/// is outside the ring, so its release frees no ring slot.
#[tokio::test]
async fn a_pending_claim_bound_at_the_cap_is_not_promoted() {
    let mut h = Harness::with_config("conn-identity-pending-at-cap", |config| {
        config.min_number_conn = Some(1);
        config.max_number_conn = Some(2);
    })
    .await;
    let holder: SocketAddr = "198.51.100.10:6001".parse().unwrap();
    let claimant: SocketAddr = "198.51.100.10:6003".parse().unwrap();
    let peer = key();

    h.dial(holder, &peer).await;
    h.mgr
        .bridge
        .op_manager
        .ring
        .connection_manager
        .prune_alive_connection(holder);
    for port in [6004, 6005] {
        let addr: SocketAddr = format!("198.51.100.10:{port}").parse().unwrap();
        h.dial(addr, &key()).await;
    }
    assert_eq!(h_count(&h), 2, "premise: at the cap, without the holder");
    h.accept_expected(claimant, &peer).await;
    assert_eq!(h.pending_on(claimant), Some(true));
    h.transport_closed(holder).await;

    assert_eq!(h.mgr.connections[&claimant].pub_key(), Some(&peer));
    assert_eq!(h.ring_key_at(claimant), None, "refused at the cap");
    assert_eq!(h_count(&h), 2);
}

/// A dialled holder closing on every teardown path binds and promotes the
/// claim it held back.
#[tokio::test]
async fn every_teardown_path_of_the_holder_binds_the_pending_claim() {
    let mut h = Harness::new("conn-identity-pending-teardown-paths").await;
    for (i, path) in Teardown::ALL.into_iter().enumerate() {
        let port = 6100 + 2 * i as u16;
        let holder: SocketAddr = format!("198.51.100.11:{port}").parse().unwrap();
        let claimant: SocketAddr = format!("198.51.100.11:{}", port + 1).parse().unwrap();
        let peer = key();
        h.dial(holder, &peer).await;
        h.accept_expected(claimant, &peer).await;
        path.run(&mut h, holder).await;
        assert_eq!(
            h.mgr.connections[&claimant].pub_key(),
            Some(&peer),
            "{path:?} did not bind the pending claim"
        );
        assert_eq!(
            h.ring_key_at(claimant).as_ref(),
            Some(&peer),
            "{path:?} did not promote"
        );
    }
}

/// A ConnectPeer for an unidentified connection that the ring refuses at
/// its cap leaves the connection unidentified.
#[tokio::test]
async fn connect_peer_refused_at_the_cap_leaves_the_connection_unbound() {
    let mut h = Harness::with_config("conn-identity-connect-peer-at-cap", |config| {
        config.min_number_conn = Some(1);
        config.max_number_conn = Some(2);
    })
    .await;
    for port in [6201, 6202] {
        let addr: SocketAddr = format!("198.51.100.12:{port}").parse().unwrap();
        h.dial(addr, &key()).await;
    }
    let remote: SocketAddr = "198.51.100.12:6203".parse().unwrap();
    let peer = key();
    h.accept(remote).await;
    assert!(
        !h.try_connect_peer(PeerKeyLocation::new(peer.clone(), remote))
            .await
    );
    assert_eq!(h.mgr.connections[&remote].pub_key(), None);
    assert!(!h.mgr.addr_by_pub_key.contains_key(&peer));
}

/// The retry deadline is armed only while a claim may be pending: `None`
/// with no claim kept, set once one is, and `None` again after a retry finds
/// none left.
#[tokio::test]
async fn the_retry_deadline_is_set_only_while_a_claim_may_be_pending() {
    let mut h = Harness::new("conn-identity-retry-deadline").await;
    let holder: SocketAddr = "198.51.100.20:6001".parse().unwrap();
    let claimant: SocketAddr = "198.51.100.20:6002".parse().unwrap();
    let peer = key();
    let retry = PendingClaimRetry::new(Instant::now(), Duration::from_secs(5));
    let deadline = |h: &Harness| retry.deadline(h.mgr.addr_by_pub_key.may_have_pending_claims());

    assert_eq!(deadline(&h), None);
    let clock = h.dial_with_receipt(holder, &peer).await;
    h.accept_expected(claimant, &peer).await;
    assert!(deadline(&h).is_some());
    clock.go_quiet(identity::HOLD_WINDOW + Duration::from_secs(1));
    let handshake = h.handshake.clone();
    h.mgr.retry_pending_claims(&handshake, &mut h.state).await;
    assert_eq!(h.mgr.connections[&claimant].pub_key(), Some(&peer));
    assert_eq!(deadline(&h), None);
}

/// The retry is due once per interval: not before it, at it, and then not
/// again until a full interval later, so a loop that checks on every pass
/// does not retry on every pass.
#[test]
fn the_retry_is_due_once_per_interval() {
    let start = Instant::now();
    let interval = Duration::from_secs(5);
    let mut retry = PendingClaimRetry::new(start, interval);
    assert_eq!(retry.deadline(true), Some(start + interval));
    assert_eq!(retry.deadline(false), None);
    assert!(!retry.take_due(start + Duration::from_secs(4)));
    assert!(retry.take_due(start + interval));
    assert!(
        !retry.take_due(start + interval + Duration::from_millis(1)),
        "due again right after a retry"
    );
    assert_eq!(retry.deadline(true), Some(start + interval * 2));
    assert!(retry.take_due(start + interval * 2));

    // A pass that stopped with work left makes the next one due at once,
    // and the one after that a full interval later.
    let now = start + interval * 2 + Duration::from_millis(1);
    retry.run_again_now(now);
    assert_eq!(retry.deadline(true), Some(now));
    assert!(retry.take_due(now));
    assert_eq!(retry.deadline(true), Some(now + interval));
}

/// `next_wake` returns at the earlier deadline when no event arrives, which
/// is how the retry deadline wakes a quiet event loop.
#[tokio::test(start_paused = true)]
async fn next_wake_returns_at_the_earlier_deadline_without_events() {
    let mut never = futures::stream::pending::<()>();
    let start = Instant::now();
    let retry = start + Duration::from_secs(5);
    let backlog = start + Duration::from_secs(60);
    let wake = zombie_sweep::next_wake(
        &mut never,
        zombie_sweep::earliest(Some(backlog), Some(retry)),
    )
    .await;
    assert!(matches!(wake, zombie_sweep::LoopWake::TimerDue));
    assert_eq!(Instant::now(), retry);
    assert_eq!(zombie_sweep::earliest(None, Some(retry)), Some(retry));
    assert_eq!(zombie_sweep::earliest(Some(backlog), None), Some(backlog));
    assert_eq!(zombie_sweep::earliest(None, None), None);
}

/// The event loop's timer wake-up includes the pending-claim retry deadline,
/// and the loop runs the retry when it is due. Scoped to the event loop's
/// `next_wake` call so the pin cannot be satisfied elsewhere.
#[test]
fn the_event_loop_wakes_for_the_pending_claim_retry() {
    let source = include_str!("../../p2p_protoc.rs");
    let at = source
        .find("wake = zombie_sweep::next_wake(")
        .expect("the event loop's next_wake call");
    let call = &source[at..at + source[at..].find("=> {").expect("end of the call")];
    assert!(
        call.contains(".deadline(ctx.addr_by_pub_key.may_have_pending_claims())"),
        "the loop's timer must include the pending-claim retry deadline: {call}"
    );
    assert!(
        source.contains("pending_claim_retry.take_due(Instant::now())"),
        "the loop must check the retry on every pass"
    );
    // The retry runs in the condition, and its result gates an immediate
    // rerun at statement position inside the branch.
    let call = "&& ctx\n                    .retry_pending_claims(&handshake_cmd_sender, &mut state)\n                    .await\n";
    let at = source.find(call).expect("the loop must run the retry");
    let branch = &source[at..];
    let branch = &branch[..branch.find("\n            }\n").expect("end of the branch")];
    assert!(
        branch.lines().any(|line| line
            .trim()
            .starts_with("pending_claim_retry.run_again_now(Instant::now());")),
        "a pass with work left must make the next one due at once: {branch}"
    );
}

/// Several claims of one key wait on a dial that goes quiet: the retry
/// replaces the dial and binds and promotes only the newest claim. The
/// others keep waiting while it is heard from.
#[tokio::test]
async fn the_retry_binds_the_newest_claim_and_the_rest_wait() {
    let mut h = Harness::new("conn-identity-retry-one-per-key").await;
    let holder: SocketAddr = "198.51.100.21:6001".parse().unwrap();
    let oldest: SocketAddr = "198.51.100.21:6004".parse().unwrap();
    let middle: SocketAddr = "198.51.100.21:6003".parse().unwrap();
    let newest: SocketAddr = "198.51.100.21:6002".parse().unwrap();
    let peer = key();

    let clock = h.dial_with_receipt(holder, &peer).await;
    for claimant in [oldest, middle, newest] {
        h.accept_expected(claimant, &peer).await;
    }
    clock.go_quiet(identity::HOLD_WINDOW + Duration::from_secs(1));
    let handshake = h.handshake.clone();
    h.mgr.retry_pending_claims(&handshake, &mut h.state).await;
    assert_eq!(h.mgr.connections[&newest].pub_key(), Some(&peer));
    assert_eq!(h.ring_addr_of(&peer), Some(newest));

    h.mgr.retry_pending_claims(&handshake, &mut h.state).await;
    assert_eq!(h.pending_on(middle), Some(true));
    assert_eq!(h.pending_on(oldest), Some(true));
    assert_eq!(h.mgr.connections[&middle].pub_key(), None);
    assert_eq!(h.ring_addr_of(&peer), Some(newest));
}

/// Two live sessions under one key (one node leaving through two addresses,
/// or two nodes sharing a key): the second session's claim waits while the
/// first is heard from. It is not bound or promoted, its request is dropped,
/// and the first connection is not closed, however often the retry runs.
#[tokio::test]
async fn two_live_sessions_under_one_key_keep_one_connection() {
    let mut h = Harness::new("conn-identity-two-live-sessions").await;
    let first: SocketAddr = "198.51.100.24:6001".parse().unwrap();
    let second: SocketAddr = "198.51.100.24:6002".parse().unwrap();
    h.watch(&[second]);
    let peer = key();

    let clock = h.accept_with_receipt(first).await;
    h.connect_request(first, PeerKeyLocation::with_unknown_addr(peer.clone()))
        .await;
    h.connect_peer(PeerKeyLocation::new(peer.clone(), first))
        .await;
    h.accept(second).await;
    h.refused_connect_request(second, PeerKeyLocation::with_unknown_addr(peer.clone()))
        .await;
    let handshake = h.handshake.clone();
    for _ in 0..4 {
        clock.go_quiet(Duration::from_secs(20));
        clock.receive();
        h.mgr.retry_pending_claims(&handshake, &mut h.state).await;
        h.refused_connect_request(second, PeerKeyLocation::with_unknown_addr(peer.clone()))
            .await;
    }
    assert!(
        h.mgr.connections.contains_key(&first),
        "the first is not closed"
    );
    assert_eq!(h.mgr.connections[&second].pub_key(), None);
    assert_eq!(h.pending_on(second), Some(false));
    assert_eq!(h.ring_key_at(second), None);
    assert_eq!(h.ring_addr_of(&peer), Some(first));
    assert!(seen(second).iter().all(|k| *k == ConnIdentity::ClaimHeld));
}

/// A joiner that reconnects to a gateway from a new address while its old
/// connection is still in the ring: the new connection's request waits
/// while the old one is heard from; once the old one has been quiet for
/// `HOLD_WINDOW`, the next request closes it, and the new connection is bound
/// and takes the old one's place in the ring, with the peer's state kept.
#[tokio::test]
async fn a_reconnecting_joiner_replaces_its_quiet_connection_on_a_gateway() {
    let mut h = Harness::new("conn-identity-gateway-reconnect").await;
    let old: SocketAddr = "198.51.100.27:6001".parse().unwrap();
    let new: SocketAddr = "198.51.100.27:6002".parse().unwrap();
    h.watch(&[old, new]);
    let peer = key();

    let clock = h.accept_with_receipt(old).await;
    h.connect_request(old, PeerKeyLocation::with_unknown_addr(peer.clone()))
        .await;
    h.connect_peer(PeerKeyLocation::new(peer.clone(), old))
        .await;
    let hosted = seed_neighbour_hosting(&h, &peer);

    h.accept(new).await;
    h.refused_connect_request(new, PeerKeyLocation::with_unknown_addr(peer.clone()))
        .await;
    assert_eq!(h.ring_addr_of(&peer), Some(old));

    clock.go_quiet(identity::HOLD_WINDOW + Duration::from_secs(1));
    h.connect_request(new, PeerKeyLocation::with_unknown_addr(peer.clone()))
        .await;
    assert!(
        !h.mgr.connections.contains_key(&old),
        "the quiet connection is closed"
    );
    assert_eq!(
        seen(old),
        vec![
            ConnIdentity::SetConnectRequest,
            ConnIdentity::SameConnectPeer,
            ConnIdentity::QuietHolderReplaced
        ]
    );
    assert_eq!(h.mgr.connections[&new].pub_key(), Some(&peer));
    assert_eq!(h.ring_addr_of(&peer), Some(new), "promoted in its place");
    assert_eq!(h.mgr.addr_by_pub_key.get(&peer), Some(&new));
    assert!(
        neighbour_hosts(&h, &peer, &hosted),
        "the peer's state is kept"
    );
}

/// An expected-inbound claim whose key a live claimed connection in the
/// ring holds waits: it is not bound or promoted, the holder is untouched,
/// and the reservation the connect op made for it is released.
#[tokio::test]
async fn an_expected_inbound_claim_waits_for_a_live_holder() {
    let mut h = Harness::new("conn-identity-matched-beside-ring").await;
    let in_ring: SocketAddr = "198.51.100.26:6001".parse().unwrap();
    let matched: SocketAddr = "198.51.100.26:6002".parse().unwrap();
    let peer = key();

    h.accept(in_ring).await;
    h.connect_request(in_ring, PeerKeyLocation::with_unknown_addr(peer.clone()))
        .await;
    h.connect_peer(PeerKeyLocation::new(peer.clone(), in_ring))
        .await;
    let connection_manager = &h.mgr.bridge.op_manager.ring.connection_manager;
    assert!(connection_manager.should_accept(Location::from_address(&matched), matched));
    assert!(
        connection_manager.has_connection_or_pending(matched),
        "premise: reserved"
    );
    h.accept_expected(matched, &peer).await;
    assert_eq!(h.mgr.connections[&matched].pub_key(), None);
    assert_eq!(h.pending_on(matched), Some(true));
    assert_eq!(h.ring_key_at(matched), None);
    assert_eq!(h.ring_addr_of(&peer), Some(in_ring));
    assert!(
        !h.mgr
            .bridge
            .op_manager
            .ring
            .connection_manager
            .has_connection_or_pending(matched),
        "the reservation is released"
    );
}

/// The cleanup on the event loop's shutdown path decides per-peer cleanup
/// through the same helper as every other disconnect path.
#[test]
fn shutdown_cleanup_uses_the_shared_gating() {
    let source = include_str!("../../p2p_protoc.rs");
    let at = source
        .find("// Clean up all active connections")
        .expect("the shutdown cleanup");
    let block = &source[at..at + 6000.min(source.len() - at)];
    assert!(block.contains("ctx.forget_peer_state_unless_in_ring("));
    assert!(!block.contains("on_ring_connection_lost("));
}

/// A connection waiting for a key keeps that key: a ConnectRequest on it
/// naming another key is a mismatch and closes it, as for a bound one.
#[tokio::test]
async fn a_waiting_connection_keeps_its_key_against_a_connect_request() {
    let mut h = Harness::new("conn-identity-waiting-request").await;
    let holder: SocketAddr = "198.51.100.40:6001".parse().unwrap();
    let waiting: SocketAddr = "198.51.100.40:6002".parse().unwrap();
    h.watch(&[waiting]);
    let (peer, other) = (key(), key());

    h.dial(holder, &peer).await;
    h.accept_expected(waiting, &peer).await;
    assert_eq!(h.pending_on(waiting), Some(true));
    h.refused_connect_request(waiting, PeerKeyLocation::with_unknown_addr(other.clone()))
        .await;

    assert!(!h.mgr.connections.contains_key(&waiting), "closed");
    assert!(seen(waiting).contains(&ConnIdentity::ChangedConnectRequest));
    assert!(!h.mgr.addr_by_pub_key.contains_key(&other));
    assert_eq!(h.mgr.addr_by_pub_key.get(&peer), Some(&holder));
}

/// A connection waiting for a key keeps that key: a ConnectPeer naming
/// another key for it is refused and promotes nothing.
#[tokio::test]
async fn a_waiting_connection_keeps_its_key_against_a_connect_peer() {
    let mut h = Harness::new("conn-identity-waiting-peer").await;
    let holder: SocketAddr = "198.51.100.41:6001".parse().unwrap();
    let waiting: SocketAddr = "198.51.100.41:6002".parse().unwrap();
    h.watch(&[waiting]);
    let (peer, other) = (key(), key());

    h.dial(holder, &peer).await;
    h.accept_expected(waiting, &peer).await;
    let ring_before = h_count(&h);
    assert!(
        !h.try_connect_peer(PeerKeyLocation::new(other.clone(), waiting))
            .await,
        "refused"
    );

    assert_eq!(h.ring_key_at(waiting), None);
    assert_eq!(h_count(&h), ring_before);
    assert_eq!(
        h.pending_on(waiting),
        Some(true),
        "still waiting for its key"
    );
    assert_eq!(h.mgr.connections[&waiting].pub_key(), None);
    assert!(seen(waiting).contains(&ConnIdentity::ChangedConnectPeer));
    assert_eq!(h.ring_addr_of(&other), None);
}

/// A dial held back by a live holder releases the reservation the connect op
/// made for it.
#[tokio::test]
async fn a_held_dial_releases_its_reservation() {
    let mut h = Harness::new("conn-identity-held-dial-reservation").await;
    let holder: SocketAddr = "198.51.100.42:6001".parse().unwrap();
    let dialled: SocketAddr = "198.51.100.42:6002".parse().unwrap();
    let peer = key();

    h.dial(holder, &peer).await;
    let connection_manager = &h.mgr.bridge.op_manager.ring.connection_manager;
    assert!(connection_manager.should_accept(Location::from_address(&dialled), dialled));
    assert_eq!(
        connection_manager.get_reserved_connections(),
        1,
        "premise: reserved"
    );
    h.dial(dialled, &peer).await;

    assert_eq!(h.pending_on(dialled), Some(true));
    assert_eq!(
        h.mgr
            .bridge
            .op_manager
            .ring
            .connection_manager
            .get_reserved_connections(),
        0
    );
}

/// A dial whose key is held by a quiet connection replaces it and is promoted
/// in its place, which takes up the reservation.
#[tokio::test]
async fn a_dial_replacing_a_quiet_holder_leaves_no_reservation() {
    let mut h = Harness::new("conn-identity-quiet-dial-reservation").await;
    let holder: SocketAddr = "198.51.100.43:6001".parse().unwrap();
    let dialled: SocketAddr = "198.51.100.43:6002".parse().unwrap();
    let peer = key();

    let clock = h.dial_with_receipt(holder, &peer).await;
    clock.go_quiet(identity::HOLD_WINDOW + Duration::from_secs(1));
    let connection_manager = &h.mgr.bridge.op_manager.ring.connection_manager;
    assert!(connection_manager.should_accept(Location::from_address(&dialled), dialled));
    h.dial(dialled, &peer).await;

    assert!(!h.mgr.connections.contains_key(&holder), "replaced");
    assert_eq!(h.ring_addr_of(&peer), Some(dialled));
    assert_eq!(
        h.mgr
            .bridge
            .op_manager
            .ring
            .connection_manager
            .get_reserved_connections(),
        0
    );
    // Promoted in the replaced holder's place on arrival, before its task
    // started: the key sent then is still delivered.
    assert_eq!(h.transport_keys(dialled).await, vec![peer]);
}

/// A transient dial left out of the ring for being transient, with no other
/// connection holding its key, keeps its reservation.
#[tokio::test]
async fn a_transient_dial_keeps_its_reservation() {
    let mut h = Harness::with_non_gateway_ring("conn-identity-transient-reservation").await;
    let dialled: SocketAddr = "198.51.100.44:6001".parse().unwrap();
    let peer = key();

    let connection_manager = &h.mgr.bridge.op_manager.ring.connection_manager;
    assert!(connection_manager.should_accept(Location::from_address(&dialled), dialled));
    h.establish(
        dialled,
        Some(PeerKeyLocation::new(peer.clone(), dialled)),
        true,
    )
    .await;

    assert_eq!(h.mgr.connections[&dialled].pub_key(), Some(&peer));
    assert_eq!(h.ring_key_at(dialled), None, "premise: not promoted");
    assert_eq!(
        h.mgr
            .bridge
            .op_manager
            .ring
            .connection_manager
            .get_reserved_connections(),
        1
    );
}

/// A ConnectRequest giving the connection's own address is not a claim, so
/// it does not replace a quiet holder of the key it names: it is counted as
/// `connect_request_known_addr` and dropped. The same request with an
/// unknown address does replace it.
#[tokio::test]
async fn only_an_unknown_addr_connect_request_replaces_a_quiet_holder() {
    let mut h = Harness::new("conn-identity-request-quiet-known").await;
    let old: SocketAddr = "198.51.100.48:6001".parse().unwrap();
    let new: SocketAddr = "198.51.100.48:6002".parse().unwrap();
    h.watch(&[new]);
    let peer = key();

    let clock = h.dial_with_receipt(old, &peer).await;
    h.accept(new).await;
    clock.go_quiet(identity::HOLD_WINDOW + Duration::from_secs(1));
    h.refused_connect_request(new, PeerKeyLocation::new(peer.clone(), new))
        .await;
    assert!(h.mgr.connections.contains_key(&old), "not replaced");
    assert!(seen(new).contains(&ConnIdentity::ConnectRequestKnownAddr));

    h.connect_request(new, PeerKeyLocation::with_unknown_addr(peer.clone()))
        .await;
    assert!(!h.mgr.connections.contains_key(&old), "replaced");
}

/// A claim waiting behind a holder that is heard from is counted as a long
/// wait once it has waited `LONG_CLAIM_WAIT`, once only, and keeps waiting:
/// the holder is not touched.
#[tokio::test(start_paused = true)]
async fn a_claim_held_long_by_a_live_holder_is_counted_once() {
    let mut h = Harness::new("conn-identity-claim-held-long").await;
    let holder: SocketAddr = "198.51.100.47:6201".parse().unwrap();
    let waiting: SocketAddr = "198.51.100.47:6202".parse().unwrap();
    h.watch(&[holder, waiting]);
    let peer = key();
    let _clock = h.dial_with_receipt(holder, &peer).await;
    h.accept_expected(waiting, &peer).await;
    let handshake = h.handshake.clone();
    let counted = |addr| {
        seen(addr)
            .into_iter()
            .filter(|kind| *kind == ConnIdentity::ClaimHeldLong)
            .count()
    };

    tokio::time::advance(identity::LONG_CLAIM_WAIT - Duration::from_secs(1)).await;
    h.mgr.retry_pending_claims(&handshake, &mut h.state).await;
    assert_eq!(counted(waiting), 0, "not before the wait");

    tokio::time::advance(Duration::from_secs(1)).await;
    h.mgr.retry_pending_claims(&handshake, &mut h.state).await;
    assert_eq!(counted(waiting), 1);
    tokio::time::advance(Duration::from_secs(5)).await;
    h.mgr.retry_pending_claims(&handshake, &mut h.state).await;
    assert_eq!(counted(waiting), 1, "once per claim");

    // The holder is checked on the bridge, not the ring: with paused time
    // moved this far, the harness's own ring maintenance (no live peers)
    // prunes its ring connections.
    assert_eq!(counted(holder), 0);
    assert_eq!(
        h.mgr.connections[&holder].pub_key(),
        Some(&peer),
        "the holder is kept"
    );
    assert_eq!(h.mgr.addr_by_pub_key.get(&peer), Some(&holder));
    assert_eq!(h.pending_on(waiting), Some(true), "the claim keeps waiting");
}

/// A claim whose holder has gone quiet is not counted as a long wait: the
/// holder is replaced instead.
#[tokio::test(start_paused = true)]
async fn a_claim_whose_holder_went_quiet_is_not_counted_as_long() {
    let mut h = Harness::new("conn-identity-claim-quiet-not-long").await;
    let holder: SocketAddr = "198.51.100.47:6211".parse().unwrap();
    let waiting: SocketAddr = "198.51.100.47:6212".parse().unwrap();
    h.watch(&[waiting]);
    let peer = key();
    let clock = h.dial_with_receipt(holder, &peer).await;
    h.accept_expected(waiting, &peer).await;
    clock.go_quiet(identity::HOLD_WINDOW + Duration::from_secs(1));
    tokio::time::advance(identity::LONG_CLAIM_WAIT).await;
    let handshake = h.handshake.clone();
    h.mgr.retry_pending_claims(&handshake, &mut h.state).await;

    assert!(!seen(waiting).contains(&ConnIdentity::ClaimHeldLong));
    assert_eq!(h.ring_addr_of(&peer), Some(waiting));
}

/// A connection that replaces a quiet holder on arrival is promoted while it
/// is being set up; the dashboard status keeps the location and key that
/// promotion recorded, rather than the bare entry the setup records for a
/// new connection.
#[test]
fn a_connection_promoted_on_arrival_keeps_its_recorded_location() {
    let _lock = crate::node::network_status::TEST_GLOBAL_STATE_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    crate::node::network_status::init(0, Default::default(), "test".to_string());
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build test runtime")
        .block_on(async {
            let mut h = Harness::new("conn-identity-arrival-status").await;
            let old: SocketAddr = "198.51.100.47:6221".parse().unwrap();
            let new: SocketAddr = "198.51.100.47:6222".parse().unwrap();
            let peer = key();
            let clock = h.dial_with_receipt(old, &peer).await;
            clock.go_quiet(identity::HOLD_WINDOW + Duration::from_secs(1));
            h.dial(new, &peer).await;
            assert_eq!(
                h.ring_addr_of(&peer),
                Some(new),
                "premise: promoted on arrival"
            );

            let snapshot = crate::node::network_status::get_snapshot().expect("initialized");
            let entry = snapshot
                .peers
                .iter()
                .find(|p| p.address == new)
                .expect("the new connection is recorded");
            assert!(entry.location.is_some(), "location kept");
            assert_eq!(
                entry.peer_key_location.as_ref().map(|p| p.pub_key()),
                Some(&peer),
                "key kept"
            );
        });
}

/// The drop notice to a connection's task does not wait on a full channel:
/// it returns at once, and the notice is delivered once there is room.
#[tokio::test(start_paused = true)]
async fn a_drop_notice_to_a_full_channel_does_not_wait() {
    let (sender, mut receiver) = mpsc::channel(1);
    let addr: SocketAddr = "198.51.100.47:6231".parse().unwrap();
    let filler = Right(ConnEvent::NodeAction(NodeEvent::DropConnection(
        addr,
        crate::tracing::DisconnectReason::Explicit("filler".into()),
    )));
    sender.try_send(filler).expect("room for one");

    super::notify_connection_dropped(
        sender,
        addr,
        crate::tracing::DisconnectReason::Explicit("dropped".into()),
    );
    // Returned with the channel still full; now make room.
    assert!(receiver.recv().await.is_some(), "the filler");
    let delivered = tokio::time::timeout(Duration::from_millis(500), receiver.recv())
        .await
        .expect("delivered once there is room");
    assert!(matches!(
        delivered,
        Some(Right(ConnEvent::NodeAction(NodeEvent::DropConnection(at, _)))) if at == addr
    ));
}

/// Every explicit drop goes through the nonblocking notice: the event loop's
/// `drop_connection_by_addr` calls `notify_connection_dropped` and sends
/// nothing to the connection's task itself.
#[test]
fn drop_connection_by_addr_notifies_without_waiting() {
    let source = include_str!("../connection_lifecycle.rs");
    let start = source
        .find("    pub(super) async fn drop_connection_by_addr(")
        .expect("the function");
    let tests_at = source.find("#[cfg(test)]").unwrap_or(source.len());
    assert!(start < tests_at, "the signature is outside the test module");
    let end = start
        + source[start..]
            .find("\n    }\n")
            .expect("end of the function");
    let body = &source[start..end];
    assert!(
        body.lines().any(|line| line
            .trim()
            .starts_with("notify_connection_dropped(conn.sender")),
        "the drop notice must be sent through notify_connection_dropped"
    );
    assert!(
        !body.contains("conn.sender\n") && !body.contains("conn.sender.send("),
        "no send to the connection's task inside drop_connection_by_addr"
    );
}

/// A dialled connection's transport is given its key when the connection is
/// promoted, once: a later ConnectPeer for the connection, already in the
/// ring, sends nothing.
#[tokio::test]
async fn a_dial_gives_its_transport_the_key_once_at_promotion() {
    let mut h = Harness::new("transport-key-dial").await;
    let addr: SocketAddr = "203.0.113.210:6101".parse().unwrap();
    h.watch(&[addr]);
    let peer = key();

    h.dial(addr, &peer).await;
    assert_eq!(
        h.ring_key_at(addr).as_ref(),
        Some(&peer),
        "premise: promoted"
    );
    assert_eq!(h.transport_keys(addr).await, vec![peer.clone()]);

    h.connect_peer(PeerKeyLocation::new(peer.clone(), addr))
        .await;
    assert_eq!(
        h.transport_keys(addr).await,
        vec![peer.clone()],
        "no second key for a connection already in the ring"
    );
}

/// A connection bound to a key but not promoted gives its transport no key.
/// Here a transient dial, which stays out of the ring until the connect op
/// promotes it.
#[tokio::test]
async fn an_unpromoted_connection_gives_its_transport_no_key_until_promoted() {
    let mut h = Harness::with_non_gateway_ring("transport-key-transient").await;
    let addr: SocketAddr = "203.0.113.211:6102".parse().unwrap();
    h.watch(&[addr]);
    let peer = key();

    h.establish(addr, Some(PeerKeyLocation::new(peer.clone(), addr)), true)
        .await;
    assert_eq!(
        h.mgr.connections[&addr].pub_key(),
        Some(&peer),
        "premise: bound"
    );
    assert_eq!(h.ring_key_at(addr), None, "premise: not promoted");
    assert_eq!(
        h.transport_keys(addr).await,
        vec![],
        "bound is not promoted"
    );

    h.connect_peer(PeerKeyLocation::new(peer.clone(), addr))
        .await;
    assert_eq!(h.ring_key_at(addr).as_ref(), Some(&peer));
    assert_eq!(h.transport_keys(addr).await, vec![peer]);
}

/// An inbound connection that names itself in a ConnectRequest is bound to
/// that key but not promoted, so its transport is not given the key; the
/// ConnectPeer that promotes it gives it.
#[tokio::test]
async fn an_inbound_connection_learns_its_key_at_promotion_not_from_its_request() {
    let mut h = Harness::new("transport-key-inbound").await;
    let addr: SocketAddr = "203.0.113.212:6103".parse().unwrap();
    h.watch(&[addr]);
    let peer = key();

    h.accept(addr).await;
    h.connect_request(addr, PeerKeyLocation::with_unknown_addr(peer.clone()))
        .await;
    assert_eq!(
        h.mgr.connections[&addr].pub_key(),
        Some(&peer),
        "premise: bound"
    );
    assert_eq!(
        h.transport_keys(addr).await,
        vec![],
        "a request does not promote"
    );

    h.connect_peer(PeerKeyLocation::new(peer.clone(), addr))
        .await;
    assert_eq!(h.transport_keys(addr).await, vec![peer]);
}

/// A ConnectPeer for a connection with no identity promotes it and then
/// binds the named key; the transport is given the key once bound, and
/// nothing is counted as a mismatch.
#[tokio::test]
async fn a_connect_peer_on_an_unbound_connection_gives_its_transport_the_key() {
    let mut h = Harness::new("transport-key-connect-peer-unbound").await;
    let addr: SocketAddr = "203.0.113.217:6108".parse().unwrap();
    h.watch(&[addr]);
    let peer = key();

    h.accept(addr).await;
    assert_eq!(h.transport_keys(addr).await, vec![], "premise: unbound");
    h.connect_peer(PeerKeyLocation::new(peer.clone(), addr))
        .await;
    assert_eq!(h.ring_key_at(addr).as_ref(), Some(&peer));
    assert_eq!(h.transport_keys(addr).await, vec![peer]);
    assert_eq!(seen(addr), vec![ConnIdentity::SetConnectPeer]);
}

/// A matched expected-inbound claim held back by a dial of the same key
/// gives its transport no key while it waits, and the key once it is bound
/// and promoted after the dial closes.
#[tokio::test]
async fn a_pending_claim_gives_its_transport_the_key_when_promoted() {
    let mut h = Harness::new("transport-key-pending-claim").await;
    let dialled_at: SocketAddr = "203.0.113.213:6104".parse().unwrap();
    let claimed_at: SocketAddr = "203.0.113.214:6105".parse().unwrap();
    h.watch(&[dialled_at, claimed_at]);
    let peer = key();

    h.dial(dialled_at, &peer).await;
    h.accept_expected(claimed_at, &peer).await;
    assert_eq!(seen(claimed_at), vec![ConnIdentity::ClaimHeld], "premise");
    assert_eq!(h.transport_keys(claimed_at).await, vec![]);

    h.transport_closed(dialled_at).await;
    assert_eq!(h.ring_key_at(claimed_at).as_ref(), Some(&peer), "premise");
    assert_eq!(h.transport_keys(claimed_at).await, vec![peer]);
}

/// The key a transport is given is the one bound to its connection. A
/// promotion under any other key, or of a connection with none bound, gives
/// the transport nothing and is counted.
#[tokio::test]
async fn a_promotion_under_a_key_not_bound_is_refused_and_counted() {
    let mut h = Harness::new("transport-key-mismatch").await;
    let bound_at: SocketAddr = "203.0.113.215:6106".parse().unwrap();
    let unbound_at: SocketAddr = "203.0.113.216:6107".parse().unwrap();
    h.watch(&[bound_at, unbound_at]);
    let (peer, other) = (key(), key());

    h.dial(bound_at, &peer).await;
    assert_eq!(
        h.transport_keys(bound_at).await,
        vec![peer.clone()],
        "premise"
    );
    h.mgr.tell_transport_peer_identity(bound_at, &other);
    assert_eq!(
        h.transport_keys(bound_at).await,
        vec![peer.clone()],
        "the other key is not sent"
    );
    assert_eq!(
        seen(bound_at),
        vec![ConnIdentity::SetDialed, ConnIdentity::PromotionKeyMismatch]
    );
    assert_eq!(
        h.transport_seen(bound_at).await,
        vec![ConnIdentity::TransportKeySent],
        "only the promotion's key was sent"
    );

    h.accept(unbound_at).await;
    h.mgr.tell_transport_peer_identity(unbound_at, &other);
    assert_eq!(h.transport_keys(unbound_at).await, vec![]);
    assert_eq!(seen(unbound_at), vec![ConnIdentity::PromotionKeyMismatch]);
}

/// A node whose transport has no QUIC endpoint gives no transport a key: no
/// promotion path sends one, and nothing is counted.
#[tokio::test]
async fn quic_off_gives_no_transport_a_key() {
    let mut h = Harness::new("transport-key-quic-off").await;
    h.mgr.transport_has_quic = false;
    let dialled: SocketAddr = "203.0.113.218:6109".parse().unwrap();
    let requested: SocketAddr = "203.0.113.219:6110".parse().unwrap();
    let matched: SocketAddr = "203.0.113.220:6111".parse().unwrap();
    h.watch(&[dialled, requested, matched]);
    let (a, b, c) = (key(), key(), key());

    h.dial(dialled, &a).await;
    h.accept(requested).await;
    h.connect_peer(PeerKeyLocation::new(b.clone(), requested))
        .await;
    h.accept_expected(matched, &c).await;
    for (addr, peer) in [(dialled, &a), (requested, &b), (matched, &c)] {
        assert_eq!(
            h.ring_key_at(addr).as_ref(),
            Some(peer),
            "premise: promoted"
        );
        assert_eq!(h.transport_keys(addr).await, vec![], "{addr}");
        assert_eq!(h.transport_seen(addr).await, vec![], "{addr}");
    }
}

/// A key the node cannot hand to a connection's task at once (its channel
/// is full) is sent from a short task and counted when it gets through; one
/// still not handed over after the 1 s fallback is counted as undelivered.
#[tokio::test(start_paused = true)]
async fn a_key_for_a_full_channel_is_counted_sent_or_undelivered() {
    let counts = Some(super::DeliveryCounts {
        delivered: ConnIdentity::TransportKeySent,
        timed_out: ConnIdentity::TransportKeyUndelivered,
    });
    let filler = || {
        Right(ConnEvent::NodeAction(NodeEvent::DropConnection(
            "198.51.100.48:6232".parse().unwrap(),
            crate::tracing::DisconnectReason::Explicit("filler".into()),
        )))
    };
    for (addr, drain, expected) in [
        ("198.51.100.49:6233", true, ConnIdentity::TransportKeySent),
        (
            "198.51.100.50:6234",
            false,
            ConnIdentity::TransportKeyUndelivered,
        ),
    ] {
        let addr: SocketAddr = addr.parse().unwrap();
        TRANSPORT_METRICS.watch_conn_identity(addr);
        let (sender, mut receiver) = mpsc::channel(1);
        sender.try_send(filler()).expect("room for one");
        super::notify_connection_task(
            sender,
            Right(ConnEvent::SetPeerIdentity(key())),
            addr,
            "peer identity",
            counts,
        );
        assert_eq!(seen_all(addr), vec![], "nothing handed over yet");
        if drain {
            assert!(receiver.recv().await.is_some(), "the filler");
            let delivered = tokio::time::timeout(Duration::from_millis(500), receiver.recv())
                .await
                .expect("delivered once there is room");
            assert!(matches!(
                delivered,
                Some(Right(ConnEvent::SetPeerIdentity(_)))
            ));
        }
        // Past the 1 s fallback; also lets the sending task count.
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(seen_all(addr), vec![expected], "{addr}");
        drop(receiver);
    }
}

/// Every identity decision recorded for `addr`, unfiltered.
fn seen_all(addr: SocketAddr) -> Vec<ConnIdentity> {
    TRANSPORT_METRICS.conn_identity_from(addr)
}

/// A promotion of a connection the ring already holds adds nothing, so it
/// is not a promotion: it reports `AlreadyInRing` and gives the transport
/// no second key. Here the address is also still tracked as transient,
/// which makes `promote_existing_connection` ask the ring again.
#[tokio::test]
async fn promoting_a_connection_already_in_the_ring_sends_no_second_key() {
    let mut h = Harness::new("transport-key-already-in-ring").await;
    let addr: SocketAddr = "203.0.113.221:6112".parse().unwrap();
    h.watch(&[addr]);
    let peer = key();

    h.dial(addr, &peer).await;
    assert_eq!(h.transport_keys(addr).await, vec![peer.clone()], "premise");
    let connection_manager = &h.mgr.bridge.op_manager.ring.connection_manager;
    assert!(connection_manager.try_register_transient(addr, None));
    assert!(connection_manager.is_in_ring(addr), "premise: in the ring");

    let promotion = h
        .mgr
        .promote_existing_connection(addr, &peer, None, &mut h.state)
        .await;
    assert_eq!(promotion, Promotion::AlreadyInRing);
    assert_eq!(h.transport_keys(addr).await, vec![peer]);
    assert_eq!(
        h.transport_seen(addr).await,
        vec![ConnIdentity::TransportKeySent],
        "one key sent, at the dial's promotion"
    );
}

/// A native connection's key was proven in its QUIC handshake: the node binds
/// it as `Proven` (counted `SetProven`), links the peer under it and answers
/// the ConnectPeer.
#[tokio::test]
async fn a_native_connection_binds_its_proven_key() {
    use crate::operations::connect::native::DialTransport;
    let mut h = Harness::new("conn-identity-native-proven").await;
    let addr: SocketAddr = "203.0.113.230:6201".parse().unwrap();
    let peer = key();
    h.watch(&[addr]);
    let mut result = pending_connect_peer_over(
        &mut h,
        PeerKeyLocation::new(peer.clone(), addr),
        DialTransport::native_now(),
    )
    .await;
    h.handshake_event(HandshakeEvent::OutboundEstablished {
        transaction: Transaction::new::<ConnectMsg>(),
        peer: PeerKeyLocation::new(peer.clone(), addr),
        connection: Box::new(IdleConnection::new(addr)),
        transient: false,
        transport: DialTransport::native_now(),
        origin: crate::transport::NatAttemptOrigin::ConnectJoiner,
    })
    .await;
    assert!(
        matches!(result.try_recv(), Ok(Ok(_))),
        "the dial is answered"
    );
    assert_eq!(seen(addr), vec![ConnIdentity::SetProven]);
    assert_eq!(h.ring_key_at(addr).as_ref(), Some(&peer));
    h.assert_own_key_absent();
}

/// A harness whose node can dial native (override 100, QUIC endpoint up), so
/// its readiness reads `ready` at percent 100 until something lowers it.
async fn native_ready_harness(id: &str) -> Harness {
    use crate::transport::{QuicAvailability, QuicAvailabilityWatch};
    let h = Harness::with_config(id, |config| config.native_connect_override = Some(100)).await;
    let (_endpoint, watch) = QuicAvailabilityWatch::for_test(QuicAvailability::Up);
    h.mgr
        .bridge
        .op_manager
        .ring
        .connection_manager
        .native_connect()
        .set_endpoint(watch, true);
    assert_native_still_on(&h, "premise");
    h
}

/// The node still offers its full percent as joiner and still decides
/// `Native` as acceptor (for every bucket it is asked about): native failures
/// of any kind, in either role, lower neither.
fn assert_native_still_on(h: &Harness, after: &str) {
    use crate::operations::connect::native::{NativeDecision, NativeOffer, decide_native};
    let native = h
        .mgr
        .bridge
        .op_manager
        .ring
        .connection_manager
        .native_connect();
    let joiner = native.readiness();
    assert!(joiner.ready, "{after}: ready as joiner");
    assert_eq!(joiner.percent, 100, "{after}: joiner offer");
    let acceptor = native.acceptor_readiness();
    assert!(acceptor.ready, "{after}: ready as acceptor");
    for bucket in [0u8, 50, 99] {
        assert_eq!(
            decide_native(Some(NativeOffer::capable(100)), acceptor, bucket, false),
            NativeDecision::Native,
            "{after}: acceptor decides Native in bucket {bucket}"
        );
    }
}

/// A failed native setup: the connect op dials UDP next, so the address is
/// not marked failed and the peer gets no backoff, either of which would
/// refuse that dial. However many setups fail, in whatever role and with
/// whatever outcome, the node keeps offering native and deciding it.
#[tokio::test]
async fn a_failed_native_setup_leaves_the_udp_fallback_open_and_native_on() {
    use crate::operations::connect::native::DialTransport;
    use crate::transport::NativeSetupOutcome;
    let mut h = native_ready_harness("native-failure").await;
    use crate::transport::NatAttemptOrigin;
    for (round, outcome, origin) in [
        (
            0u16,
            NativeSetupOutcome::OverBudgetDestination,
            NatAttemptOrigin::ConnectJoiner,
        ),
        (
            1,
            NativeSetupOutcome::OverBudgetDestination,
            NatAttemptOrigin::ConnectAcceptor,
        ),
        (2, NativeSetupOutcome::TimedOut, NatAttemptOrigin::Gateway),
        (
            3,
            NativeSetupOutcome::TimedOut,
            NatAttemptOrigin::RingPeerNoTransport,
        ),
        (
            4,
            NativeSetupOutcome::TimedOut,
            NatAttemptOrigin::ConnectAcceptor,
        ),
        (
            5,
            NativeSetupOutcome::HandshakeFailed,
            NatAttemptOrigin::ConnectJoiner,
        ),
    ] {
        for i in 0..10u16 {
            let addr: SocketAddr = format!("203.0.113.231:{}", 6210 + round * 10 + i)
                .parse()
                .unwrap();
            let peer = PeerKeyLocation::new(key(), addr);
            let mut result =
                pending_connect_peer_over(&mut h, peer.clone(), DialTransport::native_now()).await;
            h.handshake_event(HandshakeEvent::OutboundFailed {
                transaction: Transaction::new::<ConnectMsg>(),
                peer,
                // A transport-level error, which marks a UDP dial's address.
                error: ConnectionError::Timeout,
                transient: false,
                transport: DialTransport::native_now(),
                native_outcome: Some(outcome),
                origin,
            })
            .await;
            assert_eq!(
                result.try_recv(),
                Ok(Err(Some(outcome))),
                "the dial failed, and its requester learns how (10.2 item 16)"
            );
            assert!(
                !failed_addrs(&h).contains(&addr),
                "a native failure does not mark the address"
            );
            assert!(
                !h.state.peer_backoff.is_in_backoff(addr),
                "a native failure gives no backoff"
            );
        }
        assert_native_still_on(&h, &format!("{outcome:?} as {origin:?}"));
    }
}

/// A UDP connection to `peer` is established, then a native setup with it,
/// made in the role `origin`, ends with `outcome`: a rescue when the outcome
/// is a path failure (the other side's UDP fallback, or this one's, connected
/// first).
async fn native_failure_beside_udp(
    h: &mut Harness,
    peer: PeerKeyLocation,
    origin: crate::transport::NatAttemptOrigin,
    outcome: crate::transport::NativeSetupOutcome,
) {
    use crate::operations::connect::native::DialTransport;
    let addr = peer.socket_addr().expect("addressed");
    let _udp = pending_connect_peer_over(h, peer.clone(), DialTransport::Udp).await;
    h.handshake_event(HandshakeEvent::OutboundEstablished {
        transaction: Transaction::new::<ConnectMsg>(),
        peer: peer.clone(),
        connection: Box::new(IdleConnection::new(addr)),
        transient: false,
        transport: DialTransport::Udp,
        origin,
    })
    .await;
    assert!(
        h.mgr.connections.get(&addr).is_some_and(|e| !e.native),
        "premise: a UDP entry"
    );
    h.handshake_event(HandshakeEvent::OutboundFailed {
        transaction: Transaction::new::<ConnectMsg>(),
        peer,
        error: ConnectionError::FailedConnectOp,
        transient: false,
        transport: DialTransport::native_now(),
        native_outcome: Some(outcome),
        origin,
    })
    .await;
}

/// A native path failure while a UDP connection to the same peer exists is
/// a rescue (the UDP connection is the other side's fallback, or this one's,
/// connected first). The node keeps offering and deciding native however many
/// rescues it collects with distinct peers, in either role: there is no
/// demotion, so the only cost of a failed setup is the UDP connection it
/// falls back to.
#[tokio::test]
async fn rescues_in_either_role_never_turn_native_off() {
    use crate::transport::{NatAttemptOrigin, NativeSetupOutcome};
    let mut h = native_ready_harness("native-rescue-no-demotion").await;
    for (round, outcome, origin) in [
        (
            0u16,
            NativeSetupOutcome::OverBudgetDestination,
            NatAttemptOrigin::ConnectAcceptor,
        ),
        (1, NativeSetupOutcome::TimedOut, NatAttemptOrigin::Gateway),
        (
            2,
            NativeSetupOutcome::TimedOut,
            NatAttemptOrigin::RingPeerNoTransport,
        ),
        (
            3,
            NativeSetupOutcome::TimedOut,
            NatAttemptOrigin::ConnectAcceptor,
        ),
        (
            4,
            NativeSetupOutcome::HelloLost,
            NatAttemptOrigin::ConnectJoiner,
        ),
    ] {
        for i in 0..10u16 {
            let addr: SocketAddr = format!("203.0.113.237:{}", 6400 + round * 20 + i)
                .parse()
                .unwrap();
            native_failure_beside_udp(&mut h, PeerKeyLocation::new(key(), addr), origin, outcome)
                .await;
        }
        assert_native_still_on(&h, &format!("{outcome:?} as {origin:?}"));
    }
}

/// With native connects off (production today) only UDP dials exist, and
/// they merge by address exactly as before the beside-dial change: one
/// handshake command, every requester answered by its outcome, nothing
/// beside. Both outcomes.
#[tokio::test]
async fn udp_only_dials_still_merge_by_address() {
    use crate::operations::connect::native::DialTransport;
    use crate::transport::NatAttemptOrigin;
    for (case, connects) in [(0u16, true), (1, false)] {
        let mut h = Harness::new(&format!("udp-only-merge-{case}")).await;
        let addr: SocketAddr = format!("203.0.113.235:{}", 6270 + case).parse().unwrap();
        let peer = PeerKeyLocation::new(key(), addr);
        let mut first = pending_connect_peer_over(&mut h, peer.clone(), DialTransport::Udp).await;
        let mut second = pending_connect_peer_over(&mut h, peer.clone(), DialTransport::Udp).await;
        let mut dialled = 0;
        while let Ok(command) = h.handshake_rx.try_recv() {
            if matches!(command, HandshakeCommand::Connect { .. }) {
                dialled += 1;
            }
        }
        assert_eq!(dialled, 1, "the second request joins the first dial");
        assert!(h.state.udp_beside_native.is_empty());
        assert!(h.state.native_pending.is_empty());
        let event = if connects {
            HandshakeEvent::OutboundEstablished {
                transaction: Transaction::new::<ConnectMsg>(),
                peer: peer.clone(),
                connection: Box::new(IdleConnection::new(addr)),
                transient: false,
                transport: DialTransport::Udp,
                origin: NatAttemptOrigin::ConnectJoiner,
            }
        } else {
            HandshakeEvent::OutboundFailed {
                transaction: Transaction::new::<ConnectMsg>(),
                peer: peer.clone(),
                error: ConnectionError::Timeout,
                transient: false,
                transport: DialTransport::Udp,
                native_outcome: None,
                origin: NatAttemptOrigin::ConnectJoiner,
            }
        };
        h.handshake_event(event).await;
        let expected = if connects {
            Ok((addr, None))
        } else {
            Err(None)
        };
        assert_eq!(first.try_recv(), Ok(expected));
        assert_eq!(second.try_recv(), Ok(expected));
    }
}

/// A UDP dial asked for while a native dial to the same address is pending
/// (another CONNECT's) starts at once BESIDE it, and a later UDP dial joins
/// it. The native dial's failure answers only its own callbacks; the UDP
/// dial's success answers everyone, since all of them asked for a connection
/// to this peer. Merged into the native dial, a UDP fallback failed with it;
/// held back until it ended, it punched late (found by
/// test_quic_native_blocked_pairs_connect_over_udp_behind_nats).
#[tokio::test]
async fn a_udp_dial_runs_beside_a_pending_native_dial() {
    use crate::operations::connect::native::DialTransport;
    use crate::transport::{NatAttemptOrigin, NativeSetupOutcome};
    for (case, native_fails_first) in [(0u16, true), (1, false)] {
        let mut h = Harness::new(&format!("udp-beside-native-{case}")).await;
        let addr: SocketAddr = format!("203.0.113.234:{}", 6250 + case).parse().unwrap();
        let peer = PeerKeyLocation::new(key(), addr);
        let mut native =
            pending_connect_peer_over(&mut h, peer.clone(), DialTransport::native_now()).await;
        let mut udp = pending_connect_peer_over(&mut h, peer.clone(), DialTransport::Udp).await;
        let mut joined = pending_connect_peer_over(&mut h, peer.clone(), DialTransport::Udp).await;
        let mut dialled = Vec::new();
        while let Ok(command) = h.handshake_rx.try_recv() {
            if let HandshakeCommand::Connect { transport, .. } = command {
                dialled.push(transport.is_native());
            }
        }
        assert_eq!(
            dialled,
            vec![true, false],
            "a native dial, then one UDP dial beside it; the third request joins the UDP dial"
        );
        for pending in [&mut native, &mut udp, &mut joined] {
            assert!(pending.try_recv().is_err(), "premise: all pending");
        }
        let established = || HandshakeEvent::OutboundEstablished {
            transaction: Transaction::new::<ConnectMsg>(),
            peer: peer.clone(),
            connection: Box::new(IdleConnection::new(addr)),
            transient: false,
            transport: DialTransport::Udp,
            origin: NatAttemptOrigin::ConnectJoiner,
        };
        let native_failed = HandshakeEvent::OutboundFailed {
            transaction: Transaction::new::<ConnectMsg>(),
            peer: peer.clone(),
            error: ConnectionError::FailedConnectOp,
            transient: false,
            transport: DialTransport::native_now(),
            native_outcome: Some(NativeSetupOutcome::TimedOut),
            origin: NatAttemptOrigin::ConnectJoiner,
        };
        if native_fails_first {
            h.handshake_event(native_failed).await;
            assert_eq!(
                native.try_recv(),
                Ok(Err(Some(crate::transport::NativeSetupOutcome::TimedOut))),
                "the native dial failed"
            );
            assert!(udp.try_recv().is_err(), "the UDP dial is still running");
            assert!(joined.try_recv().is_err(), "so is its joined request");
            let event = established();
            h.handshake_event(event).await;
            assert_eq!(udp.try_recv(), Ok(Ok((addr, None))));
            assert_eq!(joined.try_recv(), Ok(Ok((addr, None))));
        } else {
            let event = established();
            h.handshake_event(event).await;
            for pending in [&mut native, &mut udp, &mut joined] {
                assert_eq!(pending.try_recv(), Ok(Ok((addr, None))));
            }
            // The native dial's late failure leaves the connection.
            h.handshake_event(native_failed).await;
            assert!(h.mgr.connections.contains_key(&addr), "still connected");
        }
    }
}

/// The UDP dial beside a native one fails: only its callbacks are failed,
/// the native dial keeps running and its outcome still answers its own.
#[tokio::test]
async fn a_failed_udp_dial_beside_a_native_dial_leaves_the_native_dial() {
    use crate::operations::connect::native::DialTransport;
    use crate::transport::NatAttemptOrigin;
    let mut h = Harness::new("udp-beside-native-fails").await;
    let addr: SocketAddr = "203.0.113.234:6260".parse().unwrap();
    let peer = PeerKeyLocation::new(key(), addr);
    let mut native =
        pending_connect_peer_over(&mut h, peer.clone(), DialTransport::native_now()).await;
    let mut udp = pending_connect_peer_over(&mut h, peer.clone(), DialTransport::Udp).await;
    h.handshake_event(HandshakeEvent::OutboundFailed {
        transaction: Transaction::new::<ConnectMsg>(),
        peer: peer.clone(),
        error: ConnectionError::Timeout,
        transient: false,
        transport: DialTransport::Udp,
        native_outcome: None,
        origin: NatAttemptOrigin::ConnectJoiner,
    })
    .await;
    assert_eq!(udp.try_recv(), Ok(Err(None)), "the UDP dial failed");
    assert!(
        native.try_recv().is_err(),
        "the native dial is still pending"
    );
    h.handshake_event(HandshakeEvent::OutboundEstablished {
        transaction: Transaction::new::<ConnectMsg>(),
        peer: peer.clone(),
        connection: Box::new(IdleConnection::new(addr)),
        transient: false,
        transport: DialTransport::native_now(),
        origin: NatAttemptOrigin::ConnectJoiner,
    })
    .await;
    assert_eq!(
        native.try_recv(),
        Ok(Ok((addr, None))),
        "the native dial connected"
    );
}

/// Builders for the beside-dial tests: a native dial pending to `addr` and a
/// UDP dial beside it, and the four outcomes.
mod beside {
    use super::*;
    use crate::operations::connect::native::DialTransport;
    use crate::transport::{NatAttemptOrigin, NativeSetupOutcome};

    pub(super) type Pending = mpsc::Receiver<crate::message::ConnectResult>;

    /// A native dial to `addr`, then a UDP dial beside it.
    pub(super) async fn dials(
        h: &mut Harness,
        addr: SocketAddr,
    ) -> (PeerKeyLocation, Pending, Pending) {
        let peer = PeerKeyLocation::new(key(), addr);
        let native = pending_connect_peer_over(h, peer.clone(), DialTransport::native_now()).await;
        let udp = pending_connect_peer_over(h, peer.clone(), DialTransport::Udp).await;
        assert!(
            h.state.udp_beside_native.contains_key(&addr),
            "premise: the UDP dial is beside"
        );
        (peer, native, udp)
    }

    pub(super) fn established(peer: &PeerKeyLocation, native: bool) -> HandshakeEvent {
        let addr = peer.socket_addr().unwrap();
        HandshakeEvent::OutboundEstablished {
            transaction: Transaction::new::<ConnectMsg>(),
            peer: peer.clone(),
            connection: Box::new(IdleConnection::new(addr)),
            transient: false,
            transport: if native {
                DialTransport::native_now()
            } else {
                DialTransport::Udp
            },
            origin: NatAttemptOrigin::ConnectJoiner,
        }
    }

    pub(super) fn failed(peer: &PeerKeyLocation, native: bool) -> HandshakeEvent {
        HandshakeEvent::OutboundFailed {
            transaction: Transaction::new::<ConnectMsg>(),
            peer: peer.clone(),
            error: if native {
                ConnectionError::FailedConnectOp
            } else {
                ConnectionError::Timeout
            },
            transient: false,
            transport: if native {
                DialTransport::native_now()
            } else {
                DialTransport::Udp
            },
            native_outcome: native.then_some(NativeSetupOutcome::TimedOut),
            origin: NatAttemptOrigin::ConnectJoiner,
        }
    }

    /// The bookkeeping holds nothing for `addr` once both dials ended.
    pub(super) fn assert_clear(h: &Harness, addr: SocketAddr) {
        assert!(
            !h.state.native_pending.contains(&addr),
            "native_pending cleared"
        );
        assert!(
            !h.state.udp_beside_native.contains_key(&addr),
            "beside entry cleared"
        );
        assert!(
            !h.state.beside_udp_connected.contains(&addr),
            "beside_udp_connected cleared"
        );
    }
}

/// #6253 review item 1: the native dial connects, then the UDP dial beside it
/// fails. Its requesters are answered with the native connection (they asked
/// for a connection to this peer and have one), and the failure prunes
/// nothing, backs off nothing and leaves the peer in the ring.
#[tokio::test]
async fn native_success_then_a_failed_udp_dial_beside_it_keeps_the_connection() {
    let mut h = Harness::new("beside-native-ok-udp-fails").await;
    let addr: SocketAddr = "203.0.113.236:6280".parse().unwrap();
    let (peer, mut native, mut udp) = beside::dials(&mut h, addr).await;
    h.handshake_event(beside::established(&peer, true)).await;
    assert_eq!(native.try_recv(), Ok(Ok((addr, None))));
    assert_eq!(
        udp.try_recv(),
        Ok(Ok((addr, None))),
        "answered with the native connection"
    );
    let id = h.mgr.connections[&addr].connection_id;
    h.handshake_event(beside::failed(&peer, false)).await;
    assert_eq!(
        h.mgr.connections[&addr].connection_id, id,
        "the native connection stays"
    );
    assert_eq!(
        h.ring_key_at(addr).as_ref(),
        Some(peer.pub_key()),
        "still in the ring"
    );
    assert!(!h.state.peer_backoff.is_in_backoff(addr), "no backoff");
    assert!(
        !failed_addrs(&h).contains(&addr),
        "the address is not marked failed"
    );
    beside::assert_clear(&h, addr);
}

/// #6253 review item 2: both dials connect, the native one first. The first
/// connection (native) is kept and the UDP one is dropped without touching
/// the ring, and counted.
#[tokio::test]
async fn native_then_udp_both_connect_keeps_the_native_connection() {
    let mut h = Harness::new("beside-native-then-udp").await;
    let addr: SocketAddr = "203.0.113.236:6281".parse().unwrap();
    let before = both_connected_here();
    let survivors = survivor_here();
    let (peer, mut native, mut udp) = beside::dials(&mut h, addr).await;
    h.handshake_event(beside::established(&peer, true)).await;
    h.prove_native(addr);
    let id = h.mgr.connections[&addr].connection_id;
    let pair = PairState::of(&h, addr);
    h.handshake_event(beside::established(&peer, false)).await;
    assert_eq!(both_connected_here(), (before.0, before.1 + 1));
    assert_eq!(survivor_here(), (survivors.0 + 1, survivors.1));
    assert_eq!(PairState::of(&h, addr), pair, "nothing else changed");
    assert_eq!(native.try_recv(), Ok(Ok((addr, None))));
    assert_eq!(udp.try_recv(), Ok(Ok((addr, None))));
    assert_eq!(
        h.mgr.connections[&addr].connection_id, id,
        "the native connection stays"
    );
    assert_eq!(h.ring_key_at(addr).as_ref(), Some(peer.pub_key()));
    assert_eq!(h_count(&h), 1);
    beside::assert_clear(&h, addr);
}

/// Both dials connected on this thread: (kept UDP, kept native).
fn both_connected_here() -> (u64, u64) {
    let [udp, native] =
        crate::transport::metrics::BOTH_DIALS_CONNECTED_ON_THIS_THREAD.with(|c| c.get());
    (udp, native)
}

/// Gate 18: both dials connect, the UDP one first. The survivor rule keeps
/// the native connection: it is swapped in for the UDP one in place, without
/// promotion, prune (so no second DropConnection) or transient budget call,
/// and counted. What the ring and the connection manager hold for the peer
/// survives the swap: ring entry, ReadyState, connected-since, health record
/// and transient count (the in-place switch #6253 removed lost these).
#[tokio::test]
async fn udp_then_native_both_connect_swaps_in_the_native_connection() {
    let mut h = Harness::new("beside-udp-then-native").await;
    let addr: SocketAddr = "203.0.113.236:6282".parse().unwrap();
    let before = both_connected_here();
    let survivors = survivor_here();
    let (peer, mut native, mut udp) = beside::dials(&mut h, addr).await;
    h.handshake_event(beside::established(&peer, false)).await;
    assert_eq!(native.try_recv(), Ok(Ok((addr, None))));
    assert_eq!(udp.try_recv(), Ok(Ok((addr, None))));
    let udp_id = h.mgr.connections[&addr].connection_id;
    assert!(!h.mgr.connections[&addr].native, "premise: a UDP entry");
    let cm = &h.mgr.bridge.op_manager.ring.connection_manager;
    cm.mark_peer_ready(addr);
    cm.peer_health.lock().record_success(addr);
    let pair = PairState::of(&h, addr);
    assert!(pair.marked_ready && pair.connected_since.is_some() && pair.health == Some((1, 0)));
    while h.handshake_rx.try_recv().is_ok() {}
    h.handshake_event(beside::established(&peer, true)).await;
    assert_eq!(
        h.mgr.connections[&addr].connection_id, udp_id,
        "held beside the UDP entry until it carries a frame"
    );
    h.prove_native(addr);
    let entry = &h.mgr.connections[&addr];
    assert_ne!(
        entry.connection_id, udp_id,
        "the native connection took the entry"
    );
    assert!(entry.native);
    let mut drops = 0;
    while let Ok(command) = h.handshake_rx.try_recv() {
        if matches!(command, HandshakeCommand::DropConnection { addr: a } if a == addr) {
            drops += 1;
        }
    }
    // The arm drops the address's expectation once, as for any outbound
    // connection; a replacement would prune and send a second.
    assert_eq!(drops, 1, "nothing was pruned or replaced");
    assert_eq!(PairState::of(&h, addr), pair, "everything else survived");
    assert_eq!(both_connected_here(), (before.0 + 1, before.1));
    assert_eq!(survivor_here(), (survivors.0, survivors.1 + 1));
    beside::assert_clear(&h, addr);
    // The UDP listener's close carries the old id and is ignored.
    h.mgr
        .handle_transport_event(
            Some(ConnEvent::TransportClosed {
                remote_addr: addr,
                error: TransportError::ConnectionClosed(addr),
                connection_id: udp_id,
                reason: crate::tracing::DisconnectReason::Timeout,
            }),
            &mut h.state,
            &h.handshake,
        )
        .await
        .expect("handle_transport_event");
    assert!(
        h.mgr.connections[&addr].native,
        "the stale close is ignored"
    );
    assert_eq!(PairState::of(&h, addr), pair);
    // The old UDP listener itself ended: its sender was dropped, so it
    // reports its close, under the old id.
    let ended = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match h._conn_events_rx.recv().await {
                Some(ConnEvent::TransportClosed { connection_id, .. })
                    if connection_id == udp_id =>
                {
                    return true;
                }
                Some(_) => continue,
                None => return false,
            }
        }
    })
    .await;
    assert_eq!(ended, Ok(true), "the old UDP listener ended");
}

/// What the node holds for a peer apart from its transport: what the
/// survivor rule must leave alone.
#[derive(Debug, PartialEq)]
struct PairState {
    ring_key: Option<TransportPublicKey>,
    in_ring: bool,
    transient: bool,
    transient_count: usize,
    marked_ready: bool,
    connected_since: Option<tokio::time::Instant>,
    health: Option<(u64, u64)>,
    bound_key: Option<TransportPublicKey>,
    created_at: Option<tokio::time::Instant>,
    connections: usize,
}

impl PairState {
    fn of(h: &Harness, addr: SocketAddr) -> Self {
        let cm = &h.mgr.bridge.op_manager.ring.connection_manager;
        h.assert_open_transports_match();
        let entry = h.mgr.connections.get(&addr);
        Self {
            ring_key: h.ring_key_at(addr),
            in_ring: cm.is_in_ring(addr),
            transient: cm.is_transient(addr),
            transient_count: cm.transient_count(),
            marked_ready: cm.is_marked_ready(addr),
            connected_since: cm.connected_since(addr),
            health: cm.peer_health.lock().counts(&addr),
            bound_key: entry.and_then(|e| e.pub_key().cloned()),
            created_at: entry.map(|e| e.created_at),
            connections: h_count(h),
        }
    }
}

/// Survivor-rule decisions on this thread: (UDP dropped, native swapped in).
fn survivor_here() -> (u64, u64) {
    let [dropped, swapped] = crate::transport::metrics::SURVIVOR_ON_THIS_THREAD.with(|c| c.get());
    (dropped, swapped)
}

/// #6253 review round 2 (M3): the native dial connects but its connection is
/// not kept (the transient budget is spent), so the requesters of the UDP
/// dial beside it are not told they are connected; they wait for their own
/// dial.
#[tokio::test]
async fn beside_requesters_are_answered_only_with_a_kept_connection() {
    use crate::operations::connect::native::DialTransport;
    use crate::transport::NatAttemptOrigin;
    let mut h = Harness::with_config("beside-native-not-kept", |config| {
        config.transient_budget = 0;
    })
    .await;
    let addr: SocketAddr = "203.0.113.236:6287".parse().unwrap();
    // Transient requesters: one that needed the ring would have the native
    // connection promoted, which takes no transient slot.
    let peer = PeerKeyLocation::new(key(), addr);
    let mut native =
        connect_peer_for(&mut h, peer.clone(), DialTransport::native_now(), true).await;
    let mut udp = connect_peer_for(&mut h, peer.clone(), DialTransport::Udp, true).await;
    h.handshake_event(HandshakeEvent::OutboundEstablished {
        transaction: Transaction::new::<ConnectMsg>(),
        peer: peer.clone(),
        connection: Box::new(IdleConnection::new(addr)),
        transient: true,
        transport: DialTransport::native_now(),
        origin: NatAttemptOrigin::ConnectJoiner,
    })
    .await;
    assert!(!h.mgr.connections.contains_key(&addr), "premise: not kept");
    assert_eq!(native.try_recv(), Ok(Err(None)), "its own dial's outcome");
    assert!(
        udp.try_recv().is_err(),
        "not answered: no connection exists"
    );
    assert!(
        h.state.udp_beside_native.contains_key(&addr),
        "its dial still runs"
    );
    // Gate 19: followed through, the UDP dial's own outcome answers them.
    h.handshake_event(beside::established(&peer, false)).await;
    assert_eq!(
        udp.try_recv(),
        Ok(Ok((addr, None))),
        "answered by its own dial"
    );
    assert!(
        !h.mgr.connections[&addr].native,
        "the UDP connection is kept"
    );
    assert_eq!(h.ring_key_at(addr).as_ref(), Some(peer.pub_key()));
    beside::assert_clear(&h, addr);
}

/// #6253 review item 3: the UDP dial beside a pending native one fails. No
/// backoff is recorded, so the native dial's own UDP fallback, which comes
/// after the native dial fails, is not refused.
#[tokio::test]
async fn a_failed_udp_dial_beside_a_native_dial_takes_no_backoff() {
    use crate::operations::connect::native::DialTransport;
    let mut h = Harness::new("beside-udp-fails-no-backoff").await;
    let addr: SocketAddr = "203.0.113.236:6283".parse().unwrap();
    let (peer, mut native, mut udp) = beside::dials(&mut h, addr).await;
    h.handshake_event(beside::failed(&peer, false)).await;
    assert_eq!(udp.try_recv(), Ok(Err(None)));
    assert!(!h.state.peer_backoff.is_in_backoff(addr), "no backoff");
    h.handshake_event(beside::failed(&peer, true)).await;
    assert_eq!(
        native.try_recv(),
        Ok(Err(Some(crate::transport::NativeSetupOutcome::TimedOut)))
    );
    beside::assert_clear(&h, addr);
    while h.handshake_rx.try_recv().is_ok() {}
    let mut fallback = pending_connect_peer_over(&mut h, peer.clone(), DialTransport::Udp).await;
    assert!(
        fallback.try_recv().is_err(),
        "the fallback is dialled, not refused"
    );
    assert!(
        matches!(
            h.handshake_rx.try_recv(),
            Ok(HandshakeCommand::Connect { .. })
        ),
        "the fallback's dial was sent"
    );
}

/// The native dial fails while the UDP dial beside it runs, then the UDP
/// dial fails too: the native failure leaves the in-transit slot to the UDP
/// dial, and the last failure takes the ordinary failure path (in-transit
/// release, failed address, diagnostics), backoff included (gate 19: the
/// beside dial skips the backoff only while the native dial is pending).
#[tokio::test]
async fn native_failure_then_udp_failure_beside_it() {
    let mut h = Harness::new("beside-native-fails-udp-fails").await;
    let addr: SocketAddr = "203.0.113.236:6284".parse().unwrap();
    let (peer, mut native, mut udp) = beside::dials(&mut h, addr).await;
    h.handshake_event(beside::failed(&peer, true)).await;
    assert_eq!(
        native.try_recv(),
        Ok(Err(Some(crate::transport::NativeSetupOutcome::TimedOut)))
    );
    assert!(udp.try_recv().is_err(), "the UDP dial is still running");
    h.handshake_event(beside::failed(&peer, false)).await;
    assert_eq!(udp.try_recv(), Ok(Err(None)));
    assert!(
        h.state.peer_backoff.is_in_backoff(addr),
        "the last dial's failure backs off"
    );
    assert!(
        failed_addrs(&h).contains(&addr),
        "the last dial's failure marks the address, as a UDP failure does"
    );
    beside::assert_clear(&h, addr);
}

/// #6253 review item 4: the handshake driver closes while only a UDP dial
/// beside a native one waits (the native dial's own requester was answered).
/// Its requesters get the failure and nothing is left.
#[tokio::test]
async fn driver_shutdown_fails_requesters_of_a_udp_dial_beside_a_native_one() {
    let mut h = Harness::new("beside-shutdown").await;
    let addr: SocketAddr = "203.0.113.236:6285".parse().unwrap();
    let (_peer, mut native, mut udp) = beside::dials(&mut h, addr).await;
    // Leave only the beside dial waiting.
    let native_callbacks = h.state.awaiting_connection.remove(&addr);
    h.state.awaiting_connection_txs.remove(&addr);
    drop(native_callbacks);
    assert!(native.try_recv().is_err());
    h.mgr
        .handle_handshake_stream_closed(&mut h.state)
        .await
        .expect("shutdown");
    assert_eq!(udp.try_recv(), Ok(Err(None)));
    beside::assert_clear(&h, addr);
}

/// The handshake command channel is closed when a UDP dial would start
/// beside a native one: its requester gets the failure and no beside entry is
/// left.
#[tokio::test]
async fn a_udp_dial_beside_a_native_one_that_cannot_be_sent_fails() {
    use crate::operations::connect::native::DialTransport;
    let mut h = Harness::new("beside-channel-closed").await;
    let addr: SocketAddr = "203.0.113.236:6286".parse().unwrap();
    let peer = PeerKeyLocation::new(key(), addr);
    let _native =
        pending_connect_peer_over(&mut h, peer.clone(), DialTransport::native_now()).await;
    drop(std::mem::replace(&mut h.handshake_rx, mpsc::channel(1).1));
    let mut udp = pending_connect_peer_over(&mut h, peer, DialTransport::Udp).await;
    assert_eq!(udp.try_recv(), Ok(Err(None)));
    assert!(!h.state.udp_beside_native.contains_key(&addr));
}

/// The server of a native setup waits longer than its client, so the pair
/// can connect by the client's UDP fallback before the server's setup ends.
/// That late failure must leave the connection alone: it stays in the
/// connection map and in the ring, and the address is not marked failed.
#[tokio::test]
async fn a_late_native_failure_keeps_the_connection_made_meanwhile() {
    use crate::operations::connect::native::DialTransport;
    use crate::transport::NativeSetupOutcome;
    let mut h = Harness::new("native-late-failure").await;
    let addr: SocketAddr = "203.0.113.232:6230".parse().unwrap();
    let peer = key();
    let mut result = pending_connect_peer(&mut h, PeerKeyLocation::new(peer.clone(), addr)).await;
    h.handshake_event(HandshakeEvent::OutboundEstablished {
        transaction: Transaction::new::<ConnectMsg>(),
        peer: PeerKeyLocation::new(peer.clone(), addr),
        connection: Box::new(IdleConnection::new(addr)),
        transient: false,
        transport: DialTransport::Udp,
        origin: crate::transport::NatAttemptOrigin::ConnectJoiner,
    })
    .await;
    assert!(matches!(result.try_recv(), Ok(Ok(_))), "premise: connected");
    assert_eq!(
        h.ring_key_at(addr).as_ref(),
        Some(&peer),
        "premise: in the ring"
    );

    h.handshake_event(HandshakeEvent::OutboundFailed {
        transaction: Transaction::new::<ConnectMsg>(),
        peer: PeerKeyLocation::new(peer.clone(), addr),
        error: ConnectionError::FailedConnectOp,
        transient: false,
        transport: DialTransport::native_now(),
        native_outcome: Some(NativeSetupOutcome::TimedOut),
        origin: crate::transport::NatAttemptOrigin::ConnectJoiner,
    })
    .await;
    assert!(h.mgr.connections.contains_key(&addr), "still connected");
    assert_eq!(
        h.ring_key_at(addr).as_ref(),
        Some(&peer),
        "still in the ring"
    );
    assert!(!failed_addrs(&h).contains(&addr));
    assert_eq!(h_count(&h), 1);
}

/// #6227: a UDP dial for an address that is connected already ends with a
/// transport failure (the pair connected another way meanwhile). The live
/// connection stays in the connection map, the ring and the count, and the
/// address is neither marked failed nor backed off, or CONNECT would avoid a
/// working neighbour.
#[tokio::test]
async fn a_late_udp_dial_failure_keeps_the_connection_and_does_not_mark_it_failed() {
    use crate::operations::connect::native::DialTransport;
    let _scope = crate::node::network_status::ScopedStatus::new();
    crate::node::network_status::init(31337, Default::default(), "test".to_string());
    let mut h = Harness::new("udp-late-failure").await;
    let addr: SocketAddr = "203.0.113.232:6231".parse().unwrap();
    let peer = key();
    h.dial(addr, &peer).await;
    assert_eq!(h.ring_key_at(addr).as_ref(), Some(&peer), "premise");

    h.handshake_event(HandshakeEvent::OutboundFailed {
        transaction: Transaction::new::<ConnectMsg>(),
        peer: PeerKeyLocation::new(peer.clone(), addr),
        error: ConnectionError::TransportError("hole punch failed".into()),
        transient: false,
        transport: DialTransport::Udp,
        native_outcome: None,
        origin: crate::transport::NatAttemptOrigin::ConnectJoiner,
    })
    .await;
    assert!(h.mgr.connections.contains_key(&addr), "transport kept");
    assert_eq!(h.ring_key_at(addr).as_ref(), Some(&peer), "ring entry kept");
    assert_eq!(h_count(&h), 1);
    assert!(!failed_addrs(&h).contains(&addr), "not marked failed");
    assert!(
        !h.state.peer_backoff.is_in_backoff(addr),
        "no backoff for a live neighbour"
    );
    assert!(
        gateway_failure_addrs().is_empty(),
        "no gateway-failure record for a live neighbour"
    );
}

/// Addresses in the status tracker's gateway-failure list (the test's own
/// tracker when it opened a `ScopedStatus`).
fn gateway_failure_addrs() -> Vec<SocketAddr> {
    crate::node::network_status::get_snapshot()
        .expect("status initialised")
        .failures
        .iter()
        .map(|f| f.address)
        .collect()
}

/// #6227: with no transport at the address, a failed dial behaves as on main:
/// the in-transit prune removes a ring entry for it. Pins that the cleanup of
/// an entry without a transport was kept.
#[tokio::test]
async fn a_failed_dial_removes_a_ring_entry_that_has_no_transport() {
    use crate::operations::connect::native::DialTransport;
    let _scope = crate::node::network_status::ScopedStatus::new();
    crate::node::network_status::init(31337, Default::default(), "test".to_string());
    let mut h = Harness::new("udp-ring-entry-no-transport").await;
    let addr: SocketAddr = "203.0.113.232:6232".parse().unwrap();
    let peer = key();
    let cm = &h.mgr.bridge.op_manager.ring.connection_manager;
    cm.add_connection(Location::new(0.3), addr, peer.clone(), false);
    assert!(
        cm.is_in_ring(addr),
        "premise: ring entry without a transport"
    );
    assert!(
        !h.mgr.connections.contains_key(&addr),
        "premise: no transport"
    );

    h.handshake_event(HandshakeEvent::OutboundFailed {
        transaction: Transaction::new::<ConnectMsg>(),
        peer: PeerKeyLocation::new(peer, addr),
        error: ConnectionError::TransportError("hole punch failed".into()),
        transient: false,
        transport: DialTransport::Udp,
        native_outcome: None,
        origin: crate::transport::NatAttemptOrigin::ConnectJoiner,
    })
    .await;
    assert!(
        !h.mgr
            .bridge
            .op_manager
            .ring
            .connection_manager
            .is_in_ring(addr),
        "ring entry removed"
    );
    // No live connection at the address, so the failure is recorded as usual.
    assert!(failed_addrs(&h).contains(&addr), "marked failed");
    assert!(h.state.peer_backoff.is_in_backoff(addr), "backed off");
    assert_eq!(gateway_failure_addrs(), vec![addr], "failure recorded");
}

/// Guard (passes on main too): a failed dial to one host of a /24 must not
/// touch a live neighbour in the same /24 that shares its location. It pins
/// that the dial-failure handler acts on its own address only, which an
/// earlier draft of #6227's fix broke.
/// `Location::from_address` masks the last IPv4 byte, and `get_peer_by_addr`
/// falls back to the location bucket, so the fuzzy lookup resolves the failing
/// address to the neighbour; the failed dial must act on its own address only.
/// The neighbour's ring entry, transport and tracked transactions stay (the
/// failing address's own transaction is the discriminator against a prune that
/// resolves through the location).
#[tokio::test]
async fn a_failed_dial_does_not_remove_a_live_neighbour_in_the_same_24() {
    use crate::operations::connect::native::DialTransport;
    let _scope = crate::node::network_status::ScopedStatus::new();
    crate::node::network_status::init(31337, Default::default(), "test".to_string());
    let mut h = Harness::new("udp-same-24-failed-dial").await;
    let live: SocketAddr = "203.0.113.10:6233".parse().unwrap();
    let failing: SocketAddr = "203.0.113.232:6234".parse().unwrap();
    // The two addresses are in one /24, so `Location::from_address` gives
    // them one location; the hand-built mapping below relies on it.
    let live_key = key();
    h.dial(live, &live_key).await;
    assert_eq!(h.ring_key_at(live).as_ref(), Some(&live_key), "premise");
    let cm = &h.mgr.bridge.op_manager.ring.connection_manager;
    // The in-transit dial shares the live peer's ring bucket, so the
    // location fallback of `get_peer_by_addr` would resolve it to the live
    // peer (the premise this test guards against).
    let live_loc = cm
        .get_configured_location_for_peer(live)
        .expect("premise: the live peer has a location");
    cm.record_pending_location(failing, live_loc);
    assert_eq!(
        cm.get_peer_by_addr(failing).and_then(|p| p.socket_addr()),
        Some(live),
        "premise: the fuzzy lookup resolves the failing address to the live peer"
    );
    let tracker = &h.mgr.bridge.op_manager.ring.live_tx_tracker;
    tracker.add_transaction(live, Transaction::new::<ConnectMsg>());
    tracker.add_transaction(failing, Transaction::new::<ConnectMsg>());
    assert!(tracker.has_live_connection(live), "premise: tracked tx");
    assert!(tracker.has_live_connection(failing), "premise: dial's tx");

    h.handshake_event(HandshakeEvent::OutboundFailed {
        transaction: Transaction::new::<ConnectMsg>(),
        peer: PeerKeyLocation::new(key(), failing),
        error: ConnectionError::TransportError("hole punch failed".into()),
        transient: false,
        transport: DialTransport::Udp,
        native_outcome: None,
        origin: crate::transport::NatAttemptOrigin::ConnectJoiner,
    })
    .await;
    assert!(h.mgr.connections.contains_key(&live), "transport kept");
    assert_eq!(
        h.ring_key_at(live).as_ref(),
        Some(&live_key),
        "the live neighbour's ring entry is kept"
    );
    assert!(
        h.mgr
            .bridge
            .op_manager
            .ring
            .live_tx_tracker
            .has_live_connection(live),
        "the live neighbour's transactions are not pruned"
    );
    // The discriminator: a prune resolved through the location would drop
    // the failing address's transactions.
    assert!(
        h.mgr
            .bridge
            .op_manager
            .ring
            .live_tx_tracker
            .has_live_connection(failing),
        "the failed dial's own transaction is not pruned as a ghost"
    );
    assert!(
        failed_addrs(&h).contains(&failing),
        "the dial is marked failed"
    );
    assert!(!failed_addrs(&h).contains(&live));
    assert!(h.state.peer_backoff.is_in_backoff(failing), "backed off");
}

/// How a connection reaches the handler, for the survivor-rule tests.
#[derive(Debug, Clone, Copy)]
enum Arrival {
    /// A native dial's outcome (`OutboundEstablished`, native).
    Native,
    /// A UDP dial's outcome (`OutboundEstablished`, UDP).
    OutboundUdp,
    /// An inbound UDP connection matched to an expectation that carried the
    /// peer's key.
    InboundUdpKeyed,
    /// An inbound UDP connection with no expectation, so no key.
    InboundUdpUnkeyed,
}

impl Arrival {
    fn event(self, peer: &PeerKeyLocation, transient: bool) -> HandshakeEvent {
        use crate::operations::connect::native::DialTransport;
        let addr = peer.socket_addr().unwrap();
        let connection: Box<dyn PeerConnectionApi> = Box::new(IdleConnection::new(addr));
        let outbound = |transport| HandshakeEvent::OutboundEstablished {
            transaction: Transaction::new::<ConnectMsg>(),
            peer: peer.clone(),
            connection,
            transient,
            transport,
            origin: crate::transport::NatAttemptOrigin::ConnectJoiner,
        };
        match self {
            Self::Native => outbound(DialTransport::native_now()),
            Self::OutboundUdp => outbound(DialTransport::Udp),
            Self::InboundUdpKeyed | Self::InboundUdpUnkeyed => HandshakeEvent::InboundConnection {
                transaction: None,
                matched: match self {
                    Self::InboundUdpKeyed => {
                        HandshakeInboundMatch::Expected(Some(peer.pub_key().clone()))
                    }
                    Self::Native | Self::OutboundUdp | Self::InboundUdpUnkeyed => {
                        HandshakeInboundMatch::Unexpected
                    }
                },
                connection: Box::new(IdleConnection::new(addr)),
                transient,
            },
        }
    }
}

/// Gate 18: one survivor rule for every order and direction. With a native
/// and a UDP connection to one peer the node keeps the native one: a UDP
/// connection arriving second (dialled, or inbound with or without a key) is
/// dropped; a native one arriving second is swapped in for the UDP entry in
/// place. Either way the ring, the connection manager's records and the
/// transient count are untouched, with the connection promoted or transient,
/// and the decision is counted. None of these is the beside pair, so the
/// both-dials counter does not move. An unkeyed inbound UDP entry is bound to
/// no key, so a native connection arriving after it is not the same peer by
/// key: it takes the ordinary path, replacing the entry, and is kept native.
#[tokio::test]
async fn survivor_rule_keeps_native_in_each_order_and_direction() {
    let cases = [
        (Arrival::Native, Arrival::OutboundUdp),
        (Arrival::Native, Arrival::InboundUdpKeyed),
        (Arrival::Native, Arrival::InboundUdpUnkeyed),
        (Arrival::OutboundUdp, Arrival::Native),
        (Arrival::InboundUdpKeyed, Arrival::Native),
        (Arrival::InboundUdpUnkeyed, Arrival::Native),
    ];
    let mut port = 6300u16;
    for transient in [false, true] {
        for (first, second) in cases {
            port += 1;
            let case = format!("{first:?} then {second:?}, transient {transient}");
            let id = format!("survivor-{port}");
            let mut h = if transient {
                Harness::with_non_gateway_ring(&id).await
            } else {
                Harness::new(&id).await
            };
            let addr: SocketAddr = format!("203.0.113.240:{port}").parse().unwrap();
            let peer = PeerKeyLocation::new(key(), addr);
            h.handshake_event(first.event(&peer, transient)).await;
            if matches!(first, Arrival::Native) {
                h.prove_native(addr);
            }
            let first_id = h.mgr.connections[&addr].connection_id;
            assert_eq!(
                h.mgr.connections[&addr].native,
                matches!(first, Arrival::Native),
                "{case}: premise"
            );
            // An unkeyed inbound connection is held as transient until it
            // is named, whatever the flag.
            if !matches!(first, Arrival::InboundUdpUnkeyed) {
                assert_eq!(
                    h.mgr
                        .bridge
                        .op_manager
                        .ring
                        .connection_manager
                        .is_transient(addr),
                    transient,
                    "{case}: premise"
                );
            }
            let pair = PairState::of(&h, addr);
            let (survivors, both) = (survivor_here(), both_connected_here());
            h.handshake_event(second.event(&peer, transient)).await;
            if matches!(second, Arrival::Native) {
                h.prove_native(addr);
            }
            let entry = &h.mgr.connections[&addr];
            assert!(entry.native, "{case}: the native connection is kept");
            if matches!(first, Arrival::InboundUdpUnkeyed) {
                assert_ne!(entry.connection_id, first_id, "{case}: replaced");
                assert_eq!(entry.pub_key(), Some(peer.pub_key()), "{case}: bound");
                assert_eq!(h.mgr.connections.len(), 1, "{case}: one entry");
                if !transient {
                    assert_eq!(
                        h.ring_key_at(addr).as_ref(),
                        Some(peer.pub_key()),
                        "{case}: ring"
                    );
                }
                assert_eq!(
                    survivor_here(),
                    survivors,
                    "{case}: not a survivor decision"
                );
                continue;
            }
            let swapped = matches!(second, Arrival::Native);
            assert_eq!(
                entry.connection_id != first_id,
                swapped,
                "{case}: connection id"
            );
            assert_eq!(
                PairState::of(&h, addr),
                pair,
                "{case}: nothing else changed"
            );
            let expected = if swapped {
                (survivors.0, survivors.1 + 1)
            } else {
                (survivors.0 + 1, survivors.1)
            };
            assert_eq!(survivor_here(), expected, "{case}: counted");
            assert_eq!(both_connected_here(), both, "{case}: not the beside pair");
        }
    }
}

/// Two UDP connections to one address keep the older behaviour: the later
/// replaces the earlier, and the survivor rule counts nothing.
#[tokio::test]
async fn two_udp_connections_to_one_address_still_replace() {
    let mut h = Harness::new("survivor-udp-udp").await;
    let addr: SocketAddr = "203.0.113.241:6320".parse().unwrap();
    let peer = PeerKeyLocation::new(key(), addr);
    h.handshake_event(Arrival::OutboundUdp.event(&peer, false))
        .await;
    let first_id = h.mgr.connections[&addr].connection_id;
    let survivors = survivor_here();
    h.handshake_event(Arrival::InboundUdpKeyed.event(&peer, false))
        .await;
    assert_ne!(h.mgr.connections[&addr].connection_id, first_id, "replaced");
    assert!(!h.mgr.connections[&addr].native);
    assert_eq!(survivor_here(), survivors);
}

/// Gate 19: a native dial landing on an entry bound to another key (the peer
/// came back under a new key, e.g. after a suspend) does not keep the stale
/// entry or swap into it: the ordinary path replaces it, and the peer is in
/// the ring under the new key.
#[tokio::test]
async fn a_native_dial_onto_a_stale_key_replaces_the_entry() {
    let mut h = Harness::new("survivor-stale-key").await;
    let addr: SocketAddr = "203.0.113.241:6321".parse().unwrap();
    let old = PeerKeyLocation::new(key(), addr);
    h.handshake_event(Arrival::OutboundUdp.event(&old, false))
        .await;
    let old_id = h.mgr.connections[&addr].connection_id;
    let survivors = survivor_here();
    let new = PeerKeyLocation::new(key(), addr);
    let mut result = pending_connect_peer_over(
        &mut h,
        new.clone(),
        crate::operations::connect::native::DialTransport::native_now(),
    )
    .await;
    // The ConnectPeer for the new key meets the stale entry and is refused;
    // the native dial in flight (another CONNECT's) still lands.
    assert_eq!(
        result.try_recv(),
        Ok(Err(None)),
        "premise: refused on the stale entry"
    );
    h.handshake_event(Arrival::Native.event(&new, false)).await;
    let entry = &h.mgr.connections[&addr];
    assert_ne!(entry.connection_id, old_id, "the stale entry is replaced");
    assert!(entry.native);
    assert_eq!(entry.pub_key(), Some(new.pub_key()));
    assert_eq!(h.ring_key_at(addr).as_ref(), Some(new.pub_key()));
    assert_eq!(h_count(&h), 1);
    assert_eq!(survivor_here(), survivors, "not a survivor decision");
}

/// Gate 19: the both-dials counter counts only the beside pair. A UDP dial
/// beside a native one connects while the address holds a UDP connection
/// from elsewhere (an inbound one): that is two UDP connections, so the
/// later replaces the earlier and nothing is counted (#6253 counted it as
/// "kept native"). When the native dial then connects it is swapped in, and
/// that is the pair: counted UDP first.
#[tokio::test]
async fn both_dials_counts_only_the_beside_pair() {
    let mut h = Harness::new("survivor-beside-only").await;
    let addr: SocketAddr = "203.0.113.242:6350".parse().unwrap();
    let before = both_connected_here();
    let (peer, mut native, mut udp) = beside::dials(&mut h, addr).await;
    h.handshake_event(Arrival::InboundUdpKeyed.event(&peer, false))
        .await;
    assert_eq!(
        native.try_recv(),
        Ok(Ok((addr, None))),
        "answered by the inbound"
    );
    h.handshake_event(beside::established(&peer, false)).await;
    assert_eq!(udp.try_recv(), Ok(Ok((addr, None))));
    assert_eq!(both_connected_here(), before, "not the pair yet");
    assert!(!h.mgr.connections[&addr].native);
    h.handshake_event(beside::established(&peer, true)).await;
    h.prove_native(addr);
    assert!(h.mgr.connections[&addr].native, "swapped in");
    assert_eq!(both_connected_here(), (before.0 + 1, before.1));
    beside::assert_clear(&h, addr);
}

/// Gate 18, both ends: the two nodes of a pair see the same two connections
/// in different orders and directions, and each keeps the native one, so
/// they agree without exchanging anything. The #6253 round-3 case: the
/// joiner's native dial connects before its UDP dial beside it, while the
/// acceptor sees that UDP dial arrive inbound before its own native setup
/// ends. Keeping the first connection at each end, the joiner kept native
/// and the acceptor kept UDP, and each closed the connection the other kept.
/// Each scenario lists the arrivals at the joiner, then at the acceptor.
#[tokio::test]
async fn both_ends_apply_the_survivor_rule_to_the_same_facts() {
    let scenarios = [
        (
            [Arrival::Native, Arrival::OutboundUdp],
            [Arrival::InboundUdpKeyed, Arrival::Native],
        ),
        (
            [Arrival::OutboundUdp, Arrival::Native],
            [Arrival::Native, Arrival::InboundUdpKeyed],
        ),
        (
            [Arrival::Native, Arrival::OutboundUdp],
            [Arrival::InboundUdpUnkeyed, Arrival::Native],
        ),
        (
            [Arrival::OutboundUdp, Arrival::Native],
            [Arrival::Native, Arrival::InboundUdpUnkeyed],
        ),
    ];
    for (i, (at_joiner, at_acceptor)) in scenarios.into_iter().enumerate() {
        let i = i as u16;
        let mut joiner = Harness::new(&format!("survivor-ends-j{i}")).await;
        let mut acceptor = Harness::new(&format!("survivor-ends-a{i}")).await;
        let joiner_addr: SocketAddr = format!("203.0.113.244:{}", 6370 + i).parse().unwrap();
        let acceptor_addr: SocketAddr = format!("203.0.113.245:{}", 6370 + i).parse().unwrap();
        let acceptor_seen = PeerKeyLocation::new(acceptor.own_key(), acceptor_addr);
        let joiner_seen = PeerKeyLocation::new(joiner.own_key(), joiner_addr);
        // Each end's native connection carries the peer's probe at once.
        for arrival in at_joiner {
            joiner
                .handshake_event(arrival.event(&acceptor_seen, false))
                .await;
            if matches!(arrival, Arrival::Native) {
                joiner.prove_native(acceptor_addr);
            }
        }
        for arrival in at_acceptor {
            acceptor
                .handshake_event(arrival.event(&joiner_seen, false))
                .await;
            if matches!(arrival, Arrival::Native) {
                acceptor.prove_native(joiner_addr);
            }
        }
        let kept = (
            joiner.mgr.connections[&acceptor_addr].native,
            acceptor.mgr.connections[&joiner_addr].native,
        );
        assert_eq!(
            kept,
            (true, true),
            "{at_joiner:?} at the joiner, {at_acceptor:?} at the acceptor: both keep native"
        );
    }
}

/// The survivor rule looks a claimed key up by key, not only at the
/// connection's address: an inbound UDP connection matched to an expectation
/// for a peer whose key a native connection holds at another address (its
/// UDP traffic seen from another port) is dropped too, and the native entry
/// stays as it was.
#[tokio::test]
async fn a_keyed_udp_connection_from_another_address_is_dropped_against_native() {
    let mut h = Harness::new("survivor-key-elsewhere").await;
    let native_addr: SocketAddr = "203.0.113.246:6380".parse().unwrap();
    let udp_addr: SocketAddr = "203.0.113.246:6381".parse().unwrap();
    let peer_key = key();
    let native_peer = PeerKeyLocation::new(peer_key.clone(), native_addr);
    h.handshake_event(Arrival::Native.event(&native_peer, false))
        .await;
    let pair = PairState::of(&h, native_addr);
    let survivors = survivor_here();
    h.handshake_event(
        Arrival::InboundUdpKeyed.event(&PeerKeyLocation::new(peer_key, udp_addr), false),
    )
    .await;
    assert!(!h.mgr.connections.contains_key(&udp_addr), "dropped");
    assert_eq!(PairState::of(&h, native_addr), pair);
    assert_eq!(survivor_here(), (survivors.0 + 1, survivors.1));
}

/// A native connection with a receipt stamp on `clock`, established by a
/// native dial to `peer`.
fn native_with_receipt(peer: &PeerKeyLocation, clock: &ReceiptClock) -> HandshakeEvent {
    let addr = peer.socket_addr().unwrap();
    HandshakeEvent::OutboundEstablished {
        transaction: Transaction::new::<ConnectMsg>(),
        peer: peer.clone(),
        connection: Box::new(IdleConnection {
            addr,
            receipt: Some(clock.stamp()),
            native_joiner: None,
        }),
        transient: false,
        transport: crate::operations::connect::native::DialTransport::native_now(),
        origin: crate::transport::NatAttemptOrigin::ConnectJoiner,
    }
}

/// #6255 review item 1: native wins only over a live native entry. Once the
/// native connection has not been heard from within the hold window (the
/// peer restarted, or its NAT rebound, and the native connection will only
/// end at the QUIC idle timeout), a UDP connection from the peer takes the
/// ordinary path and is kept: dialled under the same key, inbound under the
/// same key from a new address, and inbound without a key (a peer back
/// under a new key). While the native entry is live, each is dropped.
#[tokio::test]
async fn native_wins_only_over_a_live_native_entry() {
    for (case, udp, live) in [
        (0u16, Arrival::OutboundUdp, false),
        (1, Arrival::InboundUdpKeyed, false),
        (2, Arrival::InboundUdpUnkeyed, false),
        (3, Arrival::OutboundUdp, true),
        (4, Arrival::InboundUdpKeyed, true),
        (5, Arrival::InboundUdpUnkeyed, true),
    ] {
        let mut h = Harness::new(&format!("survivor-live-{case}")).await;
        let native_addr: SocketAddr = format!("203.0.113.247:{}", 6400 + case * 2)
            .parse()
            .unwrap();
        // The NAT-rebind case arrives from a new address; the others at the
        // native connection's own.
        let udp_addr: SocketAddr = if matches!(udp, Arrival::InboundUdpKeyed) {
            format!("203.0.113.247:{}", 6401 + case * 2)
                .parse()
                .unwrap()
        } else {
            native_addr
        };
        let peer_key = key();
        let clock = ReceiptClock::default();
        h.handshake_event(native_with_receipt(
            &PeerKeyLocation::new(peer_key.clone(), native_addr),
            &clock,
        ))
        .await;
        h.prove_native(native_addr);
        if !live {
            clock.go_quiet(identity::HOLD_WINDOW + Duration::from_secs(1));
        }
        let survivors = survivor_here();
        h.handshake_event(udp.event(&PeerKeyLocation::new(peer_key.clone(), udp_addr), false))
            .await;
        let kept_udp = h
            .mgr
            .connections
            .get(&udp_addr)
            .is_some_and(|entry| !entry.native);
        assert_eq!(kept_udp, !live, "{udp:?}, live {live}: UDP kept");
        let dropped = if live { 1 } else { 0 };
        assert_eq!(
            survivor_here(),
            (survivors.0 + dropped, survivors.1),
            "{udp:?}, live {live}: counted only when dropped"
        );
    }
}

/// #6255 review item 2: a UDP dial dropped because a native connection at
/// another address holds the peer answers its requesters with the holder's
/// address, and releases the reservation it made at its own.
#[tokio::test]
async fn a_dropped_udp_dial_answers_with_the_holders_address() {
    let mut h = Harness::new("survivor-holder-addr").await;
    let holder: SocketAddr = "203.0.113.248:6420".parse().unwrap();
    let dialled: SocketAddr = "203.0.113.248:6421".parse().unwrap();
    let peer_key = key();
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    assert!(cm.should_accept(Location::from_address(&dialled), dialled));
    let mut result =
        pending_connect_peer(&mut h, PeerKeyLocation::new(peer_key.clone(), dialled)).await;
    h.handshake_event(
        Arrival::Native.event(&PeerKeyLocation::new(peer_key.clone(), holder), false),
    )
    .await;
    assert!(
        cm.has_connection_or_pending(dialled),
        "premise: reserved at the dialled address"
    );
    h.handshake_event(Arrival::OutboundUdp.event(&PeerKeyLocation::new(peer_key, dialled), false))
        .await;
    assert_eq!(
        result.try_recv(),
        Ok(Ok((holder, None))),
        "the holder's address"
    );
    assert!(!h.mgr.connections.contains_key(&dialled), "dropped");
    assert!(
        !cm.has_connection_or_pending(dialled),
        "the reservation at the dialled address is released"
    );
    assert!(cm.is_in_ring(holder), "the holder stays in the ring");
}

/// #6255 review L5: a swap with no entry to swap into is a caller bug; it
/// asserts in debug builds.
#[cfg(debug_assertions)]
#[tokio::test]
#[should_panic(expected = "swap_udp_in_beside_native without an entry")]
async fn a_swap_without_an_entry_asserts() {
    let mut h = Harness::new("survivor-swap-no-entry").await;
    let addr: SocketAddr = "203.0.113.249:6440".parse().unwrap();
    h.use_addr(addr);
    h.mgr
        .swap_udp_in_beside_native(addr, Box::new(IdleConnection::new(addr)))
        .await
        .ok();
}

/// #6255 re-review L2: a dropped UDP dial does not release the reservation
/// at its address while a native dial to that address is pending, since
/// that dial holds the reservation too.
#[tokio::test]
async fn a_dropped_udp_dial_keeps_the_reservation_a_pending_native_dial_holds() {
    use crate::operations::connect::native::DialTransport;
    let mut h = Harness::new("survivor-holder-native-pending").await;
    let holder: SocketAddr = "203.0.113.248:6422".parse().unwrap();
    let dialled: SocketAddr = "203.0.113.248:6423".parse().unwrap();
    let peer_key = key();
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    assert!(cm.should_accept(Location::from_address(&dialled), dialled));
    let dialled_peer = PeerKeyLocation::new(peer_key.clone(), dialled);
    let _native =
        pending_connect_peer_over(&mut h, dialled_peer.clone(), DialTransport::native_now()).await;
    let mut udp = pending_connect_peer_over(&mut h, dialled_peer.clone(), DialTransport::Udp).await;
    assert!(
        h.state.native_pending.contains(&dialled),
        "premise: native dial pending"
    );
    h.handshake_event(Arrival::Native.event(&PeerKeyLocation::new(peer_key, holder), false))
        .await;
    h.handshake_event(Arrival::OutboundUdp.event(&dialled_peer, false))
        .await;
    assert_eq!(
        udp.try_recv(),
        Ok(Ok((holder, None))),
        "the holder's address"
    );
    assert!(
        cm.has_connection_or_pending(dialled),
        "the pending native dial keeps the reservation"
    );
}

/// Delivers a `TransportClosed` for connection `connection_id` at `addr`.
async fn close_connection(h: &mut Harness, addr: SocketAddr, connection_id: u64) {
    h.mgr
        .handle_transport_event(
            Some(ConnEvent::TransportClosed {
                remote_addr: addr,
                error: TransportError::ConnectionClosed(addr),
                connection_id,
                reason: crate::tracing::DisconnectReason::Timeout,
            }),
            &mut h.state,
            &h.handshake,
        )
        .await
        .expect("handle_transport_event");
}

/// Option (b), UDP first: a native connection that arrives for a UDP entry
/// is held beside it, not swapped in, until it carries a frame. Without one
/// it is dropped after `HELD_NATIVE_WINDOW` and the UDP entry never moved,
/// which is the one-sided setup (the peer never held the native connection).
#[tokio::test]
async fn a_native_connection_arriving_second_waits_for_a_frame() {
    let mut h = Harness::new("hold-udp-then-native").await;
    let addr: SocketAddr = "203.0.113.230:6500".parse().unwrap();
    let peer = PeerKeyLocation::new(key(), addr);
    h.handshake_event(Arrival::OutboundUdp.event(&peer, false))
        .await;
    let udp_id = h.mgr.connections[&addr].connection_id;
    let pair = PairState::of(&h, addr);
    let survivors = survivor_here();
    h.handshake_event(Arrival::Native.event(&peer, false)).await;
    let entry = &h.mgr.connections[&addr];
    assert_eq!(entry.connection_id, udp_id, "the UDP entry stays");
    assert!(!entry.native);
    let held = h.mgr.held_native.get(&addr).expect("held beside the entry");
    assert_ne!(held.connection_id, udp_id);
    assert_eq!(PairState::of(&h, addr), pair, "nothing else changed");
    assert_eq!(survivor_here(), survivors, "no survivor decision yet");
    let since = held.since;
    h.mgr
        .expire_held_native(since + HELD_NATIVE_WINDOW - Duration::from_millis(1));
    assert!(h.mgr.held_native.contains_key(&addr), "still waiting");
    h.mgr.expire_held_native(since + HELD_NATIVE_WINDOW);
    assert!(h.mgr.held_native.is_empty(), "dropped without a frame");
    let entry = &h.mgr.connections[&addr];
    assert_eq!(entry.connection_id, udp_id, "UDP kept");
    assert!(!entry.native);
    assert_eq!(PairState::of(&h, addr), pair, "the ring never moved");
    assert_eq!(survivor_here(), survivors, "no swap was counted");
}

/// Option (b), native first: a UDP connection that arrives for a native
/// entry that has not carried a frame becomes the entry, and the native
/// connection is held beside it. The ring is untouched. When the held native
/// connection then carries a frame it takes the entry back, counted as a
/// swap. Dialled, keyed inbound and unkeyed inbound UDP connections: the
/// unkeyed one is bound to no key and takes the ordinary path.
#[tokio::test]
async fn a_udp_connection_arriving_second_is_kept_until_native_carries_a_frame() {
    for (case, udp) in [(0u16, Arrival::OutboundUdp), (1, Arrival::InboundUdpKeyed)] {
        let mut h = Harness::new(&format!("hold-native-then-udp-{case}")).await;
        let addr: SocketAddr = format!("203.0.113.231:{}", 6510 + case).parse().unwrap();
        let peer = PeerKeyLocation::new(key(), addr);
        h.handshake_event(Arrival::Native.event(&peer, false)).await;
        let native_id = h.mgr.connections[&addr].connection_id;
        assert!(
            !h.mgr.connections[&addr].frame_seen,
            "premise: no frame yet"
        );
        let pair = PairState::of(&h, addr);
        let survivors = survivor_here();
        h.handshake_event(udp.event(&peer, false)).await;
        let entry = &h.mgr.connections[&addr];
        assert!(!entry.native, "{udp:?}: UDP is the entry");
        assert_ne!(entry.connection_id, native_id);
        assert_eq!(
            h.mgr.held_native.get(&addr).map(|held| held.connection_id),
            Some(native_id),
            "{udp:?}: the native connection is held"
        );
        assert_eq!(PairState::of(&h, addr), pair, "{udp:?}: ring untouched");
        assert_eq!(survivor_here(), survivors, "{udp:?}: not decided yet");
        h.prove_native(addr);
        let entry = &h.mgr.connections[&addr];
        assert!(entry.native, "{udp:?}: the native connection took over");
        assert_eq!(entry.connection_id, native_id);
        assert!(h.mgr.held_native.is_empty());
        assert_eq!(PairState::of(&h, addr), pair, "{udp:?}: ring untouched");
        assert_eq!(survivor_here(), (survivors.0, survivors.1 + 1), "{udp:?}");
    }
}

/// Option (b), native first and then UDP, with no frame: the pair keeps
/// working over UDP and the native connection expires.
#[tokio::test]
async fn a_native_entry_that_never_carries_a_frame_loses_to_udp() {
    let mut h = Harness::new("hold-native-never-frames").await;
    let addr: SocketAddr = "203.0.113.231:6520".parse().unwrap();
    let peer = PeerKeyLocation::new(key(), addr);
    h.handshake_event(Arrival::Native.event(&peer, false)).await;
    h.handshake_event(Arrival::OutboundUdp.event(&peer, false))
        .await;
    let udp_id = h.mgr.connections[&addr].connection_id;
    let since = h.mgr.held_native[&addr].since;
    h.mgr.expire_held_native(since + HELD_NATIVE_WINDOW);
    assert!(h.mgr.held_native.is_empty());
    let entry = &h.mgr.connections[&addr];
    assert!(!entry.native, "UDP stays");
    assert_eq!(entry.connection_id, udp_id);
}

/// A held native connection that closes is forgotten and the UDP entry
/// stays: the peer never held it, so its closing says nothing about UDP.
#[tokio::test]
async fn a_held_native_connection_that_closes_leaves_the_udp_entry() {
    let mut h = Harness::new("hold-closes").await;
    let addr: SocketAddr = "203.0.113.232:6530".parse().unwrap();
    let peer = PeerKeyLocation::new(key(), addr);
    h.handshake_event(Arrival::OutboundUdp.event(&peer, false))
        .await;
    let udp_id = h.mgr.connections[&addr].connection_id;
    h.handshake_event(Arrival::Native.event(&peer, false)).await;
    let held_id = h.mgr.held_native[&addr].connection_id;
    let pair = PairState::of(&h, addr);
    close_connection(&mut h, addr, held_id).await;
    assert!(h.mgr.held_native.is_empty(), "forgotten");
    assert_eq!(h.mgr.connections[&addr].connection_id, udp_id);
    assert_eq!(PairState::of(&h, addr), pair, "the peer is still connected");
}

/// A native connection whose `recv` ends, with a chosen [`CloseReason`], when
/// told to: what a real `NativePeerConnection` does when quinn ends its path
/// (the idle timeout, the peer's close, a loss), which
/// `transport::peer_connection::native_connection::tests` pins against a
/// real QUIC connection. The node's real `peer_connection_listener` runs over
/// it, so what these tests cover is the node's side of a dead native
/// connection (gate 21).
struct DyingNative {
    inner: IdleConnection,
    end: tokio::sync::oneshot::Receiver<crate::transport::CloseReason>,
    reason: Option<crate::transport::CloseReason>,
}

impl DyingNative {
    fn new(
        addr: SocketAddr,
    ) -> (
        Self,
        tokio::sync::oneshot::Sender<crate::transport::CloseReason>,
    ) {
        let (kill, end) = tokio::sync::oneshot::channel();
        (
            Self {
                inner: IdleConnection::new(addr),
                end,
                reason: None,
            },
            kill,
        )
    }
}

impl PeerConnectionApi for DyingNative {
    fn remote_addr(&self) -> SocketAddr {
        self.inner.remote_addr()
    }

    fn remote_version(&self) -> Option<(u8, u8, u16)> {
        None
    }

    fn close_reason(&self) -> Option<crate::transport::CloseReason> {
        self.reason
    }

    fn send_bytes(
        &mut self,
        data: Vec<u8>,
    ) -> Pin<Box<dyn Future<Output = Result<(), TransportError>> + Send + '_>> {
        self.inner.send_bytes(data)
    }

    fn recv(
        &mut self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, TransportError>> + Send + '_>> {
        let addr = self.inner.addr;
        Box::pin(async move {
            // Cancel-safe: the receiver is polled in place, never consumed.
            let reason = (&mut self.end).await;
            self.reason = reason.ok();
            Err(TransportError::ConnectionClosed(addr))
        })
    }

    fn set_inbound_stream_registry(
        &mut self,
        registry: Arc<dyn crate::transport::InboundStreamRegistry>,
    ) {
        self.inner.set_inbound_stream_registry(registry);
    }

    fn set_peer_identity(&mut self, key: TransportPublicKey) {
        self.inner.set_peer_identity(key);
    }

    fn send_stream_data(
        &mut self,
        stream_id: StreamId,
        data: bytes::Bytes,
        metadata: Option<bytes::Bytes>,
        completion_tx: Option<tokio::sync::oneshot::Sender<crate::transport::StreamSendOutcome>>,
        progress: Option<Arc<dyn crate::transport::StreamProgressObserver>>,
    ) -> Pin<Box<dyn Future<Output = Result<(), TransportError>> + Send + '_>> {
        self.inner
            .send_stream_data(stream_id, data, metadata, completion_tx, progress)
    }

    fn pipe_stream_data(
        &mut self,
        outbound_stream_id: StreamId,
        inbound_handle: crate::transport::IncomingStream,
        metadata: Option<bytes::Bytes>,
        progress: Option<Arc<dyn crate::transport::StreamProgressObserver>>,
    ) -> Pin<Box<dyn Future<Output = Result<(), TransportError>> + Send + '_>> {
        self.inner
            .pipe_stream_data(outbound_stream_id, inbound_handle, metadata, progress)
    }
}

/// Every way a native path can end, as `recv` reports it.
fn native_end_reasons() -> Vec<crate::transport::CloseReason> {
    use crate::transport::{CloseReason, QuicPathEnd};
    vec![
        CloseReason::IdleTimeout,
        CloseReason::QuicPath(QuicPathEnd::ClosedByPeer),
        CloseReason::QuicPath(QuicPathEnd::ClosedLocally),
        CloseReason::QuicPath(QuicPathEnd::Lost),
        CloseReason::QuicPath(QuicPathEnd::NotAcknowledging),
        CloseReason::QuicPath(QuicPathEnd::Stalled),
    ]
}

/// Delivers the next `TransportClosed` the connections' listeners report.
async fn next_transport_closed(h: &mut Harness) -> ConnEvent {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match h._conn_events_rx.recv().await {
                Some(event @ ConnEvent::TransportClosed { .. }) => return event,
                Some(_) => continue,
                None => panic!("the listeners' event channel closed"),
            }
        }
    })
    .await
    .expect("the listener reported the dead native connection")
}

/// Gate 21: a native connection whose path ends, for any reason, leaves no
/// entry at this end. The listener reports the end, the entry is removed, the
/// peer is pruned from the ring and every map keyed by it is cleaned. Both
/// ends of a native connection are built by one path (`OutboundEstablished`
/// with a native transport, whichever end dialled), so this is each end.
#[tokio::test]
async fn a_native_connection_that_dies_leaves_no_entry() {
    let mut h = Harness::new("native-dies").await;
    for (i, reason) in native_end_reasons().into_iter().enumerate() {
        let addr: SocketAddr = format!("203.0.113.236:{}", 6600 + i).parse().unwrap();
        let peer = PeerKeyLocation::new(key(), addr);
        let (conn, kill) = DyingNative::new(addr);
        h.handshake_event(HandshakeEvent::OutboundEstablished {
            transaction: Transaction::new::<ConnectMsg>(),
            peer: peer.clone(),
            connection: Box::new(conn),
            transient: false,
            transport: crate::operations::connect::native::DialTransport::native_now(),
            origin: crate::transport::NatAttemptOrigin::ConnectJoiner,
        })
        .await;
        h.prove_native(addr);
        let case = format!("{reason:?}");
        assert!(h.mgr.connections[&addr].native, "{case}: premise");
        assert_eq!(
            h.ring_key_at(addr).as_ref(),
            Some(peer.pub_key()),
            "{case}: premise, in the ring"
        );

        kill.send(reason).expect("the connection is listening");
        let closed = next_transport_closed(&mut h).await;
        // The reason the handler passes to `prune_connection` is the event's.
        let ConnEvent::TransportClosed {
            reason: reported, ..
        } = &closed
        else {
            panic!("{case}: not a close");
        };
        assert_eq!(
            reported.to_string(),
            disconnect_reason_for_close(Some(reason)).to_string(),
            "{case}: the disconnect reason"
        );
        h.mgr
            .handle_transport_event(Some(closed), &mut h.state, &h.handshake)
            .await
            .expect("handle_transport_event");

        assert!(!h.mgr.connections.contains_key(&addr), "{case}: entry");
        assert!(h.mgr.held_native.is_empty(), "{case}: nothing held");
        assert!(
            !h.mgr.addr_by_pub_key.contains_key(peer.pub_key()),
            "{case}: key map"
        );
        assert_eq!(h.ring_key_at(addr), None, "{case}: pruned from the ring");
        assert!(
            !h.mgr
                .bridge
                .op_manager
                .ring
                .connection_manager
                .has_connection_or_pending(addr),
            "{case}: no connection or reservation"
        );
        h.assert_open_transports_match();
    }
}

/// Gate 21: a native connection held beside the UDP entry whose path dies is
/// forgotten, by its own listener's report, and the UDP entry stays.
#[tokio::test]
async fn a_held_native_connection_that_dies_is_forgotten() {
    let mut h = Harness::new("native-held-dies").await;
    let addr: SocketAddr = "203.0.113.236:6620".parse().unwrap();
    let peer = PeerKeyLocation::new(key(), addr);
    h.handshake_event(Arrival::OutboundUdp.event(&peer, false))
        .await;
    let udp_id = h.mgr.connections[&addr].connection_id;
    let (conn, kill) = DyingNative::new(addr);
    h.handshake_event(HandshakeEvent::OutboundEstablished {
        transaction: Transaction::new::<ConnectMsg>(),
        peer: peer.clone(),
        connection: Box::new(conn),
        transient: false,
        transport: crate::operations::connect::native::DialTransport::native_now(),
        origin: crate::transport::NatAttemptOrigin::ConnectJoiner,
    })
    .await;
    assert!(h.mgr.held_native.contains_key(&addr), "premise: held");
    kill.send(crate::transport::CloseReason::IdleTimeout)
        .expect("the connection is listening");
    let closed = next_transport_closed(&mut h).await;
    h.mgr
        .handle_transport_event(Some(closed), &mut h.state, &h.handshake)
        .await
        .expect("handle_transport_event");
    assert!(h.mgr.held_native.is_empty(), "forgotten");
    assert_eq!(h.mgr.connections[&addr].connection_id, udp_id);
}

/// A frame reported by a connection that is neither the entry nor the held
/// one (a replaced connection's listener) changes nothing, and a held
/// native connection is dropped once its UDP entry is removed, whatever the
/// window says (so it cannot be promoted onto a later entry).
#[tokio::test]
async fn a_stray_first_frame_changes_nothing_and_removal_drops_the_hold() {
    let mut h = Harness::new("hold-stray").await;
    let addr: SocketAddr = "203.0.113.232:6531".parse().unwrap();
    let peer = PeerKeyLocation::new(key(), addr);
    h.handshake_event(Arrival::OutboundUdp.event(&peer, false))
        .await;
    h.handshake_event(Arrival::Native.event(&peer, false)).await;
    let held_id = h.mgr.held_native[&addr].connection_id;
    let survivors = survivor_here();
    h.mgr.on_native_first_frame(addr, held_id + 1000);
    assert!(h.mgr.held_native.contains_key(&addr), "still held");
    assert!(!h.mgr.connections[&addr].native);
    assert_eq!(survivor_here(), survivors);
    h.mgr.remove_connection(addr);
    assert!(h.mgr.held_native.is_empty(), "removed with its entry");
    // A new UDP entry for the same peer and address is not promoted onto by
    // a frame from the old session's native connection.
    h.handshake_event(Arrival::OutboundUdp.event(&peer, false))
        .await;
    h.mgr.on_native_first_frame(addr, held_id);
    assert!(!h.mgr.connections[&addr].native);
    assert_eq!(survivor_here(), survivors);
}

/// The held connection's deadline is what the event loop wakes for, so
/// expiry runs with no other event; a frame that arrives after the deadline
/// does not promote.
#[tokio::test(start_paused = true)]
async fn the_hold_has_a_wake_deadline_and_a_late_frame_does_not_promote() {
    let mut h = Harness::new("hold-deadline").await;
    let addr: SocketAddr = "203.0.113.234:6550".parse().unwrap();
    let peer = PeerKeyLocation::new(key(), addr);
    assert_eq!(h.mgr.held_native_deadline(), None);
    h.handshake_event(Arrival::OutboundUdp.event(&peer, false))
        .await;
    h.handshake_event(Arrival::Native.event(&peer, false)).await;
    let since = h.mgr.held_native[&addr].since;
    assert_eq!(
        h.mgr.held_native_deadline(),
        Some(since + HELD_NATIVE_WINDOW)
    );
    tokio::time::advance(HELD_NATIVE_WINDOW + Duration::from_millis(1)).await;
    let held_id = h.mgr.held_native[&addr].connection_id;
    let survivors = survivor_here();
    h.mgr.on_native_first_frame(addr, held_id);
    assert!(h.mgr.held_native.is_empty(), "expired, not promoted");
    assert!(!h.mgr.connections[&addr].native, "UDP stays");
    assert_eq!(survivor_here(), survivors);
    assert_eq!(h.mgr.held_native_deadline(), None);
    // The loop's wake deadline includes it.
    const LOOP: &str = include_str!("../../p2p_protoc.rs");
    assert!(
        LOOP.contains("ctx.held_native_deadline()"),
        "the event loop wakes for the held-native deadline"
    );
}

/// The peer promoted its native connection on our probe and closed UDP; our
/// UDP entry's close arrives (in either order against the native frame) while
/// a native connection is held: it becomes the entry, the ring is untouched.
#[tokio::test]
async fn a_closed_udp_entry_hands_over_to_the_held_native_connection() {
    let mut h = Harness::new("hold-udp-closes").await;
    let addr: SocketAddr = "203.0.113.235:6560".parse().unwrap();
    let peer = PeerKeyLocation::new(key(), addr);
    h.handshake_event(Arrival::OutboundUdp.event(&peer, false))
        .await;
    let udp_id = h.mgr.connections[&addr].connection_id;
    h.handshake_event(Arrival::Native.event(&peer, false)).await;
    let held_id = h.mgr.held_native[&addr].connection_id;
    let pair = PairState::of(&h, addr);
    close_connection(&mut h, addr, udp_id).await;
    let entry = &h.mgr.connections[&addr];
    assert!(entry.native, "the held native connection is the entry");
    assert_eq!(entry.connection_id, held_id);
    assert!(h.mgr.held_native.is_empty());
    assert_eq!(PairState::of(&h, addr), pair, "the peer stays connected");
    // If it is dead too, its own close removes the entry as usual.
    close_connection(&mut h, addr, held_id).await;
    assert!(!h.mgr.connections.contains_key(&addr));
}

/// At most one native connection is held per address: a second native
/// connection for it replaces the first (a re-dial means the old one is
/// likely stale).
#[tokio::test]
async fn a_newer_native_connection_replaces_the_held_one() {
    let mut h = Harness::new("hold-one").await;
    let addr: SocketAddr = "203.0.113.233:6540".parse().unwrap();
    let peer = PeerKeyLocation::new(key(), addr);
    h.handshake_event(Arrival::OutboundUdp.event(&peer, false))
        .await;
    h.handshake_event(Arrival::Native.event(&peer, false)).await;
    let first = h.mgr.held_native[&addr].connection_id;
    h.handshake_event(Arrival::Native.event(&peer, false)).await;
    assert_eq!(h.mgr.held_native.len(), 1);
    assert_ne!(h.mgr.held_native[&addr].connection_id, first, "the newer");
}

/// #4166: a failed dial to a configured gateway is recorded for client GETs, a
/// failed native attempt (its UDP fallback follows) or one to another peer is
/// not. A dial that starts clears it (one refused by the redial backoff did not
/// start), and so does any established connection.
#[tokio::test]
async fn gateway_dial_outcomes_reach_the_not_connected_check() {
    use crate::operations::connect::native::DialTransport;
    let gw = PeerKeyLocation::new(key(), "203.0.113.234:6480".parse().unwrap());
    let other = PeerKeyLocation::new(key(), "203.0.113.234:6481".parse().unwrap());
    let configured = gw.clone();
    let mut h = Harness::with_config("gateway-dials-4166", move |config| {
        let location = crate::ring::Location::from_address(&configured.socket_addr().unwrap());
        config
            .gateways
            .push(crate::node::InitPeerNode::new(configured, location));
    })
    .await;
    let start = tokio::time::Instant::now();
    let all_failed = |h: &Harness| {
        let dials = &h.mgr.bridge.op_manager.gateway_dials;
        dials.all_failed_since(start)
    };
    for (peer, transport, expected) in [
        (&other, DialTransport::Udp, false),
        (&gw, DialTransport::native_now(), false),
        (&gw, DialTransport::Udp, true),
    ] {
        let _pending = pending_connect_peer_over(&mut h, peer.clone(), transport).await;
        h.handshake_event(HandshakeEvent::OutboundFailed {
            transaction: Transaction::new::<ConnectMsg>(),
            peer: peer.clone(),
            error: ConnectionError::Timeout,
            transient: false,
            transport,
            native_outcome: None,
            origin: crate::transport::NatAttemptOrigin::Gateway,
        })
        .await;
        assert_eq!(all_failed(&h), expected, "{peer} over {transport:?}");
    }
    let gw_addr = gw.socket_addr().unwrap();
    assert!(h.state.peer_backoff.is_in_backoff(gw_addr), "premise");
    let _refused = pending_connect_peer_over(&mut h, gw.clone(), DialTransport::Udp).await;
    assert!(
        all_failed(&h),
        "a dial refused by the backoff changes nothing"
    );
    h.state.peer_backoff.record_success(gw_addr);
    let _redial = pending_connect_peer_over(&mut h, gw.clone(), DialTransport::Udp).await;
    assert!(!all_failed(&h), "a running redial may still succeed");
    h.mgr
        .bridge
        .op_manager
        .gateway_dials
        .record_failure(gw_addr);
    assert!(all_failed(&h));
    h.handshake_event(Arrival::OutboundUdp.event(&other, false))
        .await;
    assert!(!all_failed(&h), "a connection to anyone clears it");
}

/// #3666: the event loop moves a gateway on to its other address when a dial
/// fails, and when the redial backoff refuses one, stays with an address that
/// connected, and never holds two connections to the one gateway.
#[tokio::test]
async fn a_failed_gateway_dial_moves_on_to_its_other_address() {
    use crate::operations::connect::native::DialTransport;
    let v4 = |port| SocketAddr::from(([203, 0, 113, 235], port));
    let v6 = |port| SocketAddr::from(([0x2001, 0xdb8, 0, 0, 0, 0, 0, 0x235], port));
    for (id, first, second) in [
        ("gw-v4-first", v4(6480), v6(6480)),
        ("gw-v6-first", v6(6481), v4(6481)),
    ] {
        let gateway_key = key();
        let at = |addr| PeerKeyLocation::new(gateway_key.clone(), addr);
        let configured = at(first);
        let mut h = Harness::with_config(id, move |config| {
            let location = crate::ring::Location::from_address(&first);
            config.gateways.push(
                crate::node::InitPeerNode::new(configured, location)
                    .with_other_addresses(vec![second]),
            );
        })
        .await;
        let next = |h: &Harness| {
            let om = &h.mgr.bridge.op_manager;
            let chosen = om
                .gateway_dials
                .one_address_each(&om.configured_gateways, |_| false);
            assert_eq!(chosen.len(), 1, "one gateway");
            chosen[0].socket_addr().unwrap()
        };
        assert_eq!(next(&h), first);
        h.mgr.blocked_addresses = Some(std::collections::HashSet::from([first]));
        let _blocked = pending_connect_peer_over(&mut h, at(first), DialTransport::Udp).await;
        assert_eq!(next(&h), second, "only the first address is blocked");
        h.mgr.blocked_addresses = None;
        h.mgr
            .bridge
            .op_manager
            .gateway_dials
            .try_others_first(second);
        assert_eq!(next(&h), first);
        for (dialled, then) in [(first, second), (second, first)] {
            let _pending = pending_connect_peer_over(&mut h, at(dialled), DialTransport::Udp).await;
            h.handshake_event(HandshakeEvent::OutboundFailed {
                transaction: Transaction::new::<ConnectMsg>(),
                peer: at(dialled),
                error: ConnectionError::Timeout,
                transient: false,
                transport: DialTransport::Udp,
                native_outcome: None,
                origin: crate::transport::NatAttemptOrigin::Gateway,
            })
            .await;
            assert_eq!(next(&h), then);
        }
        assert!(h.state.peer_backoff.is_in_backoff(first), "premise");
        let _refused = pending_connect_peer_over(&mut h, at(first), DialTransport::Udp).await;
        assert_eq!(next(&h), second, "refused by the redial backoff");
        h.handshake_event(Arrival::OutboundUdp.event(&at(second), false))
            .await;
        assert_eq!(next(&h), second, "the address that connected is kept");
        h.state.peer_backoff.record_success(first);
        let _reused = pending_connect_peer_over(&mut h, at(first), DialTransport::Udp).await;
        assert_eq!(
            h.mgr.connections.keys().copied().collect::<Vec<_>>(),
            vec![second]
        );
        assert!(
            !h.state.awaiting_connection.contains_key(&first),
            "the gateway is connected, so its other address is not dialled"
        );
    }
}

/// Gate 16: only a native setup's own end is carried to its requesters. A
/// native dial that fails locally before any setup runs (here the handshake
/// channel is closed) and a UDP dial's failure both answer `Err(None)`.
#[tokio::test]
async fn local_and_udp_failures_carry_no_native_outcome() {
    use crate::operations::connect::native::DialTransport;
    let mut h = Harness::new("native-outcome-local").await;
    let native_addr: SocketAddr = "203.0.113.250:6450".parse().unwrap();
    let udp_addr: SocketAddr = "203.0.113.250:6451".parse().unwrap();
    let mut udp = pending_connect_peer_over(
        &mut h,
        PeerKeyLocation::new(key(), udp_addr),
        DialTransport::Udp,
    )
    .await;
    h.handshake_event(HandshakeEvent::OutboundFailed {
        transaction: Transaction::new::<ConnectMsg>(),
        peer: PeerKeyLocation::new(key(), udp_addr),
        error: ConnectionError::Timeout,
        transient: false,
        transport: DialTransport::Udp,
        native_outcome: None,
        origin: crate::transport::NatAttemptOrigin::ConnectJoiner,
    })
    .await;
    assert_eq!(udp.try_recv(), Ok(Err(None)), "a UDP failure");
    drop(std::mem::replace(&mut h.handshake_rx, mpsc::channel(1).1));
    let mut native = pending_connect_peer_over(
        &mut h,
        PeerKeyLocation::new(key(), native_addr),
        DialTransport::native_now(),
    )
    .await;
    assert_eq!(
        native.try_recv(),
        Ok(Err(None)),
        "a local failure of a native dial"
    );
}

/// An inbound connection nobody expected, as the handshake driver reports
/// it: not transient, and without a peer identity.
async fn unexpected_inbound(h: &mut Harness, addr: SocketAddr) {
    h.handshake_event(HandshakeEvent::InboundConnection {
        transaction: None,
        matched: HandshakeInboundMatch::Unexpected,
        connection: Box::new(IdleConnection::new(addr)),
        transient: false,
    })
    .await;
}

fn transient_count(h: &Harness) -> usize {
    h.mgr
        .bridge
        .op_manager
        .ring
        .connection_manager
        .transient_count()
}

/// At the transient budget, an unexpected inbound connection closes the
/// oldest connection still waiting outside the ring and takes its slot, so a
/// host that fills the budget has to keep opening connections to keep it
/// full, rather than holding it and refusing every joiner.
#[tokio::test]
async fn unexpected_inbound_at_the_budget_evicts_the_oldest_unpromoted() {
    let mut h = Harness::with_config("transient-budget-evict-oldest", |config| {
        config.transient_budget = 2;
    })
    .await;
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    let addr = |n: u8| SocketAddr::from(([198, 51, 100, 216], 7300 + u16::from(n)));
    unexpected_inbound(&mut h, addr(1)).await;
    unexpected_inbound(&mut h, addr(2)).await;
    assert_eq!(cm.transient_count(), 2, "premise: the budget is spent");

    unexpected_inbound(&mut h, addr(3)).await;
    assert!(
        !h.mgr.connections.contains_key(&addr(1)),
        "the oldest is closed"
    );
    assert!(!cm.is_transient(addr(1)));
    for kept in [addr(2), addr(3)] {
        assert!(h.mgr.connections.contains_key(&kept));
        assert!(cm.is_transient(kept));
    }
    assert_eq!(cm.transient_count(), 2);
    assert_eq!(cm.transient_evictions(), 1);

    unexpected_inbound(&mut h, addr(4)).await;
    assert!(
        !h.mgr.connections.contains_key(&addr(2)),
        "then the next oldest"
    );
    assert!(h.mgr.connections.contains_key(&addr(3)));
    assert!(h.mgr.connections.contains_key(&addr(4)));
    assert_eq!(cm.transient_evictions(), 2);
    h.assert_open_transports_match();
}

/// An unexpected inbound connection the budget refuses is closed, not kept
/// open and uncounted. Here every slot is held by a registration no open
/// connection owns, so there is nothing to evict.
#[tokio::test]
async fn unexpected_inbound_refused_by_the_budget_is_dropped() {
    let mut h = Harness::with_config("transient-budget-unexpected-inbound", |config| {
        config.transient_budget = 2;
    })
    .await;
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    for port in [7301, 7302] {
        assert!(cm.try_register_transient(SocketAddr::from(([198, 51, 100, 210], port)), None));
    }
    let addr = SocketAddr::from(([198, 51, 100, 210], 7303));
    unexpected_inbound(&mut h, addr).await;
    assert!(
        !h.mgr.connections.contains_key(&addr),
        "refused by the budget: dropped"
    );
    assert!(!cm.is_transient(addr));
    assert_eq!(h.ring_key_at(addr), None, "not in the ring");
    assert_eq!(cm.transient_count(), 2);
    assert_eq!(cm.transient_evictions(), 0);
    h.assert_open_transports_match();
}

/// The budget counts the connections open outside the ring, not those
/// younger than `transient_ttl`: an unpromoted connection keeps its slot past
/// the TTL (neither its expiry timer nor the periodic cleanup gives it back
/// while the transport is open), and gives it back when it is promoted.
#[tokio::test(start_paused = true)]
async fn an_unpromoted_connection_keeps_its_budget_slot_past_the_ttl() {
    let mut h = Harness::with_config("transient-budget-slot-held", |config| {
        config.transient_budget = 1;
    })
    .await;
    let first = SocketAddr::from(([198, 51, 100, 211], 7311));
    let second = SocketAddr::from(([198, 51, 100, 211], 7312));
    let third = SocketAddr::from(([198, 51, 100, 211], 7313));
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();

    unexpected_inbound(&mut h, first).await;
    assert!(h.mgr.connections.contains_key(&first));
    assert_eq!(cm.transient_count(), 1, "premise: the budget is spent");

    // Past the TTL: the expiry timer has run, and so has a cleanup.
    tokio::time::sleep(cm.transient_ttl() + Duration::from_secs(1)).await;
    assert_eq!(cm.cleanup_expired_transients(), 0);
    assert!(
        h.mgr.connections.contains_key(&first),
        "premise: still open"
    );
    assert!(cm.is_transient(first), "an open connection keeps its slot");
    // The slot is still spent, so the next connection has to evict it.
    unexpected_inbound(&mut h, second).await;
    assert!(h.mgr.connections.contains_key(&second));
    assert!(!h.mgr.connections.contains_key(&first));
    assert_eq!(cm.transient_evictions(), 1);

    // Promoting it gives the slot back.
    let peer = key();
    h.connect_peer(PeerKeyLocation::new(peer.clone(), second))
        .await;
    assert_eq!(h.ring_key_at(second).as_ref(), Some(&peer));
    assert_eq!(cm.transient_count(), 0);
    unexpected_inbound(&mut h, third).await;
    assert!(h.mgr.connections.contains_key(&third));
    assert_eq!(cm.transient_evictions(), 1, "a free slot needs no eviction");
}

/// Every path that closes an unpromoted connection gives its budget slot
/// back at once, so a held slot is never stranded after its connection.
#[tokio::test]
async fn closing_an_unpromoted_connection_gives_its_budget_slot_back() {
    for (i, teardown) in Teardown::ALL.into_iter().enumerate() {
        let mut h = Harness::with_config(&format!("transient-budget-close-{i}"), |config| {
            config.transient_budget = 1;
        })
        .await;
        let port = 7320 + 2 * i as u16;
        let held = SocketAddr::from(([198, 51, 100, 212], port));
        let next = SocketAddr::from(([198, 51, 100, 212], port + 1));
        unexpected_inbound(&mut h, held).await;
        assert!(h.mgr.connections.contains_key(&held));
        assert_eq!(transient_count(&h), 1, "{teardown:?}: premise");

        teardown.run(&mut h, held).await;
        assert_eq!(transient_count(&h), 0, "{teardown:?}: slot given back");

        unexpected_inbound(&mut h, next).await;
        assert!(
            h.mgr.connections.contains_key(&next),
            "{teardown:?}: the slot is free for a new connection"
        );
    }
}

/// A transient connection that takes the budget's last slot is kept: the
/// check before the insert asks for the slot this connection already holds,
/// rather than comparing the count, which already includes it, to the budget.
#[tokio::test]
async fn a_transient_connection_may_take_the_last_budget_slot() {
    let mut h = Harness::with_non_gateway_ring("transient-budget-last-slot").await;
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    let budget = cm.transient_budget();
    for n in 0..budget - 1 {
        let filler = SocketAddr::from(([10, 99, (n >> 8) as u8, n as u8], 1));
        assert!(cm.try_register_transient(filler, None));
    }
    let last = SocketAddr::from(([198, 51, 100, 213], 7330));
    let peer = PeerKeyLocation::new(key(), last);
    // `establish` asserts the connection is kept.
    h.establish(last, Some(peer), true).await;
    assert!(cm.is_transient(last));
    assert_eq!(cm.transient_count(), budget);
}

/// One address cannot hold the whole transient budget: past its share its
/// unexpected inbound connections are closed and counted, a second address
/// is still admitted, and a connection the address promotes gives its share
/// slot back.
#[tokio::test]
async fn one_address_saturating_its_transient_share_leaves_others_admitted() {
    let mut h = Harness::with_config("transient-budget-source-share", |config| {
        config.transient_budget = 64;
    })
    .await;
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    let share = cm.transient_source_share();
    assert!(
        share < cm.transient_budget(),
        "premise: the share binds first"
    );
    let a = |port: u16| SocketAddr::from(([198, 51, 100, 214], port));

    for port in 0..share as u16 {
        unexpected_inbound(&mut h, a(7400 + port)).await;
        assert!(h.mgr.connections.contains_key(&a(7400 + port)));
    }
    let over = a(7400 + share as u16);
    unexpected_inbound(&mut h, over).await;
    assert!(
        !h.mgr.connections.contains_key(&over),
        "past its share: closed"
    );
    assert_eq!(cm.transient_source_refusals(), 1, "and counted");
    assert_eq!(cm.transient_count(), share);
    h.assert_open_transports_match();

    let other = SocketAddr::from(([198, 51, 100, 215], 7400));
    unexpected_inbound(&mut h, other).await;
    assert!(
        h.mgr.connections.contains_key(&other),
        "a second address is admitted"
    );

    // Promoting one of the first address's connections frees a share slot.
    h.connect_peer(PeerKeyLocation::new(key(), a(7400))).await;
    let again = a(7400 + share as u16 + 1);
    unexpected_inbound(&mut h, again).await;
    assert!(h.mgr.connections.contains_key(&again));
}

/// A ConnectPeer the ring refuses at its cap leaves the connection holding
/// its transient slot: the slot is given back only when the ring takes it.
#[tokio::test]
async fn a_promotion_refused_at_the_cap_keeps_the_transient_slot() {
    let mut h = Harness::with_config("transient-budget-refused-promotion", |config| {
        config.min_number_conn = Some(1);
        config.max_number_conn = Some(2);
    })
    .await;
    for port in [7341, 7342] {
        h.dial(SocketAddr::from(([198, 51, 100, 217], port)), &key())
            .await;
    }
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    let remote = SocketAddr::from(([198, 51, 100, 217], 7343));
    unexpected_inbound(&mut h, remote).await;
    assert_eq!(cm.transient_count(), 1, "premise");

    assert!(
        !h.try_connect_peer(PeerKeyLocation::new(key(), remote))
            .await
    );
    assert!(h.mgr.connections.contains_key(&remote), "kept open");
    assert!(cm.is_transient(remote), "and counted");
    assert_eq!(cm.transient_count(), 1);
}

/// A refused promotion of a connection that holds no transient slot, when
/// none can be had, closes the connection rather than keep it uncounted.
#[tokio::test]
async fn a_refused_promotion_without_a_slot_closes_the_connection() {
    let mut h = Harness::with_config("transient-budget-refused-uncounted", |config| {
        config.min_number_conn = Some(1);
        config.max_number_conn = Some(2);
        config.transient_budget = 1;
    })
    .await;
    for port in [7351, 7352] {
        h.dial(SocketAddr::from(([198, 51, 100, 218], port)), &key())
            .await;
    }
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    let remote = SocketAddr::from(([198, 51, 100, 218], 7353));
    unexpected_inbound(&mut h, remote).await;
    // An open connection outside the ring with no slot, and none free.
    assert!(cm.drop_transient(remote).is_some());
    assert!(cm.try_register_transient(SocketAddr::from(([198, 51, 100, 219], 1)), None));

    assert!(
        !h.try_connect_peer(PeerKeyLocation::new(key(), remote))
            .await
    );
    assert!(!h.mgr.connections.contains_key(&remote), "closed");
    h.assert_open_transports_match();
}

/// A connection kept outside the ring because its dial was marked transient
/// holds its slot past the TTL too.
#[tokio::test(start_paused = true)]
async fn an_unpromoted_transient_dial_holds_its_slot_past_the_ttl() {
    let mut h = Harness::with_non_gateway_ring("transient-budget-dial-held").await;
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    let addr = SocketAddr::from(([198, 51, 100, 220], 7360));
    h.establish(addr, Some(PeerKeyLocation::new(key(), addr)), true)
        .await;
    assert_eq!(h.ring_key_at(addr), None, "premise: not promoted");
    tokio::time::sleep(cm.transient_ttl() + Duration::from_secs(1)).await;
    assert_eq!(cm.cleanup_expired_transients(), 0);
    assert!(cm.is_transient(addr));
}

/// What a [`join_behind_one_address`] run found.
struct OneAddressJoin {
    /// Transient evictions at the gateway.
    evicted: u64,
    /// Transient evictions summed over every node: `with_transient_budget`
    /// gives every node the same budget, not only the gateway.
    evicted_by_all: u64,
    /// The most evictions any one joiner took at the gateway.
    most_evictions_of_one_joiner: u64,
    /// Refusal decisions at `max_connections`, summed over the non-gateway
    /// nodes: mostly relays turning away a late joiner's CONNECT because their
    /// ring is full, the saturated shape's own signature.
    refused_at_max_by_peers: u64,
    /// Virtual time until every node had a ring connection, if it happened.
    joined_after: Option<Duration>,
    /// Nodes with no ring connection at the end.
    unconnected: Vec<crate::node::testing_impl::NodeLabel>,
}

/// End to end, on the simulated network: every node outside a NAT listens on
/// `::1`, so a gateway sees all its joiners come from one source. Runs
/// `nodes` joiners against one gateway with transient budget `budget` and
/// `max_connections` per peer, gateways joined over UDP if `unmarked`, until
/// all have a ring connection or `allowed` has passed.
///
/// The connect-failure backoff is pinned to the production default: CI sets
/// `FREENET_BACKOFF_BASE_SECS=5`, and how long an evicted joiner waits is
/// what decides when the last one gets in.
fn join_behind_one_address(
    name: &'static str,
    seed: u64,
    nodes: usize,
    budget: usize,
    max_connections: usize,
    unmarked: bool,
    allowed: Duration,
) -> OneAddressJoin {
    use crate::node::testing_impl::{NodeLabel, SimNetwork};
    use crate::ring::PeerConnectionBackoff;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut sim = rt.block_on(SimNetwork::new(
        name,
        1,
        nodes,
        7,
        3,
        max_connections,
        2,
        seed,
    ));
    if unmarked {
        sim.with_unmarked_gateways();
    }
    sim.with_start_backoff(Duration::ZERO);
    sim.with_transient_budget(budget);
    sim.with_connect_backoff_base(PeerConnectionBackoff::DEFAULT_BASE_INTERVAL);
    // Ends the run as soon as every node has a ring connection.
    sim.wait_for_join_convergence_before_ops(1.0, allowed);
    let result = sim.run_controlled_simulation(
        seed,
        Vec::new(),
        allowed + Duration::from_secs(60),
        Duration::ZERO,
    );
    assert!(
        result.turmoil_result.is_ok(),
        "[{name}] simulation must complete: {:?}",
        result.turmoil_result.err()
    );
    let gateway = NodeLabel::gateway(name, 0);
    let cm = &result
        .node_rings
        .get(&gateway)
        .expect("the gateway started")
        .connection_manager;
    let mut unconnected: Vec<NodeLabel> = result
        .node_rings
        .iter()
        .filter(|(label, ring)| {
            !label.is_gateway() && ring.connection_manager.connection_count() == 0
        })
        .map(|(label, _)| label.clone())
        .collect();
    unconnected.sort_by_key(|label| label.to_string());
    assert_eq!(
        result.node_rings.len(),
        nodes + 1,
        "[{name}] every node started"
    );
    OneAddressJoin {
        evicted: cm.transient_evictions(),
        evicted_by_all: result
            .node_rings
            .values()
            .map(|ring| ring.connection_manager.transient_evictions())
            .sum(),
        most_evictions_of_one_joiner: cm.max_transient_evictions_of_one_victim(),
        refused_at_max_by_peers: result
            .node_rings
            .iter()
            .filter(|(label, _)| !label.is_gateway())
            .map(|(_, ring)| ring.connection_manager.refused_at_max_connections())
            .sum(),
        joined_after: result
            .join_convergence
            .as_ref()
            .filter(|c| c.reached)
            .map(|c| c.waited),
        unconnected,
    }
}

/// #3666, end to end on the simulated network: every node still joins when the
/// first address of each gateway is dead, of either family, joining natively
/// (with the UDP fallback) or over UDP.
#[test_log::test]
fn nodes_join_when_the_first_address_of_every_gateway_is_dead() {
    use crate::node::testing_impl::SimNetwork;
    for (name, dead, unmarked) in [
        ("dead-first-v4", "192.0.2.77", true),
        ("dead-first-v6", "2001:db8::77", true),
        ("dead-first-v4-native", "192.0.2.77", false),
    ] {
        let allowed = Duration::from_secs(180);
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut sim = rt.block_on(SimNetwork::new(name, 2, 4, 7, 3, 10, 2, 0x3666));
        if unmarked {
            sim.with_unmarked_gateways();
        }
        sim.with_dead_first_gateway_address(dead.parse().unwrap());
        sim.wait_for_join_convergence_before_ops(1.0, allowed);
        let result = sim.run_controlled_simulation(
            0x3666,
            Vec::new(),
            allowed + Duration::from_secs(60),
            Duration::ZERO,
        );
        assert!(result.turmoil_result.is_ok(), "[{name}]");
        let joined = result
            .join_convergence
            .as_ref()
            .expect("convergence report");
        assert!(joined.reached, "[{name}] nodes did not join in {allowed:?}");
        println!("[{name}] joined after {:?}", joined.waited);
    }
}

/// Many joiners from one address against a gateway with a small transient
/// budget (8, below the per-source share): a joiner at the budget evicts the
/// oldest unpromoted connection, and every joiner still joins the ring.
///
/// One test per seed, because how late the last joiner is depends on the
/// seed, and a single seed that happened to finish early once hid a slow
/// one for as long as nothing disturbed its random stream. At
/// max_connections 20 every seed had every node joined within 10 s; the
/// bound and why 20 are measured in the macro. The saturated shape at 10
/// has its own tests below.
///
/// The share itself is not reached here: the gateway's start-up admission
/// ramp (5 handshakes a second) keeps far fewer than 16 joiners unpromoted at
/// once. `one_address_saturating_its_transient_share_leaves_others_admitted`
/// covers it through the bridge's real handlers.
macro_rules! joiners_behind_one_address_test {
    ($($test:ident: $seed:expr),+ $(,)?) => {$(
        #[test]
        fn $test() {
            // The network name is per variant: the per-network data directory
            // and virtual-time registration are keyed on it, so variants
            // sharing a name collide when they share a process.
            // max_connections 20, not 10 (#6599): at 10 these 25 peers
            // saturate, so relays refuse a late joiner's CONNECTs. Measured,
            // gateways marked native, four seeds below: at 10 the last joiner
            // got in at 125, 215, 155 and 625 s, with 43 to 222 evictions,
            // because each native eviction closes the joiner's connection and
            // it re-dials and evicts the next unpromoted joiner. That slow
            // shape reaches above 10 too, since every cap below 25 is under
            // one slot per peer: before #6576 seed 3 took 200 s at 13 and seed
            // 2 took 35 s at 15. After #6576, at 14 seed 2 took 105 s (38
            // evictions) and at 16 seed 1 took 90 s (33 evictions); with its
            // hybrid key-exchange group removed, every seed at 14 and 16 took
            // 10 s again, so the hybrid handshake moved which seeds meet the
            // slow shape. At 18, 20 and 24 every seed had every peer joined
            // within 10 s with 9 to 12 evictions (at most one per joiner), in
            // both test builds (the CI unit job's features and
            // `simulation_tests,testing`). 20 keeps two steps clear of that
            // edge and stays below 25, where the nearest-neighbour lattice
            // would switch on. Re-measured after #6618 (0e421e211), after
            // #6625 (88a5fc80b rebased on main 7cdebf325) and at 7b1df67b0
            // (main fcdc9788d, after #6633 and #6634): at 20 every seed
            // below, and seeds 4 and 5, joined in 10 s with 9 to 12 evictions,
            // at most one per joiner, in both builds. The 60 s bound is six
            // times the 10 s measured at 18 and 20 and below the 90 to 105 s
            // of the slow shape, so a run that falls into it fails. The
            // saturated shape keeps its own tests below.
            let run = join_behind_one_address(
                concat!("transient-evict-one-address-", stringify!($test)),
                $seed,
                24,
                8,
                20,
                false,
                Duration::from_secs(60),
            );
            assert!(
                run.evicted > 0,
                "the budget was never reached; the test would be vacuous"
            );
            assert!(
                run.joined_after.is_some(),
                "not every node joined within 60 s; never joined by the end: {:?}",
                run.unconnected
            );
        }
    )+};
}

joiners_behind_one_address_test! {
    joiners_behind_one_address_get_past_transient_eviction: 0x7A45_0002,
    joiners_behind_one_address_get_past_transient_eviction_seed_1: 1,
    joiners_behind_one_address_get_past_transient_eviction_seed_2: 2,
    joiners_behind_one_address_get_past_transient_eviction_seed_3: 3,
}

/// A non-gateway node with transient budget `budget`.
async fn non_gateway_with_budget(id: &str, budget: usize) -> Harness {
    Harness::build(id, |config| config.transient_budget = budget, false).await
}

/// Closing the evicted connection can release a key that a pending claim on
/// the arriving connection names, which binds the claim and promotes the
/// arrival into the ring. The arrival is then not transient: it takes no
/// slot, and is not left both in the ring and in the transient map.
#[tokio::test]
async fn an_arrival_promoted_by_its_eviction_takes_no_transient_slot() {
    let mut h = non_gateway_with_budget("transient-evict-promotes-arrival", 1).await;
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    let victim = SocketAddr::from(([198, 51, 100, 221], 7370));
    let arrival = SocketAddr::from(([198, 51, 100, 222], 7371));
    let peer = key();
    // An unpromoted transient dial holds the only slot and the key.
    h.handshake_event(
        Arrival::OutboundUdp.event(&PeerKeyLocation::new(peer.clone(), victim), true),
    )
    .await;
    assert!(
        cm.is_transient(victim),
        "premise: the victim holds the slot"
    );
    assert_eq!(h.ring_key_at(victim), None, "premise: not in the ring");

    // An inbound connection matched to the same key waits on that claim.
    h.handshake_event(
        Arrival::InboundUdpKeyed.event(&PeerKeyLocation::new(peer.clone(), arrival), false),
    )
    .await;

    assert!(
        !h.mgr.connections.contains_key(&victim),
        "the victim is evicted"
    );
    assert_eq!(cm.transient_evictions(), 1);
    assert_eq!(
        h.ring_key_at(arrival).as_ref(),
        Some(&peer),
        "premise: the released claim promoted the arrival"
    );
    assert!(!cm.is_transient(arrival), "a ring connection holds no slot");
    assert_eq!(cm.transient_count(), 0);
}

/// At the budget the victim is the oldest held entry of the source holding
/// the most slots, so a host that fills the budget mostly evicts its own
/// connections: here every arrival evicts one of the attacker's, oldest
/// first, and every honest joiner, though older, keeps its connection.
#[tokio::test]
async fn eviction_takes_from_the_source_holding_the_most_slots() {
    let mut h = Harness::with_config("transient-evict-largest-source", |config| {
        config.transient_budget = 32;
    })
    .await;
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    assert_eq!(cm.transient_source_share(), 16, "premise");
    let honest: Vec<SocketAddr> = (1..=17u8)
        .map(|n| SocketAddr::from(([198, 51, 101, n], 7380)))
        .collect();
    let attacker = |port: u16| SocketAddr::from(([198, 51, 102, 1], port));
    for addr in &honest {
        unexpected_inbound(&mut h, *addr).await;
    }
    for port in 0..15 {
        unexpected_inbound(&mut h, attacker(7400 + port)).await;
    }
    assert_eq!(cm.transient_count(), 32, "premise: the budget is spent");

    for n in 0..5u8 {
        let arrival = SocketAddr::from(([198, 51, 103, n + 1], 7390));
        unexpected_inbound(&mut h, arrival).await;
        assert!(h.mgr.connections.contains_key(&arrival), "admitted");
        let evicted = attacker(7400 + u16::from(n));
        assert!(
            !h.mgr.connections.contains_key(&evicted),
            "the attacker's oldest goes first ({evicted})"
        );
    }
    assert_eq!(cm.transient_evictions(), 5);
    for addr in &honest {
        assert!(h.mgr.connections.contains_key(addr), "honest {addr} kept");
    }
}

/// Eviction spares only a UDP entry with a native connection held beside it
/// (the hold lasts `HELD_NATIVE_WINDOW`), and takes a QUIC-native entry like
/// a UDP one, oldest first. So legs a few sources hold cannot make the pool
/// non-evictable: here the native entry is older than the plain one and goes
/// first, then the plain one, then the arrivals; the held pair, older than all
/// of them, is never the victim.
#[tokio::test]
async fn eviction_takes_native_entries_and_spares_only_a_held_pair() {
    let mut h = non_gateway_with_budget("transient-evict-native-legs", 3).await;
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    let pair = SocketAddr::from(([198, 51, 100, 223], 7375));
    let native = SocketAddr::from(([198, 51, 100, 238], 7386));
    let plain = SocketAddr::from(([198, 51, 100, 239], 7387));
    let pair_peer = PeerKeyLocation::new(key(), pair);
    h.handshake_event(Arrival::OutboundUdp.event(&pair_peer, true))
        .await;
    h.handshake_event(Arrival::Native.event(&pair_peer, true))
        .await;
    h.handshake_event(Arrival::Native.event(&PeerKeyLocation::new(key(), native), true))
        .await;
    unexpected_inbound(&mut h, plain).await;
    assert!(
        h.mgr.held_native.contains_key(&pair),
        "premise: held beside"
    );
    assert!(h.mgr.connections[&native].native, "premise: a native entry");
    assert_eq!(cm.transient_count(), 3, "premise: the budget is spent");

    let first = SocketAddr::from(([198, 51, 100, 224], 7376));
    unexpected_inbound(&mut h, first).await;
    assert!(
        !h.mgr.connections.contains_key(&native),
        "the older native entry is evicted"
    );
    assert!(
        h.mgr.connections.contains_key(&plain),
        "the plain one stays"
    );
    assert!(h.mgr.connections.contains_key(&first), "arrival admitted");

    let second = SocketAddr::from(([198, 51, 100, 240], 7388));
    unexpected_inbound(&mut h, second).await;
    assert!(!h.mgr.connections.contains_key(&plain));
    let third = SocketAddr::from(([198, 51, 100, 241], 7389));
    unexpected_inbound(&mut h, third).await;
    assert!(!h.mgr.connections.contains_key(&first));
    assert!(h.mgr.connections.contains_key(&second));
    assert!(h.mgr.connections.contains_key(&third));
    assert!(h.mgr.connections.contains_key(&pair), "the pair stays");
    assert!(
        h.mgr.held_native.contains_key(&pair),
        "with its held native connection"
    );
    assert_eq!(cm.transient_evictions(), 3);
}

/// Callbacks queued for a UDP dial beside a native one are failed when the
/// transient budget closes that address by eviction, instead of waiting out
/// their own timeout; the entry is removed from `udp_beside_native` too.
#[tokio::test]
async fn an_evicted_address_fails_its_udp_beside_native_callbacks() {
    let mut h = non_gateway_with_budget("transient-evict-fails-beside", 1).await;
    let victim = SocketAddr::from(([198, 51, 100, 245], 7401));
    unexpected_inbound(&mut h, victim).await;
    let (callback, mut waiter) = mpsc::channel::<crate::message::ConnectResult>(1);
    h.state
        .udp_beside_native
        .entry(victim)
        .or_default()
        .requesters
        .push((Transaction::new::<ConnectMsg>(), Box::new(callback)));

    let arrival = SocketAddr::from(([198, 51, 100, 246], 7402));
    unexpected_inbound(&mut h, arrival).await;
    assert!(!h.mgr.connections.contains_key(&victim), "premise: evicted");
    assert!(h.mgr.connections.contains_key(&arrival), "arrival admitted");
    assert!(
        matches!(waiter.try_recv(), Ok(Err(_))),
        "the beside waiter is told"
    );
    assert!(!h.state.udp_beside_native.contains_key(&victim));
}

/// A connection the transient budget closes tells whoever still waits for a
/// connection to its address that it failed, instead of leaving them to their
/// timeout: here the close of a refused promotion that cannot be counted.
#[tokio::test]
async fn a_budget_close_fails_the_waiters_for_its_address() {
    let mut h = Harness::with_config("transient-budget-close-fails-waiters", |config| {
        config.min_number_conn = Some(1);
        config.max_number_conn = Some(2);
        config.transient_budget = 1;
    })
    .await;
    for port in [7395, 7396] {
        h.dial(SocketAddr::from(([198, 51, 100, 243], port)), &key())
            .await;
    }
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    let remote = SocketAddr::from(([198, 51, 100, 243], 7397));
    unexpected_inbound(&mut h, remote).await;
    assert!(cm.drop_transient(remote).is_some());
    assert!(cm.try_register_transient(SocketAddr::from(([198, 51, 100, 244], 1)), None));
    let (callback, mut waiter) = mpsc::channel::<crate::message::ConnectResult>(1);
    h.state
        .awaiting_connection
        .entry(remote)
        .or_default()
        .push(Box::new(callback));
    let (beside_callback, mut beside_waiter) = mpsc::channel::<crate::message::ConnectResult>(1);
    h.state
        .udp_beside_native
        .entry(remote)
        .or_default()
        .requesters
        .push((Transaction::new::<ConnectMsg>(), Box::new(beside_callback)));

    assert!(
        !h.try_connect_peer(PeerKeyLocation::new(key(), remote))
            .await
    );
    assert!(!h.mgr.connections.contains_key(&remote), "premise: closed");
    assert!(
        matches!(waiter.try_recv(), Ok(Err(_))),
        "the waiter is told"
    );
    assert!(!h.state.awaiting_connection.contains_key(&remote));
    assert!(
        matches!(beside_waiter.try_recv(), Ok(Err(_))),
        "the beside waiter is told"
    );
    assert!(!h.state.udp_beside_native.contains_key(&remote));
}

/// The refused arrival's own address: with the budget spent and no victim to
/// evict, an arrival from the dialled peer (here one whose key another
/// connection holds, so it is not promoted) is dropped, and the UDP dials
/// queued beside a native one for its address are failed, not left to their
/// timeout. An unidentified arrival leaves them alone: see
/// `refused_unidentified_inbound_does_not_fail_pending_dials`.
#[tokio::test]
async fn a_refused_arrival_fails_its_udp_beside_native_callbacks() {
    let mut h = non_gateway_with_budget("transient-refused-fails-beside", 2).await;
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    for port in [7411, 7412] {
        assert!(cm.try_register_transient(SocketAddr::from(([198, 51, 100, 247], port)), None));
    }
    let peer = key();
    h.dial(SocketAddr::from(([198, 51, 100, 249], 7414)), &peer)
        .await;
    let addr = SocketAddr::from(([198, 51, 100, 248], 7413));
    let (callback, mut waiter) = mpsc::channel::<crate::message::ConnectResult>(1);
    h.state
        .udp_beside_native
        .entry(addr)
        .or_default()
        .requesters
        .push((Transaction::new::<ConnectMsg>(), Box::new(callback)));
    h.handshake_event(Arrival::InboundUdpKeyed.event(&PeerKeyLocation::new(peer, addr), false))
        .await;
    assert!(!h.mgr.connections.contains_key(&addr), "premise: refused");
    assert!(
        matches!(waiter.try_recv(), Ok(Err(_))),
        "the beside waiter is told"
    );
    assert!(!h.state.udp_beside_native.contains_key(&addr));
}

/// (b) The same when the entry is closed because a promotion was refused at
/// the cap and no slot can be had for it: the held native connection goes
/// with it.
#[tokio::test]
async fn a_close_for_an_uncounted_refused_promotion_drops_the_held_native() {
    let mut h = Harness::build(
        "transient-refused-held-native",
        |config| {
            config.min_number_conn = Some(1);
            config.max_number_conn = Some(2);
            config.transient_budget = 1;
        },
        false,
    )
    .await;
    for port in [7377, 7378] {
        h.dial(SocketAddr::from(([198, 51, 100, 225], port)), &key())
            .await;
    }
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    let addr = SocketAddr::from(([198, 51, 100, 226], 7379));
    let peer = PeerKeyLocation::new(key(), addr);
    h.handshake_event(Arrival::OutboundUdp.event(&peer, true))
        .await;
    h.handshake_event(Arrival::Native.event(&peer, true)).await;
    assert!(
        h.mgr.held_native.contains_key(&addr),
        "premise: held beside"
    );
    // The entry loses its slot and none is free: uncounted.
    assert!(cm.drop_transient(addr).is_some());
    assert!(cm.try_register_transient(SocketAddr::from(([198, 51, 100, 227], 1)), None));
    assert!(
        !h.try_connect_peer(peer.clone()).await,
        "refused at the cap"
    );
    assert!(!h.mgr.connections.contains_key(&addr), "closed");
    assert!(
        h.mgr.held_native.is_empty(),
        "with its held native connection"
    );
}

/// (c) Holding a native connection beside an entry takes no transient slot
/// and is never an eviction candidate of its own.
#[tokio::test]
async fn a_held_native_connection_takes_no_transient_slot() {
    let mut h = non_gateway_with_budget("transient-held-native-uncounted", 8).await;
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    let addr = SocketAddr::from(([198, 51, 100, 231], 7383));
    let peer = PeerKeyLocation::new(key(), addr);
    h.handshake_event(Arrival::OutboundUdp.event(&peer, true))
        .await;
    let before = (cm.transient_count(), cm.oldest_held_transient(|_| false));
    h.handshake_event(Arrival::Native.event(&peer, true)).await;
    assert!(
        h.mgr.held_native.contains_key(&addr),
        "premise: held beside"
    );
    assert_eq!(
        (cm.transient_count(), cm.oldest_held_transient(|_| false)),
        before
    );
    assert_eq!(before, (1, Some(addr)), "only the entry's own slot");
}

/// (d) The address keeps exactly one slot when the held native connection
/// is swapped in on its first frame, and when it takes over after the UDP
/// entry closes.
#[tokio::test]
async fn a_swapped_in_native_connection_keeps_the_addresss_one_slot() {
    let mut h = non_gateway_with_budget("transient-held-native-swap", 8).await;
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    let swapped = SocketAddr::from(([198, 51, 100, 232], 7384));
    let handed = SocketAddr::from(([198, 51, 100, 233], 7385));
    for addr in [swapped, handed] {
        let peer = PeerKeyLocation::new(key(), addr);
        h.handshake_event(Arrival::OutboundUdp.event(&peer, true))
            .await;
        h.handshake_event(Arrival::Native.event(&peer, true)).await;
    }
    assert_eq!(cm.transient_count(), 2, "premise: one slot each");

    let held_id = h.mgr.held_native[&swapped].connection_id;
    h.mgr.on_native_first_frame(swapped, held_id);
    assert!(h.mgr.connections[&swapped].native, "swapped in");
    assert!(cm.is_transient(swapped));

    let udp_id = h.mgr.connections[&handed].connection_id;
    close_connection(&mut h, handed, udp_id).await;
    assert!(h.mgr.connections[&handed].native, "handed over");
    assert!(cm.is_transient(handed));
    assert_eq!(cm.transient_count(), 2, "still one slot per address");
}

/// When a transient connection replaces one at the same address, the old
/// connection's slot is released and this one takes it again. If another
/// registration takes the freed slot first (here: releasing the old
/// connection's key binds a pending claim whose promotion is refused at the
/// cap, and the claimant is registered), the new connection is dropped, and
/// whoever waits for it is told it failed rather than left waiting.
#[tokio::test]
async fn a_replacement_that_cannot_retake_its_slot_fails_its_waiters() {
    let mut h = Harness::build(
        "transient-replacement-fails-waiters",
        |config| {
            config.min_number_conn = Some(1);
            config.max_number_conn = Some(2);
            config.transient_budget = 2;
        },
        false,
    )
    .await;
    for port in [7391, 7392] {
        h.dial(SocketAddr::from(([198, 51, 100, 234], port)), &key())
            .await;
    }
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    let addr = SocketAddr::from(([198, 51, 100, 235], 7393));
    let claimant = SocketAddr::from(([198, 51, 100, 236], 7394));
    let peer = key();
    // The old connection: an unpromoted transient dial holding `peer`.
    h.handshake_event(Arrival::OutboundUdp.event(&PeerKeyLocation::new(peer.clone(), addr), true))
        .await;
    // A connection whose claim of `peer` waits on it, with no slot of its own.
    h.handshake_event(
        Arrival::InboundUdpKeyed.event(&PeerKeyLocation::new(peer.clone(), claimant), false),
    )
    .await;
    assert!(cm.drop_transient(claimant).is_some(), "premise");
    assert!(cm.try_register_transient(SocketAddr::from(([198, 51, 100, 237], 1)), None));
    assert_eq!(cm.transient_count(), 2, "premise: the budget is spent");

    let (callback, mut result) = mpsc::channel::<crate::message::ConnectResult>(1);
    h.state
        .awaiting_connection
        .entry(addr)
        .or_default()
        .push(Box::new(callback));
    h.handshake_event(Arrival::OutboundUdp.event(&PeerKeyLocation::new(key(), addr), true))
        .await;

    assert!(
        cm.is_transient(claimant),
        "premise: the claimant took the slot"
    );
    assert!(
        !h.mgr.connections.contains_key(&addr),
        "the replacement is dropped"
    );
    assert!(
        matches!(result.try_recv(), Ok(Err(_))),
        "its waiter is told it failed"
    );
    assert!(!h.state.awaiting_connection.contains_key(&addr));
}

/// A native join a gateway's transport hands over, as the handshake driver
/// reports it: an unexpected inbound connection whose key is proven.
async fn native_join(h: &mut Harness, addr: SocketAddr, key: &TransportPublicKey) {
    h.handshake_event(HandshakeEvent::InboundConnection {
        transaction: None,
        matched: HandshakeInboundMatch::Unexpected,
        connection: Box::new(IdleConnection::native_join(addr, key.clone())),
        transient: false,
    })
    .await;
}

/// A native join (#5940, phase B) becomes a native entry bound to the key the
/// joiner proved, but is not promoted: as a legacy join after its
/// ConnectRequest, it waits for the connect op to accept it.
#[tokio::test]
async fn a_native_join_is_bound_to_its_proven_key_and_not_promoted() {
    let mut h = Harness::new("native-join-bound").await;
    let addr: SocketAddr = "198.51.100.231:7501".parse().unwrap();
    h.use_addr(addr);
    let joiner = key();
    let own = h
        .mgr
        .bridge
        .op_manager
        .ring
        .connection_manager
        .get_own_addr()
        .unwrap_or(addr);
    let counters = crate::transport::join_versions::test_registry::isolate(own);
    native_join(&mut h, addr, &joiner).await;
    let native = crate::transport::join_versions::JoinTransport::ALL
        .iter()
        .position(|t| *t == crate::transport::join_versions::JoinTransport::Native)
        .unwrap();
    let counts = counters.take();
    assert_eq!(
        counts[native].iter().sum::<u64>(),
        1,
        "counted as a native join"
    );
    assert_eq!(counts.iter().flatten().sum::<u64>(), 1, "and nothing else");
    let entry = &h.mgr.connections[&addr];
    assert!(entry.native, "a native entry");
    assert!(!entry.frame_seen, "it has to carry a frame first");
    assert_eq!(entry.pub_key(), Some(&joiner), "bound to the proven key");
    assert_eq!(h.mgr.addr_by_pub_key.get(&joiner), Some(&addr));
    let cm = &h.mgr.bridge.op_manager.ring.connection_manager;
    assert!(
        !cm.is_in_ring(addr),
        "not promoted before the connect op accepts it"
    );
}

/// A second native join from a peer this node already holds natively at the
/// address replaces the first: the joiner joined again, so the first
/// connection is stale. The first's task loses its channel, and the maps hold
/// only the newer connection.
#[tokio::test]
async fn a_native_join_replaces_a_native_entry_for_its_key() {
    let mut h = Harness::new("native-join-twice").await;
    let addr: SocketAddr = "198.51.100.231:7502".parse().unwrap();
    h.use_addr(addr);
    let joiner = key();
    native_join(&mut h, addr, &joiner).await;
    let first = h.mgr.connections[&addr].connection_id;
    // Weak, so this test does not keep the first connection's channel open.
    let first_sender = h.mgr.connections[&addr].sender.downgrade();
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    let transients = cm.transient_count();
    native_join(&mut h, addr, &joiner).await;
    let entry = &h.mgr.connections[&addr];
    assert_ne!(
        entry.connection_id, first,
        "the newer connection is the entry"
    );
    assert!(entry.native, "a native entry");
    assert_eq!(entry.pub_key(), Some(&joiner), "bound to the proven key");
    assert_eq!(h.mgr.addr_by_pub_key.get(&joiner), Some(&addr));
    assert_eq!(h.mgr.connections.len(), 1, "one entry");
    assert!(h.mgr.held_native.is_empty(), "nothing held beside it");
    assert_eq!(
        cm.transient_count(),
        transients,
        "no transient slot taken or leaked"
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        while first_sender.upgrade().is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the first connection's task ends");
}

/// A native join whose key a live connection at another address holds in the
/// ring waits for the key as a claim that binds WITHOUT promotion: as for a
/// legacy join, the connect op promotes it, never the bind.
#[tokio::test]
async fn a_native_join_whose_key_is_held_elsewhere_waits_unpromoted() {
    let mut h = Harness::new("native-join-held-elsewhere").await;
    let first: SocketAddr = "198.51.100.231:7507".parse().unwrap();
    let second: SocketAddr = "198.51.100.231:7508".parse().unwrap();
    h.use_addr(second);
    let peer = key();
    let _clock = h.accept_with_receipt(first).await;
    h.connect_request(first, PeerKeyLocation::with_unknown_addr(peer.clone()))
        .await;
    h.connect_peer(PeerKeyLocation::new(peer.clone(), first))
        .await;
    assert_eq!(h.ring_addr_of(&peer), Some(first), "premise: in the ring");
    native_join(&mut h, second, &peer).await;
    assert_eq!(
        h.pending_on(second),
        Some(false),
        "held, to bind without promotion"
    );
    assert_eq!(h.ring_addr_of(&peer), Some(first));
}

/// A native join from a peer this node holds over UDP at the address is held
/// beside the UDP entry until it carries a frame, as a native dial is.
#[tokio::test]
async fn a_native_join_beside_a_udp_entry_for_its_key_is_held() {
    let mut h = Harness::new("native-join-beside-udp").await;
    let addr: SocketAddr = "198.51.100.231:7503".parse().unwrap();
    let joiner = key();
    h.dial(addr, &joiner).await;
    let udp = h.mgr.connections[&addr].connection_id;
    assert!(!h.mgr.connections[&addr].native, "premise: a UDP entry");
    native_join(&mut h, addr, &joiner).await;
    assert_eq!(
        h.mgr.connections[&addr].connection_id, udp,
        "the UDP entry stays"
    );
    assert!(
        h.mgr.held_native.contains_key(&addr),
        "the native join is held beside"
    );
}

/// A native join held beside a UDP entry that is in the ring, then swapped
/// in on its first frame, is given the key the ring holds it under, so its
/// transport promotes the joiner's charge; without that it would keep a
/// joiner's charge for the life of an in-ring connection.
#[tokio::test]
async fn a_held_native_join_swapped_in_is_given_its_key() {
    let mut h = Harness::new("native-join-held-swapped").await;
    let addr: SocketAddr = "198.51.100.231:7509".parse().unwrap();
    let joiner = key();
    h.dial(addr, &joiner).await;
    assert_eq!(
        h.transport_keys(addr).await,
        vec![joiner.clone()],
        "premise: the UDP connection was promoted and given the key"
    );
    native_join(&mut h, addr, &joiner).await;
    assert!(
        h.mgr.held_native.contains_key(&addr),
        "premise: held beside"
    );
    h.prove_native(addr);
    assert!(h.mgr.connections[&addr].native, "swapped in");
    assert_eq!(
        h.transport_keys(addr).await,
        vec![joiner.clone(), joiner],
        "the swapped-in native join is given the key too"
    );
}

/// The other order: a native join is the entry, a UDP connection from the
/// peer arrives before the native one carried a frame and becomes the entry
/// with the native one held beside it, the connect op promotes the peer (the
/// key goes to the UDP connection), and then the native one carries a frame
/// and is swapped back in. It is given the key as well.
#[tokio::test]
async fn a_native_join_swapped_back_in_after_promotion_is_given_its_key() {
    let mut h = Harness::new("native-join-swapped-back").await;
    let addr: SocketAddr = "198.51.100.231:7510".parse().unwrap();
    h.use_addr(addr);
    let joiner = key();
    native_join(&mut h, addr, &joiner).await;
    h.accept_matched(addr, HandshakeInboundMatch::Unexpected)
        .await;
    assert!(
        !h.mgr.connections[&addr].native && h.mgr.held_native.contains_key(&addr),
        "premise: the UDP connection is the entry, the native join held beside"
    );
    h.connect_request(addr, PeerKeyLocation::new(joiner.clone(), addr))
        .await;
    h.connect_peer(PeerKeyLocation::new(joiner.clone(), addr))
        .await;
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    assert!(cm.is_in_ring(addr), "premise: promoted");
    assert_eq!(
        h.transport_keys(addr).await,
        vec![joiner.clone()],
        "premise: the promotion's key went to the UDP connection"
    );
    h.prove_native(addr);
    assert!(h.mgr.connections[&addr].native, "swapped back in");
    assert_eq!(
        h.transport_keys(addr).await,
        vec![joiner.clone(), joiner],
        "the native join is given the key too"
    );
}

/// A native join's ConnectRequest naming its proven key is passed on; one
/// naming any other key closes the connection.
#[tokio::test]
async fn a_native_joins_connect_request_must_name_its_proven_key() {
    let mut h = Harness::new("native-join-request").await;
    let honest: SocketAddr = "198.51.100.231:7505".parse().unwrap();
    let liar: SocketAddr = "198.51.100.231:7506".parse().unwrap();
    let (joiner, other) = (key(), key());
    native_join(&mut h, honest, &joiner).await;
    h.connect_request(honest, PeerKeyLocation::new(joiner.clone(), honest))
        .await;
    assert!(h.mgr.connections.contains_key(&honest));
    native_join(&mut h, liar, &other).await;
    h.refused_connect_request(liar, PeerKeyLocation::with_unknown_addr(joiner))
        .await;
    assert!(!h.mgr.connections.contains_key(&liar), "closed");
}

/// The native join's deadline for a ConnectRequest: a join that sends none
/// in time (another request does not count) gets a drop notice on its own
/// connection's channel; one that sent a ConnectRequest, or whose entry has
/// already gone, gets nothing.
#[tokio::test(start_paused = true)]
async fn a_native_join_without_a_connect_request_is_closed_after_the_deadline() {
    let addr: SocketAddr = "198.51.100.231:7504".parse().unwrap();
    let now = Instant::now();

    // `entry` stands for the connection entry's sender, which the watcher
    // holds only weakly.
    let (entry, mut notices) = mpsc::channel(4);
    super::watch_native_join(
        entry.downgrade(),
        zombie_sweep::LinkUseStamp::new(now),
        addr,
    );
    tokio::time::sleep(super::NATIVE_JOIN_REQUEST_WITHIN - Duration::from_millis(1)).await;
    assert!(notices.try_recv().is_err(), "not before the deadline");
    tokio::time::sleep(Duration::from_millis(2)).await;
    match notices.try_recv() {
        Ok(either::Right(ConnEvent::NodeAction(NodeEvent::DropConnection(at, _)))) => {
            assert_eq!(at, addr)
        }
        other => panic!("expected a drop notice, got {other:?}"),
    }
    drop(entry);

    // A ConnectRequest keeps it.
    let (entry, mut notices) = mpsc::channel(4);
    let stamp = zombie_sweep::LinkUseStamp::new(now);
    super::watch_native_join(entry.downgrade(), stamp.clone(), addr);
    stamp.record(now);
    stamp.record_connect_request(now);
    tokio::time::sleep(super::NATIVE_JOIN_REQUEST_WITHIN * 2).await;
    assert!(
        notices.try_recv().is_err(),
        "a join that sent a ConnectRequest is kept"
    );
    drop(entry);

    // Any other request does not.
    let (entry, mut notices) = mpsc::channel(4);
    let stamp = zombie_sweep::LinkUseStamp::new(now);
    super::watch_native_join(entry.downgrade(), stamp.clone(), addr);
    stamp.record(now);
    tokio::time::sleep(super::NATIVE_JOIN_REQUEST_WITHIN + Duration::from_millis(1)).await;
    assert!(
        matches!(
            notices.try_recv(),
            Ok(either::Right(ConnEvent::NodeAction(
                NodeEvent::DropConnection(..)
            )))
        ),
        "a join that sent only another request is closed"
    );
    drop(entry);

    // The watcher does not keep a replaced or dropped connection's channel
    // open until the deadline.
    let (entry, mut notices) = mpsc::channel(4);
    super::watch_native_join(
        entry.downgrade(),
        zombie_sweep::LinkUseStamp::new(now),
        addr,
    );
    drop(entry);
    assert!(
        matches!(
            notices.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Disconnected)
        ),
        "the channel closes as soon as the entry drops it"
    );
    tokio::time::sleep(super::NATIVE_JOIN_REQUEST_WITHIN * 2).await;
}

/// Helper: insert a synthetic open connection entry into `h.mgr.connections`
/// returning the receiver end of its outbound channel so tests can assert
/// direct delivery without spawning a real transport listener.
fn insert_synthetic_connection(
    h: &mut Harness,
    addr: SocketAddr,
    capacity: usize,
) -> mpsc::Receiver<Either<NetMessage, ConnEvent>> {
    h.use_addr(addr);
    let (tx, rx) = mpsc::channel(capacity);
    let now = Instant::now();
    h.mgr.insert_connection(
        addr,
        ConnectionEntry {
            sender: tx,
            outbound_drops: 0,
            identity: Default::default(),
            receipt: None,
            connection_id: super::next_connection_id(),
            created_at: now,
            link_use: zombie_sweep::LinkUseStamp::new(now),
            remote_version: None,
            native: false,
            frame_seen: true,
            promoted: false,
            _peer_stats: None,
        },
    );
    rx
}

/// Helper: fill `ev_listener_tx` completely so any `ev_listener_tx.try_send`
/// fails with `TrySendError::Full`.
fn saturate_bridge_channel(mgr: &P2pConnManager) -> usize {
    let mut filled = 0;
    while mgr
        .bridge
        .ev_listener_tx
        .try_send(P2pBridgeEvent::NodeAction(NodeEvent::Disconnect {
            cause: None,
        }))
        .is_ok()
    {
        filled += 1;
    }
    assert!(filled > 0, "bridge channel must accept at least one item");
    filled
}

/// #7074: a gateway known by an IPv4 address serves an IPv6-only peer as a
/// leaf. The peer can be found to deliver something to it, but no code that
/// selects a ring peer sees it, and closing its connection ends the entry.
#[tokio::test]
async fn an_ipv6_only_peer_of_an_ipv4_gateway_becomes_a_leaf() {
    let mut h = Harness::with_config("leaf-promotion", |config| {
        config.own_addr = Some("192.0.2.174:31337".parse().unwrap());
    })
    .await;
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    let key = |_| crate::transport::TransportKeypair::new().public().clone();
    let (leaf, leaf_key): (SocketAddr, _) = ("[2001:db8:7074::1]:9201".parse().unwrap(), key(0));
    let (peer, peer_key): (SocketAddr, _) = ("198.51.100.174:9202".parse().unwrap(), key(1));
    let _leaf_rx = insert_synthetic_connection(&mut h, leaf, 16);
    let _peer_rx = insert_synthetic_connection(&mut h, peer, 16);
    assert!(cm.try_register_transient(leaf, None));

    for (addr, key) in [(leaf, &leaf_key), (peer, &peer_key)] {
        for expected in [Promotion::Promoted, Promotion::AlreadyInRing] {
            let promotion = h
                .mgr
                .promote_existing_connection(addr, key, None, &mut h.state)
                .await;
            assert_eq!(promotion, expected, "{addr}");
        }
        assert!(h.mgr.is_in_ring_for_this_conn(addr));
    }

    assert!(cm.is_leaf(leaf) && !cm.is_in_ring(leaf) && !cm.is_transient(leaf));
    assert!(cm.is_in_ring(peer) && !cm.is_leaf(peer));
    assert_eq!((cm.leaf_count(), cm.connection_count()), (1, 1));
    let addr_of = |found: Option<PeerKeyLocation>| found.and_then(|p| p.socket_addr());
    assert_eq!(addr_of(cm.get_peer_by_pub_key(&leaf_key)), Some(leaf));
    assert_eq!(addr_of(cm.get_peer_by_addr(leaf)), Some(leaf));
    assert_eq!(addr_of(cm.get_ring_peer_by_pub_key(&leaf_key)), None);
    let no_skip = std::collections::HashSet::<SocketAddr>::new();
    let candidates = cm.routing_candidates(Location::from_address(&leaf), None, &no_skip, false);
    let candidates: Vec<_> = candidates.iter().filter_map(|p| p.socket_addr()).collect();
    assert_eq!(candidates, [peer]);

    h.mgr
        .drop_connection_by_addr(
            leaf,
            &h.handshake,
            crate::tracing::DisconnectReason::Explicit("test".into()),
            &mut h.state,
        )
        .await;
    assert_eq!((cm.leaf_count(), cm.connection_count()), (0, 1));
    assert_eq!(addr_of(cm.get_peer_by_pub_key(&leaf_key)), None);
}

/// #7074: a gateway with no slot for another leaf keeps none of its connections
/// in the leaf table: one it accepted stays outside as a transient, and one that
/// would go straight to the ring is closed.
#[tokio::test]
async fn a_leaf_without_a_free_slot_is_refused_at_promotion() {
    let mut h = Harness::with_config("leaf-refused", |config| {
        config.own_addr = Some("192.0.2.175:31337".parse().unwrap());
    })
    .await;
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    let leaf = |host: u16| SocketAddr::from(([0x2001, 0xdb8, 0x7075, 0, 0, 0, 0, host], 9203));
    let held = (100..)
        .take_while(|host| cm.add_leaf(leaf(*host), key()).is_ok())
        .count();
    assert!(held > 0);

    let _rx = insert_synthetic_connection(&mut h, leaf(1), 16);
    let promotion = h
        .mgr
        .promote_existing_connection(leaf(1), &key(), None, &mut h.state)
        .await;
    assert_eq!(promotion, Promotion::Refused);
    assert!(cm.is_transient(leaf(1)) && !cm.is_leaf(leaf(1)));

    h.use_addr(leaf(2));
    h.mgr
        .handle_successful_connection(
            Some(PeerKeyLocation::new(key(), leaf(2))),
            Box::new(IdleConnection::new(leaf(2))),
            &mut h.state,
            false,
            &h.handshake,
            IdentitySource::Claimed,
            None,
        )
        .await
        .expect("handle_successful_connection");
    assert!(!h.mgr.connections.contains_key(&leaf(2)), "closed");
    assert_eq!((cm.leaf_count(), cm.connection_count()), (held, 0));
}

/// #7074: a leaf that reconnects from another IPv6 address takes the place of
/// its old connection once that is quiet. One that returns over IPv4 does not
/// get into the ring that way: only an accepted CONNECT puts it there.
#[tokio::test]
async fn a_returning_leaf_takes_its_old_place_only_as_a_leaf() {
    let mut h = Harness::with_config("leaf-returns", |config| {
        config.own_addr = Some("192.0.2.177:31337".parse().unwrap());
    })
    .await;
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    for (old, new) in [
        ("[2001:db8:7077::1]:9204", "[2001:db8:7077::2]:9204"),
        ("[2001:db8:7077::3]:9204", "198.51.100.177:9204"),
    ] {
        let (old, new): (SocketAddr, SocketAddr) = (old.parse().unwrap(), new.parse().unwrap());
        let leaf_key = key();
        let clock = h.dial_with_receipt(old, &leaf_key).await;
        assert!(cm.is_leaf(old));
        h.accept(new).await;
        h.try_connect_request(new, PeerKeyLocation::with_unknown_addr(leaf_key.clone()))
            .await;
        assert_eq!(h.pending_on(new), Some(false));

        clock.go_quiet(identity::HOLD_WINDOW + Duration::from_secs(1));
        let handshake = h.handshake.clone();
        h.mgr.retry_pending_claims(&handshake, &mut h.state).await;
        assert!(!h.mgr.connections.contains_key(&old) && !cm.is_leaf(old));
        assert_eq!(h.mgr.connections[&new].pub_key(), Some(&leaf_key));
        assert_eq!(cm.is_leaf(new), new.is_ipv6(), "{new}");
        assert!(!cm.is_in_ring(new), "{new}");
    }
}

/// #7074: a leaf checks IPv4 by a handshake with a gateway that it is connected
/// to over IPv6, even if the last dial there failed a moment ago. The check
/// leaves the IPv6 connection alone, also one that has been quiet so long that
/// another connection of the gateway would replace it, and never enters the ring.
#[tokio::test]
async fn a_leafs_ipv4_check_runs_beside_its_connection() {
    let v4: SocketAddr = "203.0.113.176:31337".parse().unwrap();
    let v6: SocketAddr = "[2001:db8:7076::1]:31337".parse().unwrap();
    let gw_key = key();
    let gateway = PeerKeyLocation::new(gw_key.clone(), v4);
    let configured = gateway.clone();
    let mut h = Harness::build(
        "leaf-ipv4-check",
        |config| {
            let location = Location::from_address(&v4);
            config.gateways = vec![
                crate::node::InitPeerNode::new(configured, location).with_other_addresses(vec![v6]),
            ];
        },
        false,
    )
    .await;
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    let clock = h.dial_with_receipt(v6, &gw_key).await;
    assert!(cm.is_leaf_node());
    clock.go_quiet(identity::HOLD_WINDOW + Duration::from_secs(1));
    h.state.peer_backoff.record_failure(v4);
    assert!(h.state.peer_backoff.is_in_backoff(v4));
    while h.handshake_rx.try_recv().is_ok() {}

    let tx = Transaction::new::<ConnectMsg>();
    let (callback, mut result) = mpsc::channel(1);
    h.mgr
        .probe_gateway_version(
            gateway.clone(),
            tx,
            Box::new(callback),
            &h.handshake,
            &mut h.state,
        )
        .await
        .expect("probe_gateway_version");
    match h.handshake_rx.try_recv() {
        Ok(HandshakeCommand::Connect {
            peer, transient, ..
        }) => assert_eq!((peer.socket_addr(), transient), (Some(v4), true)),
        other => panic!("expected a dial over IPv4, got {other:?}"),
    }

    h.establish(v4, Some(gateway), true).await;
    assert!(matches!(result.try_recv(), Ok(Ok((addr, _))) if addr == v4));
    let handshake = h.handshake.clone();
    h.mgr.retry_pending_claims(&handshake, &mut h.state).await;
    assert_eq!(h.mgr.connections[&v4].pub_key(), None);
    assert_eq!(h.pending_on(v4), None);
    assert!(h.mgr.connections.contains_key(&v6));

    assert!(
        h.mgr
            .drop_probe_gateway_link(v4, &mut h.state, &handshake)
            .await
    );
    assert!(!h.mgr.connections.contains_key(&v4));
    assert_eq!(cm.leaf_gateway_connections(), [v6]);
    assert_eq!(h.ring_addr_of(&gw_key), Some(v6));
}

/// Regression test (Fix 1a): on-loop `handle_send_interest_message` and
/// `handle_send_net_message` must dispatch directly to `self.connections`
/// without looping through `ev_listener_tx`, so a saturated bridge channel
/// cannot drop Plumtree control messages or InterestSync.
#[tokio::test]
async fn on_loop_send_handlers_deliver_directly_when_bridge_channel_is_full() {
    let mut h = Harness::new("direct-send-full-bridge").await;
    let peer_addr: SocketAddr = "192.0.2.10:9101".parse().unwrap();
    let mut peer_rx = insert_synthetic_connection(&mut h, peer_addr, 16);

    saturate_bridge_channel(&h.mgr);

    h.mgr
        .handle_send_interest_message(
            peer_addr,
            crate::message::InterestMessage::Interests { hashes: vec![42] },
        )
        .await;
    h.mgr
        .handle_send_net_message(
            peer_addr,
            NetMessage::V1(NetMessageV1::NeighborHosting {
                message: crate::message::NeighborHostingMessage::HostingStateRequest,
            }),
        )
        .await;

    let first = peer_rx.try_recv().expect(
        "InterestSync must arrive directly on peer channel even when ev_listener_tx is full",
    );
    assert!(matches!(
        first,
        Either::Left(NetMessage::V1(NetMessageV1::InterestSync { .. }))
    ));

    let second = peer_rx.try_recv().expect(
        "SendNetMessage must arrive directly on peer channel even when ev_listener_tx is full",
    );
    assert!(matches!(
        second,
        Either::Left(NetMessage::V1(NetMessageV1::NeighborHosting { .. }))
    ));
}

/// Regression test (Fix 1b): `promote_existing_connection` must deliver
/// `on_ring_connection_established` messages directly to `self.connections`
/// even when `ev_listener_tx` is completely full.
#[tokio::test]
async fn on_ring_connection_established_delivers_directly_when_bridge_channel_is_full() {
    let mut h = Harness::new("direct-promote-full-bridge").await;
    let peer_addr: SocketAddr = "192.0.2.11:9102".parse().unwrap();
    let peer_key = crate::transport::TransportKeypair::new().public().clone();
    let mut peer_rx = insert_synthetic_connection(&mut h, peer_addr, 16);

    // Register a local interest hash so `on_ring_connection_established` emits
    // both `InterestSync` and `NeighborHosting`.
    let contract_key = freenet_stdlib::prelude::ContractKey::from_id_and_code(
        freenet_stdlib::prelude::ContractInstanceId::new([7u8; 32]),
        freenet_stdlib::prelude::CodeHash::new([8u8; 32]),
    );
    h.mgr
        .bridge
        .op_manager
        .interest_manager
        .register_local_hosting(&contract_key);

    saturate_bridge_channel(&h.mgr);

    let outcome = h
        .mgr
        .promote_existing_connection(peer_addr, &peer_key, None, &mut h.state)
        .await;
    assert_eq!(outcome, Promotion::Promoted);

    let mut received_interest = false;
    let mut received_hosting = false;
    while let Ok(item) = peer_rx.try_recv() {
        match item {
            Either::Left(NetMessage::V1(NetMessageV1::InterestSync { .. })) => {
                received_interest = true;
            }
            Either::Left(NetMessage::V1(NetMessageV1::NeighborHosting { .. })) => {
                received_hosting = true;
            }
            Either::Left(_) | Either::Right(_) => {}
        }
    }
    assert!(
        received_interest,
        "InterestSync from on_ring_connection_established must be delivered directly even when ev_listener_tx is full"
    );
    assert!(
        received_hosting,
        "NeighborHosting from on_ring_connection_established must be delivered directly even when ev_listener_tx is full"
    );
}

/// Regression test (Fix 1c): `P2pBridge::try_send` must only call
/// `op_manager.sending_transaction` after `ev_listener_tx.try_send` succeeds.
#[tokio::test]
async fn p2p_bridge_try_send_does_not_record_sending_transaction_when_full() {
    let mut h = Harness::new("bridge-try-send-no-record-on-full").await;
    let peer_addr: SocketAddr = "192.0.2.12:9103".parse().unwrap();
    h.use_addr(peer_addr);

    saturate_bridge_channel(&h.mgr);

    let tx = Transaction::new::<crate::operations::put::PutMsg>();
    let msg = NetMessage::V1(NetMessageV1::Aborted(tx));

    assert!(
        h.mgr.bridge.try_send(peer_addr, msg.clone()).is_err(),
        "try_send must fail when ev_listener_tx is full"
    );
    assert!(
        !h.mgr
            .bridge
            .op_manager
            .ring
            .live_tx_tracker
            .has_live_connection(peer_addr),
        "dropped try_send must NOT record sending_transaction in live_tx_tracker"
    );

    // Free one slot and retry: now it must succeed and record the transaction.
    let _ = h.mgr.conn_bridge_rx.try_recv().expect("channel was full");
    h.mgr
        .bridge
        .try_send(peer_addr, msg.clone())
        .expect("try_send must succeed once a slot is available");
    assert!(
        h.mgr
            .bridge
            .op_manager
            .ring
            .live_tx_tracker
            .has_live_connection(peer_addr),
        "successful try_send must record sending_transaction in live_tx_tracker"
    );

    // Closed bridge channel: try_send must fail and NOT record the new transaction.
    let closed_peer: SocketAddr = "192.0.2.16:9107".parse().unwrap();
    h.use_addr(closed_peer);
    h.mgr.conn_bridge_rx.close();
    let tx_closed = Transaction::new::<crate::operations::get::GetMsg>();
    assert!(
        h.mgr
            .bridge
            .try_send(
                closed_peer,
                NetMessage::V1(NetMessageV1::Aborted(tx_closed))
            )
            .is_err(),
        "try_send must fail when ev_listener_tx is closed"
    );
    assert!(
        !h.mgr
            .bridge
            .op_manager
            .ring
            .live_tx_tracker
            .has_live_connection(closed_peer),
        "closed try_send must NOT record sending_transaction in live_tx_tracker"
    );
}

#[test]
fn bridge_channel_capacity_scales_proportionally_and_clamps() {
    assert_eq!(super::bridge_channel_capacity(0), 512);
    assert_eq!(super::bridge_channel_capacity(16), 512);
    assert_eq!(super::bridge_channel_capacity(64), 512);
    assert_eq!(super::bridge_channel_capacity(200), 1600);
    assert_eq!(super::bridge_channel_capacity(256), 2048);
    assert_eq!(super::bridge_channel_capacity(10_000), 2048);
    assert_eq!(super::bridge_channel_capacity(usize::MAX), 2048);
}

/// Regression test (Fix 2c): gateway `ev_listener_tx` bridge channel capacity
/// must scale with `max_connections` while keeping regular nodes at 512.
#[tokio::test]
async fn gateway_bridge_channel_capacity_scales_with_max_connections() {
    let regular = Harness::with_config("bridge-cap-regular", |cfg| {
        cfg.max_number_conn = Some(64);
    })
    .await;
    assert_eq!(
        regular.mgr.bridge.ev_listener_tx.max_capacity(),
        512,
        "regular node (max_connections=64) keeps default 512 bridge capacity"
    );

    let gateway = Harness::with_config("bridge-cap-gateway", |cfg| {
        cfg.max_number_conn = Some(200);
    })
    .await;
    assert_eq!(
        gateway.mgr.bridge.ev_listener_tx.max_capacity(),
        1600,
        "gateway (max_connections=200) must scale bridge capacity to 1600"
    );
}

/// Regression test (Fix 3a): disconnected `Transaction::NULL` gossip/control
/// messages must never resolve into the auto-dial path, not even when the
/// target address is a configured gateway, while real operation transactions
/// (like Connect) still resolve the gateway for initial dial.
#[tokio::test]
async fn disconnected_null_tx_gossip_does_not_auto_dial_even_for_gateway() {
    let mut h = Harness::new("null-tx-no-autodial").await;
    let gw_addr: SocketAddr = "192.0.2.13:9104".parse().unwrap();
    h.use_addr(gw_addr);
    let gw_key = crate::transport::TransportKeypair::new().public().clone();
    let gw_pkl = crate::ring::PeerKeyLocation::new(gw_key, gw_addr);
    h.mgr.gateways.push(gw_pkl.clone());

    let null_messages = [
        NetMessage::V1(NetMessageV1::NeighborHosting {
            message: crate::message::NeighborHostingMessage::HostingStateRequest,
        }),
        NetMessage::V1(NetMessageV1::InterestSync {
            message: crate::message::InterestMessage::Interests { hashes: vec![1] },
        }),
        NetMessage::V1(NetMessageV1::ReadyState { ready: true }),
        NetMessage::V1(NetMessageV1::SubscribeHint(
            crate::message::SubscribeHintMsg {
                key: freenet_stdlib::prelude::ContractKey::from_id_and_code(
                    freenet_stdlib::prelude::ContractInstanceId::new([1u8; 32]),
                    freenet_stdlib::prelude::CodeHash::new([2u8; 32]),
                ),
                holder: gw_pkl.clone(),
            },
        )),
    ];

    // Seed `Transaction::NULL` in `live_tx_tracker` to verify that gossip skips
    // do NOT invoke `op_manager.completed(Transaction::NULL)`, while a
    // non-gossip message carrying `Transaction::NULL` DOES invoke `completed`
    // (and still refuses to auto-dial even a configured gateway).
    h.mgr
        .bridge
        .op_manager
        .ring
        .live_tx_tracker
        .add_transaction(gw_addr, *Transaction::NULL);

    for msg in &null_messages {
        let tx = *msg.id();
        assert_eq!(tx, *Transaction::NULL);
        assert!(
            h.mgr
                .resolve_unconnected_outbound_target(tx, gw_addr, msg)
                .is_none(),
            "gossip/control message ({msg}) must NOT resolve a target for auto-dial even for a configured gateway"
        );
        assert!(
            h.mgr
                .bridge
                .op_manager
                .ring
                .live_tx_tracker
                .has_live_connection(gw_addr),
            "gossip/control skip must NOT call op_manager.completed(Transaction::NULL)"
        );
    }

    // Non-gossip operational message spoofed with `Transaction::NULL`: must
    // still refuse to auto-dial the configured gateway, AND must call
    // `op_manager.completed(Transaction::NULL)`.
    let spoofed_non_gossip = NetMessage::V1(NetMessageV1::Aborted(*Transaction::NULL));
    assert!(
        h.mgr
            .resolve_unconnected_outbound_target(*Transaction::NULL, gw_addr, &spoofed_non_gossip)
            .is_none(),
        "non-gossip Transaction::NULL must NOT auto-dial even a configured gateway"
    );
    assert!(
        !h.mgr
            .bridge
            .op_manager
            .ring
            .live_tx_tracker
            .has_live_connection(gw_addr),
        "non-gossip Transaction::NULL must invoke op_manager.completed(Transaction::NULL)"
    );

    // Sanity: a real non-NULL transaction to the same gateway still resolves for initial dial.
    let connect_tx = Transaction::new::<crate::operations::connect::ConnectMsg>();
    let non_null_msg = NetMessage::V1(NetMessageV1::Aborted(connect_tx));
    let resolved = h
        .mgr
        .resolve_unconnected_outbound_target(connect_tx, gw_addr, &non_null_msg);
    assert_eq!(
        resolved.and_then(|p| p.socket_addr()),
        Some(gw_addr),
        "real non-NULL transactions must still resolve a configured gateway for auto-dial"
    );
}

/// Regression test (Fix 4a): `BroadcastQueue` depth must scale with
/// `max_connections` for gateways while keeping regular nodes at 256.
#[cfg(not(feature = "simulation_tests"))]
#[tokio::test]
async fn gateway_broadcast_queue_scales_depth_with_max_connections() {
    let regular = Harness::with_config("bq-depth-regular", |cfg| {
        cfg.max_number_conn = Some(64);
    })
    .await;
    assert_eq!(
        regular.mgr.broadcast_queue.max_queue_depth(),
        256,
        "regular node (max_connections=64) keeps default 256 broadcast queue depth"
    );

    let gateway = Harness::with_config("bq-depth-gateway", |cfg| {
        cfg.max_number_conn = Some(200);
    })
    .await;
    assert_eq!(
        gateway.mgr.broadcast_queue.max_queue_depth(),
        800,
        "gateway (max_connections=200) must scale broadcast queue depth to 800"
    );
}

/// Edge-case coverage for Fix 1 + Fix 3: direct on-loop sends to a disconnected
/// peer or a peer with a full outbound channel do NOT loop through
/// `ev_listener_tx` and do NOT record `sending_transaction`.
#[tokio::test]
async fn direct_on_loop_send_skips_disconnected_and_full_peer_without_recording_tx() {
    let mut h = Harness::new("direct-send-edge-cases").await;
    let disconnected_addr: SocketAddr = "192.0.2.14:9105".parse().unwrap();
    let full_peer_addr: SocketAddr = "192.0.2.15:9106".parse().unwrap();
    h.use_addr(disconnected_addr);
    let mut full_peer_rx = insert_synthetic_connection(&mut h, full_peer_addr, 1);

    // 1. Disconnected peer: returns `NotConnected` and touches neither
    //    `ev_listener_tx` nor `live_tx_tracker`.
    let disconnected_outcome = h
        .mgr
        .try_send_to_connected_peer(
            disconnected_addr,
            NetMessage::V1(NetMessageV1::Aborted(Transaction::new::<
                crate::operations::get::GetMsg,
            >())),
        )
        .await;
    assert_eq!(disconnected_outcome, super::DirectSendOutcome::NotConnected);
    h.mgr
        .handle_send_interest_message(
            disconnected_addr,
            crate::message::InterestMessage::Interests { hashes: vec![1] },
        )
        .await;
    h.mgr
        .handle_send_net_message(
            disconnected_addr,
            NetMessage::V1(NetMessageV1::NeighborHosting {
                message: crate::message::NeighborHostingMessage::HostingStateRequest,
            }),
        )
        .await;
    assert!(
        h.mgr.conn_bridge_rx.try_recv().is_err(),
        "direct on-loop send to disconnected peer must never enqueue onto ev_listener_tx"
    );
    assert!(
        !h.mgr
            .bridge
            .op_manager
            .ring
            .live_tx_tracker
            .has_live_connection(disconnected_addr),
        "disconnected direct send must not record sending_transaction"
    );

    // 2. Full per-peer outbound channel: first send fills cap-1 channel;
    //    second send returns ChannelFull and does NOT record its transaction.
    let tx_fill = Transaction::new::<crate::operations::put::PutMsg>();
    let tx_dropped = Transaction::new::<crate::operations::get::GetMsg>();
    let fill_outcome = h
        .mgr
        .try_send_to_connected_peer(
            full_peer_addr,
            NetMessage::V1(NetMessageV1::Aborted(tx_fill)),
        )
        .await;
    assert_eq!(fill_outcome, super::DirectSendOutcome::Sent);

    let full_outcome = h
        .mgr
        .try_send_to_connected_peer(
            full_peer_addr,
            NetMessage::V1(NetMessageV1::Aborted(tx_dropped)),
        )
        .await;
    assert_eq!(full_outcome, super::DirectSendOutcome::ChannelFull);
    assert!(
        h.mgr.conn_bridge_rx.try_recv().is_err(),
        "direct on-loop send must never touch ev_listener_tx"
    );
    // Only `tx_fill` was accepted and recorded.
    let pruned = h
        .mgr
        .bridge
        .op_manager
        .ring
        .live_tx_tracker
        .prune_transactions_from_peer(full_peer_addr);
    assert_eq!(
        pruned,
        vec![tx_fill],
        "only the accepted send (tx_fill), not the ChannelFull drop (tx_dropped), may be recorded"
    );
    let _ = full_peer_rx.try_recv().expect("tx_fill buffered");

    // 3. Closed per-peer outbound channel: returns ChannelClosed without
    //    recording `sending_transaction`.
    drop(full_peer_rx);
    let tx_closed = Transaction::new::<crate::operations::subscribe::SubscribeMsg>();
    let closed_outcome = h
        .mgr
        .try_send_to_connected_peer(
            full_peer_addr,
            NetMessage::V1(NetMessageV1::Aborted(tx_closed)),
        )
        .await;
    assert_eq!(closed_outcome, super::DirectSendOutcome::ChannelClosed);
    assert!(
        !h.mgr
            .bridge
            .op_manager
            .ring
            .live_tx_tracker
            .has_live_connection(full_peer_addr),
        "ChannelClosed direct send must not record sending_transaction"
    );
}

#[tokio::test]
async fn transient_gateway_with_pending_reservation_still_registers_transient() {
    let mut h = Harness::with_non_gateway_ring("transient-with-pending-res").await;
    let gw_addr: SocketAddr = "198.51.100.240:9410".parse().unwrap();
    let gw_key = TransportKeypair::new().public().clone();
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();

    assert!(cm.should_accept(Location::from_address(&gw_addr), gw_addr));
    assert!(cm.has_connection_or_pending(gw_addr));
    assert!(!cm.is_in_ring(gw_addr));

    let (logs, guard) = crate::util::test_log_capture::install();
    h.establish(gw_addr, Some(PeerKeyLocation::new(gw_key, gw_addr)), true)
        .await;
    drop(guard);

    assert!(
        cm.is_transient(gw_addr),
        "transient gateway connection with a pending reservation must still register as transient"
    );
    let captured = logs.lock().unwrap();
    assert!(
        captured.iter().any(|line| {
            line.contains("Registered transient connection") && line.contains(&gw_addr.to_string())
        }),
        "pending reservation must still allow transient registration; captured: {captured:?}"
    );
    assert!(
        !captured
            .iter()
            .any(|line| line.contains("Skipping transient registration")),
        "pending reservation must NOT skip transient registration; captured: {captured:?}"
    );
}

#[tokio::test]
async fn handle_connect_peer_early_returns_release_pending_reservation() {
    let blocked_addr: SocketAddr = "198.51.100.240:9411".parse().unwrap();
    let backoff_addr: SocketAddr = "198.51.100.240:9412".parse().unwrap();
    let cap_addr: SocketAddr = "198.51.100.240:9413".parse().unwrap();

    let mut h = Harness::with_config("connect-peer-early-release", |cfg| {
        cfg.blocked_addresses = Some(std::collections::HashSet::from([blocked_addr]));
        cfg.max_number_conn = Some(1);
    })
    .await;
    h.use_addr(blocked_addr);
    h.use_addr(backoff_addr);
    h.use_addr(cap_addr);

    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();

    // 1. Blocked address early return releases pending reservation.
    let blocked_peer = PeerKeyLocation::new(TransportKeypair::new().public().clone(), blocked_addr);
    assert!(cm.should_accept(Location::from_address(&blocked_addr), blocked_addr));
    assert!(cm.has_connection_or_pending(blocked_addr));
    let (cb_tx, _cb_rx) = mpsc::channel(1);
    h.mgr
        .handle_connect_peer(
            blocked_peer,
            Box::new(cb_tx),
            Transaction::new::<crate::operations::connect::ConnectMsg>(),
            &h.handshake,
            &mut h.state,
            false,
            crate::transport::NatAttemptOrigin::ConnectAcceptor,
            crate::operations::connect::native::DialTransport::Udp,
        )
        .await
        .expect("handle_connect_peer blocked");
    assert!(
        !cm.has_connection_or_pending(blocked_addr),
        "blocked early return must release pending reservation"
    );

    // 2. Peer in backoff early return releases pending reservation.
    let backoff_peer = PeerKeyLocation::new(TransportKeypair::new().public().clone(), backoff_addr);
    assert!(cm.should_accept(Location::from_address(&backoff_addr), backoff_addr));
    assert!(cm.has_connection_or_pending(backoff_addr));
    h.state.peer_backoff.record_failure(backoff_addr);
    let (cb_tx, _cb_rx) = mpsc::channel(1);
    h.mgr
        .handle_connect_peer(
            backoff_peer,
            Box::new(cb_tx),
            Transaction::new::<crate::operations::connect::ConnectMsg>(),
            &h.handshake,
            &mut h.state,
            false,
            crate::transport::NatAttemptOrigin::ConnectAcceptor,
            crate::operations::connect::native::DialTransport::Udp,
        )
        .await
        .expect("handle_connect_peer backoff");
    assert!(
        !cm.has_connection_or_pending(backoff_addr),
        "backoff early return must release pending reservation"
    );

    // 3. Pre-flight max_connections refusal releases pending reservation when no
    //    dial is already in flight, and PRESERVES it when a dial IS in flight.
    let cap_peer = PeerKeyLocation::new(TransportKeypair::new().public().clone(), cap_addr);
    cm.inject_reservation(
        cap_addr,
        Location::from_address(&cap_addr),
        tokio::time::Instant::now(),
    );
    assert!(cm.has_connection_or_pending(cap_addr));
    for i in 0..8u16 {
        let filler: SocketAddr = format!("198.51.100.241:{}", 9500 + i).parse().unwrap();
        let _ = cm.add_connection(
            Location::from_address(&filler),
            filler,
            TransportKeypair::new().public().clone(),
            false,
        );
    }
    assert!(
        cm.refuses_connection_at_cap(Location::from_address(&cap_addr)),
        "test setup: cap_addr must be refused at cap"
    );
    // 3a. With an in-flight dial (`awaiting_connection`), reservation must survive.
    let (inflight_cb, _inflight_rx) = mpsc::channel(1);
    h.state
        .awaiting_connection
        .insert(cap_addr, vec![Box::new(inflight_cb)]);
    let (cb_tx, _cb_rx) = mpsc::channel(1);
    h.mgr
        .handle_connect_peer(
            cap_peer.clone(),
            Box::new(cb_tx),
            Transaction::new::<crate::operations::connect::ConnectMsg>(),
            &h.handshake,
            &mut h.state,
            false,
            crate::transport::NatAttemptOrigin::ConnectAcceptor,
            crate::operations::connect::native::DialTransport::Udp,
        )
        .await
        .expect("handle_connect_peer at cap while dial in flight");
    assert!(
        cm.has_connection_or_pending(cap_addr),
        "at-cap early return must NOT wipe reservation owned by an in-flight dial"
    );
    h.state.awaiting_connection.remove(&cap_addr);

    // 3a-native. With a QUIC-native dial in flight (`native_pending`), reservation must survive.
    h.state.native_pending.insert(cap_addr);
    let (cb_tx, _cb_rx) = mpsc::channel(1);
    h.mgr
        .handle_connect_peer(
            cap_peer.clone(),
            Box::new(cb_tx),
            Transaction::new::<crate::operations::connect::ConnectMsg>(),
            &h.handshake,
            &mut h.state,
            false,
            crate::transport::NatAttemptOrigin::ConnectAcceptor,
            crate::operations::connect::native::DialTransport::Udp,
        )
        .await
        .expect("handle_connect_peer at cap while native_pending");
    assert!(
        cm.has_connection_or_pending(cap_addr),
        "at-cap early return must NOT wipe reservation owned by native_pending dial"
    );
    h.state.native_pending.remove(&cap_addr);

    // 3a-udp-beside-native. With a UDP-beside-native dial in flight, reservation must survive.
    let (beside_cb, _beside_rx) = mpsc::channel(1);
    h.state.udp_beside_native.insert(
        cap_addr,
        super::BesideUdpDial {
            requesters: vec![(
                Transaction::new::<crate::operations::connect::ConnectMsg>(),
                Box::new(beside_cb),
            )],
            promote: false,
        },
    );
    let (cb_tx, _cb_rx) = mpsc::channel(1);
    h.mgr
        .handle_connect_peer(
            cap_peer.clone(),
            Box::new(cb_tx),
            Transaction::new::<crate::operations::connect::ConnectMsg>(),
            &h.handshake,
            &mut h.state,
            false,
            crate::transport::NatAttemptOrigin::ConnectAcceptor,
            crate::operations::connect::native::DialTransport::Udp,
        )
        .await
        .expect("handle_connect_peer at cap while udp_beside_native");
    assert!(
        cm.has_connection_or_pending(cap_addr),
        "at-cap early return must NOT wipe reservation owned by udp_beside_native dial"
    );
    h.state.udp_beside_native.remove(&cap_addr);

    // 3b. With no in-flight dial, at-cap early return releases the reservation.
    let (cb_tx, _cb_rx) = mpsc::channel(1);
    h.mgr
        .handle_connect_peer(
            cap_peer,
            Box::new(cb_tx),
            Transaction::new::<crate::operations::connect::ConnectMsg>(),
            &h.handshake,
            &mut h.state,
            false,
            crate::transport::NatAttemptOrigin::ConnectAcceptor,
            crate::operations::connect::native::DialTransport::Udp,
        )
        .await
        .expect("handle_connect_peer at cap");
    assert!(
        !cm.has_connection_or_pending(cap_addr),
        "at-cap early return must release pending reservation"
    );

    // 4. Existing-connection refusal (`refused == true`, identity mismatch) releases
    //    `peer_addr` pending reservation.
    let existing_addr: SocketAddr = "198.51.100.240:9417".parse().unwrap();
    let real_key = TransportKeypair::new().public().clone();
    let wrong_key = TransportKeypair::new().public().clone();
    let mut h_mismatch = Harness::with_non_gateway_ring("connect-peer-mismatch-release").await;
    h_mismatch
        .establish(
            existing_addr,
            Some(PeerKeyLocation::new(real_key.clone(), existing_addr)),
            true,
        )
        .await;
    let cm_mismatch = h_mismatch
        .mgr
        .bridge
        .op_manager
        .ring
        .connection_manager
        .clone();
    cm_mismatch.inject_reservation(
        existing_addr,
        Location::from_address(&existing_addr),
        tokio::time::Instant::now(),
    );
    let (cb_tx, _cb_rx) = mpsc::channel(1);
    h_mismatch
        .mgr
        .handle_connect_peer(
            PeerKeyLocation::new(wrong_key, existing_addr),
            Box::new(cb_tx),
            Transaction::new::<crate::operations::connect::ConnectMsg>(),
            &h_mismatch.handshake,
            &mut h_mismatch.state,
            false,
            crate::transport::NatAttemptOrigin::ConnectAcceptor,
            crate::operations::connect::native::DialTransport::Udp,
        )
        .await
        .expect("handle_connect_peer identity mismatch");
    assert!(
        !cm_mismatch.has_connection_or_pending(existing_addr),
        "refused existing-connection mismatch must release pending reservation"
    );

    // 4b. Remapped advertised_addr -> existing_addr blocked path releases advertised_addr.
    let remap_existing: SocketAddr = "198.51.100.240:9419".parse().unwrap();
    let remap_advertised: SocketAddr = "198.51.100.240:9420".parse().unwrap();
    let mut h_remap = Harness::with_non_gateway_ring("connect-peer-remap-release").await;
    h_remap.use_addr(remap_advertised);
    h_remap
        .establish(
            remap_existing,
            Some(PeerKeyLocation::new(real_key.clone(), remap_existing)),
            true,
        )
        .await;
    h_remap.mgr.blocked_addresses = Some(std::collections::HashSet::from([remap_existing]));
    let cm_remap = h_remap
        .mgr
        .bridge
        .op_manager
        .ring
        .connection_manager
        .clone();
    cm_remap.inject_reservation(
        remap_advertised,
        Location::from_address(&remap_advertised),
        tokio::time::Instant::now(),
    );
    let (cb_tx, _cb_rx) = mpsc::channel(1);
    h_remap
        .mgr
        .handle_connect_peer(
            PeerKeyLocation::new(real_key, remap_advertised),
            Box::new(cb_tx),
            Transaction::new::<crate::operations::connect::ConnectMsg>(),
            &h_remap.handshake,
            &mut h_remap.state,
            false,
            crate::transport::NatAttemptOrigin::ConnectAcceptor,
            crate::operations::connect::native::DialTransport::Udp,
        )
        .await
        .expect("handle_connect_peer remapped blocked");
    assert!(
        !cm_remap.has_connection_or_pending(remap_advertised),
        "remapped early return must also release advertised_addr pending reservation"
    );
}

/// A node in gateway mode that dials another gateway to join through it does
/// not count that gateway as a ring neighbour until its CONNECT is accepted,
/// like any other node. Promoted at the dial, the link would be one-sided: the
/// remote end holds us as a transient, registers none of our subscriptions and
/// sends us no updates, while we keep renewing through it.
#[tokio::test]
async fn gateway_mode_dial_joins_the_ring_only_once_accepted() {
    let mut h = Harness::new("gw-dial-waits-for-accept").await;
    let addr: SocketAddr = "198.51.100.241:31337".parse().unwrap();
    let peer = PeerKeyLocation::new(TransportKeypair::new().public().clone(), addr);
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    assert!(cm.is_gateway(), "test setup: harness ring must be gateway");

    h.establish(addr, Some(peer.clone()), true).await;
    assert!(!cm.is_in_ring(addr), "not accepted yet");
    assert!(cm.is_transient(addr));

    // The acceptor's ConnectResponse makes the connect op dial it.
    let (cb_tx, _cb_rx) = mpsc::channel(1);
    h.mgr
        .handle_connect_peer(
            peer,
            Box::new(cb_tx),
            Transaction::new::<crate::operations::connect::ConnectMsg>(),
            &h.handshake,
            &mut h.state,
            false,
            crate::transport::NatAttemptOrigin::ConnectJoiner,
            crate::operations::connect::native::DialTransport::Udp,
        )
        .await
        .expect("handle_connect_peer");
    assert!(cm.is_in_ring(addr), "accepted");
    assert!(!cm.is_transient(addr));
}

/// The same for a gateway-mode dial whose key another connection still held
/// when it connected: it is bound when the holder closes, but not promoted.
#[tokio::test]
async fn gateway_mode_dial_bound_after_waiting_is_not_promoted() {
    let mut h = Harness::new("gw-dial-held-waits-for-accept").await;
    let holder: SocketAddr = "203.0.113.202:6001".parse().unwrap();
    let dialled: SocketAddr = "203.0.113.203:31337".parse().unwrap();
    let peer = key();
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    assert!(cm.is_gateway(), "test setup: harness ring must be gateway");

    h.accept_expected(holder, &peer).await;
    h.establish(
        dialled,
        Some(PeerKeyLocation::new(peer.clone(), dialled)),
        true,
    )
    .await;
    assert_eq!(h.mgr.connections[&dialled].pub_key(), None, "held back");

    h.transport_closed(holder).await;
    assert_eq!(h.mgr.connections[&dialled].pub_key(), Some(&peer), "bound");
    assert!(!cm.is_in_ring(dialled), "not accepted yet");
    assert!(cm.is_transient(dialled));
}

#[tokio::test]
async fn handle_successful_connection_promotion_consumes_reservation_without_warn() {
    let mut h = Harness::new("gw-promotion-no-prune").await;
    let unreserved_addr: SocketAddr = "198.51.100.240:9414".parse().unwrap();
    let reserved_addr: SocketAddr = "198.51.100.240:9421".parse().unwrap();
    let peer_key = TransportKeypair::new().public().clone();
    let reserved_key = TransportKeypair::new().public().clone();
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    assert!(cm.is_gateway(), "test setup: harness ring must be gateway");

    // 1. An unreserved identified connection promotes cleanly with no prune/warn noise.
    let (logs, guard) = crate::util::test_log_capture::install();
    h.establish(
        unreserved_addr,
        Some(PeerKeyLocation::new(peer_key, unreserved_addr)),
        false,
    )
    .await;
    drop(guard);

    assert!(
        cm.is_in_ring(unreserved_addr),
        "a non-transient connection with known identity is promoted into the ring"
    );
    {
        let captured = logs.lock().unwrap();
        assert!(
            captured.iter().any(|line| {
                line.contains("handle_successful_connection: promoting connection into ring")
                    && line.contains(&unreserved_addr.to_string())
            }),
            "promotion log must fire; captured: {captured:?}"
        );
        assert!(
            !captured.iter().any(|line| {
                line.contains("Pruning connection from ring topology")
                    && line.contains(&unreserved_addr.to_string())
            }),
            "promotion must NOT call prune_in_transit_connection; captured: {captured:?}"
        );
    }

    // 2. A reserved connection consumes
    //    its pending reservation BEFORE refuses_connection_at_cap and uses the
    //    reserved location instead of recomputing Location::from_address.
    let reserved_loc = Location::new(0.42);
    assert_ne!(
        Location::from_address(&reserved_addr),
        reserved_loc,
        "test setup: reserved_loc must differ from address-derived location"
    );
    cm.inject_reservation(reserved_addr, reserved_loc, tokio::time::Instant::now());
    assert_eq!(cm.get_reserved_connections(), 1);
    h.establish(
        reserved_addr,
        Some(PeerKeyLocation::new(reserved_key, reserved_addr)),
        false,
    )
    .await;
    assert!(cm.is_in_ring(reserved_addr));
    assert_eq!(
        cm.get_configured_location_for_peer(reserved_addr),
        Some(reserved_loc),
        "promotion must preserve the reserved location returned by take_pending_reservation"
    );
    assert_eq!(
        cm.get_reserved_connections(),
        0,
        "promotion must consume its pending reservation"
    );

    // 3. At-cap refusal: a connection with a pending reservation
    //    is rejected by refuses_connection_at_cap (add_connection skipped), and
    //    the reservation is still consumed without leaking.
    let mut h_cap = Harness::with_config("gw-transient-at-cap-no-leak", |cfg| {
        cfg.max_number_conn = Some(1);
    })
    .await;
    let cm_cap = h_cap.mgr.bridge.op_manager.ring.connection_manager.clone();
    assert!(cm_cap.is_gateway());
    for i in 0..8u16 {
        let filler: SocketAddr = format!("198.51.100.242:{}", 9600 + i).parse().unwrap();
        let _ = cm_cap.add_connection(
            Location::from_address(&filler),
            filler,
            TransportKeypair::new().public().clone(),
            false,
        );
    }
    let cap_rejected_addr: SocketAddr = "198.51.100.240:9422".parse().unwrap();
    h_cap.use_addr(cap_rejected_addr);
    assert!(
        cm_cap.refuses_connection_at_cap(Location::from_address(&cap_rejected_addr)),
        "test setup: cap_rejected_addr must be refused at cap"
    );
    cm_cap.inject_reservation(
        cap_rejected_addr,
        Location::from_address(&cap_rejected_addr),
        tokio::time::Instant::now(),
    );
    assert_eq!(cm_cap.get_reserved_connections(), 1);
    let cap_key = TransportKeypair::new().public().clone();
    h_cap
        .mgr
        .handle_successful_connection(
            Some(PeerKeyLocation::new(cap_key, cap_rejected_addr)),
            Box::new(IdleConnection::new(cap_rejected_addr)),
            &mut h_cap.state,
            false,
            &h_cap.handshake,
            IdentitySource::Dialled,
            None,
        )
        .await
        .expect("handle_successful_connection at cap");
    assert!(
        !cm_cap.is_in_ring(cap_rejected_addr),
        "at-cap gateway must refuse promotion into ring"
    );
    assert_eq!(
        cm_cap.get_reserved_connections(),
        0,
        "at-cap gateway refusal must NOT leak the pending reservation"
    );
    assert!(
        !cm_cap.has_connection_or_pending(cap_rejected_addr),
        "at-cap gateway refusal must leave no pending reservation or location entry"
    );
}

#[tokio::test]
async fn cached_peer_transient_dial_keeps_non_gateway_origin_and_gateway_join_false() {
    let mut h = Harness::with_non_gateway_ring("cached-peer-transient-origin").await;
    let cached_addr: SocketAddr = "198.51.100.240:9423".parse().unwrap();
    h.use_addr(cached_addr);
    let cached_peer = PeerKeyLocation::new(TransportKeypair::new().public().clone(), cached_addr);
    let tx = Transaction::new::<crate::operations::connect::ConnectMsg>();

    // Cached-peer fast-reconnect dials as transient (`transient = true`) with
    // `origin = unconnected_dial_origin(false) = RingPeerNoTransport` (NOT Gateway).
    let (cb_tx, _cb_rx) = mpsc::channel(1);
    h.mgr
        .handle_connect_peer(
            cached_peer,
            Box::new(cb_tx),
            tx,
            &h.handshake,
            &mut h.state,
            true,
            crate::transport::NatAttemptOrigin::RingPeerNoTransport,
            crate::operations::connect::native::DialTransport::Udp,
        )
        .await
        .expect("handle_connect_peer cached peer");

    let cmd = tokio::time::timeout(std::time::Duration::from_secs(1), h.handshake_rx.recv())
        .await
        .expect("handshake command sent")
        .expect("handshake channel open");
    match cmd {
        HandshakeCommand::Connect {
            transient,
            origin,
            gateway_join,
            ..
        } => {
            assert!(transient, "cached peer dial must be transient");
            assert_eq!(
                origin,
                crate::transport::NatAttemptOrigin::RingPeerNoTransport,
                "non-gateway cached peer must NOT be coerced to NatAttemptOrigin::Gateway"
            );
            assert!(
                !gateway_join,
                "non-gateway cached peer must NOT set gateway_join=true"
            );
        }
        other @ (HandshakeCommand::ExpectInbound { .. }
        | HandshakeCommand::DropConnection { .. }
        | HandshakeCommand::Barrier(_)) => {
            panic!("expected HandshakeCommand::Connect, got {other:?}")
        }
    }
}

#[tokio::test]
async fn resolve_unconnected_outbound_target_uses_registered_peer_only_for_matching_addr() {
    let h = Harness::with_non_gateway_ring("resolve-registered-target-peer").await;
    let cached_addr: SocketAddr = "198.51.100.240:9415".parse().unwrap();
    let other_addr: SocketAddr = "198.51.100.240:9416".parse().unwrap();
    h.use_addr(cached_addr);
    h.use_addr(other_addr);

    let cached_peer = PeerKeyLocation::new(TransportKeypair::new().public().clone(), cached_addr);
    let tx = Transaction::new::<crate::operations::connect::ConnectMsg>();
    let connect_req = NetMessage::V1(NetMessageV1::Connect(
        crate::operations::connect::ConnectMsg::Request {
            id: tx,
            payload: ConnectRequest {
                desired_location: Location::from_address(&cached_addr),
                joiner: h
                    .mgr
                    .bridge
                    .op_manager
                    .ring
                    .connection_manager
                    .own_location(),
                ttl: 5,
                visited: VisitedPeers::new(&tx),
                uphill_budget: 0,
                native_offer: None,
            },
        },
    ));
    let connect_rejected = NetMessage::V1(NetMessageV1::Connect(
        crate::operations::connect::ConnectMsg::Rejected {
            id: tx,
            desired_location: Location::from_address(&cached_addr),
        },
    ));

    h.mgr
        .bridge
        .op_manager
        .register_target_peer(tx, cached_peer.clone());

    let (logs, guard) = crate::util::test_log_capture::install();
    let matched = h
        .mgr
        .resolve_unconnected_outbound_target(tx, cached_addr, &connect_req);
    // Fire-and-forget ConnectMsg::Rejected to an unknown/mismatched addr must NOT
    // call completed(tx) or wipe outbound_target_peers[tx] (#6512).
    let rejected_mismatched =
        h.mgr
            .resolve_unconnected_outbound_target(tx, other_addr, &connect_rejected);
    assert_eq!(
        h.mgr.bridge.op_manager.peek_target_peer(&tx),
        Some(cached_peer.clone()),
        "fire-and-forget ConnectMsg::Rejected must NOT clear outbound_target_peers[tx]"
    );
    // An outbound ConnectMsg::Request to a mismatched unknown addr DOES fail & complete tx.
    let req_mismatched = h
        .mgr
        .resolve_unconnected_outbound_target(tx, other_addr, &connect_req);
    drop(guard);

    assert_eq!(
        matched,
        Some(cached_peer),
        "registered target peer must resolve when target_addr matches"
    );
    assert_eq!(rejected_mismatched, None);
    assert_eq!(
        req_mismatched, None,
        "registered target peer must NOT resolve for a different target_addr"
    );
    let captured = logs.lock().unwrap();
    assert!(
        !captured.iter().any(|line| {
            line.contains("Cannot establish connection") && line.contains(&cached_addr.to_string())
        }),
        "matching registered peer must not warn; captured: {captured:?}"
    );
    assert!(
        captured.iter().any(|line| {
            line.starts_with("WARN ")
                && line.contains("Cannot establish connection")
                && line.contains(&other_addr.to_string())
        }),
        "mismatched unknown target must still warn; captured: {captured:?}"
    );
    assert_eq!(
        h.mgr.bridge.op_manager.peek_target_peer(&tx),
        None,
        "unresolvable outbound request calls completed(tx), clearing registered target peer"
    );
}

/// Runs `nodes` joiners, all started at once, against one gateway with
/// `max_connections` and `min_connections`, no operations, gateways marked
/// native (the simulation default). Waits up to `bound` for every peer to
/// have a ring connection, then `hold` more, and returns how the wait ended
/// and the peers with no ring connection at the end.
fn join_liveness(
    name: &'static str,
    seed: u64,
    nodes: usize,
    max_connections: usize,
    min_connections: usize,
    bound: Duration,
    hold: Duration,
) -> (
    Option<crate::node::testing_impl::JoinConvergence>,
    Vec<crate::node::testing_impl::NodeLabel>,
) {
    use crate::node::testing_impl::SimNetwork;
    use crate::ring::PeerConnectionBackoff;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut sim = rt.block_on(SimNetwork::new(
        name,
        1,
        nodes,
        3,
        1,
        max_connections,
        min_connections,
        seed,
    ));
    // An isolated joiner's retry cadence is the connect-failure backoff; CI
    // sets FREENET_BACKOFF_BASE_SECS=5, so pin the production default.
    sim.with_connect_backoff_base(PeerConnectionBackoff::DEFAULT_BASE_INTERVAL);
    sim.wait_for_join_convergence_before_ops(1.0, bound);
    let result = sim.run_controlled_simulation(
        seed,
        Vec::new(),
        bound + hold + Duration::from_secs(60),
        hold,
    );
    assert!(
        result.turmoil_result.is_ok(),
        "[{name}] simulation must complete: {:?}",
        result.turmoil_result.err()
    );
    assert_eq!(
        result.node_rings.len(),
        nodes + 1,
        "[{name}] every node started"
    );
    let mut unconnected: Vec<_> = result
        .node_rings
        .iter()
        .filter(|(_, ring)| ring.connection_manager.connection_count() == 0)
        .map(|(label, _)| label.clone())
        .collect();
    unconnected.sort_by_key(|label| label.to_string());
    (result.join_convergence, unconnected)
}

/// Every node of a small simulated network gets into the ring and stays in
/// it, when `max_connections` gives one slot per peer (#6599).
///
/// With a smaller cap a small simulation can shut its last joiners out for
/// good: the gateway's start-up ramp admits five joiners a second, so the
/// joiners land in waves, the first wave fills each other's slots, and every
/// peer a later joiner's CONNECT can reach refuses it at its cap.
///
/// Measured, no operations. These tests with max_connections 4 instead of
/// `nodes + 1`: all three seeds fail (6 of 16 peers joined at 60 s); with 8,
/// seed `0xC0DE_B0CA_0040` fails (15 of 16) and seeds 1 and 2 pass. The same
/// 15 nodes on seed `0xC0DE_B0CA_0040` for 600 s: at max 4, 10 nodes never
/// got a ring connection; at 5, seven; at 8, one; at 12 and 17, none. At 11,
/// 12 and 16, seeds 1 to 4 all converged at the first poll.
/// 6 nodes at max 4 (min 2), 300 s: the last joiner never got in on 5 of 6
/// seeds; at 5, every seed converged.
///
/// Production runs max 64 in a network far larger than any simulation, so
/// this is a limit of small simulations, and the sims that hit it were
/// restated with one slot per peer. A peer refuses at `max_connections - 1`
/// links plus reservations, so with one slot per peer no peer can be full
/// while another is unconnected to it.
///
/// The bound: at one slot per peer every seed measured converged at the
/// barrier's first poll, which runs as the client starts at 3 s. The ramp seats
/// the 15 joiners in three one-second windows, and a refused QUIC Initial is
/// retransmitted at 0.3, 0.6 and 1.2 s, so the last wave is admitted by about
/// 3.3 s. 60 s leaves room for a joiner that loses one CONNECT and waits out
/// the default connect backoff, and is far inside the time an isolated joiner
/// stays isolated (the whole run). The hold then checks that no node drops
/// back to zero.
macro_rules! join_liveness_test {
    ($($test:ident: $seed:expr),+ $(,)?) => {$(
        #[test]
        fn $test() {
            let nodes = 15;
            let (convergence, unconnected) = join_liveness(
                concat!("join-liveness-", stringify!($test)),
                $seed,
                nodes,
                nodes + 1,
                3,
                Duration::from_secs(60),
                Duration::from_secs(300),
            );
            let convergence = convergence.expect("the run waited for join convergence");
            assert!(
                convergence.reached,
                "not every peer reached a ring connection within 60 s: {convergence:?}"
            );
            assert!(
                unconnected.is_empty(),
                "peers with no ring connection after the hold: {unconnected:?}"
            );
        }
    )+};
}

join_liveness_test! {
    every_node_joins_the_ring_with_one_slot_per_peer: 0xC0DE_B0CA_0040,
    every_node_joins_the_ring_with_one_slot_per_peer_seed_1: 1,
    every_node_joins_the_ring_with_one_slot_per_peer_seed_2: 2,
}

/// The probe interval each non-gateway peer of a small network holds, and the
/// gateway version probes it started in a 150 s run, with `interval` given to
/// `SimNetwork::with_gateway_version_probe_interval`, or with the default.
fn gateway_version_probes(name: &'static str, interval: Option<Duration>) -> Vec<(Duration, u64)> {
    use crate::node::testing_impl::SimNetwork;
    const SEED: u64 = 0x6626_0001;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut sim = rt.block_on(SimNetwork::new(name, 1, 4, 7, 3, 10, 2, SEED));
    if let Some(interval) = interval {
        sim.with_gateway_version_probe_interval(interval);
    }
    let result = sim.run_controlled_simulation(
        SEED,
        Vec::new(),
        Duration::from_secs(150),
        Duration::from_secs(90),
    );
    assert!(
        result.turmoil_result.is_ok(),
        "[{name}] simulation must complete: {:?}",
        result.turmoil_result.err()
    );
    assert_eq!(result.node_rings.len(), 5, "[{name}] every node started");
    result
        .node_rings
        .iter()
        .filter(|(label, _)| !label.is_gateway())
        .map(|(_, ring)| {
            (
                ring.gateway_version_probe_interval(),
                ring.gateway_version_probes(),
            )
        })
        .collect()
}

/// A simulation probes the gateway for its version at the production
/// interval (4 h) unless the test asks for another, and then probes at that
/// one (#6626).
///
/// Simulations ran the probe every 10 s, 1440 times the production rate.
/// Each probe from a peer with no connection to the gateway opens one, which
/// the gateway holds outside its ring, so at a full transient budget each
/// probe closed another peer's connection; with QUIC-native gateway joins that
/// peer sees the close, and its own probe 10 s later closed the next. In the
/// saturated one-address simulation (24 joiners, budget 8) probes started 27
/// of 33 evictions on seed 5, and the chain decided how long the ring took to
/// form.
///
/// The interval each peer's `Ring` holds is the check on the default: the
/// simulation builds its nodes through `NodeConfig::new` and leaves the
/// interval alone unless the test sets one. The probe counts corroborate it:
/// at 4 h, with a start offset drawn from the whole interval, a 150 s run
/// sees no probe on this seed (each peer has about a 1% chance of one), and
/// with the old 10 s default every peer here probed. The run with an interval
/// set checks that the setting reaches the probe loop.
#[test]
fn gateway_version_probes_run_at_the_production_interval_unless_set() {
    assert!(
        crate::ring::GATEWAY_VERSION_PROBE_INTERVAL >= Duration::from_secs(3600),
        "the production probe interval is hours, not seconds"
    );
    let default = gateway_version_probes("gw-probe-default", None);
    assert!(
        default
            .iter()
            .all(|(interval, _)| *interval == crate::ring::GATEWAY_VERSION_PROBE_INTERVAL),
        "a default simulation runs the probe at the production interval \
         (interval and probes per peer: {default:?})"
    );
    assert!(
        default.iter().all(|(_, probes)| *probes == 0),
        "a default simulation probed the gateway (interval and probes per peer: {default:?})"
    );
    let set = gateway_version_probes("gw-probe-10s", Some(Duration::from_secs(10)));
    assert!(
        set.iter()
            .all(|(interval, _)| *interval == Duration::from_secs(10)),
        "the interval set on the network reaches every peer (interval and probes per peer: {set:?})"
    );
    // At a 10 s interval, every peer probes repeatedly in 150 s.
    assert!(
        set.iter().all(|(_, probes)| *probes >= 1)
            && set.iter().map(|(_, probes)| probes).sum::<u64>() > set.len() as u64,
        "with a 10 s interval every peer probes in 150 s, and some more than once \
         (interval and probes per peer: {set:?})"
    );
}

/// The fewest refusal decisions at `max_connections` the non-gateway peers
/// must make for a run to count as the saturated shape (#6744).
///
/// Join time and evictions do not tell the shapes apart over UDP (the gateway
/// paces one address group through its restart ramp, and unsaturated runs
/// evict too), but refusals at the cap do. The count is of decisions, not of
/// distinct CONNECTs: a joiner's retries and each relay a CONNECT visits all
/// count, so it scales with the connect retry cadence. A change to retry or
/// backoff that moves it should re-measure both sides. Counting distinct
/// refusing peers instead does not separate the shapes (16 to 21 of 24 peers
/// refuse when saturated, 7 to 13 with room).
///
/// Measured on main 88075dc2d in the CI unit build, summed over the 24
/// joiners until every node joined: at max_connections 10, seeds 1 to 5
/// made 5,806 to 14,732 over UDP gateway joins and 4,931 to 8,790 over native
/// ones. At max_connections 20 (above the degree relays settle at, though a
/// relay still touches its cap now and then, counting pending reservations)
/// the same seeds made 137 to 221 over UDP in 60 to 70 s of join, and 78 to
/// 155 natively in 10 s. 1,000 sits about five times from each side.
/// `udp_gateway_joins_with_room_stay_below_the_saturation_refusal_floor`
/// pins the UDP side with room; the native side with room is measured only.
const SATURATION_REFUSALS_AT_MAX: u64 = 1_000;

/// How long `nodes` joiners behind one address need to all get into a ring
/// whose gateway holds `budget` transient connections, on the production
/// connect-failure backoff, when an eviction is silent (UDP gateway joins).
///
/// A round seats at most `budget` joiners, so at least `ceil(nodes / budget)`
/// rounds are needed. Each joiner that is evicted before it is promoted
/// records a failure against the gateway and waits the backoff for its next
/// failure before it retries, so a round it loses costs it
/// `delay_for_failures(k)` for its k-th failure. The bound allows one lost
/// round for every round needed (`2 * rounds - 1`) and adds the 3 s the
/// controlled-event client waits before it starts: 363 s for 24 and 8.
///
/// The native saturation tests use the same bound: with the gateway version
/// probe at its production interval their joiners are evicted at most once,
/// as over UDP. This is a bound read off the retry schedule and checked
/// against the seeds of both saturation tests, not a proof: nothing stops a
/// joiner being evicted a third time.
fn join_time_budget(nodes: usize, budget: usize) -> Duration {
    use crate::ring::PeerConnectionBackoff;
    use crate::util::backoff::ExponentialBackoff;
    let schedule = ExponentialBackoff::new(
        PeerConnectionBackoff::DEFAULT_BASE_INTERVAL,
        PeerConnectionBackoff::DEFAULT_MAX_BACKOFF,
    );
    let rounds = nodes.div_ceil(budget);
    let failures = u32::try_from(2 * rounds - 1).expect("a few rounds");
    let waits: Duration = (1..=failures).map(|k| schedule.delay_for_failures(k)).sum();
    Duration::from_secs(3) + waits
}

/// The saturated shape `joiners_behind_one_address_test!` moved away from
/// (#6599): the same 24 joiners at max_connections 10, where relays refuse
/// late joiners' CONNECTs and the gateway's transient budget of 8 fills. Runs
/// each of `seeds` and pins, for each, that the ring still forms within
/// `joined_within`, that the budget is reached, and that no one
/// joiner is evicted more than `most_evictions_of_one_joiner` times;
/// `evictions`, when given, also bounds the total. Returns each seed's join
/// time, for the caller's premise that the shape is saturated.
///
/// Several seeds, because how a run moves through the saturated shape has
/// changed with every recent change to the join path (#6576, #6618, #6625),
/// and a single seed chosen to meet a premise stopped meeting it each time.
///
/// Both variants bound the join time with [`join_time_budget`] and bound the
/// total evictions.
///
/// Every node gets the same transient budget, so the total is summed over
/// every node; the most evictions of one joiner are read at the gateway.
///
/// The two builds that run this crate's tests (the CI unit job's features,
/// and `simulation_tests,testing`) take different trajectories, so each
/// variant's doc gives both, in that order. Only the CI unit build's figures
/// matter for CI: these are lib tests, which only the Unit & Integration job
/// runs. Measured on main d2b157cea with the gateway version probe at its
/// production interval (#6626), each test under its own network name as it
/// runs now.
fn joiners_behind_one_address_recover_from_saturation(
    name: &'static str,
    seeds: &[u64],
    unmarked: bool,
    joined_within: Duration,
    evictions: Option<u64>,
    most_evictions_of_one_joiner: u64,
) -> Vec<Duration> {
    seeds
        .iter()
        .map(|&seed| {
            let run = join_behind_one_address(name, seed, 24, 8, 10, unmarked, joined_within);
            assert!(
                run.evicted > 0,
                "[{name} seed {seed}] the gateway's transient budget was never reached (no eviction)"
            );
            assert!(
                run.refused_at_max_by_peers >= SATURATION_REFUSALS_AT_MAX,
                "[{name} seed {seed}] premise: relays at max_connections refuse late joiners' \
                 CONNECTs, but the peers refused only {} (floor {SATURATION_REFUSALS_AT_MAX}); \
                 this is not the saturated shape",
                run.refused_at_max_by_peers
            );
            let Some(joined_after) = run.joined_after else {
                panic!(
                    "[{name} seed {seed}] not every node joined within {joined_within:?}; \
                     never joined by the end: {:?}",
                    run.unconnected
                );
            };
            assert!(
                run.unconnected.is_empty(),
                "[{name} seed {seed}] nodes with no ring connection at the end: {:?}",
                run.unconnected
            );
            assert!(
                run.most_evictions_of_one_joiner <= most_evictions_of_one_joiner,
                "[{name} seed {seed}] one joiner was evicted {} times (bound \
                 {most_evictions_of_one_joiner}); a chain of evictions, each closed peer \
                 dialling back in and closing the next, is #6626",
                run.most_evictions_of_one_joiner
            );
            if let Some(evictions) = evictions {
                assert!(
                    run.evicted_by_all <= evictions,
                    "[{name} seed {seed}] {} transient evictions over all nodes, {} at the \
                     gateway (bound {evictions})",
                    run.evicted_by_all,
                    run.evicted
                );
            }
            joined_after
        })
        .collect()
}

/// The same bounds as the UDP variant below: every node joins within
/// [`join_time_budget`] (363 s for 24 joiners and a budget of 8), at most 20
/// transient evictions over all nodes, and at most 4 of one joiner.
///
/// With native gateway joins an eviction closes the connection and the peer
/// sees it. While simulations probed the gateway for its version every 10 s
/// (production: 4 h), each probe from a peer with no gateway connection
/// opened one and, at the full budget, closed another peer's, whose own probe
/// 10 s later closed the next. That chain is #6626: seed 2 took 905 s with
/// 287 evictions, 16 of one joiner, and these tests could only check liveness.
/// At the production probe interval seeds 1 to 5 join in 70, 35, 45, 65 and
/// 35 s with 9 to 12 evictions and at most 1 of one joiner in the CI build,
/// and in 65, 35, 45, 65 and 95 s with 9 to 12 and at most 1 in the other.
/// Each run takes 16 to 53 s of wall time in the CI build. Prior to #6703,
/// putting the 10 s interval back failed seed 5 in the CI build (33 evictions)
/// while the other seeds evicted 9 to 14 times; #6703 fixed probe link
/// retention and added `native_gateway_version_probes_at_short_interval_bound_evictions`
/// below, while `gateway_version_probes_run_at_the_production_interval_unless_set`
/// still pins the default interval.
///
/// These runs end once every node has a ring connection. Run on for 900 s,
/// with every joiner still below its connection threshold and dialing, seeds
/// 1 and 5 evicted no more after the first 115 s, also with the gateway's own
/// ring held full (`with_gateway_max_connections(2)`), which keeps a new
/// connection there transient: an evicted joiner's next dial does not start a
/// chain of its own (measured for #6626, not pinned here).
///
/// Premise: the shape is saturated, so every run must take longer than 20 s.
/// Unsaturated, at max_connections 20, every seed joins in 10 s. Evictions do
/// not tell the two apart: the unsaturated runs also evict 10 to 12 times.
///
/// One test per seed, so they run in parallel.
macro_rules! saturation_native_test {
    ($($test:ident: $seed:expr),+ $(,)?) => {$(
        #[test]
        fn $test() {
            let seed: u64 = $seed;
            let joined = joiners_behind_one_address_recover_from_saturation(
                concat!("one-address-saturated-", stringify!($test)),
                &[seed],
                false,
                join_time_budget(24, 8),
                Some(20),
                4,
            );
            assert!(
                joined[0] > Duration::from_secs(20),
                "[seed {seed}] premise: the saturated ring forms slower than 20 s (every node \
                 joined at {:?}), or this is not the saturated shape",
                joined[0]
            );
        }
    )+};
}

saturation_native_test! {
    joiners_behind_one_address_recover_from_saturation_native: 1,
    joiners_behind_one_address_recover_from_saturation_native_seed_2: 2,
    joiners_behind_one_address_recover_from_saturation_native_seed_3: 3,
    joiners_behind_one_address_recover_from_saturation_native_seed_4: 4,
    joiners_behind_one_address_recover_from_saturation_native_seed_5: 5,
}

/// Today's production join path until gateways are marked native, over seeds
/// 1 to 5 in one test (see `.config/nextest.toml` for its cap). Over UDP an
/// eviction is silent, so evictions stay few: each run is bounded at 20, and
/// at 4 for any one joiner. [`join_time_budget`] (363 s for 24 joiners and a
/// budget of 8) bounds the join.
///
/// During the restart ramp the gateway caps each address group at half of
/// each ramp window, so joiners behind one address are paced and saturation
/// no longer shows as a slower join. The test does not assert a join time
/// beyond the budget. What keeps a run from being vacuous is the saturation
/// signal itself: every seed must evict (`evicted > 0`) and its relays must
/// make at least [`SATURATION_REFUSALS_AT_MAX`] refusal decisions at
/// `max_connections` (#6744).
#[test]
fn joiners_behind_one_address_recover_from_saturation_on_udp_gateway_joins() {
    joiners_behind_one_address_recover_from_saturation(
        "one-address-saturated-udp-gw",
        &[1, 2, 3, 4, 5],
        true,
        join_time_budget(24, 8),
        Some(20),
        4,
    );
}

/// The control for [`SATURATION_REFUSALS_AT_MAX`]: the same UDP gateway joins
/// at max_connections 20, where relays have room for late joiners, stay below
/// the floor, so the floor separates the saturated shape from one that merely
/// evicts.
#[test]
fn udp_gateway_joins_with_room_stay_below_the_saturation_refusal_floor() {
    for seed in 1..=5 {
        let run = join_behind_one_address(
            "one-address-room-udp-gw",
            seed,
            24,
            8,
            20,
            true,
            join_time_budget(24, 8),
        );
        assert!(
            run.joined_after.is_some(),
            "[seed {seed}] not every node joined; never joined by the end: {:?}",
            run.unconnected
        );
        assert!(
            run.refused_at_max_by_peers < SATURATION_REFUSALS_AT_MAX,
            "[seed {seed}] with room for every peer the relays refused {} CONNECTs at \
             max_connections (floor {SATURATION_REFUSALS_AT_MAX}); the floor no longer \
             separates the saturated shape",
            run.refused_at_max_by_peers
        );
    }
}

/// Native gateway joins with a short gateway version probe interval (10 s)
/// against a saturated transient budget (8) and a gateway whose own ring is
/// held full (`max_connections = 2`), followed by 120 s of sustained probing
/// after every peer joins (#6703).
///
/// Without #6703's fix, every non-gateway peer without a gateway ring link
/// holds a gateway transient slot for ~2 minutes per probe, turning short
/// probes into the #6626 eviction chain. With the fix, each probe drops its
/// non-ring gateway link as soon as it completes, keeping transient evictions
/// bounded even when probes fire every 10 s.
#[test]
fn native_gateway_version_probes_at_short_interval_bound_evictions() {
    use crate::node::testing_impl::{NodeLabel, SimNetwork};
    use crate::ring::PeerConnectionBackoff;

    const NAME: &str = "one-address-saturated-native-short-probe";
    const SEED: u64 = 5;
    const NODES: usize = 24;
    const BUDGET: usize = 8;
    let allowed = join_time_budget(NODES, BUDGET);
    let post_join = Duration::from_secs(120);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut sim = rt.block_on(SimNetwork::new(NAME, 1, NODES, 7, 3, 10, 2, SEED));
    sim.with_start_backoff(Duration::ZERO);
    sim.with_transient_budget(BUDGET);
    sim.with_gateway_max_connections(2);
    sim.with_gateway_version_probe_interval(Duration::from_secs(10));
    sim.with_connect_backoff_base(PeerConnectionBackoff::DEFAULT_BASE_INTERVAL);
    sim.wait_for_join_convergence_before_ops(1.0, allowed);

    let result = sim.run_controlled_simulation(
        SEED,
        Vec::new(),
        allowed + post_join + Duration::from_secs(60),
        post_join,
    );
    assert!(
        result.turmoil_result.is_ok(),
        "[{NAME}] simulation must complete: {:?}",
        result.turmoil_result.err()
    );
    assert_eq!(
        result.node_rings.len(),
        NODES + 1,
        "[{NAME}] every node started"
    );

    let gateway = NodeLabel::gateway(NAME, 0);
    let gw_cm = &result
        .node_rings
        .get(&gateway)
        .expect("the gateway started")
        .connection_manager;
    let gw_ring_conns = gw_cm.connection_count();
    assert!(
        (1..=2).contains(&gw_ring_conns),
        "[{NAME}] premise: gateway ring must stay capped at max_connections=2 \
         (observed {gw_ring_conns} ring connections)"
    );
    let evicted = gw_cm.transient_evictions();
    let evicted_by_all: u64 = result
        .node_rings
        .values()
        .map(|ring| ring.connection_manager.transient_evictions())
        .sum();
    let most_evictions_of_one_joiner = gw_cm.max_transient_evictions_of_one_victim();
    let probes_total: u64 = result
        .node_rings
        .iter()
        .filter(|(label, _)| !label.is_gateway())
        .map(|(_, ring)| ring.gateway_version_probes())
        .sum();
    let mut unconnected: Vec<NodeLabel> = result
        .node_rings
        .iter()
        .filter(|(label, ring)| {
            !label.is_gateway() && ring.connection_manager.connection_count() == 0
        })
        .map(|(label, _)| label.clone())
        .collect();
    unconnected.sort_by_key(|label| label.to_string());

    assert!(
        probes_total >= 48,
        "[{NAME}] premise: peers must actually probe the gateway repeatedly during the run \
         (observed {probes_total} probes)"
    );
    assert!(
        evicted > 0,
        "[{NAME}] premise: gateway transient budget must be reached during saturated join \
         (observed {evicted} gateway evictions, {probes_total} probes)"
    );
    assert!(
        result.join_convergence.as_ref().is_some_and(|c| c.reached),
        "[{NAME}] not every node joined within {allowed:?}; unconnected={unconnected:?}, \
         evicted={evicted}, evicted_by_all={evicted_by_all}, \
         most_one={most_evictions_of_one_joiner}, probes={probes_total}"
    );
    assert!(
        unconnected.is_empty(),
        "[{NAME}] nodes with no ring connection at end: {unconnected:?}"
    );
    assert!(
        most_evictions_of_one_joiner <= 4,
        "[{NAME}] one joiner was evicted {most_evictions_of_one_joiner} times (bound 4; \
         gateway evictions={evicted}, all={evicted_by_all}, probes={probes_total}); \
         short-interval probes triggered an eviction chain (#6703)"
    );
    assert!(
        evicted_by_all <= 20,
        "[{NAME}] {evicted_by_all} transient evictions over all nodes, {evicted} at gateway \
         (bound 20; most_one={most_evictions_of_one_joiner}, probes={probes_total}); \
         probes held gateway transient slots (#6703)"
    );
}

/// Probing an unsaturated, lattice-active gateway (`max_connections = 30`,
/// `nn_lattice_active() == true`) from non-ring peers over BOTH QUIC-native
/// and legacy UDP must NOT promote probing peers into the gateway's ring or
/// leave one-sided ghost ring links on the gateway (#6703).
///
/// Uses 2 gateways and 8 non-gateway peers (`max_connections = 6`) probing both
/// gateways at a 10 s interval over a 120 s run (180 s simulation cap).
#[test]
fn gateway_version_probes_do_not_promote_into_unsaturated_gateway_ring() {
    use crate::node::testing_impl::{NodeLabel, SimNetwork};

    for (label, unmarked) in [("native", false), ("udp", true)] {
        let name: &'static str = if unmarked {
            "unsat-gw-probe-udp"
        } else {
            "unsat-gw-probe-native"
        };
        const SEED: u64 = 0x6703_0002;
        const GATEWAYS: usize = 2;
        const NODES: usize = 8;
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut sim = rt.block_on(SimNetwork::new(name, GATEWAYS, NODES, 7, 3, 6, 2, SEED));
        if unmarked {
            sim.with_unmarked_gateways();
        }
        // Keep gateways unsaturated AND above NN_LATTICE_MIN_MAX_CONNECTIONS (25).
        sim.with_gateway_max_connections(30);
        sim.with_gateway_version_probe_interval(Duration::from_secs(10));
        // Pin connect backoff base so local and CI (`FREENET_BACKOFF_BASE_SECS=5`)
        // runs take identical trajectories.
        sim.with_connect_backoff_base(Duration::from_secs(5));

        let result = sim.run_controlled_simulation(
            SEED,
            Vec::new(),
            Duration::from_secs(180),
            Duration::from_secs(120),
        );
        assert!(
            result.turmoil_result.is_ok(),
            "[{label}] simulation must complete: {:?}",
            result.turmoil_result.err()
        );
        assert_eq!(
            result.node_rings.len(),
            GATEWAYS + NODES,
            "[{label}] every node started"
        );
        assert!(
            result
                .node_rings
                .values()
                .all(|ring| ring.connection_manager.connection_count() >= 1),
            "[{label}] every node and gateway must have at least one ring connection (conns={:?})",
            result
                .node_rings
                .iter()
                .map(|(l, r)| (l.to_string(), r.connection_manager.connection_count()))
                .collect::<Vec<_>>()
        );

        let probes_total: u64 = result
            .node_rings
            .iter()
            .filter(|(n, _)| !n.is_gateway())
            .map(|(_, ring)| ring.gateway_version_probes())
            .sum();
        assert!(
            probes_total >= 40,
            "[{label}] premise: peers must fire repeated probes (observed {probes_total})"
        );

        // Verify symmetry for every gateway AND non-vacuity (at least some
        // non-gateway peers are not in a gateway's ring, so probes actually
        // dial unsaturated gateways from outside their ring).
        let mut non_ring_pairs = 0usize;
        for gw_idx in 0..GATEWAYS {
            let gw_label = NodeLabel::gateway(name, gw_idx);
            let gw_ring = result
                .node_rings
                .get(&gw_label)
                .expect("gateway ring present");
            let gw_cm = &gw_ring.connection_manager;
            let Some(gw_addr) = gw_cm.get_own_addr() else {
                panic!("[{label}] gateway {gw_label} missing own addr");
            };
            assert!(
                gw_cm.connection_count() < 30,
                "[{label}] premise: gateway {gw_label} must remain unsaturated (conns={})",
                gw_cm.connection_count()
            );
            for (peer_label, peer_ring) in &result.node_rings {
                if peer_label.is_gateway() {
                    continue;
                }
                let Some(peer_addr) = peer_ring.connection_manager.get_own_addr() else {
                    continue;
                };
                if !peer_ring.connection_manager.is_in_ring(gw_addr) {
                    non_ring_pairs += 1;
                }
                if gw_cm.is_in_ring(peer_addr) {
                    assert!(
                        peer_ring.connection_manager.is_in_ring(gw_addr),
                        "[{label}] gateway {gw_label} ({gw_addr}) has one-sided ring entry \
                         for {peer_label} ({peer_addr}) after version probes (#6703)"
                    );
                }
            }
        }
        assert!(
            non_ring_pairs > 0,
            "[{label}] premise: some peers must lack a ring link to an unsaturated gateway \
             so version probes exercise non-ring dials"
        );
    }
}

/// `P2pConnManager::probe_gateway_version` (#6703) dials transiently with
/// `gateway_join = true` when no connection or dial exists, and skips (replying
/// `Err(None)` without enqueuing a `HandshakeCommand::Connect`) when the node is
/// a gateway, the gateway has no address, is already in the ring or has a
/// pending ring reservation, has an open transport (by addr or pub_key), has a
/// held native upgrade, or has a dial in flight.
#[tokio::test]
async fn probe_gateway_version_dials_transiently_and_skips_when_connected_or_dialing() {
    // 1. Non-gateway peer with no connection dials transiently with gateway_join = true
    // and marks the dial probe-only.
    let mut h = Harness::with_non_gateway_ring("probe-gw-version-guards").await;
    let addr: SocketAddr = "203.0.113.248:6551".parse().unwrap();
    h.use_addr(addr);
    let gw_key = key();
    let gw = PeerKeyLocation::new(gw_key.clone(), addr);
    let tx = Transaction::new::<crate::operations::connect::ConnectMsg>();
    let (cb_tx, mut cb_rx) = mpsc::channel(1);
    h.mgr
        .probe_gateway_version(gw.clone(), tx, Box::new(cb_tx), &h.handshake, &mut h.state)
        .await
        .expect("probe_gateway_version");
    match h.handshake_rx.try_recv() {
        Ok(HandshakeCommand::Connect {
            peer,
            transient,
            gateway_join,
            ..
        }) => {
            assert_eq!(peer.socket_addr(), Some(addr));
            assert!(transient, "probe dial must be transient");
            assert!(gateway_join, "probe dial must use gateway_join");
        }
        other => panic!("expected HandshakeCommand::Connect, got {other:?}"),
    }
    assert!(
        h.state.probe_only_dials.contains(&addr),
        "probe_gateway_version must record probe_only_dials for launched dial"
    );
    assert!(
        cb_rx.try_recv().is_err(),
        "callback waits for handshake result"
    );

    // 2. While awaiting_connection holds the dial, a second probe skips immediately.
    let (cb2_tx, mut cb2_rx) = mpsc::channel(1);
    h.mgr
        .probe_gateway_version(gw.clone(), tx, Box::new(cb2_tx), &h.handshake, &mut h.state)
        .await
        .expect("probe_gateway_version in-flight skip");
    assert!(
        matches!(cb2_rx.try_recv(), Ok(Err(None))),
        "in-flight awaiting_connection dial must skip"
    );
    assert!(
        h.handshake_rx.try_recv().is_err(),
        "no second handshake command while dial in flight"
    );

    // Clear step 1 in-flight state and verify each remaining dial-state guard in isolation.
    h.state.awaiting_connection.remove(&addr);
    h.state.awaiting_connection_txs.remove(&addr);
    h.state.probe_only_dials.remove(&addr);

    // 2b. Closed callback (caller cancelled before dequeue) skips without dialing.
    let (closed_cb_tx, closed_cb_rx) = mpsc::channel(1);
    drop(closed_cb_rx);
    h.mgr
        .probe_gateway_version(
            gw.clone(),
            tx,
            Box::new(closed_cb_tx),
            &h.handshake,
            &mut h.state,
        )
        .await
        .expect("closed callback skip");
    assert!(h.handshake_rx.try_recv().is_err());

    // 2c. awaiting_connection_txs alone skips.
    h.state.awaiting_connection_txs.insert(addr, vec![tx]);
    let (cb2c_tx, mut cb2c_rx) = mpsc::channel(1);
    h.mgr
        .probe_gateway_version(
            gw.clone(),
            tx,
            Box::new(cb2c_tx),
            &h.handshake,
            &mut h.state,
        )
        .await
        .expect("awaiting_connection_txs skip");
    assert!(matches!(cb2c_rx.try_recv(), Ok(Err(None))));
    assert!(h.handshake_rx.try_recv().is_err());
    h.state.awaiting_connection_txs.remove(&addr);

    // 2d. native_pending alone skips.
    h.state.native_pending.insert(addr);
    let (cb2d_tx, mut cb2d_rx) = mpsc::channel(1);
    h.mgr
        .probe_gateway_version(
            gw.clone(),
            tx,
            Box::new(cb2d_tx),
            &h.handshake,
            &mut h.state,
        )
        .await
        .expect("native_pending skip");
    assert!(matches!(cb2d_rx.try_recv(), Ok(Err(None))));
    assert!(h.handshake_rx.try_recv().is_err());
    h.state.native_pending.remove(&addr);

    // 2e. udp_beside_native alone skips.
    let (beside_cb, _beside_rx) = mpsc::channel(1);
    h.state.udp_beside_native.insert(
        addr,
        super::BesideUdpDial {
            requesters: vec![(tx, Box::new(beside_cb))],
            promote: false,
        },
    );
    let (cb2e_tx, mut cb2e_rx) = mpsc::channel(1);
    h.mgr
        .probe_gateway_version(
            gw.clone(),
            tx,
            Box::new(cb2e_tx),
            &h.handshake,
            &mut h.state,
        )
        .await
        .expect("udp_beside_native skip");
    assert!(matches!(cb2e_rx.try_recv(), Ok(Err(None))));
    assert!(h.handshake_rx.try_recv().is_err());
    h.state.udp_beside_native.remove(&addr);

    // 3. Gateway with unknown address skips.
    let unknown_gw = PeerKeyLocation::with_unknown_addr(gw_key.clone());
    let (cb3_tx, mut cb3_rx) = mpsc::channel(1);
    h.mgr
        .probe_gateway_version(unknown_gw, tx, Box::new(cb3_tx), &h.handshake, &mut h.state)
        .await
        .expect("unknown addr skip");
    assert!(matches!(cb3_rx.try_recv(), Ok(Err(None))));
    assert!(h.handshake_rx.try_recv().is_err());

    // 4a. Direct open unidentified transport at `addr` skips (`self.connections.contains_key`).
    h.establish(addr, None, true).await;
    let (cb4a_tx, mut cb4a_rx) = mpsc::channel(1);
    h.mgr
        .probe_gateway_version(
            gw.clone(),
            tx,
            Box::new(cb4a_tx),
            &h.handshake,
            &mut h.state,
        )
        .await
        .expect("same-addr connection skip");
    assert!(matches!(cb4a_rx.try_recv(), Ok(Err(None))));
    assert!(h.handshake_rx.try_recv().is_err());

    // 4b. held_native entry alone skips (establish + hold_native, then drop base entry
    // or test via held_native after removing base connection).
    h.mgr
        .hold_native(addr, Box::new(IdleConnection::new(addr)), gw_key.clone())
        .await
        .expect("hold_native");
    let held = h
        .mgr
        .held_native
        .remove(&addr)
        .expect("held native present");
    h.mgr.remove_connection(addr);
    h.mgr.held_native.insert(addr, held);
    let (cb4b_tx, mut cb4b_rx) = mpsc::channel(1);
    h.mgr
        .probe_gateway_version(
            gw.clone(),
            tx,
            Box::new(cb4b_tx),
            &h.handshake,
            &mut h.state,
        )
        .await
        .expect("held_native skip");
    assert!(matches!(cb4b_rx.try_recv(), Ok(Err(None))));
    assert!(h.handshake_rx.try_recv().is_err());
    h.mgr.held_native.remove(&addr);

    // 4c. Open transport for same pub_key at another addr skips (`connection_entry_by_pub_key`).
    let alias_addr: SocketAddr = "203.0.113.247:6552".parse().unwrap();
    h.establish(
        alias_addr,
        Some(PeerKeyLocation::new(gw_key.clone(), alias_addr)),
        true,
    )
    .await;
    let (cb4c_tx, mut cb4c_rx) = mpsc::channel(1);
    h.mgr
        .probe_gateway_version(
            gw.clone(),
            tx,
            Box::new(cb4c_tx),
            &h.handshake,
            &mut h.state,
        )
        .await
        .expect("pub_key alias skip");
    assert!(matches!(cb4c_rx.try_recv(), Ok(Err(None))));
    assert!(h.handshake_rx.try_recv().is_err());
    h.mgr.remove_connection(alias_addr);

    // 5. Pending ring reservation skips without releasing the reservation.
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    assert!(cm.should_accept(crate::ring::Location::from_address(&addr), addr));
    let (cb5_tx, mut cb5_rx) = mpsc::channel(1);
    h.mgr
        .probe_gateway_version(gw.clone(), tx, Box::new(cb5_tx), &h.handshake, &mut h.state)
        .await
        .expect("pending reservation skip");
    assert!(matches!(cb5_rx.try_recv(), Ok(Err(None))));
    assert!(h.handshake_rx.try_recv().is_err());
    assert!(
        cm.has_connection_or_pending(addr),
        "probe skip must preserve pending ring reservation"
    );
    cm.release_pending_reservation(addr);

    // 6. A gateway node itself never probes (using its own unique address).
    let mut gw_h = Harness::new("probe-gw-version-self-is-gw").await;
    let gw_self_addr: SocketAddr = "203.0.113.246:6553".parse().unwrap();
    gw_h.use_addr(gw_self_addr);
    let gw_other = PeerKeyLocation::new(gw_key, gw_self_addr);
    let (cb6_tx, mut cb6_rx) = mpsc::channel(1);
    gw_h.mgr
        .probe_gateway_version(
            gw_other,
            tx,
            Box::new(cb6_tx),
            &gw_h.handshake,
            &mut gw_h.state,
        )
        .await
        .expect("gateway node skip");
    assert!(matches!(cb6_rx.try_recv(), Ok(Err(None))));
    assert!(gw_h.handshake_rx.try_recv().is_err());
}

/// If a concurrent non-transient `ConnectPeer` (e.g. a relayed CONNECT acceptor
/// dial to the gateway) coalesces onto an in-flight `probe_gateway_version` dial,
/// `handle_successful_connection` must promote the gateway into the ring AND
/// `drop_probe_gateway_link` must not tear down the accepted link (#6703).
#[tokio::test]
async fn coalesced_non_transient_connect_peer_promotes_probe_dial_and_prevents_probe_drop() {
    let mut h = Harness::with_non_gateway_ring("probe-coalesced-promote").await;
    let addr: SocketAddr = "203.0.113.245:6554".parse().unwrap();
    h.use_addr(addr);
    let gw = PeerKeyLocation::new(key(), addr);
    let probe_tx = Transaction::new::<crate::operations::connect::ConnectMsg>();
    let join_tx = Transaction::new::<crate::operations::connect::ConnectMsg>();

    // 1. Version probe starts a transient dial.
    let (probe_cb, mut probe_rx) = mpsc::channel(1);
    h.mgr
        .probe_gateway_version(
            gw.clone(),
            probe_tx,
            Box::new(probe_cb),
            &h.handshake,
            &mut h.state,
        )
        .await
        .expect("probe_gateway_version");
    assert!(h.state.probe_only_dials.contains(&addr));

    // 2. Concurrent non-transient ConnectPeer (is_gw = false, no pending
    // reservation, matching `begin_acceptor_dial`) coalesces onto the dial.
    let (join_cb, mut join_rx) = mpsc::channel(1);
    h.mgr
        .handle_connect_peer(
            gw.clone(),
            Box::new(join_cb),
            join_tx,
            &h.handshake,
            &mut h.state,
            false,
            crate::transport::NatAttemptOrigin::ConnectJoiner,
            crate::operations::connect::native::DialTransport::Udp,
        )
        .await
        .expect("coalesced handle_connect_peer");
    assert!(
        !h.state.probe_only_dials.contains(&addr),
        "coalescing a non-probe caller must clear probe_only_dials"
    );
    assert!(
        h.state.awaiting_promote.contains(&addr),
        "coalescing transient=false must mark awaiting_promote"
    );

    // 3. Handshake completes with the original `transient = true` flag.
    h.mgr
        .handle_successful_connection(
            Some(gw.clone()),
            Box::new(IdleConnection::new(addr)),
            &mut h.state,
            true,
            &h.handshake,
            IdentitySource::Proven,
            None,
        )
        .await
        .expect("handle_successful_connection");

    assert!(matches!(probe_rx.try_recv(), Ok(Ok((a, None))) if a == addr));
    assert!(matches!(join_rx.try_recv(), Ok(Ok((a, None))) if a == addr));
    assert_eq!(
        h.ring_key_at(addr),
        Some(gw.pub_key().clone()),
        "coalesced non-transient requester must promote the gateway into the ring"
    );
    assert!(
        !h.state.probe_only_links.contains_key(&addr),
        "shared/promoted connection must not be recorded in probe_only_links"
    );

    // 4. Probe's follow-up DropProbeGatewayLink must spare the promoted link.
    assert!(
        !h.mgr
            .drop_probe_gateway_link(addr, &mut h.state, &h.handshake)
            .await,
        "drop_probe_gateway_link must keep the coalesced ring link"
    );
    assert!(h.mgr.connections.contains_key(&addr));
}

/// If a version probe is cancelled or times out while its probe-only dial is in
/// flight (so its callback is closed when `OutboundEstablished` arrives),
/// `handle_successful_connection` closes the connection immediately without
/// triggering native gateway cooldown (#6703).
#[tokio::test]
async fn cancelled_in_flight_probe_dial_drops_connection_on_establishment_without_cooldown() {
    let addr: SocketAddr = "203.0.113.244:6555".parse().unwrap();
    let gw = PeerKeyLocation::new(key(), addr);
    let gw_for_cfg = gw.clone();
    let mut h = Harness::build(
        "probe-cancel-in-flight",
        move |c| {
            c.native_gateway_join_override = Some(100);
            c.gateways.push(
                crate::node::InitPeerNode::new(
                    gw_for_cfg,
                    crate::ring::Location::from_address(&addr),
                )
                .with_native(true),
            );
        },
        false,
    )
    .await;
    h.use_addr(addr);
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    let (_ep, watch) =
        crate::transport::QuicAvailabilityWatch::for_test(crate::transport::QuicAvailability::Up);
    cm.native_connect().set_endpoint(watch, true);
    assert_eq!(
        cm.native_connect()
            .plan_gateway_join(&cm.pub_key, addr, gw.pub_key()),
        crate::operations::connect::native::GatewayJoinPlan::NativeFirst,
        "premise: marked gateway starts eligible for NativeFirst"
    );

    // Start probe dial, then drop its callback receiver (simulating cancel/timeout).
    let tx = Transaction::new::<crate::operations::connect::ConnectMsg>();
    let (probe_cb, probe_rx) = mpsc::channel(1);
    h.mgr
        .probe_gateway_version(
            gw.clone(),
            tx,
            Box::new(probe_cb),
            &h.handshake,
            &mut h.state,
        )
        .await
        .expect("probe_gateway_version");
    assert!(matches!(
        h.handshake_rx.try_recv(),
        Ok(HandshakeCommand::Connect { .. })
    ));
    drop(probe_rx);

    // Dial completes afterwards: connection must be dropped immediately without
    // triggering native gateway cooldown.
    h.mgr
        .handle_successful_connection(
            Some(gw.clone()),
            Box::new(IdleConnection::new(addr)),
            &mut h.state,
            true,
            &h.handshake,
            IdentitySource::Proven,
            None,
        )
        .await
        .expect("handle_successful_connection");

    assert!(
        !h.mgr.connections.contains_key(&addr),
        "cancelled in-flight probe-only connection must be closed on establishment"
    );
    assert!(
        matches!(
            h.handshake_rx.try_recv(),
            Ok(HandshakeCommand::DropConnection { addr: dropped }) if dropped == addr
        ),
        "DropConnection must be sent to handshake driver"
    );
    assert_eq!(
        cm.native_connect()
            .plan_gateway_join(&cm.pub_key, addr, gw.pub_key()),
        crate::operations::connect::native::GatewayJoinPlan::NativeFirst,
        "closing a cancelled probe-only link must not cool down the native gateway"
    );
}

/// End-to-end test of the `probe_only_links` ownership state machine (#6703)
/// without manually seeding `probe_only_links`: verifies automatic insertion
/// after `probe_gateway_version` + `handle_successful_connection` with a live
/// callback, normal teardown via `drop_probe_gateway_link`, cleanup on
/// `TransportClosed`, claiming via `handle_connect_peer` reuse, claiming via
/// `claim_probe_only_link` (outbound sends), stale `connection_id` mismatch on
/// replacement, and `clear_probe_only_links` (`DropAllConnections`).
#[tokio::test]
async fn probe_ownership_lifecycle_insert_claim_close_and_drop() {
    let mut h = Harness::with_non_gateway_ring("probe-ownership-lifecycle").await;
    let addr: SocketAddr = "203.0.113.243:6556".parse().unwrap();
    h.use_addr(addr);
    let gw = PeerKeyLocation::new(key(), addr);

    // Helper: run probe_gateway_version -> handle_successful_connection with a
    // live callback, asserting automatic insertion into `probe_only_links`.
    async fn open_probe_link(h: &mut Harness, gw: &PeerKeyLocation, addr: SocketAddr) -> u64 {
        let tx = Transaction::new::<crate::operations::connect::ConnectMsg>();
        let (cb_tx, mut cb_rx) = mpsc::channel(1);
        h.mgr
            .probe_gateway_version(gw.clone(), tx, Box::new(cb_tx), &h.handshake, &mut h.state)
            .await
            .expect("probe_gateway_version");
        assert!(matches!(
            h.handshake_rx.try_recv(),
            Ok(HandshakeCommand::Connect {
                transient: true,
                gateway_join: true,
                ..
            })
        ));
        h.mgr
            .handle_successful_connection(
                Some(gw.clone()),
                Box::new(IdleConnection::new(addr)),
                &mut h.state,
                true,
                &h.handshake,
                IdentitySource::Proven,
                None,
            )
            .await
            .expect("handle_successful_connection");
        assert!(matches!(cb_rx.try_recv(), Ok(Ok((a, None))) if a == addr));
        let conn_id = h.mgr.connections.get(&addr).expect("open").connection_id;
        assert_eq!(
            h.state.probe_only_links.get(&addr),
            Some(&conn_id),
            "delivered probe dial must automatically register in probe_only_links"
        );
        conn_id
    }

    // 1. Happy path: probe establishes -> auto-registered -> drop_probe_gateway_link drops it.
    let _conn_id = open_probe_link(&mut h, &gw, addr).await;
    assert!(
        h.mgr
            .drop_probe_gateway_link(addr, &mut h.state, &h.handshake)
            .await,
        "auto-registered probe link must be dropped"
    );
    assert!(!h.mgr.connections.contains_key(&addr));
    assert!(!h.state.probe_only_links.contains_key(&addr));
    assert!(matches!(
        h.handshake_rx.try_recv(),
        Ok(HandshakeCommand::DropConnection { addr: dropped }) if dropped == addr
    ));

    // 2. TransportClosed clears probe_only_links.
    let conn_id = open_probe_link(&mut h, &gw, addr).await;
    h.mgr
        .handle_transport_event(
            Some(ConnEvent::TransportClosed {
                remote_addr: addr,
                error: crate::transport::TransportError::ConnectionClosed(addr),
                connection_id: conn_id,
                reason: crate::tracing::DisconnectReason::Timeout,
            }),
            &mut h.state,
            &h.handshake,
        )
        .await
        .expect("TransportClosed");
    assert!(!h.mgr.connections.contains_key(&addr));
    assert!(
        !h.state.probe_only_links.contains_key(&addr),
        "TransportClosed must remove probe_only_links entry"
    );
    while h.handshake_rx.try_recv().is_ok() {}
    h.state.peer_backoff.record_success(addr);

    // 3. Outbound send claim (`claim_probe_only_link`) clears probe_only_links
    // and prevents drop_probe_gateway_link from dropping the link.
    let _conn_id = open_probe_link(&mut h, &gw, addr).await;
    h.state.claim_probe_only_link(addr);
    assert!(!h.state.probe_only_links.contains_key(&addr));
    assert!(
        !h.mgr
            .drop_probe_gateway_link(addr, &mut h.state, &h.handshake)
            .await,
        "claimed link must not be dropped by probe cleanup"
    );
    assert!(h.mgr.connections.contains_key(&addr));
    h.mgr
        .drop_connection_by_addr(
            addr,
            &h.handshake,
            crate::tracing::DisconnectReason::Explicit("test_cleanup".into()),
            &mut h.state,
        )
        .await;
    while h.handshake_rx.try_recv().is_ok() {}

    // 4. Stale connection_id mismatch: if a newer connection replaces the probe
    // link at `addr`, drop_probe_gateway_link clears the stale entry and spares
    // the replacement connection.
    let old_conn_id = open_probe_link(&mut h, &gw, addr).await;
    h.mgr
        .handle_successful_connection(
            Some(gw.clone()),
            Box::new(IdleConnection::new(addr)),
            &mut h.state,
            true,
            &h.handshake,
            IdentitySource::Dialled,
            None,
        )
        .await
        .expect("replacement connection");
    let new_conn_id = h.mgr.connections.get(&addr).expect("open").connection_id;
    assert_ne!(old_conn_id, new_conn_id);
    assert!(
        !h.mgr
            .drop_probe_gateway_link(addr, &mut h.state, &h.handshake)
            .await,
        "stale probe conn_id must not drop a replacement connection"
    );
    assert!(h.mgr.connections.contains_key(&addr));
    assert!(!h.state.probe_only_links.contains_key(&addr));
    h.mgr
        .drop_connection_by_addr(
            addr,
            &h.handshake,
            crate::tracing::DisconnectReason::Explicit("test_cleanup".into()),
            &mut h.state,
        )
        .await;
    while h.handshake_rx.try_recv().is_ok() {}

    // 5. clear_probe_only_links (DropAllConnections) clears ownership.
    let _conn_id = open_probe_link(&mut h, &gw, addr).await;
    h.state.clear_probe_only_links();
    assert!(h.state.probe_only_links.is_empty());
    assert!(
        !h.mgr
            .drop_probe_gateway_link(addr, &mut h.state, &h.handshake)
            .await,
        "cleared probe_only_links must prevent drop"
    );
    h.mgr
        .drop_connection_by_addr(
            addr,
            &h.handshake,
            crate::tracing::DisconnectReason::Explicit("test_cleanup".into()),
            &mut h.state,
        )
        .await;
    while h.handshake_rx.try_recv().is_ok() {}

    // 6. Existing-connection reuse in handle_connect_peer promotes the link,
    // clears probe_only_links, and spares it from drop_probe_gateway_link.
    let _conn_id = open_probe_link(&mut h, &gw, addr).await;
    let join_tx = Transaction::new::<crate::operations::connect::ConnectMsg>();
    let (join_cb, mut join_rx) = mpsc::channel(1);
    h.mgr
        .handle_connect_peer(
            gw.clone(),
            Box::new(join_cb),
            join_tx,
            &h.handshake,
            &mut h.state,
            false,
            crate::transport::NatAttemptOrigin::ConnectJoiner,
            crate::operations::connect::native::DialTransport::Udp,
        )
        .await
        .expect("handle_connect_peer reuse");
    assert!(matches!(join_rx.try_recv(), Ok(Ok((a, None))) if a == addr));
    assert!(!h.state.probe_only_links.contains_key(&addr));
    assert_eq!(h.ring_key_at(addr), Some(gw.pub_key().clone()));
    assert!(
        !h.mgr
            .drop_probe_gateway_link(addr, &mut h.state, &h.handshake)
            .await,
        "promoted link must not be dropped"
    );
    assert!(h.mgr.connections.contains_key(&addr));
}

/// `P2pConnManager::drop_probe_gateway_link` (#6703) drops an idle non-ring
/// gateway connection without triggering native `gateway_link_closed` cooldown,
/// ignores stale `live_tx_tracker`/`reply_sources` entries and closed waiters,
/// returns `false` when already gone, and keeps the link whenever the gateway
/// is in the ring, has a pending ring reservation, has a pending dial or held
/// native upgrade, or has a live transaction waiter.
#[tokio::test]
async fn drop_probe_gateway_link_drops_idle_transient_and_keeps_ring_or_active_tx() {
    let addr: SocketAddr = "203.0.113.249:6550".parse().unwrap();
    let gw = PeerKeyLocation::new(key(), addr);
    let gw_for_cfg = gw.clone();
    let mut h = Harness::build(
        "drop-probe-link-guards",
        move |c| {
            c.native_gateway_join_override = Some(100);
            c.gateways.push(
                crate::node::InitPeerNode::new(
                    gw_for_cfg,
                    crate::ring::Location::from_address(&addr),
                )
                .with_native(true),
            );
        },
        false,
    )
    .await;
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();

    // 0. Already-gone address returns false without sending DropConnection.
    assert!(
        !h.mgr
            .drop_probe_gateway_link(addr, &mut h.state, &h.handshake)
            .await,
        "absent address must return false"
    );
    assert!(h.handshake_rx.try_recv().is_err());

    // 1. Idle non-ring native transient connection is dropped with
    // HandshakeCommand::DropConnection and WITHOUT cooling the marked native
    // gateway down to LegacyCoolingDown (no 600s native gateway cooldown).
    let (_ep, watch) =
        crate::transport::QuicAvailabilityWatch::for_test(crate::transport::QuicAvailability::Up);
    cm.native_connect().set_endpoint(watch, true);
    assert_eq!(
        cm.native_connect()
            .plan_gateway_join(&cm.pub_key, addr, gw.pub_key()),
        crate::operations::connect::native::GatewayJoinPlan::NativeFirst,
        "premise: marked gateway starts eligible for NativeFirst"
    );
    h.use_addr(addr);
    h.mgr
        .handle_successful_connection(
            Some(gw.clone()),
            Box::new(IdleConnection::new(addr)),
            &mut h.state,
            true,
            &h.handshake,
            IdentitySource::Proven,
            None,
        )
        .await
        .expect("establish native transient link");
    assert!(h.mgr.connections.contains_key(&addr));
    assert!(
        h.mgr
            .connections
            .get(&addr)
            .is_some_and(|e| e.native && !e.frame_seen),
        "premise: native transient entry starts with frame_seen=false"
    );
    assert_eq!(h.ring_key_at(addr), None, "premise: transient, not in ring");
    // 1a. An UNOWNED idle transient connection (not recorded in
    // probe_only_links) must NOT be dropped and must keep frame_seen=false.
    assert!(
        !h.mgr
            .drop_probe_gateway_link(addr, &mut h.state, &h.handshake)
            .await,
        "unowned idle transient link must not be dropped by probe cleanup"
    );
    assert!(
        h.mgr
            .connections
            .get(&addr)
            .is_some_and(|e| e.native && !e.frame_seen),
        "unowned link must stay open with frame_seen still false"
    );
    // 1b. Once owned by a version probe, dropping it succeeds without cooling
    // the marked native gateway down.
    let conn_id = h.mgr.connections.get(&addr).expect("open").connection_id;
    h.state.probe_only_links.insert(addr, conn_id);
    assert!(
        h.mgr
            .drop_probe_gateway_link(addr, &mut h.state, &h.handshake)
            .await,
        "probe-owned idle non-ring gateway link must be dropped"
    );
    assert!(
        !h.mgr.connections.contains_key(&addr),
        "connection removed from map"
    );
    assert!(
        matches!(
            h.handshake_rx.try_recv(),
            Ok(HandshakeCommand::DropConnection { addr: dropped }) if dropped == addr
        ),
        "drop_probe_gateway_link must send HandshakeCommand::DropConnection"
    );
    assert_eq!(
        cm.native_connect()
            .plan_gateway_join(&cm.pub_key, addr, gw.pub_key()),
        crate::operations::connect::native::GatewayJoinPlan::NativeFirst,
        "intentional probe drop must not cool the marked native gateway down"
    );

    // 2. Stale live_tx_tracker entry, stale reply_sources entry, AND a closed
    // pending_op_results sender must NOT block dropping a probe-owned link.
    h.establish(addr, Some(gw.clone()), true).await;
    let conn_id = h.mgr.connections.get(&addr).expect("open").connection_id;
    h.state.probe_only_links.insert(addr, conn_id);
    let stale_tx = Transaction::new::<crate::operations::connect::ConnectMsg>();
    let closed_tx = Transaction::new::<crate::operations::connect::ConnectMsg>();
    h.mgr
        .bridge
        .op_manager
        .ring
        .live_tx_tracker
        .add_transaction(addr, stale_tx);
    h.state.reply_sources.insert(
        stale_tx,
        ReplySources {
            peers: HashSet::from([addr]),
            last_sent: Instant::now(),
        },
    );
    let (closed_waiter_tx, closed_waiter_rx) = mpsc::channel(1);
    drop(closed_waiter_rx);
    h.state
        .pending_op_results
        .insert(closed_tx, closed_waiter_tx);
    h.mgr
        .bridge
        .op_manager
        .ring
        .live_tx_tracker
        .add_transaction(addr, closed_tx);
    h.state.reply_sources.insert(
        closed_tx,
        ReplySources {
            peers: HashSet::from([addr]),
            last_sent: Instant::now(),
        },
    );
    assert!(
        h.mgr
            .drop_probe_gateway_link(addr, &mut h.state, &h.handshake)
            .await,
        "stale tracker/reply_sources and closed pending waiter must not block drop"
    );
    assert!(!h.mgr.connections.contains_key(&addr));
    h.state.pending_op_results.remove(&closed_tx);
    h.state.reply_sources.remove(&stale_tx);
    h.state.reply_sources.remove(&closed_tx);

    // 3. Active transaction in pending_op_results + live_tx_tracker keeps link
    // even when probe-owned.
    h.establish(addr, Some(gw.clone()), true).await;
    let conn_id = h.mgr.connections.get(&addr).expect("open").connection_id;
    h.state.probe_only_links.insert(addr, conn_id);
    let active_tx = Transaction::new::<crate::operations::connect::ConnectMsg>();
    let (waiter_tx, _waiter_rx) = mpsc::channel(1);
    h.state.pending_op_results.insert(active_tx, waiter_tx);
    h.mgr
        .bridge
        .op_manager
        .ring
        .live_tx_tracker
        .add_transaction(addr, active_tx);
    assert!(
        !h.mgr
            .drop_probe_gateway_link(addr, &mut h.state, &h.handshake)
            .await,
        "active live_tx_tracker waiter must keep link"
    );
    assert!(h.mgr.connections.contains_key(&addr));
    h.mgr
        .bridge
        .op_manager
        .ring
        .live_tx_tracker
        .remove_finished_transaction(active_tx);

    // 4. Active transaction in pending_op_results + reply_sources keeps link
    // even if live_tx_tracker was rebound away from addr.
    h.state
        .reply_sources
        .entry(active_tx)
        .or_insert_with(|| ReplySources {
            peers: HashSet::new(),
            last_sent: Instant::now(),
        })
        .peers
        .insert(addr);
    assert!(
        !h.mgr
            .drop_probe_gateway_link(addr, &mut h.state, &h.handshake)
            .await,
        "active reply_sources waiter must keep link"
    );
    assert!(h.mgr.connections.contains_key(&addr));
    h.state.pending_op_results.remove(&active_tx);
    h.state.reply_sources.remove(&active_tx);

    // 5. Pending dial in awaiting_connection keeps link.
    let (await_cb, _await_rx) = mpsc::channel(1);
    h.state
        .awaiting_connection
        .insert(addr, vec![Box::new(await_cb)]);
    assert!(
        !h.mgr
            .drop_probe_gateway_link(addr, &mut h.state, &h.handshake)
            .await,
        "pending dial in awaiting_connection must keep link"
    );
    assert!(h.mgr.connections.contains_key(&addr));
    h.state.awaiting_connection.remove(&addr);

    // 6. Pending dial in awaiting_connection_txs keeps link.
    let dial_tx = Transaction::new::<crate::operations::connect::ConnectMsg>();
    h.state.awaiting_connection_txs.insert(addr, vec![dial_tx]);
    assert!(
        !h.mgr
            .drop_probe_gateway_link(addr, &mut h.state, &h.handshake)
            .await,
        "pending dial in awaiting_connection_txs must keep link"
    );
    assert!(h.mgr.connections.contains_key(&addr));
    h.state.awaiting_connection_txs.remove(&addr);

    // 7. Pending dial in udp_beside_native keeps link.
    let (cb_tx, _cb_rx) = mpsc::channel(1);
    h.state.udp_beside_native.insert(
        addr,
        super::BesideUdpDial {
            requesters: vec![(dial_tx, Box::new(cb_tx))],
            promote: false,
        },
    );
    assert!(
        !h.mgr
            .drop_probe_gateway_link(addr, &mut h.state, &h.handshake)
            .await,
        "pending dial in udp_beside_native must keep link"
    );
    assert!(h.mgr.connections.contains_key(&addr));
    h.state.udp_beside_native.remove(&addr);

    // 8. Pending dial in native_pending keeps link.
    h.state.native_pending.insert(addr);
    assert!(
        !h.mgr
            .drop_probe_gateway_link(addr, &mut h.state, &h.handshake)
            .await,
        "pending dial in native_pending must keep link"
    );
    assert!(h.mgr.connections.contains_key(&addr));
    h.state.native_pending.remove(&addr);

    // 9. Held native upgrade beside UDP keeps link.
    h.mgr
        .hold_native(
            addr,
            Box::new(IdleConnection::new(addr)),
            gw.pub_key().clone(),
        )
        .await
        .expect("hold_native");
    assert!(
        !h.mgr
            .drop_probe_gateway_link(addr, &mut h.state, &h.handshake)
            .await,
        "held_native entry must keep link"
    );
    assert!(h.mgr.connections.contains_key(&addr));
    h.mgr.held_native.remove(&addr);

    // 10. Pending ring reservation keeps link.
    assert!(cm.should_accept(crate::ring::Location::from_address(&addr), addr));
    assert!(
        !h.mgr
            .drop_probe_gateway_link(addr, &mut h.state, &h.handshake)
            .await,
        "pending ring reservation must keep link"
    );
    assert!(h.mgr.connections.contains_key(&addr));
    cm.release_pending_reservation(addr);

    // 11. Ring connection is never dropped even if still listed in probe_only_links.
    h.state.probe_only_links.insert(addr, conn_id);
    assert!(cm.add_connection(
        crate::ring::Location::from_address(&addr),
        addr,
        gw.pub_key().clone(),
        true,
    ));
    assert!(
        !h.mgr
            .drop_probe_gateway_link(addr, &mut h.state, &h.handshake)
            .await,
        "ring connection must never be dropped"
    );
    assert!(h.mgr.connections.contains_key(&addr));
}

/// Removing a connection entry forgets the peer's recorded protocol version,
/// so the `ConnectionManager` mirror holds one entry per open connection
/// rather than one per address ever connected (#5082). An address with no
/// entry is left alone.
#[tokio::test]
async fn removing_a_connection_forgets_its_remote_version() {
    let mut h = Harness::new("forget-version").await;
    let addr: SocketAddr = "203.0.113.240:6541".parse().unwrap();
    let other: SocketAddr = "203.0.113.241:6542".parse().unwrap();
    let peer = PeerKeyLocation::new(key(), addr);
    h.handshake_event(Arrival::OutboundUdp.event(&peer, false))
        .await;
    assert!(h.mgr.connections.contains_key(&addr), "premise: open");
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    cm.record_remote_version(addr, Some((0, 2, 172)));
    cm.record_remote_version(other, Some((0, 2, 172)));

    assert!(h.mgr.remove_connection(addr).is_some());
    assert_eq!(cm.remote_version(addr), None, "forgotten with its entry");

    // Removing at an address with no entry, or removing twice, writes
    // nothing: a version recorded there by other means survives.
    assert!(h.mgr.remove_connection(other).is_none());
    assert!(h.mgr.remove_connection(addr).is_none());
    assert_eq!(
        cm.remote_version(other),
        Some((0, 2, 172)),
        "an address with no entry is untouched"
    );
}

// ---- Ring entries with no transport ("ghosts", #6666) ----

/// The ring's disconnect events, as `(peer address, reason, bytes_sent, bytes_received)`.
#[derive(Clone, Default)]
#[allow(clippy::type_complexity)]
struct DisconnectRecorder(
    Arc<std::sync::Mutex<Vec<(SocketAddr, String, Option<u64>, Option<u64>)>>>,
);

impl DisconnectRecorder {
    fn for_addr(&self, addr: SocketAddr) -> Vec<String> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|(a, _, _, _)| *a == addr)
            .map(|(_, reason, _, _)| reason.clone())
            .collect()
    }

    fn bytes_for_addr(&self, addr: SocketAddr) -> Vec<(Option<u64>, Option<u64>)> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|(a, _, _, _)| *a == addr)
            .map(|(_, _, sent, recv)| (*sent, *recv))
            .collect()
    }
}

impl crate::tracing::NetEventRegister for DisconnectRecorder {
    fn register_events<'a>(
        &'a self,
        events: Either<crate::tracing::NetEventLog<'a>, Vec<crate::tracing::NetEventLog<'a>>>,
    ) -> futures::future::BoxFuture<'a, ()> {
        let events = match events {
            Either::Left(event) => vec![event],
            Either::Right(events) => events,
        };
        for event in events {
            if let crate::tracing::EventKind::Disconnected {
                from,
                reason,
                bytes_sent,
                bytes_received,
                ..
            } = &event.kind
            {
                self.0.lock().unwrap().push((
                    from.socket_addr(),
                    format!("{reason:?}"),
                    *bytes_sent,
                    *bytes_received,
                ));
            }
        }
        Box::pin(async {})
    }

    fn notify_of_time_out(
        &mut self,
        _tx: Transaction,
        _op_type: &str,
        _target_peer: Option<String>,
    ) -> futures::future::BoxFuture<'_, ()> {
        Box::pin(async {})
    }

    fn trait_clone(&self) -> Box<dyn crate::tracing::NetEventRegister> {
        Box::new(self.clone())
    }
}

/// A harness whose ring reports disconnects to the returned recorder, with
/// its own address set (a disconnect event names this node).
async fn ghost_harness(id: &str) -> (Harness, DisconnectRecorder) {
    let recorder = DisconnectRecorder::default();
    let h = Harness::with_register(
        id,
        crate::tracing::DynamicRegister::new(vec![Box::new(recorder.clone())]),
    )
    .await;
    h.mgr
        .bridge
        .op_manager
        .ring
        .connection_manager
        .set_own_addr_local_for_test("100.64.0.1:31337".parse().unwrap());
    (h, recorder)
}

/// As [`ghost_harness`], with `adjust` applied to the node config and the
/// ring a gateway's if `ring_is_gateway`.
async fn ghost_harness_with(
    id: &str,
    adjust: impl FnOnce(&mut crate::node::NodeConfig),
    ring_is_gateway: bool,
) -> (Harness, DisconnectRecorder) {
    let recorder = DisconnectRecorder::default();
    let h = Harness::build_with_register(
        id,
        adjust,
        ring_is_gateway,
        crate::tracing::DynamicRegister::new(vec![Box::new(recorder.clone())]),
    )
    .await;
    h.mgr
        .bridge
        .op_manager
        .ring
        .connection_manager
        .set_own_addr_local_for_test("100.64.0.1:31337".parse().unwrap());
    (h, recorder)
}

/// A ring entry at `addr` with no transport, as an upstream skew leaves one.
fn add_ghost(h: &Harness, addr: SocketAddr) -> TransportPublicKey {
    let peer = key();
    let cm = &h.mgr.bridge.op_manager.ring.connection_manager;
    assert!(cm.add_connection(Location::from_address(&addr), addr, peer.clone(), false));
    assert!(cm.is_in_ring(addr), "premise: in the ring");
    assert!(
        !h.mgr.connections.contains_key(&addr),
        "premise: no transport"
    );
    peer
}

fn in_ring(h: &Harness, addr: SocketAddr) -> bool {
    h.mgr
        .bridge
        .op_manager
        .ring
        .connection_manager
        .is_in_ring(addr)
}

async fn ghost_sweep_at(h: &mut Harness, now: Instant) {
    h.mgr.sweep_ghost_ring_entries(&mut h.state, now).await;
}

/// Two sweeps far enough apart to remove an unblocked ghost.
async fn two_ghost_sweeps(h: &mut Harness, t0: Instant) {
    ghost_sweep_at(h, t0).await;
    ghost_sweep_at(h, t0 + ghost_sweep::GHOST_CONFIRM_AFTER).await;
}

/// A UDP dial to `addr` failed with a transport error.
fn udp_dial_failed(peer: &TransportPublicKey, addr: SocketAddr) -> HandshakeEvent {
    HandshakeEvent::OutboundFailed {
        transaction: Transaction::new::<ConnectMsg>(),
        peer: PeerKeyLocation::new(peer.clone(), addr),
        error: ConnectionError::TransportError("hole punch failed".into()),
        transient: false,
        transport: crate::operations::connect::native::DialTransport::Udp,
        native_outcome: None,
        origin: crate::transport::NatAttemptOrigin::ConnectJoiner,
    }
}

/// A native dial to `addr` failed; its UDP fallback is owed.
fn native_dial_failed(peer: &TransportPublicKey, addr: SocketAddr) -> HandshakeEvent {
    HandshakeEvent::OutboundFailed {
        transaction: Transaction::new::<ConnectMsg>(),
        peer: PeerKeyLocation::new(peer.clone(), addr),
        error: ConnectionError::FailedConnectOp,
        transient: false,
        transport: crate::operations::connect::native::DialTransport::native_now(),
        native_outcome: Some(crate::transport::NativeSetupOutcome::TimedOut),
        origin: crate::transport::NatAttemptOrigin::ConnectJoiner,
    }
}

/// #6666: a ghost nothing routes to is kept by one sweep and removed by a
/// second one GHOST_CONFIRM_AFTER later, through the full disconnect
/// cleanup: its tracked transaction is pruned (and its driver woken), a
/// disconnect event is logged, its transient slot is freed and the ring
/// count drops. On main nothing ever removed it.
#[tokio::test]
async fn a_ghost_nothing_routes_to_is_removed_after_two_sweeps_through_the_full_prune() {
    let (mut h, disconnects) = ghost_harness("ghost-swept").await;
    let addr: SocketAddr = "100.64.66.1:6601".parse().unwrap();
    add_ghost(&h, addr);
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    assert!(
        cm.try_register_transient(addr, None),
        "premise: a transient slot"
    );
    let tracker = h.mgr.bridge.op_manager.ring.live_tx_tracker.clone();
    tracker.add_transaction(addr, Transaction::new::<ConnectMsg>());
    let before = h_count(&h);
    let removals_before = ghost_removals();
    let global_before = crate::node::ghost_removal_totals();

    let t0 = Instant::now();
    ghost_sweep_at(&mut h, t0).await;
    assert!(in_ring(&h, addr), "one sweep does not remove it");
    ghost_sweep_at(
        &mut h,
        t0 + ghost_sweep::GHOST_CONFIRM_AFTER - Duration::from_secs(1),
    )
    .await;
    assert!(in_ring(&h, addr), "not before the wait");

    ghost_sweep_at(&mut h, t0 + ghost_sweep::GHOST_CONFIRM_AFTER).await;
    assert!(!in_ring(&h, addr), "removed");
    assert_eq!(h_count(&h), before - 1, "slot freed");
    assert!(cm.get_peer_by_addr(addr).is_none(), "no location left");
    assert!(!cm.is_transient(addr), "transient slot freed");
    assert!(
        !tracker.has_live_connection(addr),
        "its transaction was handed to the orphan path"
    );
    assert_eq!(
        disconnects.for_addr(addr),
        vec![format!(
            "{:?}",
            crate::tracing::DisconnectReason::Explicit("no_transport".into())
        )],
        "disconnect logged once"
    );
    assert_eq!(h.mgr.ghost_sweep.removed_total(), 1);
    let removals = ghost_removals();
    assert_eq!(removals.by_sweep, removals_before.by_sweep + 1, "by sweep");
    assert_eq!(removals.total(), removals_before.total() + 1);
    // Other tests in this process move the global totals too.
    assert!(crate::node::ghost_removal_totals().by_sweep > global_before.by_sweep);
}

/// #6666: an entry with a live transport is never touched by the sweep.
#[tokio::test]
async fn the_ghost_sweep_never_touches_an_entry_with_a_transport() {
    let (mut h, disconnects) = ghost_harness("ghost-live").await;
    let addr: SocketAddr = "100.64.66.2:6602".parse().unwrap();
    let peer = key();
    h.dial(addr, &peer).await;
    assert!(in_ring(&h, addr), "premise");
    let t0 = Instant::now();
    for i in 0..4 {
        ghost_sweep_at(&mut h, t0 + ghost_sweep::GHOST_CONFIRM_AFTER * i).await;
    }
    assert!(in_ring(&h, addr));
    assert!(h.mgr.connections.contains_key(&addr));
    assert!(disconnects.for_addr(addr).is_empty());
}

/// #6666: an entry whose dial is in flight (mid-handshake) is never removed,
/// however long the dial runs, and is removed once the dial has ended without
/// a connection and the address has been seen idle twice.
#[tokio::test]
async fn the_ghost_sweep_never_touches_an_entry_whose_dial_is_in_flight() {
    let (mut h, disconnects) = ghost_harness("ghost-mid-handshake").await;
    let addr: SocketAddr = "100.64.66.3:6603".parse().unwrap();
    let peer = add_ghost(&h, addr);
    let mut result = pending_connect_peer(&mut h, PeerKeyLocation::new(peer.clone(), addr)).await;
    assert!(result.try_recv().is_err(), "premise: the dial is pending");
    assert!(
        has_in_flight_dial(&h.state, &addr),
        "premise: the dial is in flight"
    );
    let t0 = Instant::now();
    for i in 0..4 {
        ghost_sweep_at(&mut h, t0 + ghost_sweep::GHOST_CONFIRM_AFTER * i).await;
    }
    assert!(in_ring(&h, addr), "kept while the handshake runs");
    assert!(disconnects.for_addr(addr).is_empty());

    // The dial ends without a connection: the entry is removed.
    h.handshake_event(udp_dial_failed(&peer, addr)).await;
    assert!(!has_in_flight_dial(&h.state, &addr), "the dial ended");
    assert!(!in_ring(&h, addr), "removed once the dial ended");
    assert_eq!(disconnects.for_addr(addr).len(), 1);
}

/// #6666: a pending reservation (a CONNECT expecting this address) blocks
/// removal, and its expiry ends the block.
#[tokio::test]
async fn the_ghost_sweep_never_touches_an_entry_with_a_pending_reservation() {
    let (mut h, _disconnects) = ghost_harness("ghost-reserved").await;
    let addr: SocketAddr = "100.64.66.4:6604".parse().unwrap();
    add_ghost(&h, addr);
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    cm.inject_reservation(
        addr,
        Location::from_address(&addr),
        tokio::time::Instant::now(),
    );
    let t0 = Instant::now();
    for i in 0..4 {
        ghost_sweep_at(&mut h, t0 + ghost_sweep::GHOST_CONFIRM_AFTER * i).await;
    }
    assert!(
        in_ring(&h, addr),
        "kept while a CONNECT holds a reservation"
    );
    cm.release_pending_reservation(addr);
    two_ghost_sweeps(&mut h, t0 + ghost_sweep::GHOST_CONFIRM_AFTER * 5).await;
    assert!(!in_ring(&h, addr), "removed once the reservation is gone");
}

/// #6666: a reservation older than `PENDING_RESERVATION_TTL` (a CONNECT that
/// never released it) does not block removal.
#[tokio::test]
async fn a_stale_reservation_does_not_keep_a_ghost() {
    let (mut h, disconnects) = ghost_harness("ghost-stale-reservation").await;
    let addr: SocketAddr = "100.64.66.14:6614".parse().unwrap();
    add_ghost(&h, addr);
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    let created = tokio::time::Instant::now()
        .checked_sub(Duration::from_secs(61))
        .expect("the clock is past a minute");
    cm.inject_reservation(addr, Location::from_address(&addr), created);
    assert!(
        cm.has_connection_or_pending(addr),
        "premise: the reservation is held"
    );
    assert!(
        !cm.has_fresh_pending_reservation(addr),
        "premise: and stale"
    );
    two_ghost_sweeps(&mut h, Instant::now()).await;
    assert!(!in_ring(&h, addr), "removed despite the stale reservation");
    assert_eq!(disconnects.for_addr(addr).len(), 1);
}

/// #6666: a ghost whose key is bound to a transport at another address that
/// is not in the ring (a promotion of the same peer may be pending) is kept.
/// Once that transport is in the ring, the ghost is a stale copy of a peer
/// that holds its slot elsewhere and is removed, and the live entry and the
/// peer's state are kept.
#[tokio::test]
async fn the_ghost_sweep_keeps_an_entry_whose_key_awaits_promotion_elsewhere() {
    let (mut h, disconnects) = ghost_harness("ghost-key-elsewhere").await;
    let ghost: SocketAddr = "100.64.66.5:6605".parse().unwrap();
    let live: SocketAddr = "100.64.67.5:6605".parse().unwrap();
    let peer = add_ghost(&h, ghost);
    h.dial(live, &peer).await;
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    // The transport at `live` is bound to the key but not in the ring, as
    // before a promotion.
    cm.prune_in_transit_connection(live);
    assert_eq!(
        h.mgr.addr_by_pub_key.get(&peer),
        Some(&live),
        "premise: key bound"
    );
    assert!(!in_ring(&h, live), "premise: not in the ring");
    let t0 = Instant::now();
    for i in 0..4 {
        ghost_sweep_at(&mut h, t0 + ghost_sweep::GHOST_CONFIRM_AFTER * i).await;
    }
    assert!(
        in_ring(&h, ghost),
        "kept while the promotion may be pending"
    );
    assert!(disconnects.for_addr(ghost).is_empty());
}

/// #6666 (L4): the key's transport at another address is in the ring, but
/// that ring entry is recorded under another key. The peer does not hold its
/// slot there, so its promotion may still be pending: the ghost is kept.
#[tokio::test]
async fn the_ghost_sweep_keeps_an_entry_whose_key_is_bound_where_the_ring_holds_another_key() {
    let (mut h, disconnects) = ghost_harness("ghost-key-ring-mismatch").await;
    let ghost: SocketAddr = "100.64.66.29:6629".parse().unwrap();
    let live: SocketAddr = "100.64.67.29:6629".parse().unwrap();
    let peer = add_ghost(&h, ghost);
    h.dial(live, &peer).await;
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    cm.prune_alive_connection(live);
    let stranger = key();
    assert!(cm.add_connection(Location::from_address(&live), live, stranger.clone(), false));
    assert_eq!(
        h.mgr.addr_by_pub_key.get(&peer),
        Some(&live),
        "premise: key bound"
    );
    assert_eq!(
        h.ring_key_at(live).as_ref(),
        Some(&stranger),
        "premise: another key"
    );
    two_ghost_sweeps(&mut h, Instant::now()).await;
    assert!(in_ring(&h, ghost), "kept");
    assert!(disconnects.for_addr(ghost).is_empty());
}

/// #6666: a ghost whose key is bound to a transport that IS in the ring at
/// another address (the peer moved address) holds a second slot for one
/// peer. It is removed; the live entry, its transport and the peer's state
/// are kept.
#[tokio::test]
async fn the_ghost_sweep_removes_a_stale_copy_of_a_peer_in_the_ring_elsewhere() {
    let (mut h, disconnects) = ghost_harness("ghost-key-in-ring").await;
    let ghost: SocketAddr = "100.64.66.15:6615".parse().unwrap();
    let live: SocketAddr = "100.64.67.15:6615".parse().unwrap();
    let peer = add_ghost(&h, ghost);
    h.dial(live, &peer).await;
    assert_eq!(
        h.mgr.addr_by_pub_key.get(&peer),
        Some(&live),
        "premise: key bound"
    );
    assert!(in_ring(&h, live), "premise: in the ring");
    two_ghost_sweeps(&mut h, Instant::now()).await;
    assert!(!in_ring(&h, ghost), "the stale copy is removed");
    assert_eq!(disconnects.for_addr(ghost).len(), 1);
    assert_eq!(h.ring_key_at(live).as_ref(), Some(&peer), "live entry kept");
    assert!(h.mgr.connections.contains_key(&live), "transport kept");
    assert_eq!(h.mgr.addr_by_pub_key.get(&peer), Some(&live), "key kept");
    assert!(disconnects.for_addr(live).is_empty());
}

/// #6666: removing a ghost acts on its own address only. A live neighbour in
/// the same /24 (one location) keeps its entry, transport and transactions.
#[tokio::test]
async fn removing_a_ghost_leaves_a_neighbour_in_the_same_24_alone() {
    let (mut h, disconnects) = ghost_harness("ghost-same-24").await;
    let live: SocketAddr = "100.64.66.10:6606".parse().unwrap();
    let ghost: SocketAddr = "100.64.66.200:6607".parse().unwrap();
    assert_eq!(
        Location::from_address(&live),
        Location::from_address(&ghost),
        "premise: one location"
    );
    let live_key = key();
    h.dial(live, &live_key).await;
    add_ghost(&h, ghost);
    let tracker = h.mgr.bridge.op_manager.ring.live_tx_tracker.clone();
    tracker.add_transaction(live, Transaction::new::<ConnectMsg>());

    two_ghost_sweeps(&mut h, Instant::now()).await;
    assert!(!in_ring(&h, ghost), "the ghost is removed");
    assert_eq!(
        h.ring_key_at(live).as_ref(),
        Some(&live_key),
        "neighbour kept"
    );
    assert!(h.mgr.connections.contains_key(&live));
    assert!(tracker.has_live_connection(live), "neighbour's tx kept");
    assert!(disconnects.for_addr(live).is_empty());
    assert_eq!(disconnects.for_addr(ghost).len(), 1);
}

/// #6666: a native dial to a ghost fails and its UDP fallback is owed. The
/// ghost is not removed, and its tracked transaction is not orphaned, while
/// the fallback is owed or in flight. On main the failure dropped the entry
/// at once with the bare in-transit prune: no disconnect event, the
/// transaction left tracked.
#[tokio::test]
async fn a_ghost_is_kept_while_its_native_dials_udp_fallback_is_owed() {
    let (mut h, disconnects) = ghost_harness("ghost-fallback-owed").await;
    let addr: SocketAddr = "100.64.66.8:6608".parse().unwrap();
    let peer = add_ghost(&h, addr);
    let tracker = h.mgr.bridge.op_manager.ring.live_tx_tracker.clone();
    tracker.add_transaction(addr, Transaction::new::<ConnectMsg>());

    // Taken before the handler stamps the failure, so `t0 + FALLBACK_OWED_FOR`
    // is no later than the end of the owed window.
    let t0 = Instant::now();
    h.handshake_event(native_dial_failed(&peer, addr)).await;
    assert!(in_ring(&h, addr), "the native failure does not remove it");
    // Sweeps inside the owed window.
    ghost_sweep_at(&mut h, t0).await;
    ghost_sweep_at(
        &mut h,
        t0 + ghost_sweep::FALLBACK_OWED_FOR - Duration::from_secs(1),
    )
    .await;
    assert!(in_ring(&h, addr), "kept while the fallback is owed");
    // The fallback is issued and runs past the window.
    let mut result = pending_connect_peer(&mut h, PeerKeyLocation::new(peer.clone(), addr)).await;
    assert!(
        result.try_recv().is_err(),
        "premise: the fallback is in flight"
    );
    for i in 1..4 {
        ghost_sweep_at(&mut h, t0 + ghost_sweep::GHOST_CONFIRM_AFTER * i).await;
    }
    assert!(in_ring(&h, addr), "kept while the fallback runs");
    assert!(
        tracker.has_live_connection(addr),
        "transaction not orphaned"
    );
    assert!(disconnects.for_addr(addr).is_empty());
}

/// #6666: a native dial to a ghost failed and its fallback was never issued.
/// The sweep removes the ghost, completely, once the owed window has passed.
#[tokio::test]
async fn a_ghost_whose_fallback_is_never_issued_is_removed_by_the_sweep() {
    let (mut h, disconnects) = ghost_harness("ghost-fallback-never").await;
    let addr: SocketAddr = "100.64.66.9:6609".parse().unwrap();
    let peer = add_ghost(&h, addr);
    h.handshake_event(native_dial_failed(&peer, addr)).await;
    // Taken after the handler stamped the failure, so the owed window has
    // ended by `t0 + FALLBACK_OWED_FOR`.
    let t0 = Instant::now();
    assert!(in_ring(&h, addr));
    two_ghost_sweeps(&mut h, t0 + ghost_sweep::FALLBACK_OWED_FOR).await;
    assert!(!in_ring(&h, addr), "removed after the window");
    assert_eq!(
        disconnects.for_addr(addr).len(),
        1,
        "with a disconnect event"
    );
}

/// #6666: a UDP dial to a ghost fails. The ghost is removed at once, as on
/// main, but through the full cleanup: on main the bare in-transit prune
/// logged no disconnect and left its transaction tracked.
#[tokio::test]
async fn a_failed_udp_dial_removes_a_ghost_through_the_full_prune() {
    let _scope = crate::node::network_status::ScopedStatus::new();
    crate::node::network_status::init(31337, Default::default(), "test".to_string());
    let (mut h, disconnects) = ghost_harness("ghost-udp-failed").await;
    let addr: SocketAddr = "100.64.66.11:6611".parse().unwrap();
    let peer = add_ghost(&h, addr);
    let tracker = h.mgr.bridge.op_manager.ring.live_tx_tracker.clone();
    tracker.add_transaction(addr, Transaction::new::<ConnectMsg>());

    h.handshake_event(udp_dial_failed(&peer, addr)).await;
    assert!(!in_ring(&h, addr), "removed at once");
    assert_eq!(disconnects.for_addr(addr).len(), 1, "disconnect logged");
    assert!(!tracker.has_live_connection(addr), "transaction orphaned");
    assert!(
        h.state.peer_backoff.is_in_backoff(addr),
        "failure still recorded"
    );
}

/// #6666: a native dial to a ghost fails, then its UDP fallback fails too.
/// The UDP failure is the fallback that was owed, so nothing is owed any more
/// and the ghost is removed at once, through the full prune.
#[tokio::test]
async fn a_failed_udp_fallback_removes_its_ghost_at_once() {
    let _scope = crate::node::network_status::ScopedStatus::new();
    crate::node::network_status::init(31337, Default::default(), "test".to_string());
    let (mut h, disconnects) = ghost_harness("ghost-udp-failed-owed").await;
    let addr: SocketAddr = "100.64.66.12:6612".parse().unwrap();
    let peer = add_ghost(&h, addr);
    h.handshake_event(native_dial_failed(&peer, addr)).await;
    assert!(
        in_ring(&h, addr),
        "premise: kept while the fallback is owed"
    );
    let before = ghost_removals();
    let global_before = crate::node::ghost_removal_totals();
    h.handshake_event(udp_dial_failed(&peer, addr)).await;
    assert!(!in_ring(&h, addr), "removed when the fallback failed");
    assert_eq!(disconnects.for_addr(addr).len(), 1);
    let after = ghost_removals();
    assert_eq!(after.after_dial_failed, before.after_dial_failed + 1);
    assert_eq!(after.total(), before.total() + 1);
    assert!(
        crate::node::ghost_removal_totals().after_dial_failed > global_before.after_dial_failed
    );
}

/// #6666 (M1): a native dial to a ghost fails while a UDP dial beside it is
/// still running. The connect op's own UDP fallback is owed all the same, so
/// when the beside dial then fails, the ghost is kept for the fallback, and
/// the sweep removes it once the owed window has passed.
#[tokio::test]
async fn a_failed_beside_udp_dial_keeps_a_ghost_whose_fallback_is_owed() {
    let _scope = crate::node::network_status::ScopedStatus::new();
    crate::node::network_status::init(31337, Default::default(), "test".to_string());
    let (mut h, disconnects) = ghost_harness("ghost-beside-owed").await;
    let addr: SocketAddr = "100.64.66.16:6616".parse().unwrap();
    let key = add_ghost(&h, addr);
    let peer = PeerKeyLocation::new(key, addr);
    let tracker = h.mgr.bridge.op_manager.ring.live_tx_tracker.clone();
    tracker.add_transaction(addr, Transaction::new::<ConnectMsg>());
    let _native = pending_connect_peer_over(
        &mut h,
        peer.clone(),
        crate::operations::connect::native::DialTransport::native_now(),
    )
    .await;
    let _udp = pending_connect_peer_over(
        &mut h,
        peer.clone(),
        crate::operations::connect::native::DialTransport::Udp,
    )
    .await;
    assert!(
        h.state.udp_beside_native.contains_key(&addr),
        "premise: the UDP dial is beside the native one"
    );
    let t0 = Instant::now();
    h.handshake_event(beside::failed(&peer, true)).await;
    assert!(in_ring(&h, addr), "the native failure does not remove it");
    h.handshake_event(beside::failed(&peer, false)).await;
    assert!(
        !has_in_flight_dial(&h.state, &addr),
        "premise: both dials ended"
    );
    assert!(
        in_ring(&h, addr),
        "kept: the connect op's fallback is still owed"
    );
    assert!(
        tracker.has_live_connection(addr),
        "transaction not orphaned"
    );
    assert!(disconnects.for_addr(addr).is_empty());
    ghost_sweep_at(&mut h, t0).await;
    ghost_sweep_at(
        &mut h,
        t0 + ghost_sweep::FALLBACK_OWED_FOR - Duration::from_secs(1),
    )
    .await;
    assert!(in_ring(&h, addr), "kept inside the owed window");
    let after = Instant::now();
    two_ghost_sweeps(&mut h, after + ghost_sweep::FALLBACK_OWED_FOR).await;
    assert!(!in_ring(&h, addr), "removed by the sweep after the window");
    assert_eq!(disconnects.for_addr(addr).len(), 1);
}

/// #6666: the event loop runs the ghost sweep on its stats tick, inline on
/// the event-loop task (no spawned task, so nothing to register with the
/// background-task monitor): the sweep reads the loop's own dial state.
#[test]
fn the_event_loop_runs_the_ghost_sweep_on_the_stats_tick() {
    const SOURCE: &str = include_str!("../../p2p_protoc.rs");
    let signature = "async fn run_event_listener_with_transport(";
    let start = SOURCE.find(signature).expect("event-loop function renamed");
    let tests_at = SOURCE
        .find("\n#[cfg(test)]\npub(crate) mod tests")
        .expect("tests");
    let body = &SOURCE[start..tests_at];
    let tick = body
        .find("if last_stats_log.elapsed() > STATS_LOG_INTERVAL {")
        .expect("stats tick");
    let call = "ctx.sweep_ghost_ring_entries(&mut state, last_stats_log)";
    let at = body[tick..]
        .match_indices(call)
        .map(|(i, _)| tick + i)
        .find(|i| {
            let line_start = body[..*i].rfind('\n').map_or(0, |n| n + 1);
            body[line_start..*i].trim().is_empty()
        })
        .expect("the stats tick calls the ghost sweep at statement position");
    let tick_end = body[tick..]
        .find("} else if zombie_sweep_state.slice_due(")
        .map(|i| tick + i)
        .expect("end of the stats tick");
    assert!(at < tick_end, "the ghost sweep runs inside the stats tick");
    assert!(
        !body[tick..tick_end].contains("GlobalExecutor::spawn"),
        "the ghost sweep runs inline, not in a spawned task"
    );
}

/// #6666: a ghost the sweep has already seen once fails a native dial. The
/// failure restarts its wait, so the next sweep (GHOST_CONFIRM_AFTER after
/// the first sighting, after the owed window has passed) keeps it: a sighting
/// from before a dial says nothing about what that dial left behind.
#[tokio::test]
async fn a_native_dial_failure_restarts_a_ghosts_wait() {
    let (mut h, disconnects) = ghost_harness("ghost-seen-then-native").await;
    let addr: SocketAddr = "100.64.66.13:6613".parse().unwrap();
    let peer = add_ghost(&h, addr);
    let t0 = Instant::now();
    ghost_sweep_at(&mut h, t0).await;
    h.handshake_event(native_dial_failed(&peer, addr)).await;
    ghost_sweep_at(&mut h, t0 + ghost_sweep::GHOST_CONFIRM_AFTER).await;
    assert!(in_ring(&h, addr), "kept: the failure restarted its wait");
    assert!(disconnects.for_addr(addr).is_empty());
    ghost_sweep_at(&mut h, t0 + ghost_sweep::GHOST_CONFIRM_AFTER * 2).await;
    assert!(!in_ring(&h, addr), "removed at the following sweep");
}

/// #6666: `remove_ghost` re-reads the ring by exact address: an address that
/// is no longer in the ring (an earlier removal's awaits ran, or a neighbour
/// shares its location) is not pruned and logs no disconnect.
#[tokio::test]
async fn remove_ghost_does_nothing_for_an_address_not_in_the_ring() {
    let (mut h, disconnects) = ghost_harness("ghost-not-in-ring").await;
    let ghost: SocketAddr = "100.64.66.17:6617".parse().unwrap();
    let neighbour: SocketAddr = "100.64.66.18:6618".parse().unwrap();
    add_ghost(&h, neighbour);
    assert!(!in_ring(&h, ghost), "premise");
    let before = h_count(&h);
    assert!(
        !h.mgr
            .remove_ghost(
                &mut h.state,
                false,
                ghost,
                ghost_sweep::GhostCause::Sweep,
                Instant::now(),
            )
            .await
    );
    assert_eq!(h_count(&h), before);
    assert!(in_ring(&h, neighbour), "the /24 neighbour is untouched");
    assert!(disconnects.for_addr(ghost).is_empty());
    assert!(disconnects.for_addr(neighbour).is_empty());
}

/// #6666: one sweep removes at most `MAX_GHOST_REMOVALS_PER_SWEEP`; the rest
/// go at the next one.
#[tokio::test]
async fn one_sweep_removes_at_most_the_cap_and_the_next_takes_the_rest() {
    let (mut h, disconnects) = ghost_harness_with(
        "ghost-cap",
        |config| {
            config.min_number_conn = Some(1);
            config.max_number_conn = Some(64);
        },
        true,
    )
    .await;
    let addrs: Vec<SocketAddr> = (0..21u16)
        .map(|i| SocketAddr::from(([100, 64, 68, i as u8 + 1], 6700 + i)))
        .collect();
    for addr in &addrs {
        add_ghost(&h, *addr);
    }
    let gone = |h: &Harness| addrs.iter().filter(|a| !in_ring(h, **a)).count();
    let t0 = Instant::now();
    ghost_sweep_at(&mut h, t0).await;
    assert_eq!(gone(&h), 0);
    ghost_sweep_at(&mut h, t0 + ghost_sweep::GHOST_CONFIRM_AFTER).await;
    assert_eq!(gone(&h), ghost_sweep::MAX_GHOST_REMOVALS_PER_SWEEP);
    ghost_sweep_at(&mut h, t0 + ghost_sweep::GHOST_CONFIRM_AFTER * 2).await;
    assert_eq!(gone(&h), 21, "the next sweep takes the rest");
    for addr in &addrs {
        assert_eq!(disconnects.for_addr(*addr).len(), 1, "{addr}");
    }
}

/// #6666: an entry marked preseeded by the simulation harness is never
/// removed: its transport is made on first use.
#[tokio::test]
async fn the_ghost_sweep_leaves_a_preseeded_entry() {
    let (mut h, disconnects) = ghost_harness("ghost-preseeded").await;
    let addr: SocketAddr = "100.64.66.19:6619".parse().unwrap();
    add_ghost(&h, addr);
    h.mgr
        .bridge
        .op_manager
        .ring
        .connection_manager
        .mark_preseeded(addr);
    let t0 = Instant::now();
    for i in 0..4 {
        ghost_sweep_at(&mut h, t0 + ghost_sweep::GHOST_CONFIRM_AFTER * i).await;
    }
    assert!(in_ring(&h, addr));
    assert!(disconnects.for_addr(addr).is_empty());
}

/// A harness whose ring is full (`max_connections` 2) with a ghost at
/// `ghost` under `ghost_key` and one other entry.
async fn ghost_at_cap(
    id: &str,
    ghost: SocketAddr,
) -> (Harness, DisconnectRecorder, TransportPublicKey) {
    let (h, disconnects) = ghost_harness_with(
        id,
        |config| {
            config.min_number_conn = Some(1);
            config.max_number_conn = Some(2);
        },
        true,
    )
    .await;
    let ghost_key = add_ghost(&h, ghost);
    add_ghost(&h, "100.64.69.1:6901".parse().unwrap());
    let cm = &h.mgr.bridge.op_manager.ring.connection_manager;
    assert_eq!(cm.connection_count(), 2, "premise: at the cap");
    assert!(
        cm.refuses_connection_at_cap(Location::from_address(&ghost)),
        "premise: the cap refuses a new slot"
    );
    (h, disconnects, ghost_key)
}

/// Ghost removals on this thread, by cause.
fn ghost_removals() -> crate::node::GhostRemovalTotals {
    crate::node::ghost_ring_entries_removed_this_thread()
}

/// #6666: at `max_connections`, the same peer connecting again at its
/// ghost's address is promoted as a net-zero relocation, as on main: no
/// disconnect event, its tracked transaction stays, and no ghost removal is
/// counted (only `same_key_relocated`). On main-with-the-sweep the ghost
/// counted at the promotion gate, so the working connection was closed.
#[tokio::test]
async fn at_the_cap_a_connection_to_a_ghosts_address_replaces_it() {
    let ghost: SocketAddr = "100.64.66.20:6620".parse().unwrap();
    let (mut h, disconnects, ghost_key) = ghost_at_cap("ghost-cap-revive", ghost).await;
    let tracker = h.mgr.bridge.op_manager.ring.live_tx_tracker.clone();
    tracker.add_transaction(ghost, Transaction::new::<ConnectMsg>());
    let before = ghost_removals();
    h.handshake_event(
        Arrival::OutboundUdp.event(&PeerKeyLocation::new(ghost_key.clone(), ghost), false),
    )
    .await;
    assert!(
        h.mgr.connections.contains_key(&ghost),
        "the connection is kept"
    );
    assert_eq!(
        h.ring_key_at(ghost).as_ref(),
        Some(&ghost_key),
        "in the ring"
    );
    assert_eq!(h_count(&h), 2, "no slot added");
    assert!(disconnects.for_addr(ghost).is_empty());
    assert!(
        tracker.has_live_connection(ghost),
        "its transaction is kept"
    );
    let after = ghost_removals();
    assert_eq!(
        after.total(),
        before.total(),
        "not counted as a ghost removal"
    );
    assert_eq!(
        after.same_key_relocated,
        before.same_key_relocated + 1,
        "same-key relocation over a ghost is counted (#6686 item 4)"
    );
}

/// #6666 (round 2, M1): at `max_connections`, a DIFFERENT peer connecting at
/// a ghost's address replaces the ghost through the full prune: the ghost's
/// disconnect is logged, its transactions are orphaned, its neighbour state
/// is forgotten and the removal is counted. The node does not go over the
/// cap. With the round-1 cap exemption, `add_connection`'s relocation
/// dropped the ghost with none of that cleanup.
#[tokio::test]
async fn at_the_cap_another_peer_at_a_ghosts_address_replaces_it_through_the_full_prune() {
    let ghost: SocketAddr = "100.64.66.21:6621".parse().unwrap();
    let (mut h, disconnects, ghost_key) = ghost_at_cap("ghost-cap-other", ghost).await;
    let tracker = h.mgr.bridge.op_manager.ring.live_tx_tracker.clone();
    let ghosts_tx = Transaction::new::<ConnectMsg>();
    tracker.add_transaction(ghost, ghosts_tx);
    let hosted = seed_neighbour_hosting(&h, &ghost_key);
    let before = ghost_removals();
    let other = key();
    assert_ne!(other, ghost_key);
    h.handshake_event(
        Arrival::OutboundUdp.event(&PeerKeyLocation::new(other.clone(), ghost), false),
    )
    .await;
    assert!(
        h.mgr.connections.contains_key(&ghost),
        "the connection is kept"
    );
    assert_eq!(
        h.ring_key_at(ghost).as_ref(),
        Some(&other),
        "it took the slot"
    );
    assert_eq!(h_count(&h), 2, "not over the cap");
    assert_eq!(
        disconnects.for_addr(ghost),
        vec![format!(
            "{:?}",
            crate::tracing::DisconnectReason::Explicit("no_transport".into())
        )],
        "the ghost's disconnect is logged"
    );
    assert!(
        !tracker
            .prune_transactions_from_peer(ghost)
            .contains(&ghosts_tx),
        "the ghost's transaction is orphaned"
    );
    assert!(
        !neighbour_hosts(&h, &ghost_key, &hosted),
        "the ghost's neighbour state is forgotten"
    );
    let after = ghost_removals();
    assert_eq!(after.on_replace, before.on_replace + 1, "counted");
    assert_eq!(after.total(), before.total() + 1);
}

/// #6666: a different peer's connection replacing a ghost orphans every
/// transaction tracked at the address, including its own dial's: the tracker
/// cannot tell them from the ghost's, and an orphaned driver retries.
#[tokio::test]
async fn replacing_a_ghost_orphans_every_transaction_at_its_address() {
    let ghost: SocketAddr = "100.64.66.23:6623".parse().unwrap();
    let (mut h, _disconnects, _ghost_key) = ghost_at_cap("ghost-cap-own-tx", ghost).await;
    let tracker = h.mgr.bridge.op_manager.ring.live_tx_tracker.clone();
    let ghosts_tx = Transaction::new::<ConnectMsg>();
    tracker.add_transaction(ghost, ghosts_tx);
    let other = key();
    let pkl = PeerKeyLocation::new(other.clone(), ghost);
    let _result = pending_connect_peer(&mut h, pkl.clone()).await;
    let own_txs = h
        .state
        .awaiting_connection_txs
        .get(&ghost)
        .cloned()
        .unwrap_or_default();
    assert!(!own_txs.is_empty(), "premise: the dial's transaction waits");
    for tx in &own_txs {
        tracker.add_transaction(ghost, *tx);
    }
    h.handshake_event(Arrival::OutboundUdp.event(&pkl, false))
        .await;
    assert_eq!(h.ring_key_at(ghost).as_ref(), Some(&other), "promoted");
    let still = tracker.prune_transactions_from_peer(ghost);
    assert!(!still.contains(&ghosts_tx), "the ghost's is orphaned");
    for tx in &own_txs {
        assert!(!still.contains(tx), "the dial's is orphaned too");
    }
}

/// #6666 (round 3): a different peer at a ghost's address, refused at the
/// cap even after the ghost is removed. The ghost's removal stands (its
/// disconnect is logged once and its transaction orphaned), and the arriving
/// connection is dropped without entering the ring.
#[tokio::test]
async fn a_promotion_refused_after_replacing_a_ghost_keeps_the_ghosts_cleanup() {
    let ghost: SocketAddr = "100.64.66.30:6630".parse().unwrap();
    let (mut h, disconnects, _ghost_key) = ghost_at_cap("ghost-cap-refused", ghost).await;
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    // A third entry past the cap, so the ring stays full without the ghost.
    let extra: SocketAddr = "100.64.69.4:6904".parse().unwrap();
    cm.insert_raw_connection_for_test(
        Location::from_address(&extra),
        PeerKeyLocation::new(key(), extra),
    );
    let tracker = h.mgr.bridge.op_manager.ring.live_tx_tracker.clone();
    let ghosts_tx = Transaction::new::<ConnectMsg>();
    tracker.add_transaction(ghost, ghosts_tx);
    h.handshake_event(Arrival::OutboundUdp.event(&PeerKeyLocation::new(key(), ghost), false))
        .await;
    assert!(
        !in_ring(&h, ghost),
        "the arriving connection is not promoted"
    );
    assert!(
        !h.mgr.connections.contains_key(&ghost),
        "the arriving connection is dropped"
    );
    assert_eq!(h_count(&h), 2, "the ghost's slot is freed");
    assert_eq!(
        disconnects.for_addr(ghost).len(),
        1,
        "the ghost's disconnect is logged once"
    );
    assert!(
        !tracker
            .prune_transactions_from_peer(ghost)
            .contains(&ghosts_tx),
        "the ghost's transaction is orphaned"
    );
}

/// #6666 (round 3, M1): the same peer reconnecting at its ghost's address
/// while the ring is over the cap. The promotion is a net-zero relocation,
/// so it is not refused, and the entry is never dropped without its
/// disconnect cleanup. With round 2's drop-before-check, the entry was
/// dropped, the promotion then refused, and the refusal's prune found no
/// entry: no disconnect event, no unready broadcast.
#[tokio::test]
async fn over_the_cap_the_same_peer_at_its_ghosts_address_is_relocated_not_refused() {
    let ghost: SocketAddr = "100.64.66.32:6632".parse().unwrap();
    let (mut h, disconnects, ghost_key) = ghost_at_cap("ghost-over-cap-same", ghost).await;
    let extra: SocketAddr = "100.64.69.6:6906".parse().unwrap();
    h.mgr
        .bridge
        .op_manager
        .ring
        .connection_manager
        .insert_raw_connection_for_test(
            Location::from_address(&extra),
            PeerKeyLocation::new(key(), extra),
        );
    assert_eq!(h_count(&h), 3, "premise: over the cap");
    h.handshake_event(
        Arrival::OutboundUdp.event(&PeerKeyLocation::new(ghost_key.clone(), ghost), false),
    )
    .await;
    assert!(h.mgr.connections.contains_key(&ghost), "not refused");
    assert_eq!(
        h.ring_key_at(ghost).as_ref(),
        Some(&ghost_key),
        "in the ring"
    );
    assert_eq!(h_count(&h), 3, "no slot added or lost");
    assert!(disconnects.for_addr(ghost).is_empty());
}

/// #6666 (round 3) & #6686 (item 9): the same peer reconnecting at its
/// ghost's address with the entry's location mapping lost, at the cap.
/// `add_connection_detailed` falls back to scanning `connections_by_location`,
/// relocates the entry net-zero, repairs `location_for_peer`, marks the
/// arriving `ConnectionEntry` promoted, and delivers `SetPeerIdentity`.
#[tokio::test]
async fn at_the_cap_the_same_peer_with_no_location_mapping_is_promoted() {
    let ghost: SocketAddr = "100.64.66.31:6631".parse().unwrap();
    let (mut h, disconnects) = ghost_harness_with(
        "ghost-cap-same-unmapped",
        |config| {
            config.min_number_conn = Some(1);
            config.max_number_conn = Some(2);
        },
        true,
    )
    .await;
    let ghost_key = key();
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    cm.insert_raw_connection_for_test(
        Location::from_address(&ghost),
        PeerKeyLocation::new(ghost_key.clone(), ghost),
    );
    add_ghost(&h, "100.64.69.5:6905".parse().unwrap());
    assert!(
        cm.get_configured_location_for_peer(ghost).is_none(),
        "premise"
    );
    assert_eq!(cm.connection_count(), 2, "premise: at the cap");
    h.handshake_event(
        Arrival::OutboundUdp.event(&PeerKeyLocation::new(ghost_key.clone(), ghost), false),
    )
    .await;
    assert!(h.mgr.connections.contains_key(&ghost), "kept");
    assert!(
        h.mgr.connections[&ghost].promoted,
        "arriving transport entry must be marked promoted"
    );
    assert!(
        cm.get_configured_location_for_peer(ghost).is_some(),
        "location_for_peer mapping must be repaired"
    );
    assert_eq!(h.ring_key_at(ghost).as_ref(), Some(&ghost_key), "promoted");
    assert_eq!(h_count(&h), 2, "one slot");
    assert!(disconnects.for_addr(ghost).is_empty());
    assert_eq!(
        h.transport_keys(ghost).await,
        vec![ghost_key],
        "SetPeerIdentity must be delivered to the relocated transport"
    );
}

/// #6666 (round 2, M2): a ghost whose location mapping was lost (the
/// no-mapping branch of `ConnectionManager::prune_connection`) at
/// `max_connections`: a connection at its address is promoted cleanly. With
/// the round-1 cap exemption the gate was bypassed and `add_connection`,
/// finding no mapping to relocate, refused it, leaving a transport that was
/// neither promoted nor dropped beside the ghost, which then blocked both
/// sweeps for good.
#[tokio::test]
async fn at_the_cap_a_connection_to_a_ghost_with_no_location_mapping_is_promoted() {
    let ghost: SocketAddr = "100.64.66.24:6624".parse().unwrap();
    let (mut h, disconnects) = ghost_harness_with(
        "ghost-cap-unmapped",
        |config| {
            config.min_number_conn = Some(1);
            config.max_number_conn = Some(2);
        },
        true,
    )
    .await;
    let ghost_key = key();
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    cm.insert_raw_connection_for_test(
        Location::from_address(&ghost),
        PeerKeyLocation::new(ghost_key.clone(), ghost),
    );
    add_ghost(&h, "100.64.69.2:6902".parse().unwrap());
    assert!(cm.is_in_ring(ghost), "premise: in the ring");
    assert!(
        cm.get_configured_location_for_peer(ghost).is_none(),
        "premise: no location mapping"
    );
    assert_eq!(cm.connection_count(), 2, "premise: at the cap");
    let other = key();
    h.handshake_event(
        Arrival::OutboundUdp.event(&PeerKeyLocation::new(other.clone(), ghost), false),
    )
    .await;
    assert!(
        h.mgr.connections.contains_key(&ghost),
        "the connection is kept"
    );
    assert_eq!(
        h.ring_key_at(ghost).as_ref(),
        Some(&other),
        "promoted in the ghost's place"
    );
    assert_eq!(h_count(&h), 2, "not over the cap");
    assert_eq!(
        disconnects.for_addr(ghost).len(),
        1,
        "the ghost's disconnect"
    );
}

/// #6666: at `max_connections`, the dial pre-flight check lets a dial to a
/// ghost's address go ahead: it can only be promoted after replacing the
/// ghost. An address in the ring that has a transport is not exempt.
#[tokio::test]
async fn at_the_cap_a_dial_to_a_ghosts_address_is_not_refused() {
    let ghost: SocketAddr = "100.64.66.22:6622".parse().unwrap();
    let (mut h, _disconnects, ghost_key) = ghost_at_cap("ghost-cap-dial", ghost).await;
    let mut result = pending_connect_peer(&mut h, PeerKeyLocation::new(ghost_key, ghost)).await;
    assert!(result.try_recv().is_err(), "the dial is not refused");
    assert!(
        has_in_flight_dial(&h.state, &ghost),
        "the dial is in flight"
    );
    // Control: an address the ring does not hold is still refused.
    let fresh: SocketAddr = "100.64.70.1:7001".parse().unwrap();
    let mut refused = pending_connect_peer(&mut h, PeerKeyLocation::new(key(), fresh)).await;
    assert!(
        matches!(refused.try_recv(), Ok(Err(_))),
        "a new address is refused at the cap"
    );
}

/// #6666: at `max_connections`, a dial to an address in the ring that has
/// a transport is not let through as if it were a ghost's. Today the
/// existing-connection branch of `handle_connect_peer` answers it before
/// the pre-flight check is reached, so the pre-flight's own
/// `!connections.contains_key` term is a second guard this test cannot
/// isolate; it pins the observable outcome.
#[tokio::test]
async fn at_the_cap_a_dial_to_an_address_with_a_transport_is_not_treated_as_a_ghost() {
    let (mut h, _disconnects) = ghost_harness_with(
        "ghost-cap-live",
        |config| {
            config.min_number_conn = Some(1);
            config.max_number_conn = Some(2);
        },
        true,
    )
    .await;
    let live: SocketAddr = "100.64.66.25:6625".parse().unwrap();
    let live_key = key();
    h.dial(live, &live_key).await;
    add_ghost(&h, "100.64.69.3:6903".parse().unwrap());
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    assert!(cm.is_in_ring(live), "premise: in the ring");
    assert!(
        h.mgr.connections.contains_key(&live),
        "premise: a transport"
    );
    assert!(
        cm.refuses_connection_at_cap(Location::from_address(&live)),
        "premise: at the cap"
    );
    // A fresh key at the live address, so the dial is not short-circuited
    // as a reuse of the open connection by key.
    let mut refused = pending_connect_peer(&mut h, PeerKeyLocation::new(key(), live)).await;
    assert!(
        matches!(refused.try_recv(), Ok(Err(_))),
        "an address with a transport is not exempt"
    );
}

/// #6666: a preseed mark belongs to the entry it was set on: pruning the
/// entry clears it, so a later ghost at the same address is collected.
#[tokio::test]
async fn pruning_a_preseeded_entry_clears_its_mark() {
    let (h, _disconnects) = ghost_harness("ghost-preseed-cleared").await;
    let addr: SocketAddr = "100.64.66.26:6626".parse().unwrap();
    add_ghost(&h, addr);
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    cm.mark_preseeded(addr);
    cm.prune_alive_connection(addr);
    assert!(!cm.is_preseeded(addr), "the mark went with the entry");
}

/// #6666: a preseeded entry elsewhere does not shield a real ghost: the
/// sweep removes the ghost and keeps the preseeded entry.
#[tokio::test]
async fn the_ghost_sweep_removes_a_real_ghost_beside_a_preseeded_entry() {
    let (mut h, disconnects) = ghost_harness("ghost-beside-preseeded").await;
    let preseeded: SocketAddr = "100.64.66.27:6627".parse().unwrap();
    let ghost: SocketAddr = "100.64.66.28:6628".parse().unwrap();
    add_ghost(&h, preseeded);
    h.mgr
        .bridge
        .op_manager
        .ring
        .connection_manager
        .mark_preseeded(preseeded);
    add_ghost(&h, ghost);
    two_ghost_sweeps(&mut h, Instant::now()).await;
    assert!(!in_ring(&h, ghost), "the ghost is removed");
    assert_eq!(disconnects.for_addr(ghost).len(), 1);
    assert!(in_ring(&h, preseeded), "the preseeded entry is kept");
    assert!(disconnects.for_addr(preseeded).is_empty());
}

/// #6666 & #6686 (item 4): the router snapshot's ghost fields come from the
/// by-cause totals: `removed_total` is the sum of the three removal causes,
/// each individual cause is exposed, and `same_key_relocated` is reported
/// separately without inflating `removed_total`.
#[test]
fn the_router_snapshot_reports_ghost_totals_by_cause() {
    let totals = crate::node::GhostRemovalTotals {
        by_sweep: 3,
        after_dial_failed: 5,
        on_replace: 7,
        same_key_relocated: 11,
    };
    let mut snapshot = crate::router::Router::new(&[]).snapshot();
    totals.fill_router_snapshot(&mut snapshot);
    assert_eq!(snapshot.ghost_ring_entries_removed_total, Some(15));
    assert_eq!(snapshot.ghost_ring_entries_removed_by_sweep_total, Some(3));
    assert_eq!(
        snapshot.ghost_ring_entries_removed_after_dial_failed_total,
        Some(5)
    );
    assert_eq!(
        snapshot.ghost_ring_entries_removed_on_replace_total,
        Some(7)
    );
    assert_eq!(
        snapshot.ghost_ring_entries_same_key_relocated_total,
        Some(11)
    );
    let ring_src = include_str!("../../../../ring.rs");
    assert!(
        ring_src
            .contains("crate::node::ghost_removal_totals().fill_router_snapshot(&mut snapshot);"),
        "ring.rs fills the snapshot's ghost fields from the totals"
    );
}

/// #5947: local transport connect-queue saturation (`ConnectQueueFull`)
/// releases pending-connect bookkeeping and fails awaiting callbacks, without
/// penalizing the remote peer with backoff, failed-address marks, gateway
/// failure diagnostics, or immediate ghost eviction (consistent with
/// `handshake_commands.try_send` full).
#[tokio::test]
async fn connect_queue_full_releases_bookkeeping_without_penalizing_peer() {
    use crate::operations::connect::native::DialTransport;
    let _scope = crate::node::network_status::ScopedStatus::new();
    crate::node::network_status::init(31337, Default::default(), "test".to_string());
    let (mut h, disconnects) = ghost_harness("connect-queue-full-no-penalty").await;
    let addr: SocketAddr = "100.64.66.99:6699".parse().unwrap();
    add_ghost(&h, addr);
    // Mark a UDP fallback as owed (as after a failed native dial): local
    // connect-queue saturation never ran a dial on the wire, so the owed
    // fallback must survive `OutboundFailed`.
    let now = Instant::now();
    h.mgr.ghost_sweep.owe_fallback(addr, now);

    let (cb_tx, mut cb_rx) = tokio::sync::mpsc::channel(1);
    let tx = Transaction::new::<ConnectMsg>();
    h.state
        .awaiting_connection
        .entry(addr)
        .or_default()
        .push(Box::new(cb_tx));
    h.state
        .awaiting_connection_txs
        .entry(addr)
        .or_default()
        .push(tx);

    h.handshake_event(HandshakeEvent::OutboundFailed {
        transaction: tx,
        peer: PeerKeyLocation::new(key(), addr),
        error: ConnectionError::ConnectQueueFull(addr),
        transient: false,
        transport: DialTransport::Udp,
        native_outcome: None,
        origin: crate::transport::NatAttemptOrigin::ConnectJoiner,
    })
    .await;

    // Pending-connect bookkeeping is cleared and awaiting callers are notified.
    assert!(
        !h.state.awaiting_connection.contains_key(&addr),
        "awaiting_connection must be cleared"
    );
    assert!(
        !h.state.awaiting_connection_txs.contains_key(&addr),
        "awaiting_connection_txs must be cleared"
    );
    assert_eq!(
        cb_rx.try_recv().ok(),
        Some(Err(None)),
        "awaiting callback must be notified of the failed attempt"
    );

    // Local contention must NOT penalize the remote peer, record gateway
    // failure diagnostics, clear an owed fallback, or evict its ghost.
    assert!(
        !h.state.peer_backoff.is_in_backoff(addr),
        "local queue full must not record peer backoff"
    );
    assert!(
        !failed_addrs(&h).contains(&addr),
        "local queue full must not blacklist remote addr"
    );
    assert!(
        gateway_failure_addrs().is_empty(),
        "local queue full must not record gateway failure diagnostics"
    );
    assert!(
        in_ring(&h, addr),
        "local queue full must leave ghost eviction to the ghost sweep"
    );
    assert!(
        disconnects.for_addr(addr).is_empty(),
        "no disconnect cleanup for an un-sent dial"
    );
    // Two ghost sweeps while the owed fallback window is still active must
    // keep the ghost, proving `ghost_sweep.fallback_ran` was NOT called.
    two_ghost_sweeps(&mut h, now).await;
    assert!(
        in_ring(&h, addr),
        "owed fallback must survive local ConnectQueueFull"
    );

    // Also test an ordinary ghost WITH NO owed fallback (and with a pending
    // reservation): `ConnectQueueFull` must still release the pending
    // reservation without triggering immediate ghost eviction via
    // `remove_ghost_after_failed_dial` (guards `&& !local_queue_full` directly).
    let unowed_ghost: SocketAddr = "100.64.66.100:6700".parse().unwrap();
    add_ghost(&h, unowed_ghost);
    let cm = &h.mgr.bridge.op_manager.ring.connection_manager;
    cm.record_pending_location(
        unowed_ghost,
        crate::dev_tool::Location::from_address(&unowed_ghost),
    );
    h.handshake_event(HandshakeEvent::OutboundFailed {
        transaction: Transaction::new::<ConnectMsg>(),
        peer: PeerKeyLocation::new(key(), unowed_ghost),
        error: ConnectionError::ConnectQueueFull(unowed_ghost),
        transient: false,
        transport: DialTransport::Udp,
        native_outcome: None,
        origin: crate::transport::NatAttemptOrigin::ConnectJoiner,
    })
    .await;
    assert!(
        in_ring(&h, unowed_ghost),
        "ordinary ghost must NOT be evicted immediately on ConnectQueueFull"
    );
    assert!(
        disconnects.for_addr(unowed_ghost).is_empty(),
        "no disconnect cleanup for an ordinary ghost on ConnectQueueFull"
    );
    assert!(
        !h.state.peer_backoff.is_in_backoff(unowed_ghost),
        "no backoff for ordinary ghost on ConnectQueueFull"
    );
    assert!(
        !failed_addrs(&h).contains(&unowed_ghost),
        "no failed-addr mark for ordinary ghost on ConnectQueueFull"
    );
    assert!(
        gateway_failure_addrs().is_empty(),
        "no gateway failure diagnostics for ordinary ghost on ConnectQueueFull"
    );
}

/// Regression for #6304: replacing a transient connection resets per-peer
/// transport stats and readiness even while transport-layer `PeerStatsGuard`s
/// remain live across the swap, and dropping a connection via
/// `drop_connection_by_addr` or `TransportClosed` removes and fences
/// `per_peer_stats` against late in-flight packets.
#[tokio::test]
async fn connection_lifecycle_teardown_and_transient_replacement_clean_per_peer_stats() {
    use crate::transport::TRANSPORT_METRICS;

    let _scope = crate::node::network_status::ScopedStatus::new();
    crate::node::network_status::init(31337, Default::default(), "test".to_string());

    let mut h = Harness::new("stats-teardown-transient-replace").await;
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    let addr: SocketAddr = "100.64.63.4:6304".parse().unwrap();

    // 1. Establish a transient inbound connection alongside a live transport
    //    guard (matching production PeerConnection/QuicConnection), record
    //    bytes, and mark the transient peer ready.
    let transport_guard_1 = TRANSPORT_METRICS.track_peer(addr);
    h.handshake_event(HandshakeEvent::InboundConnection {
        transaction: None,
        matched: HandshakeInboundMatch::Unexpected,
        connection: Box::new(IdleConnection::new(addr)),
        transient: true,
    })
    .await;
    assert!(h.mgr.connections.contains_key(&addr));
    assert!(
        crate::node::network_status::get_snapshot()
            .expect("status")
            .peers
            .iter()
            .any(|p| p.address == addr),
        "premise: peer is present in network_status"
    );
    cm.mark_peer_ready(addr);
    assert!(cm.is_marked_ready(addr));
    TRANSPORT_METRICS.record_packet_sent(addr, 400);
    TRANSPORT_METRICS.record_packet_received(addr, 600);
    assert_eq!(TRANSPORT_METRICS.peer_bytes(addr), Some((400, 600)));

    // 2. Replace the transient connection while `transport_guard_1` and the
    //    new connection's `transport_guard_2` are both live (`active > 0`, so
    //    `end_peer_session` does NOT fire). `if was_transient` must explicitly
    //    clear `per_peer_stats` and `ready_peers` so the replacement starts fresh.
    let transport_guard_2 = TRANSPORT_METRICS.track_peer(addr);
    h.handshake_event(HandshakeEvent::InboundConnection {
        transaction: None,
        matched: HandshakeInboundMatch::Unexpected,
        connection: Box::new(IdleConnection::new(addr)),
        transient: true,
    })
    .await;
    assert!(h.mgr.connections.contains_key(&addr));
    assert_eq!(
        TRANSPORT_METRICS.peer_bytes(addr),
        None,
        "replacing a transient connection must clear stale per-peer stats even while transport guards stay active"
    );
    assert!(
        !cm.is_marked_ready(addr),
        "replacing a transient connection must clear stale ready_peers"
    );
    // Dropping the replaced connection's transport guard must not wipe the
    // replacement's stats.
    TRANSPORT_METRICS.record_packet_sent(addr, 80);
    drop(transport_guard_1);
    assert_eq!(TRANSPORT_METRICS.peer_bytes(addr), Some((80, 0)));

    // 3. Evict/drop via `drop_connection_by_addr`: once the transport guard
    //    also drops, per-peer entry is removed and fenced against late packets.
    let handshake = h.handshake.clone();
    assert!(
        h.mgr
            .drop_connection_by_addr(
                addr,
                &handshake,
                crate::tracing::DisconnectReason::ConnectionLimitReached,
                &mut h.state,
            )
            .await
    );
    drop(transport_guard_2);
    assert_eq!(
        TRANSPORT_METRICS.peer_bytes(addr),
        None,
        "drop_connection_by_addr must remove the per-peer stats entry"
    );
    TRANSPORT_METRICS.record_packet_sent(addr, 42);
    assert_eq!(
        TRANSPORT_METRICS.peer_bytes(addr),
        None,
        "late post-teardown packet must not recreate removed per-peer entry"
    );

    // 4. Reconnecting the same peer after teardown starts fresh and records
    //    only new traffic.
    h.handshake_event(HandshakeEvent::InboundConnection {
        transaction: None,
        matched: HandshakeInboundMatch::Unexpected,
        connection: Box::new(IdleConnection::new(addr)),
        transient: true,
    })
    .await;
    TRANSPORT_METRICS.record_packet_sent(addr, 55);
    assert_eq!(TRANSPORT_METRICS.peer_bytes(addr), Some((55, 0)));

    // 5. Remote-initiated teardown (`TransportClosed`): per-peer entry must be
    //    removed and fenced against late post-close packets.
    let conn_id = h.mgr.connections[&addr].connection_id;
    h.mgr
        .handle_transport_event(
            Some(ConnEvent::TransportClosed {
                remote_addr: addr,
                error: crate::transport::TransportError::ConnectionClosed(addr),
                connection_id: conn_id,
                reason: crate::tracing::DisconnectReason::Timeout,
            }),
            &mut h.state,
            &handshake,
        )
        .await
        .expect("handle TransportClosed");
    assert_eq!(
        TRANSPORT_METRICS.peer_bytes(addr),
        None,
        "TransportClosed must remove per-peer stats"
    );
    TRANSPORT_METRICS.record_packet_sent(addr, 33);
    assert_eq!(
        TRANSPORT_METRICS.peer_bytes(addr),
        None,
        "late packet after TransportClosed must not recreate per-peer stats"
    );
}

/// Regression for #6304: on `TransportClosed` for a ring connection,
/// `Ring::prune_connection` must still emit the final per-peer wire bytes on
/// the `Disconnected` telemetry event (even after the transport connection
/// itself has dropped), and once `TransportClosed` finishes, the per-peer entry
/// must be removed and fenced against late post-close packets.
#[tokio::test]
async fn transport_closed_preserves_disconnect_bytes_then_removes_and_fences_stats() {
    use crate::transport::TRANSPORT_METRICS;

    let _scope = crate::node::network_status::ScopedStatus::new();
    crate::node::network_status::init(31337, Default::default(), "test".to_string());

    let (mut h, disconnects) =
        ghost_harness_with("stats-transport-closed-bytes", |_| {}, false).await;
    let peer_key = key();
    let addr: SocketAddr = "100.64.63.5:6305".parse().unwrap();

    // Establish and promote an outbound connection into the ring.
    h.handshake_event(
        Arrival::OutboundUdp.event(&PeerKeyLocation::new(peer_key.clone(), addr), false),
    )
    .await;
    assert!(h.mgr.connections.contains_key(&addr));
    assert!(in_ring(&h, addr));
    assert!(
        crate::node::network_status::get_snapshot()
            .expect("status")
            .peers
            .iter()
            .any(|p| p.address == addr),
        "premise: promoted peer must be in network_status before TransportClosed"
    );

    // Simulate a live transport-layer guard alongside ConnectionEntry (as in
    // production where PeerConnection/QuicConnection also holds a guard).
    let transport_guard = TRANSPORT_METRICS.track_peer(addr);
    TRANSPORT_METRICS.record_packet_sent(addr, 320);
    TRANSPORT_METRICS.record_packet_received(addr, 540);
    assert_eq!(TRANSPORT_METRICS.peer_bytes(addr), Some((320, 540)));

    // Simulate peer_connection_listener dropping the transport connection BEFORE
    // the event loop processes TransportClosed.
    drop(transport_guard);
    assert_eq!(
        TRANSPORT_METRICS.peer_bytes(addr),
        Some((320, 540)),
        "ConnectionEntry's guard must keep per-peer stats alive until TransportClosed prunes the ring"
    );

    let conn_id = h.mgr.connections[&addr].connection_id;
    let handshake = h.handshake.clone();
    h.mgr
        .handle_transport_event(
            Some(ConnEvent::TransportClosed {
                remote_addr: addr,
                error: crate::transport::TransportError::ConnectionClosed(addr),
                connection_id: conn_id,
                reason: crate::tracing::DisconnectReason::Timeout,
            }),
            &mut h.state,
            &handshake,
        )
        .await
        .expect("handle TransportClosed");

    // Verify the emitted Disconnected telemetry event actually carried the final wire bytes.
    assert_eq!(
        disconnects.bytes_for_addr(addr),
        vec![(Some(320), Some(540))],
        "Disconnected telemetry event must preserve per-peer wire bytes across transport drop"
    );

    // Verify per-peer stats were removed and fenced after TransportClosed.
    assert_eq!(
        TRANSPORT_METRICS.peer_bytes(addr),
        None,
        "TransportClosed must remove per-peer stats once ConnectionEntry drops"
    );
    TRANSPORT_METRICS.record_packet_sent(addr, 48);
    assert_eq!(
        TRANSPORT_METRICS.peer_bytes(addr),
        None,
        "late async packet after TransportClosed must not recreate per-peer stats"
    );
    assert!(
        !crate::node::network_status::get_snapshot()
            .expect("status")
            .peers
            .iter()
            .any(|p| p.address == addr),
        "TransportClosed must remove peer from network_status::connected_peers"
    );
    let events = disconnects.for_addr(addr);
    assert_eq!(events.len(), 1, "expected exactly one disconnect event");
}

/// Drain every `ReadyState` broadcast queued on the harness's bridge channel
/// (yielding first so any spawned `broadcast_to_peers` task completes on the
/// current-thread test runtime).
async fn drain_ready_broadcasts(h: &mut Harness) -> Vec<bool> {
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    let mut states = Vec::new();
    while let Ok(ev) = h.mgr.conn_bridge_rx.try_recv() {
        if let P2pBridgeEvent::Message(_, msg) = ev {
            if let NetMessage::V1(NetMessageV1::ReadyState { ready }) = *msg {
                states.push(ready);
            }
        }
    }
    states
}

/// #6686 (item 1): at `max_connections`, `promote_existing_connection` (via
/// `handle_connect_peer`) replaces a different-key ghost at the arriving
/// transport's address before the cap check, running the full ghost prune and
/// admitting the working connection.
#[tokio::test]
async fn promote_existing_connection_at_cap_replaces_different_key_ghost() {
    let ghost: SocketAddr = "100.64.76.1:7601".parse().unwrap();
    let (mut h, disconnects, ghost_key) = ghost_at_cap("ghost-promote-cap", ghost).await;
    let tracker = h.mgr.bridge.op_manager.ring.live_tx_tracker.clone();
    let ghosts_tx = Transaction::new::<ConnectMsg>();
    tracker.add_transaction(ghost, ghosts_tx);
    let hosted = seed_neighbour_hosting(&h, &ghost_key);
    let before = ghost_removals();

    // Unidentified inbound transport arrives at the ghost's address.
    h.accept(ghost).await;
    assert!(
        h.mgr
            .bridge
            .op_manager
            .ring
            .connection_manager
            .transient_entry(ghost)
            .is_some_and(|e| e.held),
        "an unidentified inbound transport over a ghost must hold a transient slot"
    );

    let other = key();
    assert_ne!(other, ghost_key);
    h.connect_peer(PeerKeyLocation::new(other.clone(), ghost))
        .await;

    assert_eq!(
        h.ring_key_at(ghost).as_ref(),
        Some(&other),
        "the arriving peer replaced the ghost in the ring"
    );
    assert_eq!(h_count(&h), 2, "not over the cap");
    assert_eq!(
        disconnects.for_addr(ghost),
        vec![format!(
            "{:?}",
            crate::tracing::DisconnectReason::Explicit("no_transport".into())
        )],
        "the ghost's disconnect is logged"
    );
    assert!(
        !tracker
            .prune_transactions_from_peer(ghost)
            .contains(&ghosts_tx),
        "the ghost's transaction is orphaned"
    );
    assert!(
        !neighbour_hosts(&h, &ghost_key, &hosted),
        "the ghost's neighbour state is forgotten"
    );
    let after = ghost_removals();
    assert_eq!(
        after.on_replace,
        before.on_replace + 1,
        "counted on_replace"
    );
    assert_eq!(
        h.transport_keys(ghost).await,
        vec![other],
        "promoted transport is given its peer key"
    );
}

/// #6686 (item 1): below `max_connections`, `promote_existing_connection`
/// replaces a different-key ghost through the full prune instead of skipping
/// promotion or relocating over the ghost with no disconnect cleanup.
#[tokio::test]
async fn promote_existing_connection_below_cap_replaces_different_key_ghost() {
    let (mut h, disconnects) = ghost_harness("ghost-promote-below-cap").await;
    let ghost: SocketAddr = "100.64.76.2:7602".parse().unwrap();
    let ghost_key = add_ghost(&h, ghost);
    let tracker = h.mgr.bridge.op_manager.ring.live_tx_tracker.clone();
    let ghosts_tx = Transaction::new::<ConnectMsg>();
    tracker.add_transaction(ghost, ghosts_tx);
    let hosted = seed_neighbour_hosting(&h, &ghost_key);
    let before = ghost_removals();

    // Unidentified inbound with `is_transient = false` over a ghost must still
    // register & hold a transient slot rather than skipping transient
    // registration because of the ghost.
    h.accept_expected_unkeyed(ghost).await;
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    assert!(
        cm.transient_entry(ghost).is_some_and(|e| e.held),
        "unkeyed inbound over a ghost must register and hold a transient slot"
    );
    // Also exercise `promote_existing_connection` with `was_transient == None`
    // (dropping the transient entry first): `replace_ring_entry_at` must run
    // before `needs_promotion` so the different-key ghost is still replaced.
    assert!(
        cm.drop_transient(ghost).is_some(),
        "premise: drop transient"
    );
    assert!(!cm.is_transient(ghost), "premise: no transient entry");
    let other = key();
    assert_ne!(other, ghost_key);
    h.connect_peer(PeerKeyLocation::new(other.clone(), ghost))
        .await;

    assert_eq!(h.ring_key_at(ghost).as_ref(), Some(&other));
    assert_eq!(
        disconnects.for_addr(ghost),
        vec![format!(
            "{:?}",
            crate::tracing::DisconnectReason::Explicit("no_transport".into())
        )],
        "the ghost's disconnect is logged"
    );
    assert!(
        !tracker
            .prune_transactions_from_peer(ghost)
            .contains(&ghosts_tx),
        "the ghost's transaction is orphaned"
    );
    assert!(
        !neighbour_hosts(&h, &ghost_key, &hosted),
        "the ghost's neighbour state is forgotten"
    );
    assert_eq!(ghost_removals().on_replace, before.on_replace + 1);
    assert_eq!(h.transport_keys(ghost).await, vec![other]);
}

/// #6686 (item 1): `bind_pending_claim` replaces a different-key ghost at the
/// claimant's address before the cap check when the old holder of the claimed
/// key closes.
#[tokio::test]
async fn bind_pending_claim_at_cap_replaces_different_key_ghost() {
    let claimant: SocketAddr = "100.64.76.3:7603".parse().unwrap();
    let holder: SocketAddr = "100.64.76.4:7604".parse().unwrap();
    let (mut h, disconnects, ghost_key) = ghost_at_cap("ghost-claim-cap", claimant).await;
    let hosted = seed_neighbour_hosting(&h, &ghost_key);
    let tracker = h.mgr.bridge.op_manager.ring.live_tx_tracker.clone();
    let ghosts_tx = Transaction::new::<ConnectMsg>();
    tracker.add_transaction(claimant, ghosts_tx);
    let (stale_tx_sender, mut stale_tx_rx) = mpsc::channel(1);
    h.state
        .pending_op_results
        .insert(ghosts_tx, stale_tx_sender);
    let before = ghost_removals();

    let peer_key = key();
    assert_ne!(peer_key, ghost_key);
    h.use_addr(holder);
    // Establish an unpromoted transport at `holder` bound to `peer_key` (not in
    // the ring, so closing `holder` leaves the ring at cap = 2).
    let (tx, _rx) = mpsc::channel(8);
    let now = Instant::now();
    h.mgr.insert_connection(
        holder,
        ConnectionEntry {
            sender: tx,
            outbound_drops: 0,
            identity: Default::default(),
            receipt: None,
            connection_id: next_connection_id(),
            created_at: now,
            link_use: zombie_sweep::LinkUseStamp::new(now),
            remote_version: None,
            native: false,
            frame_seen: true,
            promoted: false,
            _peer_stats: None,
        },
    );
    assert_eq!(
        h.mgr
            .bind_identity(holder, &peer_key, IdentitySource::Dialled, None),
        BindOutcome::Bound
    );
    assert_eq!(h_count(&h), 2, "premise: ring still at cap");

    // Expected inbound for `peer_key` arrives at `claimant` (the ghost's
    // address); held as a promoting pending claim because `holder` holds
    // `peer_key`.
    h.accept_expected(claimant, &peer_key).await;
    assert_eq!(h.pending_on(claimant), Some(true), "premise: pending claim");

    // Closing `holder` releases `peer_key` and binds the pending claim at
    // `claimant`, which must replace the different-key ghost before the cap
    // check.
    h.transport_closed(holder).await;

    assert_eq!(
        h.ring_key_at(claimant).as_ref(),
        Some(&peer_key),
        "claimant replaced the ghost and entered the ring"
    );
    assert_eq!(h_count(&h), 2, "not over the cap");
    assert_eq!(
        disconnects.for_addr(claimant),
        vec![format!(
            "{:?}",
            crate::tracing::DisconnectReason::Explicit("no_transport".into())
        )],
        "the ghost's disconnect is logged"
    );
    assert!(
        !neighbour_hosts(&h, &ghost_key, &hosted),
        "the ghost's neighbour state is forgotten"
    );
    assert!(
        matches!(
            stale_tx_rx.try_recv(),
            Ok(WaiterReply::PeerDisconnected { peer }) if peer == claimant
        ),
        "bind_pending_claim replacement must orphan ghost transactions inline (item 5)"
    );
    assert!(
        !h.state.pending_op_results.contains_key(&ghosts_tx),
        "orphaned waiter removed inline"
    );
    while let Ok(ev) = h.notification_rx.notifications_receiver.try_recv() {
        assert!(
            !matches!(ev, Either::Right(NodeEvent::TransactionOrphaned { tx, .. }) if tx == ghosts_tx),
            "inline orphan wake must not queue a redundant TransactionOrphaned"
        );
    }
    assert_eq!(ghost_removals().on_replace, before.on_replace + 1);
    assert_eq!(h.transport_keys(claimant).await, vec![peer_key]);
}

/// #6686 (item 2): replacing a ghost while sitting exactly at
/// `min_ready_connections` is a net-zero change and must not emit a
/// `ReadyState(false)` followed by `ReadyState(true)` flap. If promotion is
/// refused after removing the ghost, `ReadyState(false)` must still be sent.
#[tokio::test]
async fn replacing_a_ghost_at_readiness_threshold_does_not_churn_ready_state() {
    // Part A: successful replacement on handle_successful_connection -> no broadcasts.
    let (mut h, _disconnects) = ghost_harness_with(
        "ghost-ready-net-zero",
        |config| {
            config.min_number_conn = Some(2);
            config.relay_ready_connections = Some(2);
            config.max_number_conn = Some(4);
        },
        true,
    )
    .await;
    let live: SocketAddr = "100.64.76.5:7605".parse().unwrap();
    let ghost: SocketAddr = "100.64.76.6:7606".parse().unwrap();
    h.dial(live, &key()).await;
    let ghost_key = add_ghost(&h, ghost);
    assert_eq!(h_count(&h), 2, "premise: at min_ready_connections");
    assert!(
        h.mgr
            .bridge
            .op_manager
            .ring
            .connection_manager
            .is_self_ready(),
        "premise: ready"
    );
    let _ = drain_ready_broadcasts(&mut h).await;

    let other = key();
    assert_ne!(other, ghost_key);
    h.handshake_event(
        Arrival::OutboundUdp.event(&PeerKeyLocation::new(other.clone(), ghost), false),
    )
    .await;
    assert_eq!(h.ring_key_at(ghost).as_ref(), Some(&other), "replaced");
    assert_eq!(
        drain_ready_broadcasts(&mut h).await,
        Vec::<bool>::new(),
        "net-zero ghost replacement at threshold must not broadcast ReadyState(false) then (true)"
    );

    // Part B: successful replacement on promote_existing_connection -> no broadcasts.
    let (mut h2, _disconnects2) = ghost_harness_with(
        "ghost-ready-net-zero-promote",
        |config| {
            config.min_number_conn = Some(2);
            config.relay_ready_connections = Some(2);
            config.max_number_conn = Some(4);
        },
        true,
    )
    .await;
    let live2: SocketAddr = "100.64.76.7:7607".parse().unwrap();
    let ghost2: SocketAddr = "100.64.76.8:7608".parse().unwrap();
    h2.dial(live2, &key()).await;
    let ghost_key2 = add_ghost(&h2, ghost2);
    assert_eq!(h_count(&h2), 2, "premise: at min_ready_connections");
    assert!(
        h2.mgr
            .bridge
            .op_manager
            .ring
            .connection_manager
            .is_self_ready(),
        "premise: ready"
    );
    h2.accept(ghost2).await;
    let _ = drain_ready_broadcasts(&mut h2).await;
    let other2 = key();
    assert_ne!(other2, ghost_key2);
    h2.connect_peer(PeerKeyLocation::new(other2.clone(), ghost2))
        .await;
    assert_eq!(h2.ring_key_at(ghost2).as_ref(), Some(&other2), "replaced");
    assert_eq!(
        drain_ready_broadcasts(&mut h2).await,
        Vec::<bool>::new(),
        "promote_existing_connection net-zero replacement must not churn ReadyState"
    );

    // Part C: refusal after removing ghost at threshold on
    // `handle_successful_connection` DOES broadcast false.
    let (mut h3, _disconnects3) = ghost_harness_with(
        "ghost-ready-refused",
        |config| {
            config.min_number_conn = Some(2);
            config.relay_ready_connections = Some(2);
            config.max_number_conn = Some(1);
        },
        true,
    )
    .await;
    let live3: SocketAddr = "100.64.76.9:7609".parse().unwrap();
    let ghost3: SocketAddr = "100.64.76.10:7610".parse().unwrap();
    h3.dial(live3, &key()).await;
    let cm3 = h3.mgr.bridge.op_manager.ring.connection_manager.clone();
    let ghost_key3 = key();
    cm3.insert_raw_connection_for_test(
        Location::from_address(&ghost3),
        PeerKeyLocation::new(ghost_key3.clone(), ghost3),
    );
    assert_eq!(h_count(&h3), 2, "premise: at min_ready_connections");
    assert!(cm3.is_self_ready(), "premise: ready");
    let _ = drain_ready_broadcasts(&mut h3).await;

    h3.handshake_event(Arrival::OutboundUdp.event(&PeerKeyLocation::new(key(), ghost3), false))
        .await;
    assert!(!in_ring(&h3, ghost3), "arriving connection was refused");
    assert_eq!(
        drain_ready_broadcasts(&mut h3).await,
        vec![false],
        "refusal after removing a ghost below threshold must still broadcast ReadyState(false)"
    );

    // Part D: refusal after removing ghost at threshold on
    // `promote_existing_connection` DOES broadcast false.
    let (mut h4, _disconnects4) = ghost_harness_with(
        "ghost-ready-refused-promote",
        |config| {
            config.min_number_conn = Some(2);
            config.relay_ready_connections = Some(2);
            config.max_number_conn = Some(1);
        },
        true,
    )
    .await;
    let live4: SocketAddr = "100.64.76.20:7620".parse().unwrap();
    let ghost4: SocketAddr = "100.64.76.21:7621".parse().unwrap();
    h4.dial(live4, &key()).await;
    let cm4 = h4.mgr.bridge.op_manager.ring.connection_manager.clone();
    cm4.insert_raw_connection_for_test(
        Location::from_address(&ghost4),
        PeerKeyLocation::new(key(), ghost4),
    );
    h4.accept(ghost4).await;
    assert_eq!(h_count(&h4), 2, "premise: at min_ready_connections");
    assert!(cm4.is_self_ready(), "premise: ready");
    let _ = drain_ready_broadcasts(&mut h4).await;

    let promotion = h4
        .mgr
        .promote_existing_connection(ghost4, &key(), None, &mut h4.state)
        .await;
    assert_eq!(promotion, Promotion::Refused);
    assert!(!in_ring(&h4, ghost4));
    assert_eq!(
        drain_ready_broadcasts(&mut h4).await,
        vec![false, false],
        "promote_existing_connection cap refusal below threshold must broadcast ReadyState(false) to open connections"
    );

    // Part E: `remove_ghost` (sweep) at threshold broadcasts false immediately.
    let (mut h5, _disconnects5) = ghost_harness_with(
        "ghost-ready-sweep",
        |config| {
            config.min_number_conn = Some(2);
            config.relay_ready_connections = Some(2);
            config.max_number_conn = Some(4);
        },
        true,
    )
    .await;
    let live5: SocketAddr = "100.64.76.22:7622".parse().unwrap();
    let ghost5: SocketAddr = "100.64.76.23:7623".parse().unwrap();
    h5.dial(live5, &key()).await;
    add_ghost(&h5, ghost5);
    assert_eq!(h_count(&h5), 2, "premise: at min_ready_connections");
    assert!(
        h5.mgr
            .bridge
            .op_manager
            .ring
            .connection_manager
            .is_self_ready(),
        "premise: ready"
    );
    let _ = drain_ready_broadcasts(&mut h5).await;

    two_ghost_sweeps(&mut h5, Instant::now()).await;
    assert!(!in_ring(&h5, ghost5));
    assert_eq!(
        drain_ready_broadcasts(&mut h5).await,
        vec![false],
        "sweep removal dropping below threshold must broadcast ReadyState(false)"
    );
}

/// #6686 (item 3): replacing a different-key ghost removes the ring entry at
/// `addr`, but keeps the old key's neighbour state when that key is bound to
/// an open transport elsewhere awaiting promotion; closing that transport
/// without promotion cleans up the state.
#[tokio::test]
async fn replacing_a_ghost_keeps_peer_state_when_old_key_is_bound_elsewhere() {
    let (mut h, _disconnects) = ghost_harness_with("ghost-replace-key-bound", |_| {}, false).await;
    let ghost_addr: SocketAddr = "100.64.76.11:7611".parse().unwrap();
    let bound_addr: SocketAddr = "100.64.76.12:7612".parse().unwrap();
    let ghost_key = add_ghost(&h, ghost_addr);
    let hosted = seed_neighbour_hosting(&h, &ghost_key);

    // `ghost_key` is bound to a genuine unpromoted open transport at `bound_addr`.
    h.establish(
        bound_addr,
        Some(PeerKeyLocation::new(ghost_key.clone(), bound_addr)),
        true,
    )
    .await;
    assert!(
        !h.mgr.connections[&bound_addr].promoted,
        "premise: bound transport is genuinely unpromoted"
    );
    assert!(
        !in_ring(&h, bound_addr),
        "premise: bound transport awaits promotion"
    );
    assert_eq!(
        h.mgr.addr_by_pub_key.get(&ghost_key),
        Some(&bound_addr),
        "premise: key bound elsewhere"
    );

    // Another peer connects at `ghost_addr`, replacing the ghost.
    let other = key();
    assert_ne!(other, ghost_key);
    h.handshake_event(
        Arrival::OutboundUdp.event(&PeerKeyLocation::new(other.clone(), ghost_addr), false),
    )
    .await;

    assert_eq!(
        h.ring_key_at(ghost_addr).as_ref(),
        Some(&other),
        "the ghost was replaced"
    );
    assert!(
        neighbour_hosts(&h, &ghost_key, &hosted),
        "old key's neighbour state is kept while it is bound to an open transport elsewhere"
    );

    // Once that unpromoted transport closes without entering the ring, the
    // peer's neighbour state is cleaned up.
    h.transport_closed(bound_addr).await;
    assert!(
        !neighbour_hosts(&h, &ghost_key, &hosted),
        "closing the unpromoted transport forgets the old key's state"
    );
}

/// #6686 (item 5): replacing a ghost orphans existing waiters inline on the
/// event loop without queueing a late `NodeEvent::TransactionOrphaned` that
/// could wake a transaction reused right after replacement.
#[tokio::test]
async fn replacing_a_ghost_orphans_inline_without_waking_reused_transaction() {
    let ghost: SocketAddr = "100.64.76.13:7613".parse().unwrap();
    let (mut h, _disconnects, _ghost_key) = ghost_at_cap("ghost-inline-orphan", ghost).await;
    let tracker = h.mgr.bridge.op_manager.ring.live_tx_tracker.clone();

    let stale_tx = Transaction::new::<ConnectMsg>();
    let reused_tx = Transaction::new::<ConnectMsg>();
    tracker.add_transaction(ghost, stale_tx);
    tracker.add_transaction(ghost, reused_tx);

    let (stale_tx_sender, mut stale_tx_rx) = mpsc::channel(1);
    h.state.pending_op_results.insert(stale_tx, stale_tx_sender);

    let other = key();
    h.handshake_event(Arrival::OutboundUdp.event(&PeerKeyLocation::new(other, ghost), false))
        .await;

    // The pre-existing waiter was woken synchronously without draining the
    // notification channel.
    assert!(
        matches!(
            stale_tx_rx.try_recv(),
            Ok(WaiterReply::PeerDisconnected { peer }) if peer == ghost
        ),
        "existing waiter on ghost's tx must be woken inline"
    );
    assert!(
        !h.state.pending_op_results.contains_key(&stale_tx),
        "stale waiter removed from pending_op_results"
    );

    // Simulate the driver re-registering `reused_tx` on the new connection and
    // then the event loop draining any queued notifications.
    let (reused_sender, mut reused_rx) = mpsc::channel(1);
    h.state.pending_op_results.insert(reused_tx, reused_sender);
    while let Ok(ev) = h.notification_rx.notifications_receiver.try_recv() {
        if let Either::Right(NodeEvent::TransactionOrphaned { tx, peer }) = ev {
            orphan_transaction(&mut h.state, &tracker, tx, peer);
        }
    }
    assert!(
        h.state.pending_op_results.contains_key(&reused_tx),
        "late TransactionOrphaned must not remove a reused transaction"
    );
    assert!(
        reused_rx.try_recv().is_err(),
        "reused transaction waiter must not receive PeerDisconnected"
    );
}

/// #6686 (item 10): replacing a different-key ghost must neither drop the
/// arriving connection's transient slot nor attribute the arriving transport's
/// wire bytes to the ghost's disconnect event.
#[tokio::test]
async fn replacing_a_ghost_preserves_arriving_transient_slot_and_excludes_arriving_bytes() {
    use crate::transport::TRANSPORT_METRICS;

    // Part A: arriving transport wire bytes are not attributed to the ghost's
    // disconnect event.
    let ghost: SocketAddr = "100.64.76.14:7614".parse().unwrap();
    let (mut h, disconnects, ghost_key) = ghost_at_cap("ghost-replace-bytes", ghost).await;
    let transport_guard = TRANSPORT_METRICS.track_peer(ghost);
    TRANSPORT_METRICS.record_packet_sent(ghost, 1234);
    TRANSPORT_METRICS.record_packet_received(ghost, 5678);

    let other = key();
    assert_ne!(other, ghost_key);
    h.handshake_event(
        Arrival::OutboundUdp.event(&PeerKeyLocation::new(other.clone(), ghost), false),
    )
    .await;
    assert_eq!(
        TRANSPORT_METRICS.connection_peer_bytes(ghost),
        Some((1234, 5678)),
        "prune_replaced_ghost must not wipe the arriving transport's per-peer stats"
    );
    drop(transport_guard);

    assert_eq!(h.ring_key_at(ghost).as_ref(), Some(&other), "replaced");
    assert_eq!(
        disconnects.bytes_for_addr(ghost),
        vec![(None, None)],
        "ghost disconnect must not report the arriving transport's bytes"
    );

    // Part B: when promotion over a ghost is refused at the cap on
    // `promote_existing_connection`, the arriving connection keeps its own
    // transient slot (same generation, never dropped by pruning the ghost).
    let ghost2: SocketAddr = "100.64.76.15:7615".parse().unwrap();
    let (mut h2, disconnects2, ghost_key2) =
        ghost_at_cap("ghost-replace-transient-slot", ghost2).await;
    let cm2 = h2.mgr.bridge.op_manager.ring.connection_manager.clone();
    // Third entry past the cap so the ring stays at cap even after the ghost is
    // removed.
    let extra: SocketAddr = "100.64.76.16:7616".parse().unwrap();
    cm2.insert_raw_connection_for_test(
        Location::from_address(&extra),
        PeerKeyLocation::new(key(), extra),
    );
    h2.accept(ghost2).await;
    assert!(cm2.is_transient(ghost2), "premise: holds transient slot");
    let gen_before = cm2.transient_generation(ghost2);

    let guard2 = TRANSPORT_METRICS.track_peer(ghost2);
    TRANSPORT_METRICS.record_packet_sent(ghost2, 900);
    TRANSPORT_METRICS.record_packet_received(ghost2, 450);

    let other2 = key();
    assert_ne!(other2, ghost_key2);
    let promotion = h2
        .mgr
        .promote_existing_connection(ghost2, &other2, None, &mut h2.state)
        .await;
    // Before dropping `guard2`: `prune_replaced_ghost` must not call
    // `record_peer_disconnected`, which would remove per-peer stats from
    // `TRANSPORT_METRICS`.
    assert_eq!(
        TRANSPORT_METRICS.connection_peer_bytes(ghost2),
        Some((900, 450)),
        "prune_replaced_ghost must not wipe the arriving transport's per-peer stats"
    );
    drop(guard2);

    assert_eq!(
        promotion,
        Promotion::Refused,
        "still at cap after ghost removed"
    );
    assert!(
        cm2.is_transient(ghost2),
        "arriving connection keeps its transient slot"
    );
    assert_eq!(
        cm2.transient_generation(ghost2),
        gen_before,
        "transient slot was preserved, not dropped and re-registered"
    );
    assert_eq!(
        disconnects2.bytes_for_addr(ghost2),
        vec![(None, None)],
        "ghost disconnect must not report the arriving transport's bytes"
    );
}

/// #6686 (item 1, same-key ghost): at `max_connections`, both
/// `promote_existing_connection` (via `handle_connect_peer`) and
/// `bind_pending_claim` (including `HeldByQuiet` with `was_transient == None`)
/// relocate a same-key ghost net-zero without cap refusal and deliver
/// `SetPeerIdentity` to the newly-arrived transport.
#[tokio::test]
async fn promote_and_bind_pending_claim_at_cap_relocate_same_key_ghost_and_deliver_key() {
    // Part A: `handle_connect_peer` -> `promote_existing_connection` over same-key ghost at cap.
    let ghost: SocketAddr = "100.64.76.24:7624".parse().unwrap();
    let (mut h, disconnects, ghost_key) = ghost_at_cap("ghost-same-key-promote-cap", ghost).await;
    let before = ghost_removals();
    h.accept(ghost).await;
    h.connect_peer(PeerKeyLocation::new(ghost_key.clone(), ghost))
        .await;
    assert_eq!(h.ring_key_at(ghost).as_ref(), Some(&ghost_key));
    assert_eq!(h_count(&h), 2, "net-zero relocation at cap");
    assert!(
        disconnects.for_addr(ghost).is_empty(),
        "no ghost disconnect"
    );
    let after = ghost_removals();
    assert_eq!(
        after.total(),
        before.total(),
        "not counted as a ghost removal"
    );
    assert_eq!(
        after.same_key_relocated,
        before.same_key_relocated + 1,
        "promote_existing_connection over same-key ghost counts same_key_relocated"
    );
    assert_eq!(
        h.transport_keys(ghost).await,
        vec![ghost_key.clone()],
        "newly-promoted transport over same-key ghost must receive SetPeerIdentity"
    );

    // Part B: `HeldByQuiet` -> `replace_quiet_holder` -> `bind_pending_claim`
    // over a same-key ghost at cap with `was_transient == None`.
    let ghost2: SocketAddr = "100.64.76.25:7625".parse().unwrap();
    let quiet_holder: SocketAddr = "100.64.76.26:7626".parse().unwrap();
    let (mut h2, disconnects2, ghost_key2) =
        ghost_at_cap("ghost-same-key-quiet-claim-cap", ghost2).await;
    let clock = h2.dial_with_receipt(quiet_holder, &ghost_key2).await;
    // Remove `quiet_holder` from the ring so the ring stays at cap = 2 (ghost2 + other).
    h2.mgr
        .bridge
        .op_manager
        .ring
        .connection_manager
        .prune_alive_connection(quiet_holder);
    assert_eq!(h_count(&h2), 2, "premise: ring at cap");
    clock.go_quiet(identity::HOLD_WINDOW + Duration::from_secs(1));

    // Arriving non-transient expected inbound for `ghost_key2` at `ghost2` hits
    // `HeldByQuiet(quiet_holder)`, which drops `quiet_holder` and calls
    // `bind_pending_claim(ghost2, ...)` while `was_transient` is `None`.
    let before2 = ghost_removals();
    h2.accept_expected(ghost2, &ghost_key2).await;

    assert_eq!(h2.ring_key_at(ghost2).as_ref(), Some(&ghost_key2));
    assert_eq!(h_count(&h2), 2, "net-zero relocation at cap");
    assert!(
        h2.mgr.connections[&ghost2].promoted,
        "arriving transport entry must be marked promoted"
    );
    assert!(
        !h2.mgr
            .bridge
            .op_manager
            .ring
            .connection_manager
            .is_transient(ghost2),
        "promoted transport must not be registered as transient"
    );
    assert!(disconnects2.for_addr(ghost2).is_empty());
    let after2 = ghost_removals();
    assert_eq!(after2.total(), before2.total());
    assert_eq!(
        after2.same_key_relocated,
        before2.same_key_relocated + 1,
        "bind_pending_claim over same-key ghost counts same_key_relocated"
    );
    assert_eq!(
        h2.transport_keys(ghost2).await,
        vec![ghost_key2],
        "bind_pending_claim over same-key ghost must deliver SetPeerIdentity"
    );
}

/// #6686 (review fix): when the transient budget is full and an unidentified
/// inbound transport arrives over a pre-existing ghost, evicting an unrelated
/// transient victim must still register and hold the arriving transport rather
/// than mistaking the ghost's `is_in_ring(peer_addr)` for a promotion.
#[tokio::test]
async fn transient_budget_eviction_over_a_ghost_registers_and_holds_arriving_connection() {
    let (mut h, _disconnects) = ghost_harness_with(
        "ghost-transient-eviction",
        |config| {
            config.max_number_conn = Some(4);
            config.transient_budget = 1;
        },
        true,
    )
    .await;
    let victim: SocketAddr = "100.64.76.27:7627".parse().unwrap();
    let ghost: SocketAddr = "100.64.76.28:7628".parse().unwrap();
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();

    // Fill the transient budget (capacity 1) with an unrelated held transient.
    h.accept_expected_unkeyed(victim).await;
    assert_eq!(cm.transient_count(), 1, "premise: transient budget full");
    assert!(cm.is_transient(victim), "premise: victim holds the slot");

    // Place a ghost at `ghost` and accept an unkeyed inbound connection there.
    add_ghost(&h, ghost);
    h.accept_expected_unkeyed(ghost).await;

    assert!(
        !h.mgr.connections.contains_key(&victim),
        "victim was evicted to make room"
    );
    assert!(
        h.mgr.connections.contains_key(&ghost),
        "arriving connection kept"
    );
    assert!(
        cm.transient_entry(ghost).is_some_and(|e| e.held),
        "arriving connection over a ghost must take and hold the freed transient slot"
    );
}

/// #6686 (review fix): a keyed transient inbound connection arriving on a
/// non-gateway (`promote_to_ring == false`) over a same-key ghost must still
/// hold its transient slot instead of letting it expire unheld.
#[tokio::test]
async fn non_gateway_keyed_transient_inbound_over_same_key_ghost_holds_transient_slot() {
    let (mut h, _disconnects) = ghost_harness_with("ghost-non-gw-transient", |_| {}, false).await;
    let ghost: SocketAddr = "100.64.76.29:7629".parse().unwrap();
    let ghost_key = add_ghost(&h, ghost);

    h.establish(
        ghost,
        Some(PeerKeyLocation::new(ghost_key.clone(), ghost)),
        true,
    )
    .await;

    let cm = &h.mgr.bridge.op_manager.ring.connection_manager;
    assert!(
        cm.transient_entry(ghost).is_some_and(|e| e.held),
        "unpromoted keyed transient over same-key ghost must hold its transient slot"
    );
    assert!(!h.mgr.connections[&ghost].promoted);
}

/// #6686 (item 3, transient replacement): when an unpromoted `KeyBound`
/// transient transport preserved a peer's neighbour state across a ghost
/// replacement, replacing that transient in `handle_successful_connection`:
/// - forgets the peer's state when replaced by a different (or unknown) peer;
/// - keeps the peer's state when replaced by the same peer;
/// - forgets the peer's state if the same-key replacement is dropped on
///   transient budget exhaustion before insert.
#[tokio::test]
async fn replacing_a_key_bound_transient_transport_forgets_or_keeps_state_by_arriving_key() {
    // Sub-case A: different peer replaces the KeyBound transient -> forgets state.
    let (mut h1, _) = ghost_harness_with("ghost-kb-replace-diff", |_| {}, false).await;
    let ghost1: SocketAddr = "100.64.76.30:7630".parse().unwrap();
    let bound1: SocketAddr = "100.64.76.31:7631".parse().unwrap();
    let peer1 = add_ghost(&h1, ghost1);
    let hosted1 = seed_neighbour_hosting(&h1, &peer1);
    h1.establish(
        bound1,
        Some(PeerKeyLocation::new(peer1.clone(), bound1)),
        true,
    )
    .await;
    assert!(
        h1.mgr
            .bridge
            .op_manager
            .ring
            .connection_manager
            .is_transient(bound1),
        "premise: bound transport is transient"
    );
    h1.handshake_event(Arrival::OutboundUdp.event(&PeerKeyLocation::new(key(), ghost1), false))
        .await;
    assert!(
        neighbour_hosts(&h1, &peer1, &hosted1),
        "premise: state preserved for KeyBound transient"
    );
    h1.establish(bound1, Some(PeerKeyLocation::new(key(), bound1)), true)
        .await;
    assert!(
        !neighbour_hosts(&h1, &peer1, &hosted1),
        "replacing KeyBound transient with a different peer must forget old key's state"
    );

    // Sub-case B: same peer replaces the KeyBound transient -> keeps state.
    let (mut h2, _) = ghost_harness_with("ghost-kb-replace-same", |_| {}, false).await;
    let ghost2: SocketAddr = "100.64.76.32:7632".parse().unwrap();
    let bound2: SocketAddr = "100.64.76.33:7633".parse().unwrap();
    let peer2 = add_ghost(&h2, ghost2);
    let hosted2 = seed_neighbour_hosting(&h2, &peer2);
    h2.establish(
        bound2,
        Some(PeerKeyLocation::new(peer2.clone(), bound2)),
        true,
    )
    .await;
    h2.handshake_event(Arrival::OutboundUdp.event(&PeerKeyLocation::new(key(), ghost2), false))
        .await;
    assert!(neighbour_hosts(&h2, &peer2, &hosted2), "premise");
    h2.establish(
        bound2,
        Some(PeerKeyLocation::new(peer2.clone(), bound2)),
        true,
    )
    .await;
    assert!(
        neighbour_hosts(&h2, &peer2, &hosted2),
        "same-key transient replacement keeps the peer's state"
    );

    // Sub-case C: same-key transient replacement fails re-registration when the
    // transient budget is over-full -> forgets state instead of leaking it.
    let (mut h3, _) = ghost_harness_with(
        "ghost-kb-replace-budget-fail",
        |config| {
            config.transient_budget = 1;
        },
        false,
    )
    .await;
    let ghost3: SocketAddr = "100.64.76.34:7634".parse().unwrap();
    let bound3: SocketAddr = "100.64.76.35:7635".parse().unwrap();
    let other_t: SocketAddr = "100.64.76.36:7636".parse().unwrap();
    h3.use_addr(bound3);
    let peer3 = add_ghost(&h3, ghost3);
    let hosted3 = seed_neighbour_hosting(&h3, &peer3);
    h3.mgr
        .handle_successful_connection(
            Some(PeerKeyLocation::new(peer3.clone(), bound3)),
            Box::new(IdleConnection::new(bound3)),
            &mut h3.state,
            true,
            &h3.handshake,
            IdentitySource::Dialled,
            None,
        )
        .await
        .expect("handle_successful_connection");
    h3.handshake_event(Arrival::OutboundUdp.event(&PeerKeyLocation::new(key(), ghost3), false))
        .await;
    assert!(neighbour_hosts(&h3, &peer3, &hosted3), "premise");
    // Fill the ring to `max_connections` and install an untracked promoting
    // pending claim for `peer3` on `other_t` while the transient budget (1) is
    // occupied by `bound3`. When a same-key transient arrives at `bound3`, the
    // initial budget check passes (reusing `bound3`'s slot), `drop_transient`
    // frees that slot, `release_identity` promotes `other_t` -> cap refusal ->
    // `count_outside_ring(other_t)` claims the sole transient slot, and
    // `bound3`'s post-teardown `try_register_transient` fails before insert.
    let cm3 = h3.mgr.bridge.op_manager.ring.connection_manager.clone();
    assert_eq!(cm3.transient_count(), 1, "premise: budget full with bound3");
    let mut i = 0u16;
    while cm3.connection_count() < cm3.max_connections {
        let fill: SocketAddr = format!("100.64.77.1:{}", 7700 + i).parse().unwrap();
        add_ghost(&h3, fill);
        i += 1;
    }
    let _rx = insert_synthetic_connection(&mut h3, other_t, 8);
    assert_eq!(
        h3.mgr
            .bind_identity(other_t, &peer3, IdentitySource::Claimed, Some(true)),
        BindOutcome::Held(bound3),
        "premise: other_t waits as a promoting pending claim for peer3"
    );
    assert!(!cm3.is_transient(other_t), "premise: other_t holds no slot");
    h3.mgr
        .handle_successful_connection(
            Some(PeerKeyLocation::new(peer3.clone(), bound3)),
            Box::new(IdleConnection::new(bound3)),
            &mut h3.state,
            true,
            &h3.handshake,
            IdentitySource::Dialled,
            None,
        )
        .await
        .expect("handle_successful_connection");
    assert!(
        !h3.mgr.connections.contains_key(&bound3),
        "bound3 was dropped on transient re-registration failure"
    );
    assert!(
        !neighbour_hosts(&h3, &peer3, &hosted3),
        "failed same-key transient replacement must forget deferred peer state"
    );
}

/// #6686 (review round 2): an aged unpromoted transport sitting over a
/// pre-existing ghost must remain zombie-collectible (no mutual GC deadlock
/// with `ghost_sweep`), and tearing down an unpromoted transport via
/// `drop_zombie_connection`, `drop_connection_by_addr`, or `TransportClosed`
/// must leave the pre-existing ghost intact (not pruned under `own_pub_key`
/// or a wrong key, and not leaking the ghost's neighbour state) so
/// `ghost_sweep` then collects the ghost under its real key.
#[tokio::test(start_paused = true)]
async fn zombie_sweep_and_teardown_of_unpromoted_transport_over_ghost_leave_ghost_for_ghost_sweep()
{
    let (mut h, disconnects) = ghost_harness("ghost-zombie-no-deadlock").await;
    let addr_zombie: SocketAddr = "100.64.76.40:7640".parse().unwrap();
    let addr_drop: SocketAddr = "100.64.76.41:7641".parse().unwrap();
    let addr_closed: SocketAddr = "100.64.76.42:7642".parse().unwrap();

    let key_zombie = add_ghost(&h, addr_zombie);
    let hosted_zombie = seed_neighbour_hosting(&h, &key_zombie);
    let key_drop = add_ghost(&h, addr_drop);
    let hosted_drop = seed_neighbour_hosting(&h, &key_drop);
    let key_closed = add_ghost(&h, addr_closed);
    let hosted_closed = seed_neighbour_hosting(&h, &key_closed);

    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    for addr in [addr_zombie, addr_drop, addr_closed] {
        h.accept_expected_unkeyed(addr).await;
        assert!(!h.mgr.connections[&addr].promoted, "premise: unpromoted");
        assert!(cm.is_transient(addr), "premise: holds transient slot");
        cm.mark_peer_ready(addr);
        assert!(cm.is_marked_ready(addr), "premise: marked ready");
    }

    // 1. Advance into `(90s, 180s]` (past `transient_ttl * 3` = 90s, strictly
    //    below `absolute_zombie_threshold` = 180s) so `has_pending` in
    //    `zombie_sweep::plan_sweep` is exercised non-vacuously.
    tokio::time::advance(Duration::from_secs(120)).await;
    let now = Instant::now();
    let handshake = h.handshake.clone();
    let mut zstate = zombie_sweep::ZombieSweepState::new(now);
    h.mgr
        .sweep_zombie_transports(&handshake, &mut zstate, &mut h.state, true)
        .await;

    for (addr, ghost_key, hosted) in [
        (addr_zombie, &key_zombie, &hosted_zombie),
        (addr_drop, &key_drop, &hosted_drop),
        (addr_closed, &key_closed, &hosted_closed),
    ] {
        assert!(
            !h.mgr.connections.contains_key(&addr),
            "aged unpromoted transport over ghost must be zombie-reaped"
        );
        assert!(
            !cm.is_transient(addr),
            "prune_unpromoted_transport must release the transient slot"
        );
        assert!(
            !cm.is_marked_ready(addr),
            "prune_unpromoted_transport must clear stale ready_peers"
        );
        assert!(
            in_ring(&h, addr),
            "tearing down unpromoted transport must leave pre-existing ghost intact"
        );
        assert_eq!(h.ring_key_at(addr).as_ref(), Some(ghost_key));
        assert!(
            disconnects.for_addr(addr).is_empty(),
            "no disconnect event logged under wrong/own key for unpromoted transport"
        );
        assert!(
            neighbour_hosts(&h, ghost_key, hosted),
            "ghost neighbour state stays intact until ghost_sweep runs"
        );
    }

    // Also verify explicit `drop_connection_by_addr` (including tracked tx
    // pruning) and `TransportClosed` over a ghost leave the ghost intact while
    // cleaning up the transport's transient slot, readiness, and tracked txs.
    h.accept_expected_unkeyed(addr_drop).await;
    cm.mark_peer_ready(addr_drop);
    let tracked_tx = Transaction::new::<ConnectMsg>();
    h.mgr
        .bridge
        .op_manager
        .ring
        .live_tx_tracker
        .add_transaction(addr_drop, tracked_tx);
    assert!(
        h.mgr
            .drop_connection_by_addr(
                addr_drop,
                &handshake,
                crate::tracing::DisconnectReason::ConnectionLimitReached,
                &mut h.state,
            )
            .await
    );
    assert!(in_ring(&h, addr_drop));
    assert!(!cm.is_transient(addr_drop));
    assert!(!cm.is_marked_ready(addr_drop));
    assert!(
        h.mgr
            .bridge
            .op_manager
            .ring
            .live_tx_tracker
            .prune_transactions_from_peer(addr_drop)
            .is_empty(),
        "prune_unpromoted_transport must prune live_tx_tracker entries"
    );
    assert!(disconnects.for_addr(addr_drop).is_empty());

    h.accept_expected_unkeyed(addr_closed).await;
    cm.mark_peer_ready(addr_closed);
    h.transport_closed(addr_closed).await;
    assert!(in_ring(&h, addr_closed));
    assert!(!cm.is_transient(addr_closed));
    assert!(!cm.is_marked_ready(addr_closed));
    assert!(disconnects.for_addr(addr_closed).is_empty());

    // 2. With transports gone (`GhostBlocker::Transport` lifted), `ghost_sweep`
    //    removes all three ghosts cleanly under their real keys.
    two_ghost_sweeps(&mut h, Instant::now()).await;
    for (addr, ghost_key, hosted) in [
        (addr_zombie, &key_zombie, &hosted_zombie),
        (addr_drop, &key_drop, &hosted_drop),
        (addr_closed, &key_closed, &hosted_closed),
    ] {
        assert!(!in_ring(&h, addr), "ghost_sweep reaped the ghost");
        assert!(
            !neighbour_hosts(&h, ghost_key, hosted),
            "ghost_sweep forgot the real ghost key's neighbour state"
        );
        assert_eq!(
            disconnects.for_addr(addr),
            vec![format!(
                "{:?}",
                crate::tracing::DisconnectReason::Explicit("no_transport".into())
            )]
        );
    }
}

/// #6686 (review round 2): when replacing a promoted connection at
/// `min_ready_connections` sets `broadcast_ready = Some(false)`, and
/// `release_identity` promotes a pending claimant restoring readiness, the
/// final deferred flush in `handle_successful_connection` must NOT broadcast a
/// stale `ReadyState(false)`.
#[tokio::test]
async fn handle_successful_connection_final_flush_suppresses_stale_unready_after_claim_promotion() {
    let (mut h, _disconnects) = ghost_harness_with(
        "ghost-stale-unready-final-flush",
        |config| {
            config.min_number_conn = Some(2);
            config.relay_ready_connections = Some(2);
            config.max_number_conn = Some(4);
        },
        true,
    )
    .await;
    let live: SocketAddr = "100.64.76.43:7643".parse().unwrap();
    let old_addr: SocketAddr = "100.64.76.44:7644".parse().unwrap();
    let claimant: SocketAddr = "100.64.76.45:7645".parse().unwrap();
    let key_old = key();

    h.dial(live, &key()).await;
    h.dial(old_addr, &key_old).await;
    // Pending promoting claimant for `key_old` at `claimant`.
    h.accept_expected(claimant, &key_old).await;
    assert_eq!(h.pending_on(claimant), Some(true), "premise: pending claim");
    assert_eq!(h_count(&h), 2, "premise: at min_ready_connections");
    assert!(
        h.mgr
            .bridge
            .op_manager
            .ring
            .connection_manager
            .is_self_ready(),
        "premise: ready"
    );
    let _ = drain_ready_broadcasts(&mut h).await;

    // A new unidentified inbound arrives at `old_addr`, replacing the promoted
    // `old_addr` connection (dropping count 2 -> 1, `broadcast_ready =
    // Some(false)`). `release_identity` promotes `claimant` (count 1 -> 2,
    // restoring readiness and broadcasting `true`). The final flush must NOT
    // emit a stale `false`.
    h.accept_expected_unkeyed(old_addr).await;

    assert!(
        h.mgr
            .bridge
            .op_manager
            .ring
            .connection_manager
            .is_self_ready(),
        "node is ready again through promoted claimant"
    );
    let broadcasts = drain_ready_broadcasts(&mut h).await;
    assert!(
        !broadcasts.contains(&false),
        "final deferred flush must not emit stale ReadyState(false) when already ready: {broadcasts:?}"
    );
}

/// #6686 (review round 2): `key_in_ring` must not treat an unpromoted transport
/// bound to `peer_a` sitting over a different-key ghost as keeping `peer_a` in
/// the ring when `peer_a`'s real ring connection closes.
#[tokio::test]
async fn key_in_ring_ignores_unpromoted_transport_over_different_key_ghost() {
    let (mut h, _disconnects) =
        ghost_harness_with("ghost-key-in-ring-unpromoted", |_| {}, false).await;
    let real_addr: SocketAddr = "100.64.76.46:7646".parse().unwrap();
    let ghost_addr: SocketAddr = "100.64.76.47:7647".parse().unwrap();
    let peer_a = key();
    let ghost_key = add_ghost(&h, ghost_addr);
    assert_ne!(peer_a, ghost_key);

    // `peer_a` is promoted at `real_addr` and holds neighbour hosting state.
    h.dial(real_addr, &peer_a).await;
    let hosted = seed_neighbour_hosting(&h, &peer_a);
    // An unpromoted transport bound to `peer_a` sits over `ghost_key`'s ghost
    // at `ghost_addr` (staged by inserting + binding directly after closing
    // `real_addr`'s index, or via a pending claim with `promote = false`).
    h.accept(ghost_addr).await;
    assert_eq!(
        h.mgr
            .bind_identity(ghost_addr, &peer_a, IdentitySource::Claimed, Some(false)),
        BindOutcome::Held(real_addr),
        "premise: non-promoting pending claim for peer_a over different-key ghost"
    );

    // Closing `real_addr` binds `ghost_addr` to `peer_a` WITHOUT promoting it
    // (`promote = false`), leaving `peer_a` bound at `ghost_addr` over
    // `ghost_key`'s ghost. `forget_peer_state_unless_in_ring` must forget
    // `peer_a`'s neighbour state because `ring_key_at(ghost_addr)` is
    // `ghost_key`, not `peer_a`.
    h.transport_closed(real_addr).await;

    assert_eq!(h.mgr.connections[&ghost_addr].pub_key(), Some(&peer_a));
    assert_eq!(h.ring_key_at(ghost_addr).as_ref(), Some(&ghost_key));
    assert!(
        !neighbour_hosts(&h, &peer_a, &hosted),
        "unpromoted transport over a different-key ghost must not keep peer_a's neighbour state"
    );
}

/// #6686 (review round 2): arriving unpromoted over a ghost resets the
/// dashboard `network_status` entry on arrival so a later cap-refused
/// `promote_existing_connection` (which skips `record_peer_disconnected` via
/// `prune_replaced_ghost`) neither drops the live transport from the dashboard
/// nor leaves the removed ghost's `PeerKeyLocation` displayed.
#[tokio::test]
async fn dashboard_resets_ghost_entry_on_unpromoted_arrival_and_preserves_across_refused_replace() {
    let _scope = crate::node::network_status::ScopedStatus::new();
    crate::node::network_status::init(31337, Default::default(), "test".to_string());

    let ghost: SocketAddr = "100.64.76.48:7648".parse().unwrap();
    let (mut h, _disconnects, ghost_key) = ghost_at_cap("ghost-dashboard-reset", ghost).await;
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    // Third entry past cap so promotion stays refused even after removing ghost.
    let extra: SocketAddr = "100.64.76.49:7649".parse().unwrap();
    cm.insert_raw_connection_for_test(
        Location::from_address(&extra),
        PeerKeyLocation::new(key(), extra),
    );
    // Seed the ghost's old PeerKeyLocation on the dashboard.
    let ghost_pkl = PeerKeyLocation::new(ghost_key.clone(), ghost);
    crate::node::network_status::record_peer_connected(
        ghost,
        Some(Location::from_address(&ghost).as_f64()),
        Some(ghost_pkl),
    );

    // Unidentified inbound transport arrives over the ghost: dashboard entry
    // must be reset to `(location: None, peer_id: None)` rather than keeping
    // the ghost's PeerKeyLocation.
    h.accept(ghost).await;
    let snap_after_accept = crate::node::network_status::get_snapshot().expect("status");
    let peer_after_accept = snap_after_accept
        .peers
        .iter()
        .find(|p| p.address == ghost)
        .expect("live arriving transport present on dashboard");
    assert_eq!(
        peer_after_accept.location, None,
        "ghost location cleared on unpromoted arrival"
    );

    // Cap-refused promotion replaces the ghost via `prune_replaced_ghost`
    // (skipping `record_peer_disconnected`), keeping the live arriving
    // transport on the dashboard without the removed ghost's location.
    let promotion = h
        .mgr
        .promote_existing_connection(ghost, &key(), None, &mut h.state)
        .await;
    assert_eq!(promotion, Promotion::Refused);
    let snap_after_refusal = crate::node::network_status::get_snapshot().expect("status");
    let peer_after_refusal = snap_after_refusal
        .peers
        .iter()
        .find(|p| p.address == ghost)
        .expect("prune_replaced_ghost must not erase the arriving transport from dashboard");
    assert_eq!(peer_after_refusal.location, None);
}

/// #6686 (review round 2): replacing a ring-promoted connection with an
/// arriving `is_transient == true` connection must still prune the old ring
/// entry via `Ring::prune_connection` rather than mistaking line-top
/// `try_register_transient` for the old connection being transient.
#[tokio::test]
async fn replacing_a_promoted_connection_with_transient_arrival_prunes_old_ring_entry() {
    let (mut h, disconnects) =
        ghost_harness_with("ghost-replace-promoted-by-transient", |_| {}, false).await;
    let addr: SocketAddr = "100.64.76.50:7650".parse().unwrap();
    let old_key = key();

    h.dial(addr, &old_key).await;
    assert!(h.mgr.connections[&addr].promoted, "premise: promoted");
    assert!(in_ring(&h, addr), "premise: in ring");
    let hosted = seed_neighbour_hosting(&h, &old_key);

    // An unidentified transient inbound arrives at `addr`, replacing the
    // promoted connection.
    h.accept(addr).await;

    assert!(
        !in_ring(&h, addr),
        "old promoted ring entry must be pruned, not left behind as a ghost"
    );
    assert!(
        !neighbour_hosts(&h, &old_key, &hosted),
        "old peer's neighbour state must be forgotten"
    );
    assert_eq!(
        disconnects.for_addr(addr),
        vec![format!(
            "{:?}",
            crate::tracing::DisconnectReason::Explicit("replaced_by_new_connection".into())
        )],
        "old promoted connection must emit replaced_by_new_connection disconnect"
    );
}

/// #6686 (item 9): when an established ring entry has lost its
/// `location_for_peer` mapping, `add_connection_detailed` scans
/// `connections_by_location` to relocate it in place:
/// - below cap, re-adding at a new location does not insert a duplicate entry
///   while repairing `location_for_peer`;
/// - at cap, `promote_existing_connection` over an unmapped same-key ghost
///   succeeds (`Promotion::Promoted`), marks `entry.promoted = true`, repairs
///   `location_for_peer`, delivers `SetPeerIdentity`, and survives
///   `zombie_sweep`.
#[tokio::test(start_paused = true)]
async fn unmapped_same_key_entry_relocates_without_duplication_or_cap_refusal() {
    // Part A: below cap, relocating an unmapped entry must not duplicate it in
    // `connections_by_location`.
    let (h1, _disconnects1) = ghost_harness_with(
        "ghost-unmapped-below-cap",
        |config| {
            config.max_number_conn = Some(4);
        },
        true,
    )
    .await;
    let addr1: SocketAddr = "100.64.76.51:7651".parse().unwrap();
    let peer1 = key();
    let cm1 = h1.mgr.bridge.op_manager.ring.connection_manager.clone();
    let old_loc = Location::new(0.25);
    let new_loc = Location::new(0.75);
    cm1.insert_raw_connection_for_test(old_loc, PeerKeyLocation::new(peer1.clone(), addr1));
    assert!(cm1.get_configured_location_for_peer(addr1).is_none());
    assert_eq!(cm1.connection_count(), 1);

    let added = h1
        .mgr
        .bridge
        .op_manager
        .ring
        .add_connection_reporting_with_tx(new_loc, PeerId::new(peer1.clone(), addr1), false, None)
        .await;
    assert!(added.added, "relocating an unmapped entry must succeed");
    assert_eq!(
        cm1.connection_count(),
        1,
        "relocating an unmapped entry below cap must not push a duplicate SocketAddr"
    );
    assert_eq!(
        cm1.get_configured_location_for_peer(addr1),
        Some(new_loc),
        "location_for_peer must be repaired to the new location"
    );

    // Part B: at cap, `promote_existing_connection` over an unmapped same-key
    // ghost succeeds, sets `entry.promoted`, delivers `SetPeerIdentity`, and
    // survives `zombie_sweep`.
    let ghost2: SocketAddr = "100.64.76.52:7652".parse().unwrap();
    let filler2: SocketAddr = "100.64.76.53:7653".parse().unwrap();
    let (mut h2, disconnects2) = ghost_harness_with(
        "ghost-unmapped-promote-cap",
        |config| {
            config.min_number_conn = Some(1);
            config.max_number_conn = Some(2);
        },
        true,
    )
    .await;
    let ghost_key2 = key();
    let cm2 = h2.mgr.bridge.op_manager.ring.connection_manager.clone();
    cm2.insert_raw_connection_for_test(
        Location::from_address(&ghost2),
        PeerKeyLocation::new(ghost_key2.clone(), ghost2),
    );
    add_ghost(&h2, filler2);
    assert!(cm2.get_configured_location_for_peer(ghost2).is_none());
    assert_eq!(cm2.connection_count(), 2, "premise: at cap");

    h2.accept(ghost2).await;
    h2.connect_peer(PeerKeyLocation::new(ghost_key2.clone(), ghost2))
        .await;
    assert!(h2.mgr.connections.contains_key(&ghost2));
    assert!(
        h2.mgr.connections[&ghost2].promoted,
        "entry must be marked promoted"
    );
    assert!(
        cm2.get_configured_location_for_peer(ghost2).is_some(),
        "location_for_peer must be repaired"
    );
    assert_eq!(h_count(&h2), 2, "net-zero relocation at cap");
    assert!(disconnects2.for_addr(ghost2).is_empty());
    assert_eq!(
        h2.transport_keys(ghost2).await,
        vec![ghost_key2],
        "SetPeerIdentity must be delivered"
    );

    // Survives zombie_sweep past transient_ttl * 3.
    tokio::time::advance(Duration::from_secs(120)).await;
    let handshake = h2.handshake.clone();
    let mut zstate = zombie_sweep::ZombieSweepState::new(Instant::now());
    h2.mgr
        .sweep_zombie_transports(&handshake, &mut zstate, &mut h2.state, true)
        .await;
    assert!(
        h2.mgr.connections.contains_key(&ghost2),
        "promoted connection over unmapped same-key ghost must survive zombie_sweep"
    );
}

/// #6686 (review round 3): both `key_in_ring` and `ghost_blocker`'s
/// `holds_slot_there` must require `entry.promoted` so an unpromoted transport
/// bound to `K` sitting over a stale same-key ghost cannot masquerade as a
/// promoted ring connection.
#[tokio::test]
async fn key_in_ring_and_ghost_blocker_require_promoted_entry_over_same_key_ghost() {
    let (mut h, _disconnects) = ghost_harness_with("ghost-same-key-promoted", |_| {}, false).await;
    let real_addr: SocketAddr = "100.64.76.54:7654".parse().unwrap();
    let ghost_same: SocketAddr = "100.64.76.55:7655".parse().unwrap();
    let ghost_other: SocketAddr = "100.64.76.56:7656".parse().unwrap();
    let peer_k = key();
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();

    // `peer_k` has a real promoted ring connection at `real_addr` and two
    // stale same-key ghosts at `ghost_same` and `ghost_other`.
    h.dial(real_addr, &peer_k).await;
    let hosted = seed_neighbour_hosting(&h, &peer_k);
    cm.insert_raw_connection_for_test(
        Location::from_address(&ghost_same),
        PeerKeyLocation::new(peer_k.clone(), ghost_same),
    );
    cm.insert_raw_connection_for_test(
        Location::from_address(&ghost_other),
        PeerKeyLocation::new(peer_k.clone(), ghost_other),
    );

    // An unpromoted transport arrives at `ghost_same` with a non-promoting
    // pending claim for `peer_k`.
    h.accept(ghost_same).await;
    assert_eq!(
        h.mgr
            .bind_identity(ghost_same, &peer_k, IdentitySource::Claimed, Some(false)),
        BindOutcome::Held(real_addr),
        "premise: non-promoting pending claim over same-key ghost"
    );

    // Closing `real_addr` binds `ghost_same` to `peer_k` WITHOUT promoting it.
    // `key_in_ring` must NOT treat unpromoted `ghost_same` as a promoted ring
    // connection, so `peer_k`'s neighbour state is forgotten.
    h.transport_closed(real_addr).await;
    assert_eq!(h.mgr.connections[&ghost_same].pub_key(), Some(&peer_k));
    assert!(!h.mgr.connections[&ghost_same].promoted);
    assert!(
        !neighbour_hosts(&h, &peer_k, &hosted),
        "unpromoted transport over same-key ghost must not keep peer_k's neighbour state via key_in_ring"
    );

    // And `ghost_blocker` for `ghost_other` must see `KeyBound` because
    // `ghost_same` is bound to `peer_k` and NOT promoted into the ring.
    assert_eq!(
        h.mgr
            .ghost_blocker(false, ghost_other, &peer_k, Instant::now()),
        Some(ghost_sweep::GhostBlocker::KeyBound),
        "unpromoted transport over same-key ghost must still block other ghosts with KeyBound"
    );
}

/// #6686 (review round 3): `replace_quiet_holder` must not mark a pending
/// claimant for promotion when the quiet holder itself is unpromoted over a
/// pre-existing ghost.
#[tokio::test]
async fn replace_quiet_holder_over_ghost_does_not_promote_claimant() {
    let (mut h, _disconnects) = ghost_harness_with("ghost-quiet-unpromoted", |_| {}, false).await;
    let quiet_over_ghost: SocketAddr = "100.64.76.57:7657".parse().unwrap();
    let arriving: SocketAddr = "100.64.76.58:7658".parse().unwrap();
    let peer_k = key();
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();

    // Place a same-key ghost at `quiet_over_ghost`, then attach an unpromoted
    // keyed transient transport bound to `peer_k` over it.
    cm.insert_raw_connection_for_test(
        Location::from_address(&quiet_over_ghost),
        PeerKeyLocation::new(peer_k.clone(), quiet_over_ghost),
    );
    h.use_addr(quiet_over_ghost);
    let clock = ReceiptClock::default();
    h.mgr
        .handle_successful_connection(
            Some(PeerKeyLocation::new(peer_k.clone(), quiet_over_ghost)),
            Box::new(IdleConnection {
                addr: quiet_over_ghost,
                receipt: Some(clock.stamp()),
                native_joiner: None,
            }),
            &mut h.state,
            true,
            &h.handshake,
            IdentitySource::Dialled,
            None,
        )
        .await
        .expect("handle_successful_connection");
    assert!(
        !h.mgr.connections[&quiet_over_ghost].promoted,
        "premise: quiet holder over ghost is unpromoted"
    );
    clock.go_quiet(identity::HOLD_WINDOW + Duration::from_secs(1));

    // A transient connection for `peer_k` arrives at `arriving` (`promote = false`),
    // triggering `HeldByQuiet(quiet_over_ghost)` -> `replace_quiet_holder`.
    // Because `quiet_over_ghost` was not promoted, `replace_quiet_holder` must
    // NOT promote `arriving` into the ring, and must leave the pre-existing
    // ghost at `quiet_over_ghost` intact for `ghost_sweep`.
    h.establish(
        arriving,
        Some(PeerKeyLocation::new(peer_k.clone(), arriving)),
        true,
    )
    .await;

    assert!(
        !h.mgr.connections.contains_key(&quiet_over_ghost),
        "quiet holder closed"
    );
    assert!(
        in_ring(&h, quiet_over_ghost),
        "pre-existing ghost at quiet holder's address left intact for ghost_sweep"
    );
    assert_eq!(h.mgr.connections[&arriving].pub_key(), Some(&peer_k));
    assert!(
        !h.mgr.connections[&arriving].promoted && !in_ring(&h, arriving),
        "claimant must not be promoted when the quiet holder was unpromoted over a ghost"
    );
}

/// #6686 (review round 3): when replacing a promoted connection at
/// `min_ready_connections` fails transient re-registration before insert, the
/// early-return `flush_deferred_ready_state` emits `ReadyState(false)` when
/// still unready.
#[tokio::test]
async fn transient_budget_exhaustion_early_return_flushes_readiness_accurately() {
    // Stage `max_number_conn = 1`, `relay_ready_connections = 2`,
    // `transient_budget = 1`, with two ring entries (`old_a` + `live_a`) so
    // the node starts ready. Replacing `old_a` with a transient inbound drops
    // count 2 -> 1 (`became_unready = true`); `release_identity` tries to
    // promote `claimant_a`, hits the cap, and `count_outside_ring` claims
    // the sole transient slot. `old_a`'s post-teardown `try_register_transient`
    // then fails while unready (`1 < 2`) and must flush `ReadyState(false)`.
    let (mut ha, _) = ghost_harness_with(
        "ghost-budget-early-unready",
        |config| {
            config.min_number_conn = Some(1);
            config.relay_ready_connections = Some(2);
            config.max_number_conn = Some(1);
            config.transient_budget = 1;
        },
        false,
    )
    .await;
    let live_a: SocketAddr = "100.64.76.59:7659".parse().unwrap();
    let old_a: SocketAddr = "100.64.76.60:7660".parse().unwrap();
    let claimant_a: SocketAddr = "100.64.76.61:7661".parse().unwrap();
    ha.use_addr(old_a);
    let key_a = key();
    ha.dial(old_a, &key_a).await;
    let cma = ha.mgr.bridge.op_manager.ring.connection_manager.clone();
    // Insert a second ring entry so count = 2 == relay_ready_connections (and > cap = 1).
    cma.insert_raw_connection_for_test(
        Location::from_address(&live_a),
        PeerKeyLocation::new(key(), live_a),
    );
    assert_eq!(cma.connection_count(), 2);
    assert!(cma.is_self_ready(), "premise: ready at 2");
    let _rx_a = insert_synthetic_connection(&mut ha, claimant_a, 8);
    assert_eq!(
        ha.mgr
            .bind_identity(claimant_a, &key_a, IdentitySource::Claimed, Some(true)),
        BindOutcome::Held(old_a),
        "premise: promoting claimant waiting on old_a"
    );
    let _ = drain_ready_broadcasts(&mut ha).await;

    ha.mgr
        .handle_successful_connection(
            None,
            Box::new(IdleConnection::new(old_a)),
            &mut ha.state,
            true,
            &ha.handshake,
            IdentitySource::Dialled,
            None,
        )
        .await
        .expect("handle_successful_connection");

    assert!(
        !ha.mgr.connections.contains_key(&old_a),
        "old_a dropped on transient budget exhaustion at line 3110"
    );
    assert!(!cma.is_self_ready(), "dropped below readiness threshold");
    assert_eq!(
        drain_ready_broadcasts(&mut ha).await,
        vec![false],
        "early return must flush ReadyState(false) when still unready"
    );
}

/// #6686 (review round 4): when an established ghost sits in
/// `connections_by_location[old_loc]` while `location_for_peer` points to a
/// stale bucket `new_loc` (e.g. from `record_pending_location` after a lost
/// mapping), `prune_connection` must fall back to scanning
/// `connections_by_location` so `replace_ring_entry_at` removes the ghost and
/// `promote_existing_connection` at `max_connections` succeeds.
#[tokio::test]
async fn replacing_a_ghost_with_stale_location_mapping_removes_ghost_at_cap() {
    let ghost: SocketAddr = "100.64.76.65:7665".parse().unwrap();
    let filler: SocketAddr = "100.64.76.66:7666".parse().unwrap();
    let (mut h, disconnects) = ghost_harness_with(
        "ghost-stale-bucket-prune",
        |config| {
            config.min_number_conn = Some(1);
            config.max_number_conn = Some(2);
        },
        true,
    )
    .await;
    let ghost_key = key();
    let other_key = key();
    assert_ne!(ghost_key, other_key);
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    let old_loc = Location::new(0.2);
    let stale_loc = Location::new(0.8);
    cm.insert_raw_connection_for_test(old_loc, PeerKeyLocation::new(ghost_key.clone(), ghost));
    add_ghost(&h, filler);
    // Simulate `record_pending_location(ghost, stale_loc)` when `location_for_peer`
    // was missing, leaving `location_for_peer[ghost] = stale_loc` while the
    // established entry sits in `cbl[old_loc]`.
    cm.record_pending_location(ghost, stale_loc);
    assert_eq!(cm.get_configured_location_for_peer(ghost), Some(stale_loc));
    assert_eq!(cm.connection_count(), 2, "premise: at cap");

    h.accept(ghost).await;
    let promotion = h
        .mgr
        .promote_existing_connection(ghost, &other_key, None, &mut h.state)
        .await;
    assert_eq!(
        promotion,
        Promotion::Promoted,
        "stale-bucket ghost must be removed so promotion at cap succeeds"
    );
    assert_eq!(h.ring_key_at(ghost).as_ref(), Some(&other_key));
    assert_eq!(cm.connection_count(), 2, "still exactly 2 ring entries");
    assert_eq!(
        disconnects.for_addr(ghost),
        vec![format!(
            "{:?}",
            crate::tracing::DisconnectReason::Explicit("no_transport".into())
        )]
    );
}

/// #6686 (review round 4): if an earlier drop in a `sweep_zombie_transports`
/// slice releases an identity and promotes a pending claimant that was also
/// scheduled in the same slice, `sweep_zombie_transports` must skip the
/// freshly promoted connection and exclude it from reap counts.
#[tokio::test(start_paused = true)]
async fn zombie_sweep_skips_claimant_promoted_earlier_in_same_slice() {
    let (mut h, _disconnects) = ghost_harness_with(
        "ghost-zombie-mid-slice-promote",
        |config| {
            config.max_number_conn = Some(4);
        },
        false,
    )
    .await;
    let holder: SocketAddr = "100.64.76.67:7667".parse().unwrap();
    let claimant: SocketAddr = "100.64.76.68:7668".parse().unwrap();
    let peer_k = key();

    // Insert `holder` (unpromoted transient bound to `peer_k`) and `claimant`
    // (unpromoted, with a promoting pending claim on `peer_k`) at t=0.
    // Order addresses so `holder` is visited before `claimant` in the slice
    // (`holder` is slightly older so `plan_sweep` orders it first).
    h.establish(
        holder,
        Some(PeerKeyLocation::new(peer_k.clone(), holder)),
        true,
    )
    .await;
    tokio::time::advance(Duration::from_secs(5)).await;
    h.accept_expected_unkeyed(claimant).await;
    assert_eq!(
        h.mgr
            .bind_identity(claimant, &peer_k, IdentitySource::Claimed, Some(true)),
        BindOutcome::Held(holder),
        "premise: claimant holds promoting pending claim behind unpromoted holder"
    );
    assert!(!h.mgr.connections[&holder].promoted);
    assert!(!h.mgr.connections[&claimant].promoted);

    // Advance past `transient_ttl * 3` (90s) so BOTH are planned in one slice,
    // with `holder` (older) reaped first.
    tokio::time::advance(Duration::from_secs(120)).await;
    let handshake = h.handshake.clone();
    let mut zstate = zombie_sweep::ZombieSweepState::new(Instant::now());
    h.mgr
        .sweep_zombie_transports(&handshake, &mut zstate, &mut h.state, true)
        .await;

    assert!(
        !h.mgr.connections.contains_key(&holder),
        "aged unpromoted holder was reaped"
    );
    assert!(
        h.mgr.connections.contains_key(&claimant),
        "claimant promoted mid-slice must NOT be reaped"
    );
    assert!(
        h.mgr.connections[&claimant].promoted && in_ring(&h, claimant),
        "claimant is now promoted in the ring"
    );
    assert_eq!(
        zstate.dropped_since_report(),
        1,
        "only the actually dropped holder is counted in slice drops"
    );
}

/// #4233 / #6686: in simulation networks where `apply_preseeded_connections`
/// injects ring entries with `mark_preseeded` (replacing only the CONNECT
/// handshake), the first transport opened for a preseeded peer without
/// promoting through CONNECT (a regular node's transient gateway bootstrap
/// dial, or an unidentified inbound lazy dial) backs the preseeded ring entry
/// directly (`promoted == true`, not held as transient so `k_closest` does not
/// skip it and `zombie_sweep` does not reap it).
#[tokio::test(start_paused = true)]
async fn preseeded_ring_entry_backs_transient_and_inbound_transports_without_holding_transient() {
    let (mut h, _disconnects) = ghost_harness_with("ghost-preseed-first-use", |_| {}, false).await;
    let gw_addr: SocketAddr = "100.64.76.69:7669".parse().unwrap();
    let peer_addr: SocketAddr = "100.64.76.70:7670".parse().unwrap();
    let other_addr: SocketAddr = "100.64.76.71:7671".parse().unwrap();
    let native_join_addr: SocketAddr = "100.64.76.72:7672".parse().unwrap();
    let native_same_addr: SocketAddr = "100.64.76.73:7673".parse().unwrap();
    let gw_key = add_ghost(&h, gw_addr);
    let peer_key = add_ghost(&h, peer_addr);
    let preseed_other_key = add_ghost(&h, other_addr);
    let preseed_native_diff_key = add_ghost(&h, native_join_addr);
    let preseed_native_same_key = add_ghost(&h, native_same_addr);
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    cm.mark_preseeded(gw_addr);
    cm.mark_preseeded(peer_addr);
    cm.mark_preseeded(other_addr);
    cm.mark_preseeded(native_join_addr);
    cm.mark_preseeded(native_same_addr);

    // Case 1: regular node opens a `transient: true` QUIC-native gateway
    // bootstrap dial (`IdentitySource::Proven`, `peer_id == Some`,
    // `promote_to_ring == false`) to its preseeded gateway.
    h.use_addr(gw_addr);
    h.mgr
        .handle_successful_connection(
            Some(PeerKeyLocation::new(gw_key.clone(), gw_addr)),
            Box::new(IdleConnection::new(gw_addr)),
            &mut h.state,
            true,
            &h.handshake,
            IdentitySource::Proven,
            None,
        )
        .await
        .expect("handle_successful_connection");
    assert!(
        h.mgr.connections[&gw_addr].promoted,
        "transient QUIC-native dial to preseeded gateway backs the preseeded ring entry"
    );
    assert_eq!(h.mgr.connections[&gw_addr].pub_key(), Some(&gw_key));
    assert!(
        !cm.is_transient(gw_addr),
        "preseeded gateway must not be held as transient (k_closest would skip it)"
    );

    // Case 2: node receives an unidentified inbound lazy dial from a preseeded
    // neighbor (`peer_id == None`, non-`Proven`, `promote_to_ring == false`).
    // It binds `peer_key` and backs the preseeded ring entry.
    h.accept(peer_addr).await;
    assert!(
        h.mgr.connections[&peer_addr].promoted,
        "unidentified inbound from preseeded neighbor backs the preseeded ring entry"
    );
    assert_eq!(
        h.mgr.connections[&peer_addr].pub_key(),
        Some(&peer_key),
        "promoted preseeded inbound must bind the preseeded ring key"
    );
    assert!(
        !cm.is_transient(peer_addr),
        "preseeded neighbor must not be held as transient"
    );

    // Case 3: a different-key transient arrival at a preseeded address does
    // NOT mark `promoted = true` or drop its transient slot.
    let wrong_key = key();
    assert_ne!(wrong_key, preseed_other_key);
    h.establish(
        other_addr,
        Some(PeerKeyLocation::new(wrong_key, other_addr)),
        true,
    )
    .await;
    assert!(
        !h.mgr.connections[&other_addr].promoted,
        "different-key transient over preseeded entry must stay unpromoted"
    );
    assert!(
        cm.is_transient(other_addr),
        "different-key transient over preseeded entry must keep its transient slot"
    );

    // Case 4: `accept_native_join` with a different proven key over a preseeded
    // entry must NOT mark `promoted = true` and keeps its transient slot,
    // whereas `accept_native_join` with the matching preseeded key binds the
    // key, marks `promoted = true`, and drops its transient slot.
    let wrong_native_key = key();
    assert_ne!(wrong_native_key, preseed_native_diff_key);
    h.use_addr(native_join_addr);
    h.mgr
        .accept_native_join(
            Box::new(IdleConnection::new(native_join_addr)),
            wrong_native_key.clone(),
            &mut h.state,
            &h.handshake,
        )
        .await
        .expect("accept_native_join diff");
    assert!(
        !h.mgr.connections[&native_join_addr].promoted,
        "different-key accept_native_join over preseeded entry must stay unpromoted"
    );
    assert!(cm.is_transient(native_join_addr));

    h.use_addr(native_same_addr);
    h.mgr
        .accept_native_join(
            Box::new(IdleConnection::new(native_same_addr)),
            preseed_native_same_key.clone(),
            &mut h.state,
            &h.handshake,
        )
        .await
        .expect("accept_native_join same");
    assert!(
        h.mgr.connections[&native_same_addr].promoted,
        "matching-key accept_native_join over preseeded entry backs the preseeded ring entry"
    );
    assert_eq!(
        h.mgr.connections[&native_same_addr].pub_key(),
        Some(&preseed_native_same_key)
    );
    assert!(
        !cm.is_transient(native_same_addr),
        "matching-key preseeded native join must not remain transient"
    );

    // Preseeded links (Cases 1, 2, 4b) survive `zombie_sweep` AND their
    // listener channels remain open past `NATIVE_JOIN_REQUEST_WITHIN` (5s)
    // without `watch_native_join` closing Case 4b; the unpromoted
    // different-key transports (Cases 3, 4a) are reaped.
    tokio::time::advance(Duration::from_secs(120)).await;
    tokio::task::yield_now().await;
    let handshake = h.handshake.clone();
    let mut zstate = zombie_sweep::ZombieSweepState::new(Instant::now());
    h.mgr
        .sweep_zombie_transports(&handshake, &mut zstate, &mut h.state, true)
        .await;
    for (addr, expected_key) in [
        (gw_addr, &gw_key),
        (peer_addr, &peer_key),
        (native_same_addr, &preseed_native_same_key),
    ] {
        assert!(h.mgr.connections.contains_key(&addr));
        assert!(
            !h.mgr.connections[&addr].sender.is_closed(),
            "promoted preseeded transport at {addr} must stay open past NATIVE_JOIN_REQUEST_WITHIN"
        );
        assert_eq!(
            h.transport_keys(addr).await,
            vec![expected_key.clone()],
            "promoted preseeded transport at {addr} must receive SetPeerIdentity"
        );
    }
    assert!(!h.mgr.connections.contains_key(&other_addr));
    assert!(!h.mgr.connections.contains_key(&native_join_addr));
}

/// #6686 (review round 7): `promote_existing_connection` must not fast-return
/// `AlreadyInRing` when `entry.promoted == true` and `was_transient == None`
/// if `ring_key_at(peer_addr)` holds a different key; on cap refusal after
/// replacing that mismatched entry, `entry.promoted` must be cleared to
/// `false` so `count_outside_ring` registers a transient slot.
#[tokio::test]
async fn promote_existing_connection_mismatched_key_replaces_or_clears_promoted_on_refusal() {
    let addr: SocketAddr = "100.64.76.74:7674".parse().unwrap();
    let extra: SocketAddr = "100.64.76.75:7675".parse().unwrap();
    let (mut h, _disconnects, old_key) = ghost_at_cap("ghost-promote-mismatch-reset", addr).await;
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    // Third entry past cap so promotion stays refused even after replacing `old_key`.
    cm.insert_raw_connection_for_test(
        Location::from_address(&extra),
        PeerKeyLocation::new(key(), extra),
    );
    let _rx = insert_synthetic_connection(&mut h, addr, 8);
    h.mgr.connections.get_mut(&addr).unwrap().promoted = true;
    assert!(!cm.is_transient(addr), "premise: was_transient == None");

    let new_key = key();
    assert_ne!(new_key, old_key);
    let promotion = h
        .mgr
        .promote_existing_connection(addr, &new_key, None, &mut h.state)
        .await;
    assert_eq!(
        promotion,
        Promotion::Refused,
        "mismatched ring key must bypass fast return, replace old_key, and hit cap refusal"
    );
    assert!(
        !h.mgr.connections[&addr].promoted,
        "refusal must reset entry.promoted to false"
    );
    assert!(!in_ring(&h, addr), "old mismatched ring entry was removed");
    assert!(
        cm.is_transient(addr),
        "refused transport must be counted in transient_connections"
    );
}

/// #6686 (item 8): every production connection teardown/replacement path keeps
/// `addr_by_pub_key` synchronized with `connections`, verified by the
/// `debug_assert_matches_connections` check in `sweep_ghost_ring_entries`.
#[tokio::test(start_paused = true)]
async fn ghost_sweep_key_index_invariant_holds_across_all_teardown_and_replacement_paths() {
    let (mut h, _disconnects) =
        ghost_harness_with("ghost-key-index-lifecycle", |_| {}, false).await;
    let addr_closed: SocketAddr = "100.64.76.76:7676".parse().unwrap();
    let addr_drop: SocketAddr = "100.64.76.77:7677".parse().unwrap();
    let addr_zombie: SocketAddr = "100.64.76.78:7678".parse().unwrap();
    let addr_replace: SocketAddr = "100.64.76.79:7679".parse().unwrap();
    let k_closed = key();
    let k_drop = key();
    let k_zombie = key();
    let k_replace_old = key();
    let k_replace_new = key();

    // 1. `TransportClosed` path.
    h.dial(addr_closed, &k_closed).await;
    h.transport_closed(addr_closed).await;
    ghost_sweep_at(&mut h, Instant::now()).await;

    // 2. `drop_connection_by_addr` path.
    h.dial(addr_drop, &k_drop).await;
    let handshake = h.handshake.clone();
    assert!(
        h.mgr
            .drop_connection_by_addr(
                addr_drop,
                &handshake,
                crate::tracing::DisconnectReason::ConnectionLimitReached,
                &mut h.state,
            )
            .await
    );
    ghost_sweep_at(&mut h, Instant::now()).await;

    // 3. `drop_zombie_connection` path (non-gateway keyed transient stays
    //    unpromoted and bound to `k_zombie`, then gets zombie-reaped).
    h.establish(
        addr_zombie,
        Some(PeerKeyLocation::new(k_zombie.clone(), addr_zombie)),
        true,
    )
    .await;
    assert!(
        !h.mgr.connections[&addr_zombie].promoted,
        "premise: unpromoted"
    );
    assert_eq!(h.mgr.addr_by_pub_key.get(&k_zombie), Some(&addr_zombie));
    tokio::time::advance(Duration::from_secs(120)).await;
    let mut zstate = zombie_sweep::ZombieSweepState::new(Instant::now());
    h.mgr
        .sweep_zombie_transports(&handshake, &mut zstate, &mut h.state, true)
        .await;
    assert!(
        !h.mgr.connections.contains_key(&addr_zombie),
        "zombie sweep must reap the aged unpromoted transport"
    );
    ghost_sweep_at(&mut h, Instant::now()).await;

    // 4. `handle_successful_connection` replacement path.
    h.dial(addr_replace, &k_replace_old).await;
    h.dial(addr_replace, &k_replace_new).await;
    ghost_sweep_at(&mut h, Instant::now()).await;

    assert!(h.mgr.addr_by_pub_key.get(&k_closed).is_none());
    assert!(h.mgr.addr_by_pub_key.get(&k_drop).is_none());
    assert!(h.mgr.addr_by_pub_key.get(&k_zombie).is_none());
    assert!(h.mgr.addr_by_pub_key.get(&k_replace_old).is_none());
    assert_eq!(
        h.mgr.addr_by_pub_key.get(&k_replace_new),
        Some(&addr_replace)
    );
}

/// #6686 (item 8): `sweep_ghost_ring_entries` catches a stale `addr_by_pub_key`
/// entry whose connection was removed without releasing its identity.
#[cfg(debug_assertions)]
#[tokio::test]
#[should_panic(expected = "addr_by_pub_key maps")]
async fn ghost_sweep_debug_assert_catches_stale_key_index_entry() {
    let (mut h, _disconnects) = ghost_harness("ghost-key-index-stale-panic").await;
    let addr: SocketAddr = "100.64.76.80:7680".parse().unwrap();
    let k = key();
    h.dial(addr, &k).await;
    // Bypass `release_identity` to simulate a stale `addr_by_pub_key` entry.
    h.mgr.remove_connection(addr);
    ghost_sweep_at(&mut h, Instant::now()).await;
}

/// #6686 (item 4): `same_key_relocated` increments on genuine same-key ghost
/// relocations (updating both thread-local and process-global totals), and
/// does NOT increment on a repeat `promote_existing_connection` of an already
/// promoted link or on promoting a simulation preseeded entry.
#[tokio::test]
async fn same_key_relocated_counts_only_genuine_same_key_ghost_relocations() {
    let (mut h, _disconnects) = ghost_harness("ghost-same-key-telemetry").await;
    let ghost_addr: SocketAddr = "100.64.76.81:7681".parse().unwrap();
    let preseed_addr: SocketAddr = "100.64.76.82:7682".parse().unwrap();
    let ghost_key = add_ghost(&h, ghost_addr);
    let preseed_key = add_ghost(&h, preseed_addr);
    h.mgr
        .bridge
        .op_manager
        .ring
        .connection_manager
        .mark_preseeded(preseed_addr);

    let thread_before = ghost_removals();
    let global_before = crate::node::ghost_removal_totals();

    // 1. Genuine same-key ghost relocation increments both thread and global totals.
    h.handshake_event(
        Arrival::OutboundUdp.event(&PeerKeyLocation::new(ghost_key.clone(), ghost_addr), false),
    )
    .await;
    assert_eq!(
        ghost_removals().same_key_relocated,
        thread_before.same_key_relocated + 1
    );
    assert!(
        crate::node::ghost_removal_totals().same_key_relocated > global_before.same_key_relocated
    );

    // 2. Re-promoting the already-promoted connection does NOT increment again,
    //    both on the fast return (`was_transient == None`) and when a lingering
    //    transient slot bypasses the fast return (`&& !entry_promoted` guard).
    let after_first = ghost_removals();
    let p = h
        .mgr
        .promote_existing_connection(ghost_addr, &ghost_key, None, &mut h.state)
        .await;
    assert_eq!(p, Promotion::AlreadyInRing);
    assert_eq!(
        ghost_removals().same_key_relocated,
        after_first.same_key_relocated,
        "already-promoted connection must not increment same_key_relocated"
    );
    let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
    cm.register_transient(ghost_addr, None)
        .expect("stage lingering transient slot on already-promoted peer");
    let p_with_transient = h
        .mgr
        .promote_existing_connection(ghost_addr, &ghost_key, None, &mut h.state)
        .await;
    assert_eq!(p_with_transient, Promotion::AlreadyInRing);
    assert_eq!(
        ghost_removals().same_key_relocated,
        after_first.same_key_relocated,
        "already-promoted connection bypassing fast return must not increment same_key_relocated"
    );

    // 3. Promoting a simulation preseeded entry does NOT count as a ghost relocation.
    h.handshake_event(Arrival::OutboundUdp.event(
        &PeerKeyLocation::new(preseed_key.clone(), preseed_addr),
        false,
    ))
    .await;
    assert!(
        h.mgr
            .connections
            .get(&preseed_addr)
            .is_some_and(|e| e.promoted),
        "premise: preseeded entry was promoted"
    );
    assert_eq!(
        h.ring_key_at(preseed_addr).as_ref(),
        Some(&preseed_key),
        "premise: preseeded entry in ring under preseed_key"
    );
    assert_eq!(
        ghost_removals().same_key_relocated,
        after_first.same_key_relocated,
        "preseeded simulation entry must not increment same_key_relocated"
    );
}

/// A transaction belongs to one operation and has one driver: checked through
/// the event loop's real inbound path.
mod inbound_for_a_waiting_transaction {
    use super::super::super::dispatch::{install_pending_op_callback, record_request_target};
    use super::*;
    use crate::message::{NetMessage, NetMessageV1, NodeEvent, TransactionType};
    use crate::operations::connect::ConnectMsg;
    use crate::operations::get::{GetMsg, GetMsgResult};
    use crate::operations::put::PutMsg;
    use crate::operations::subscribe::{SubscribeMsg, SubscribeMsgResult};
    use crate::operations::test_utils::make_test_contract;
    use either::Either;
    use freenet_stdlib::prelude::{
        CodeHash, Parameters, RelatedContracts, StateDelta, StateSummary, WrappedState,
    };
    use std::time::Duration;

    const PEER: &str = "203.0.113.77:5001";
    const HTL: usize = 5;

    fn peer() -> SocketAddr {
        PEER.parse().unwrap()
    }

    fn instance() -> ContractInstanceId {
        ContractInstanceId::new([0x5a; 32])
    }

    fn get(id: Transaction) -> NetMessage {
        NetMessage::from(GetMsg::Request {
            id,
            instance_id: instance(),
            fetch_contract: false,
            htl: HTL,
            visited: VisitedPeers::new(&id),
            subscribe: false,
        })
    }

    fn subscribe(id: Transaction) -> NetMessage {
        NetMessage::from(SubscribeMsg::Request {
            id,
            instance_id: instance(),
            htl: HTL,
            visited: VisitedPeers::new(&id),
            is_renewal: false,
        })
    }

    fn put(id: Transaction) -> NetMessage {
        NetMessage::from(PutMsg::Request {
            id,
            contract: make_test_contract(b"waiting-transaction"),
            related_contracts: RelatedContracts::default(),
            value: WrappedState::new(vec![1u8; 8]),
            htl: HTL,
            skip_list: Default::default(),
        })
    }

    fn put_key() -> freenet_stdlib::prelude::ContractKey {
        make_test_contract(b"waiting-transaction").key()
    }

    fn connect(id: Transaction) -> NetMessage {
        NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request {
            id,
            payload: ConnectRequest {
                desired_location: Location::from_address(&peer()),
                joiner: PeerKeyLocation::new(TransportKeypair::new().public().clone(), peer()),
                ttl: 4,
                visited: VisitedPeers::new(&id),
                uphill_budget: 0,
                native_offer: None,
            },
        }))
    }

    fn answer_to(request: &NetMessage) -> NetMessage {
        let id = *request.id();
        match id.transaction_type() {
            TransactionType::Get => NetMessage::from(GetMsg::Response {
                id,
                instance_id: instance(),
                result: GetMsgResult::NotFound,
                hop_count: 1,
            }),
            TransactionType::Put => NetMessage::from(PutMsg::Response {
                id,
                key: put_key(),
                hop_count: 1,
            }),
            TransactionType::Subscribe => NetMessage::from(SubscribeMsg::Response {
                id,
                instance_id: instance(),
                result: SubscribeMsgResult::NotFound,
                hop_count: 1,
            }),
            other @ (TransactionType::Connect | TransactionType::Update) => {
                panic!("no answer for {other:?}")
            }
        }
    }

    /// What the event loop was asked to do while a message was handled.
    #[derive(Default)]
    struct Seen {
        completed: Vec<Transaction>,
        sent: Vec<(SocketAddr, NetMessage)>,
    }

    /// Plays the event loop until the spawned handlers have had time to end,
    /// treating a completed transaction and an op payload as the loop does.
    /// The slowest one is a stream claim, which times out after 60 s.
    async fn run_loop(h: &mut Harness) -> Seen {
        let mut seen = Seen::default();
        let end = tokio::time::Instant::now() + Duration::from_secs(90);
        loop {
            tokio::select! {
                event = h.notification_rx.notifications_receiver.recv() => {
                    if let Either::Right(NodeEvent::TransactionCompleted(tx)) =
                        event.expect("notification channel open")
                    {
                        h.state.pending_op_results.remove(&tx);
                        seen.completed.push(tx);
                    }
                }
                payload = h.notification_rx.op_execution_receiver.recv() => {
                    let (callback, msg, target) = payload.expect("op channel open");
                    install_pending_op_callback(&mut h.state, *msg.id(), callback);
                    if let Some(target) = target {
                        seen.sent.push((target, msg));
                    }
                }
                _ = tokio::time::sleep_until(end) => return seen,
            }
        }
    }

    async fn deliver(h: &mut Harness, msg: NetMessage, source: SocketAddr) -> Seen {
        let op_manager = h.mgr.bridge.op_manager.clone();
        h.mgr
            .handle_inbound_message(msg, Some(source), &op_manager, &mut h.state)
            .await
            .expect("inbound message handled");
        run_loop(h).await
    }

    /// Sends `request` to `peer()`, handles `incoming`, then the answer to
    /// `request`, which must reach the caller.
    async fn answer_arrives_after(request: NetMessage, incoming: NetMessage) -> Seen {
        let tx = *request.id();
        // A node id of its own: tests build their config from it in parallel.
        let mut h = Harness::new(&format!("waiting-{}", Transaction::new::<GetMsg>())).await;
        let label = format!("{incoming} during a {:?}", tx.transaction_type());

        let mut ctx = h.mgr.bridge.op_manager.op_ctx(tx);
        let asked = request.clone();
        let waiting =
            tokio::spawn(async move { ctx.send_to_and_await(peer(), asked).await.map(|_| ()) });
        let (callback, sent, target) = h
            .notification_rx
            .op_execution_receiver
            .recv()
            .await
            .expect("the request is dispatched");
        assert_eq!(target, Some(peer()));
        install_pending_op_callback(&mut h.state, tx, callback);
        record_request_target(&mut h.state, &sent, peer(), Instant::now());

        let seen = deliver(&mut h, incoming, peer()).await;
        assert!(
            !seen.completed.contains(&tx),
            "{label}: the transaction is still open"
        );
        assert!(
            !waiting.is_finished(),
            "{label}: the answer is still to come"
        );

        deliver(&mut h, answer_to(&request), peer()).await;
        assert!(
            waiting.is_finished(),
            "{label}: the answer was not delivered"
        );
        waiting
            .await
            .expect("no panic")
            .unwrap_or_else(|err| panic!("{label}: {err}"));
        seen
    }

    #[tokio::test(start_paused = true)]
    async fn subscribe_has_one_driver_per_transaction() {
        let tx = Transaction::new::<SubscribeMsg>();
        let seen = answer_arrives_after(subscribe(tx), subscribe(tx)).await;
        // The sender may be relaying in a loop: it is told to look elsewhere.
        assert!(
            matches!(
                seen.sent.as_slice(),
                [(to, NetMessage::V1(NetMessageV1::Subscribe(SubscribeMsg::Response {
                    id,
                    result: SubscribeMsgResult::NotFound,
                    ..
                })))] if *to == peer() && *id == tx
            ),
            "expected one NotFound, got {:?}",
            seen.sent
                .iter()
                .map(|(_, m)| m.to_string())
                .collect::<Vec<_>>()
        );
    }

    /// As [`answer_arrives_after`], for GET and PUT, whose refused requests get
    /// no answer.
    async fn nothing_is_sent_for(request: NetMessage, incoming: NetMessage) {
        let label = incoming.to_string();
        let seen = answer_arrives_after(request, incoming).await;
        assert!(seen.sent.is_empty(), "{label} was handled");
    }

    #[tokio::test(start_paused = true)]
    async fn get_has_one_driver_per_transaction() {
        let tx = Transaction::new::<GetMsg>();
        nothing_is_sent_for(get(tx), get(tx)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn code_request_has_one_driver_per_transaction() {
        let id = Transaction::new::<GetMsg>();
        let incoming = GetMsg::FetchCode {
            id,
            code_hash: CodeHash::new([8u8; 32]),
        };
        nothing_is_sent_for(get(id), incoming.into()).await;
    }

    #[tokio::test(start_paused = true)]
    async fn put_has_one_driver_per_transaction() {
        let tx = Transaction::new::<PutMsg>();
        nothing_is_sent_for(put(tx), put(tx)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn streaming_put_has_one_driver_per_transaction() {
        let id = Transaction::new::<PutMsg>();
        let incoming = PutMsg::RequestStreaming {
            id,
            stream_id: StreamId::next(),
            contract_key: put_key(),
            total_size: 1024,
            htl: HTL,
            skip_list: Default::default(),
            subscribe: false,
        };
        nothing_is_sent_for(put(id), incoming.into()).await;
    }

    #[tokio::test(start_paused = true)]
    async fn code_hash_put_has_one_driver_per_transaction() {
        let id = Transaction::new::<PutMsg>();
        let incoming = PutMsg::RequestCodeHash {
            id,
            key: put_key(),
            params: Parameters::from(vec![]),
            related_contracts: RelatedContracts::default(),
            value: WrappedState::new(vec![1u8; 8]),
            htl: HTL,
            skip_list: Default::default(),
        };
        nothing_is_sent_for(put(id), incoming.into()).await;
    }

    #[tokio::test(start_paused = true)]
    async fn probe_has_one_driver_per_transaction() {
        let id = Transaction::new::<PutMsg>();
        let incoming = PutMsg::ProbeRequest {
            id,
            contract_key: put_key(),
            summary: StateSummary::from(vec![1u8]),
            htl: HTL,
            skip_list: Default::default(),
        };
        nothing_is_sent_for(put(id), incoming.into()).await;
    }

    #[tokio::test(start_paused = true)]
    async fn probe_reconcile_has_one_driver_per_transaction() {
        let id = Transaction::new::<PutMsg>();
        let incoming = PutMsg::ProbeReconcile {
            id,
            key: put_key(),
            delta: StateDelta::from(vec![1u8]),
            htl: HTL,
            skip_list: Default::default(),
        };
        nothing_is_sent_for(put(id), incoming.into()).await;
    }

    /// A waiter whose driver is gone stays in the map until it is swept, and
    /// does not stop a request from being served.
    #[tokio::test(start_paused = true)]
    async fn a_closed_waiter_refuses_nothing() {
        let tx = Transaction::new::<GetMsg>();
        let mut h = Harness::new("waiting-transaction-closed").await;
        let (waiter, driver) = mpsc::channel(1);
        install_pending_op_callback(&mut h.state, tx, waiter);
        drop(driver);
        assert!(h.state.pending_op_results.contains_key(&tx));
        let seen = deliver(&mut h, get(tx), peer()).await;
        assert!(!seen.sent.is_empty(), "the request is answered");
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_of_another_operation_is_not_handled() {
        let get_tx = Transaction::new::<GetMsg>();
        let put_tx = Transaction::new::<PutMsg>();
        let subscribe_tx = Transaction::new::<SubscribeMsg>();
        for (request, incoming) in [
            (get(get_tx), subscribe(get_tx)),
            (get(get_tx), put(get_tx)),
            (get(get_tx), connect(get_tx)),
            (put(put_tx), get(put_tx)),
            (put(put_tx), subscribe(put_tx)),
            (put(put_tx), connect(put_tx)),
            (subscribe(subscribe_tx), get(subscribe_tx)),
            (subscribe(subscribe_tx), put(subscribe_tx)),
            (subscribe(subscribe_tx), connect(subscribe_tx)),
        ] {
            let seen = answer_arrives_after(request, incoming).await;
            assert!(seen.sent.is_empty(), "a mismatched request gets no answer");
        }
    }

    /// The operation check applies whether or not a driver is waiting.
    #[tokio::test(start_paused = true)]
    async fn the_operation_check_needs_no_waiter() {
        let get_tx = Transaction::new::<GetMsg>();
        let mut h = Harness::new("waiting-transaction-none").await;
        let seen = deliver(&mut h, subscribe(get_tx), peer()).await;
        assert!(seen.completed.is_empty() && seen.sent.is_empty());

        // The same request under a transaction of its own is served.
        let seen = deliver(
            &mut h,
            subscribe(Transaction::new::<SubscribeMsg>()),
            peer(),
        )
        .await;
        assert!(!seen.sent.is_empty(), "an ordinary request is answered");
    }
}

/// Which requests put a connection into the ring, and which connections
/// answer a pending dial (task #756).
mod dial_answers {
    use super::*;
    use crate::operations::connect::native::DialTransport;

    fn addr(port: u16) -> SocketAddr {
        SocketAddr::from(([198, 18, 56, 1], port))
    }

    /// `event`, reported for a dial that was started as transient.
    fn transient(mut event: HandshakeEvent) -> HandshakeEvent {
        match &mut event {
            HandshakeEvent::OutboundEstablished { transient, .. }
            | HandshakeEvent::OutboundFailed { transient, .. }
            | HandshakeEvent::InboundConnection { transient, .. } => *transient = true,
        }
        event
    }

    fn assert_no_waiters(h: &Harness, addr: SocketAddr) {
        assert!(!h.state.awaiting_connection.contains_key(&addr));
        assert!(!h.state.awaiting_connection_txs.contains_key(&addr));
        assert!(!h.state.awaiting_promote.contains(&addr));
        beside::assert_clear(h, addr);
    }

    /// A request that needs only a transport reuses an open link without
    /// putting it in the ring; the accepted CONNECT's request then does.
    #[tokio::test]
    async fn transient_connect_peer_reuses_a_link_without_promoting_it() {
        let mut h = Harness::with_non_gateway_ring("transient-reuse").await;
        let addr = addr(1);
        let peer = PeerKeyLocation::new(key(), addr);
        h.establish(addr, Some(peer.clone()), true).await;
        let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();

        let mut reused = connect_peer_for(&mut h, peer.clone(), DialTransport::Udp, true).await;
        assert_eq!(reused.try_recv(), Ok(Ok((addr, None))));
        assert_eq!(h.ring_key_at(addr), None, "the peer has not accepted us");
        assert!(cm.is_transient(addr), "still holds its transient slot");
        assert!(h.transport_keys(addr).await.is_empty());

        let mut accepted = pending_connect_peer(&mut h, peer.clone()).await;
        assert_eq!(accepted.try_recv(), Ok(Ok((addr, None))));
        assert_eq!(h.ring_key_at(addr).as_ref(), Some(peer.pub_key()));
        assert!(!cm.is_transient(addr));

        // A later transient request leaves the ring connection in the ring.
        let mut later = connect_peer_for(&mut h, peer.clone(), DialTransport::Udp, true).await;
        assert_eq!(later.try_recv(), Ok(Ok((addr, None))));
        assert_eq!(h.ring_key_at(addr).as_ref(), Some(peer.pub_key()));
    }

    async fn harness_with_two_ring_slots(id: &str) -> Harness {
        Harness::build(
            id,
            |config| {
                config.min_number_conn = Some(1);
                config.max_number_conn = Some(2);
            },
            false,
        )
        .await
    }

    /// A full ring does not refuse a request that takes no ring slot, as it
    /// does not refuse a fresh transient dial.
    #[tokio::test]
    async fn transient_connect_peer_reuses_a_link_at_the_ring_cap() {
        let mut h = harness_with_two_ring_slots("transient-reuse-at-cap").await;
        for port in [10, 11] {
            h.dial(addr(port), &key()).await;
        }
        let addr = addr(12);
        let peer = PeerKeyLocation::new(key(), addr);
        h.establish(addr, Some(peer.clone()), true).await;

        let mut reused = connect_peer_for(&mut h, peer.clone(), DialTransport::Udp, true).await;
        assert_eq!(reused.try_recv(), Ok(Ok((addr, None))));
        assert!(h.mgr.connections.contains_key(&addr));

        let mut accepted = pending_connect_peer(&mut h, peer).await;
        assert_eq!(accepted.try_recv(), Ok(Err(None)), "no ring slot is free");
    }

    /// A transient UDP dial beside a native one connects first and answers
    /// both; the native dial's requester needs a ring connection, so the link
    /// is promoted.
    #[tokio::test]
    async fn transient_udp_beside_a_native_dial_promotes_for_the_native_requester() {
        let mut h = Harness::with_non_gateway_ring("beside-transient-udp-first").await;
        let addr = addr(20);
        let peer = PeerKeyLocation::new(key(), addr);
        let mut native =
            pending_connect_peer_over(&mut h, peer.clone(), DialTransport::native_now()).await;
        let mut udp = connect_peer_for(&mut h, peer.clone(), DialTransport::Udp, true).await;
        h.handshake_event(transient(beside::established(&peer, false)))
            .await;
        assert_eq!(native.try_recv(), Ok(Ok((addr, None))));
        assert_eq!(udp.try_recv(), Ok(Ok((addr, None))));
        assert_eq!(h.ring_key_at(addr).as_ref(), Some(peer.pub_key()));
        h.handshake_event(beside::failed(&peer, true)).await;
        assert_no_waiters(&h, addr);
    }

    /// A native dial fails while a transient UDP dial runs beside it. The
    /// connect op's UDP fallback joins that dial, so its success must put the
    /// peer in the ring. With no fallback, it stays out.
    #[tokio::test]
    async fn udp_fallback_joining_a_transient_beside_dial_is_promoted() {
        for (port, falls_back) in [(21, true), (22, false)] {
            let mut h = Harness::with_non_gateway_ring(&format!("beside-fallback-{port}")).await;
            let addr = addr(port);
            let peer = PeerKeyLocation::new(key(), addr);
            let _native =
                pending_connect_peer_over(&mut h, peer.clone(), DialTransport::native_now()).await;
            let mut udp = connect_peer_for(&mut h, peer.clone(), DialTransport::Udp, true).await;
            h.handshake_event(beside::failed(&peer, true)).await;
            let fallback = if falls_back {
                Some(pending_connect_peer(&mut h, peer.clone()).await)
            } else {
                None
            };
            h.handshake_event(transient(beside::established(&peer, false)))
                .await;
            assert_eq!(udp.try_recv(), Ok(Ok((addr, None))));
            if let Some(mut fallback) = fallback {
                assert_eq!(fallback.try_recv(), Ok(Ok((addr, None))));
            }
            assert_eq!(
                h.ring_key_at(addr),
                falls_back.then(|| peer.pub_key().clone()),
                "falls_back={falls_back}"
            );
            assert_no_waiters(&h, addr);
        }
    }

    /// An inbound connection nobody expected says nothing about the peer a
    /// pending dial to its address is for, so the dial's own outcome answers.
    #[tokio::test]
    async fn unidentified_inbound_does_not_answer_a_pending_dial() {
        let mut h = Harness::new("unidentified-inbound-pending-dial").await;
        let addr = addr(30);
        let peer = PeerKeyLocation::new(key(), addr);
        let mut dial = pending_connect_peer(&mut h, peer.clone()).await;
        unexpected_inbound(&mut h, addr).await;
        assert!(h.mgr.connections.contains_key(&addr), "premise: kept");
        assert!(dial.try_recv().is_err(), "the dial is still running");

        h.handshake_event(beside::established(&peer, false)).await;
        assert_eq!(dial.try_recv(), Ok(Ok((addr, None))));
        assert_eq!(h.ring_key_at(addr).as_ref(), Some(peer.pub_key()));
        assert_no_waiters(&h, addr);
    }

    /// Another peer's native join from the dialled address is not the peer
    /// the dial asked for.
    #[tokio::test]
    async fn native_join_under_another_key_does_not_answer_a_pending_dial() {
        let mut h = Harness::new("native-join-other-key-pending-dial").await;
        let addr = addr(31);
        let peer = PeerKeyLocation::new(key(), addr);
        let joiner = key();
        let mut dial = pending_connect_peer(&mut h, peer.clone()).await;
        native_join(&mut h, addr, &joiner).await;
        assert!(dial.try_recv().is_err(), "the dial is still running");

        h.handshake_event(beside::failed(&peer, false)).await;
        assert_eq!(dial.try_recv(), Ok(Err(None)), "another peer is connected");
        assert_eq!(h.mgr.connections[&addr].pub_key(), Some(&joiner));
        assert_eq!(h.ring_key_at(addr), None);
        assert_no_waiters(&h, addr);
    }

    /// The dialled peer's own native join holds the peer when the UDP dial
    /// connects: the dial is answered with it, and it is in the ring.
    #[tokio::test]
    async fn native_join_of_the_dialled_peer_is_promoted_when_the_dial_connects() {
        for (port, frame_first) in [(32, false), (33, true)] {
            let mut h = Harness::new(&format!("native-join-dialled-peer-{port}")).await;
            let addr = addr(port);
            let peer = PeerKeyLocation::new(key(), addr);
            let mut dial = pending_connect_peer(&mut h, peer.clone()).await;
            native_join(&mut h, addr, peer.pub_key()).await;
            assert!(dial.try_recv().is_err(), "the dial is still running");
            if frame_first {
                h.prove_native(addr);
            }

            h.handshake_event(beside::established(&peer, false)).await;
            assert_eq!(dial.try_recv(), Ok(Ok((addr, None))));
            assert_eq!(h.ring_key_at(addr).as_ref(), Some(peer.pub_key()));
            assert_eq!(h.mgr.connections[&addr].native, frame_first);
            assert_no_waiters(&h, addr);
        }
    }

    /// A dial fails while an inbound connection from its address is open. Its
    /// requester gets that connection, in the ring, if the peer there has named
    /// itself as the dialled one, and the failure otherwise. Nobody is left
    /// waiting either way.
    #[tokio::test]
    async fn failed_dial_is_settled_by_the_peer_the_live_link_has() {
        for (port, native, named) in [
            (40, true, true),
            (41, true, false),
            (42, false, true),
            (43, false, false),
        ] {
            let case = format!("native={native} named={named}");
            let mut h = Harness::new(&format!("failed-dial-live-link-{port}")).await;
            let addr = addr(port);
            let peer = PeerKeyLocation::new(key(), addr);
            let transport = if native {
                DialTransport::native_now()
            } else {
                DialTransport::Udp
            };
            let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
            let mut dial = pending_connect_peer_over(&mut h, peer.clone(), transport).await;
            unexpected_inbound(&mut h, addr).await;
            if named {
                h.connect_request(
                    addr,
                    PeerKeyLocation::with_unknown_addr(peer.pub_key().clone()),
                )
                .await;
            }
            assert!(
                dial.try_recv().is_err(),
                "{case}: the dial is still running"
            );

            h.handshake_event(beside::failed(&peer, native)).await;
            let expected = if named {
                Ok((addr, None))
            } else {
                Err(native.then_some(crate::transport::NativeSetupOutcome::TimedOut))
            };
            assert_eq!(dial.try_recv(), Ok(expected), "{case}");
            assert_eq!(
                h.ring_key_at(addr),
                named.then(|| peer.pub_key().clone()),
                "{case}"
            );
            assert_eq!(h.transport_keys(addr).await.is_empty(), !named, "{case}");
            assert!(
                named || !cm.has_connection_or_pending(addr),
                "{case}: the dial's reservation is released"
            );
            assert!(h.mgr.connections.contains_key(&addr), "{case}: kept");
            assert!(!h.state.peer_backoff.is_in_backoff(addr), "{case}");
            assert_no_waiters(&h, addr);
        }
    }

    /// A UDP dial beside a native one fails while an unidentified connection
    /// from the address is open: only its own requester is answered, and not
    /// with that connection.
    #[tokio::test]
    async fn failed_beside_dial_is_not_answered_with_an_unidentified_link() {
        let mut h = Harness::new("failed-beside-unidentified-link").await;
        let addr = addr(44);
        let (peer, mut native, mut udp) = beside::dials(&mut h, addr).await;
        unexpected_inbound(&mut h, addr).await;
        h.handshake_event(beside::failed(&peer, false)).await;
        assert_eq!(udp.try_recv(), Ok(Err(None)));
        assert!(
            native.try_recv().is_err(),
            "the native dial is still running"
        );
        h.handshake_event(beside::established(&peer, true)).await;
        assert_eq!(native.try_recv(), Ok(Ok((addr, None))));
        assert_eq!(h.ring_key_at(addr).as_ref(), Some(peer.pub_key()));
        assert_no_waiters(&h, addr);
    }

    /// A native dial connects after the peer linked itself over UDP and
    /// named itself: the requester needs a ring connection and gets one.
    #[tokio::test]
    async fn native_dial_beside_the_peers_own_udp_link_promotes_it() {
        let mut h = Harness::new("native-dial-own-udp-link").await;
        let addr = addr(45);
        let (peer, mut native, mut udp) = beside::dials(&mut h, addr).await;
        unexpected_inbound(&mut h, addr).await;
        h.connect_request(
            addr,
            PeerKeyLocation::with_unknown_addr(peer.pub_key().clone()),
        )
        .await;
        h.handshake_event(beside::established(&peer, true)).await;
        assert_eq!(native.try_recv(), Ok(Ok((addr, None))));
        assert_eq!(udp.try_recv(), Ok(Ok((addr, None))));
        assert_eq!(h.ring_key_at(addr).as_ref(), Some(peer.pub_key()));
        h.handshake_event(beside::failed(&peer, false)).await;
        assert_no_waiters(&h, addr);
    }

    /// The ring filled up while the dial ran: the live link cannot be
    /// promoted, so the requester is told the dial failed, not `Ok` for a
    /// peer that is not in the ring.
    #[tokio::test]
    async fn failed_dial_is_not_answered_with_a_link_the_ring_refuses() {
        let mut h = harness_with_two_ring_slots("failed-dial-ring-full").await;
        let addr = addr(46);
        let peer = PeerKeyLocation::new(key(), addr);
        let mut dial = pending_connect_peer(&mut h, peer.clone()).await;
        unexpected_inbound(&mut h, addr).await;
        h.connect_request(
            addr,
            PeerKeyLocation::with_unknown_addr(peer.pub_key().clone()),
        )
        .await;
        for port in [47, 48] {
            h.dial(self::addr(port), &key()).await;
        }
        h.handshake_event(beside::failed(&peer, false)).await;
        assert_eq!(dial.try_recv(), Ok(Err(None)));
        assert_eq!(h.ring_key_at(addr), None);
        assert_no_waiters(&h, addr);
    }

    /// An unidentified arrival the transient budget refuses does not fail the
    /// dials to its address either: they are still running.
    #[tokio::test]
    async fn refused_unidentified_inbound_does_not_fail_pending_dials() {
        let mut h = non_gateway_with_budget("refused-unidentified-pending-dial", 2).await;
        let cm = h.mgr.bridge.op_manager.ring.connection_manager.clone();
        for port in [1, 2] {
            assert!(cm.try_register_transient(SocketAddr::from(([198, 18, 56, 2], port)), None));
        }
        let addr = addr(50);
        let (peer, mut native, mut udp) = beside::dials(&mut h, addr).await;
        unexpected_inbound(&mut h, addr).await;
        assert!(!h.mgr.connections.contains_key(&addr), "premise: refused");
        assert!(
            native.try_recv().is_err(),
            "the native dial is still running"
        );
        assert!(udp.try_recv().is_err(), "the UDP dial is still running");
        h.handshake_event(beside::established(&peer, false)).await;
        assert_eq!(native.try_recv(), Ok(Ok((addr, None))));
        assert_eq!(udp.try_recv(), Ok(Ok((addr, None))));
        assert_eq!(h.ring_key_at(addr).as_ref(), Some(peer.pub_key()));
    }

    /// A native join the connect op put in the ring is not closed for
    /// sending no ConnectRequest: this node dialled the peer, so none is due.
    /// One left out of the ring still is.
    #[tokio::test(start_paused = true)]
    async fn a_promoted_native_join_outlives_the_connect_request_deadline() {
        for (port, promoted) in [(51, true), (52, false)] {
            let mut h = Harness::new(&format!("native-join-promoted-{port}")).await;
            let addr = addr(port);
            let peer = PeerKeyLocation::new(key(), addr);
            native_join(&mut h, addr, peer.pub_key()).await;
            if promoted {
                h.connect_peer(peer).await;
            }
            tokio::time::sleep(super::super::NATIVE_JOIN_REQUEST_WITHIN * 2).await;
            assert_eq!(
                h.mgr.connections[&addr].sender.is_closed(),
                !promoted,
                "promoted={promoted}"
            );
        }
    }

    /// The peer's own link, over which it named itself, answers the
    /// requester of a failed UDP dial beside a native one, in the ring.
    #[tokio::test]
    async fn failed_beside_dial_is_answered_with_the_peers_own_link() {
        let mut h = Harness::new("failed-beside-own-link").await;
        let addr = addr(60);
        let peer = PeerKeyLocation::new(key(), addr);
        let mut native =
            connect_peer_for(&mut h, peer.clone(), DialTransport::native_now(), true).await;
        let mut udp = pending_connect_peer(&mut h, peer.clone()).await;
        unexpected_inbound(&mut h, addr).await;
        h.connect_request(
            addr,
            PeerKeyLocation::with_unknown_addr(peer.pub_key().clone()),
        )
        .await;
        h.handshake_event(beside::failed(&peer, false)).await;
        assert_eq!(udp.try_recv(), Ok(Ok((addr, None))));
        assert_eq!(h.ring_key_at(addr).as_ref(), Some(peer.pub_key()));
        assert!(
            native.try_recv().is_err(),
            "the native dial is still running"
        );
    }

    /// An unidentified arrival leaves what the pending dial's requesters need
    /// on record, so the dial's own connection is still promoted for one that
    /// joined a transient dial.
    #[tokio::test]
    async fn unidentified_inbound_keeps_what_the_pending_dial_needs() {
        let mut h = Harness::with_non_gateway_ring("unidentified-keeps-flags").await;
        let addr = addr(61);
        let peer = PeerKeyLocation::new(key(), addr);
        let mut first = connect_peer_for(&mut h, peer.clone(), DialTransport::Udp, true).await;
        let mut joined = pending_connect_peer(&mut h, peer.clone()).await;
        let probed = self::addr(70);
        h.state.probe_only_dials.insert(probed);
        for arrival in [addr, probed] {
            unexpected_inbound(&mut h, arrival).await;
        }
        assert!(h.state.probe_only_dials.contains(&probed));
        h.handshake_event(transient(beside::established(&peer, false)))
            .await;
        assert_eq!(first.try_recv(), Ok(Ok((addr, None))));
        assert_eq!(joined.try_recv(), Ok(Ok((addr, None))));
        assert_eq!(h.ring_key_at(addr).as_ref(), Some(peer.pub_key()));
        assert_no_waiters(&h, addr);
    }

    /// A transient dial, or a version probe's, connects after the peer's own
    /// link was put in the ring: it replaces that link and stays in the ring.
    #[tokio::test]
    async fn transient_dial_replacing_a_ring_link_stays_in_the_ring() {
        for (port, expected_inbound, probe) in
            [(62, false, false), (63, true, false), (64, false, true)]
        {
            let case = format!("expected_inbound={expected_inbound} probe={probe}");
            let mut h =
                Harness::with_non_gateway_ring(&format!("transient-over-ring-{port}")).await;
            let addr = addr(port);
            let peer = PeerKeyLocation::new(key(), addr);
            let _dial = connect_peer_for(&mut h, peer.clone(), DialTransport::Udp, true).await;
            if probe {
                h.state.probe_only_dials.insert(addr);
            }
            if expected_inbound {
                h.handshake_event(Arrival::InboundUdpKeyed.event(&peer, true))
                    .await;
            } else {
                unexpected_inbound(&mut h, addr).await;
            }
            let mut ring = pending_connect_peer(&mut h, peer.clone()).await;
            assert_eq!(ring.try_recv(), Ok(Ok((addr, None))), "{case}");
            assert_eq!(h.ring_key_at(addr).as_ref(), Some(peer.pub_key()));

            h.handshake_event(transient(beside::established(&peer, false)))
                .await;
            assert_eq!(h.ring_key_at(addr).as_ref(), Some(peer.pub_key()), "{case}");
            assert!(!h.state.probe_only_links.contains_key(&addr), "{case}");
            assert_no_waiters(&h, addr);
        }
    }

    /// The peer linked itself from another port and named itself while the
    /// dial ran, so that link keeps the key: it is promoted and is the answer.
    #[tokio::test]
    async fn dial_to_a_peer_held_at_another_address_is_answered_with_the_holder() {
        let mut h = Harness::new("dial-held-elsewhere").await;
        let (dialled, holder) = (addr(65), addr(66));
        let peer = PeerKeyLocation::new(key(), dialled);
        let mut dial = pending_connect_peer(&mut h, peer.clone()).await;
        unexpected_inbound(&mut h, holder).await;
        h.connect_request(
            holder,
            PeerKeyLocation::with_unknown_addr(peer.pub_key().clone()),
        )
        .await;
        h.handshake_event(beside::established(&peer, false)).await;
        assert_eq!(dial.try_recv(), Ok(Ok((holder, None))));
        assert_eq!(h.ring_key_at(holder).as_ref(), Some(peer.pub_key()));
        assert_eq!(h.ring_key_at(dialled), None, "one ring entry for the peer");
        assert_no_waiters(&h, dialled);
    }

    /// The ring filled up while the dial ran, so its connection is closed: the
    /// requester is told so.
    #[tokio::test]
    async fn dial_closed_at_the_ring_cap_is_answered_with_the_failure() {
        let mut h = harness_with_two_ring_slots("dial-closed-at-cap").await;
        let addr = addr(67);
        let peer = PeerKeyLocation::new(key(), addr);
        let mut dial = pending_connect_peer(&mut h, peer.clone()).await;
        for port in [68, 69] {
            h.dial(self::addr(port), &key()).await;
        }
        h.handshake_event(beside::established(&peer, false)).await;
        assert!(!h.mgr.connections.contains_key(&addr), "premise: closed");
        assert_eq!(dial.try_recv(), Ok(Err(None)));
        assert_no_waiters(&h, addr);
    }
}

/// A transport that never connects to anyone and accepts no one.
struct SilentTransport;

impl crate::transport::OutboundConnector for SilentTransport {
    // Two stages by design: see `OutboundConnector::connect`.
    #[allow(clippy::async_yields_async)]
    fn connect(
        &self,
        _remote_public_key: TransportPublicKey,
        _remote_addr: SocketAddr,
        _origin: crate::transport::NatAttemptOrigin,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = crate::transport::PendingConnection> + Send + '_>,
    > {
        Box::pin(async {
            let pending: crate::transport::PendingConnection = Box::pin(std::future::pending());
            pending
        })
    }

    fn connect_native(
        &self,
        _dial: crate::transport::NativeDial,
    ) -> crate::transport::NativeConnectFuture<'_> {
        Box::pin(std::future::pending())
    }
}

impl crate::transport::InboundAcceptor for SilentTransport {
    fn next_connection(&mut self) -> crate::transport::NextConnection<'_> {
        Box::pin(std::future::pending())
    }
}

/// The node's one event loop must not wait for room in a peer's full outbound
/// queue: every other peer's traffic waits with it. Runs the real event loop
/// with one peer whose queue is full and never drains, sends that peer
/// messages, streams and pipes, and then sends a healthy peer one of each.
#[tokio::test]
async fn a_full_peer_queue_does_not_delay_sends_to_other_peers() {
    let mut h = Harness::new("full-peer-queue-event-loop").await;
    let stuck_addr: SocketAddr = "192.0.2.171:9471".parse().unwrap();
    let healthy_addr: SocketAddr = "192.0.2.172:9472".parse().unwrap();
    let mut stuck_rx = insert_synthetic_connection(&mut h, stuck_addr, 1);
    let mut healthy_rx = insert_synthetic_connection(&mut h, healthy_addr, 16);
    let message = || {
        NetMessage::V1(NetMessageV1::Aborted(Transaction::new::<
            crate::operations::get::GetMsg,
        >()))
    };
    let filler = message();
    let filler_tx = *filler.id();
    h.mgr.connections[&stuck_addr]
        .sender
        .try_send(Left(filler))
        .expect("fill the stuck peer's queue");

    // Queued for the event loop in this order, before it starts.
    let bridge = h.mgr.bridge.clone();
    let stream_kind = crate::node::network_bridge::outbound_message_mix::OutboundStreamKind::Update;
    let mut completions = Vec::new();
    for _ in 0..3 {
        bridge.try_send(stuck_addr, message()).unwrap();
        let (completion_tx, completion_rx) = tokio::sync::oneshot::channel();
        completions.push(completion_rx);
        // channel-safety: ok, a test task queueing before the event loop starts.
        bridge
            .send_stream_with_completion(
                stuck_addr,
                StreamId::next(),
                bytes::Bytes::from_static(b"stream"),
                None,
                Some(completion_tx),
                None,
                stream_kind,
            )
            .await
            .unwrap();
        bridge
            .ev_listener_tx
            .try_send(P2pBridgeEvent::PipeStream {
                target_addr: stuck_addr,
                outbound_stream_id: StreamId::next(),
                inbound_handle: crate::transport::StreamHandle::new(StreamId::next(), 2048).into(),
                metadata: None,
                progress: None,
                stream_kind,
            })
            .unwrap();
    }
    let wanted = message();
    let wanted_tx = *wanted.id();
    bridge.try_send(healthy_addr, wanted).unwrap();
    let (wanted_stream, wanted_pipe) = (StreamId::next(), StreamId::next());
    // channel-safety: ok, a test task queueing before the event loop starts.
    bridge
        .send_stream_with_completion(
            healthy_addr,
            wanted_stream,
            bytes::Bytes::from_static(b"stream"),
            None,
            None,
            None,
            stream_kind,
        )
        .await
        .unwrap();
    bridge
        .ev_listener_tx
        .try_send(P2pBridgeEvent::PipeStream {
            target_addr: healthy_addr,
            outbound_stream_id: wanted_pipe,
            inbound_handle: crate::transport::StreamHandle::new(StreamId::next(), 2048).into(),
            metadata: None,
            progress: None,
            stream_kind,
        })
        .unwrap();

    let Harness {
        mgr,
        notification_rx,
        ..
    } = h;
    let op_manager = mgr.bridge.op_manager.clone();
    let (_ops_channel, _handler_channel, client_wait) = crate::contract::contract_handler_channel();
    let (_controller_tx, controller_rx) = mpsc::channel(1);
    let transport = crate::transport::TransportHandle {
        connector: Arc::new(SilentTransport),
        acceptor: Box::new(SilentTransport),
        listener: Box::pin(std::future::pending()),
        quic_endpoint: false,
        quic_availability: crate::transport::quic::QuicAvailabilityWatch::disabled(),
        egress_cap: None,
    };

    // Virtual time: it moves only while every task is idle, so what passes
    // before the healthy peer's message is time the event loop spent waiting.
    tokio::time::pause();
    let start = tokio::time::Instant::now();
    let received = tokio::select! {
        exit = mgr.run_event_listener_with_transport(
            transport,
            op_manager,
            client_wait,
            notification_rx,
            controller_rx,
        ) => panic!("the event loop ended: {exit:?}"),
        received = timeout(Duration::from_secs(60), async {
            [
                healthy_rx.recv().await,
                healthy_rx.recv().await,
                healthy_rx.recv().await,
            ]
        }) => received,
    };
    let waited = start.elapsed();

    let Ok(
        [
            Some(Left(received)),
            Some(Right(ConnEvent::StreamSend { stream_id, .. })),
            Some(Right(ConnEvent::PipeStream {
                outbound_stream_id, ..
            })),
        ],
    ) = received
    else {
        panic!("the healthy peer's sends did not all reach its queue: {received:?}");
    };
    assert_eq!(*received.id(), wanted_tx);
    assert_eq!(
        (stream_id, outbound_stream_id),
        (wanted_stream, wanted_pipe)
    );
    assert!(
        waited < Duration::from_millis(100),
        "a full peer queue held the healthy peer's sends back for {waited:?}"
    );
    for mut completion in completions {
        assert_eq!(
            completion.try_recv(),
            Ok(crate::transport::StreamSendOutcome::Dropped),
            "a dropped stream must report at once, or its sender keeps its permit"
        );
    }
    let Ok(Left(kept)) = stuck_rx.try_recv() else {
        panic!("the stuck peer's queue keeps what it held");
    };
    assert_eq!(*kept.id(), filler_tx);
    assert!(stuck_rx.try_recv().is_err(), "everything else was dropped");
}

/// A burst the size of a regular node's whole bridge queue fits in one peer's
/// outbound queue, so a peer whose task has not run yet loses nothing. One more
/// is dropped and counted, and the queue takes sends again once it has room.
#[tokio::test]
async fn a_burst_to_one_peer_fits_its_queue_and_the_overflow_is_dropped() {
    let mut h = Harness::new("peer-queue-burst").await;
    let addr: SocketAddr = "192.0.2.173:9473".parse().unwrap();
    let mut rx = insert_synthetic_connection(&mut h, addr, PEER_OUTBOUND_CHANNEL_CAPACITY);
    let message = || {
        Left(NetMessage::V1(NetMessageV1::Aborted(Transaction::new::<
            crate::operations::get::GetMsg,
        >())))
    };
    // Sending over a link that only a version probe used claims it (#6703).
    let connection_id = h.mgr.connections[&addr].connection_id;
    h.state.probe_only_links.insert(addr, connection_id);
    for _ in 0..super::super::DEFAULT_BRIDGE_CHANNEL_CAPACITY {
        let outcome = h.mgr.queue_for_peer(&mut h.state, addr, message());
        assert_eq!(outcome, DirectSendOutcome::Sent);
    }
    assert!(h.state.probe_only_links.is_empty());
    let outcome = h.mgr.queue_for_peer(&mut h.state, addr, message());
    assert_eq!(outcome, DirectSendOutcome::ChannelFull);
    assert_eq!(h.mgr.connections[&addr].outbound_drops, 1);

    rx.try_recv().expect("a queued message");
    let outcome = h.mgr.queue_for_peer(&mut h.state, addr, message());
    assert_eq!(outcome, DirectSendOutcome::Sent);
}

/// A stream that cannot be queued because the peer is gone, or its task has
/// ended, reports `Dropped` at once, as one refused by a full queue does.
#[tokio::test]
async fn a_stream_to_a_closed_or_missing_peer_reports_dropped() {
    let mut h = Harness::new("peer-queue-closed").await;
    let closed: SocketAddr = "192.0.2.174:9474".parse().unwrap();
    let missing: SocketAddr = "192.0.2.175:9475".parse().unwrap();
    drop(insert_synthetic_connection(&mut h, closed, 1));
    for (target_addr, expected) in [
        (closed, DirectSendOutcome::ChannelClosed),
        (missing, DirectSendOutcome::NotConnected),
    ] {
        let (completion_tx, mut completion) = tokio::sync::oneshot::channel();
        let stream = Right(ConnEvent::StreamSend {
            target_addr,
            stream_id: StreamId::next(),
            data: bytes::Bytes::from_static(b"stream"),
            metadata: None,
            completion_tx: Some(completion_tx),
            progress: None,
            stream_kind:
                crate::node::network_bridge::outbound_message_mix::OutboundStreamKind::Update,
        });
        let outcome = h.mgr.queue_for_peer(&mut h.state, target_addr, stream);
        assert_eq!(outcome, expected);
        assert_eq!(
            completion.try_recv(),
            Ok(crate::transport::StreamSendOutcome::Dropped)
        );
    }
}

/// Dropping a zombie connection runs on the event loop, so it must not wait
/// for room in the zombie's full queue either.
#[tokio::test]
async fn dropping_a_zombie_with_a_full_queue_does_not_wait() {
    let mut h = Harness::new("zombie-full-queue").await;
    let addr: SocketAddr = "192.0.2.176:9476".parse().unwrap();
    let mut rx = insert_synthetic_connection(&mut h, addr, 1);
    h.mgr.connections[&addr]
        .sender
        .try_send(Left(NetMessage::V1(NetMessageV1::Aborted(
            Transaction::new::<crate::operations::get::GetMsg>(),
        ))))
        .expect("fill the queue");
    let handshake = h.handshake.clone();

    tokio::time::pause();
    let start = tokio::time::Instant::now();
    h.mgr
        .drop_zombie_connection(addr, &handshake, &mut h.state)
        .await;
    assert_eq!(start.elapsed(), Duration::ZERO);
    assert!(!h.mgr.connections.contains_key(&addr));
    // The close notice follows once the queue has room.
    assert!(matches!(rx.recv().await, Some(Left(_))));
    assert!(matches!(
        rx.recv().await,
        Some(Right(ConnEvent::NodeAction(NodeEvent::DropConnection(..))))
    ));
}

/// This node's own CONNECT request has no retry (#5858), so when a full queue
/// drops it, its driver is told at once. A relayed request dropped the same way
/// is left to its relay's own handling.
#[tokio::test]
async fn an_own_connect_request_dropped_by_a_full_queue_ends_its_driver() {
    let mut h = Harness::new("own-connect-full-queue").await;
    let addr: SocketAddr = "192.0.2.177:9477".parse().unwrap();
    let mut rx = insert_synthetic_connection(&mut h, addr, 1);
    let joiner_addr: SocketAddr = "192.0.2.178:9478".parse().unwrap();
    let own = PeerKeyLocation::new(h.own_key(), joiner_addr);
    let other = PeerKeyLocation::new(key(), joiner_addr);
    let request = |joiner: PeerKeyLocation| {
        let tx = Transaction::new::<ConnectMsg>();
        let msg = NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request {
            id: tx,
            payload: ConnectRequest {
                desired_location: Location::new(0.5),
                joiner,
                ttl: 4,
                visited: VisitedPeers::new(&tx),
                uphill_budget: 8,
                native_offer: None,
            },
        }));
        (tx, msg)
    };
    // The first is queued; the next two find the queue full.
    for (joiner, outcome, ended) in [
        (own.clone(), DirectSendOutcome::Sent, false),
        (own, DirectSendOutcome::ChannelFull, true),
        (other, DirectSendOutcome::ChannelFull, false),
    ] {
        let (tx, msg) = request(joiner);
        let (waiter_tx, mut waiter) = mpsc::channel(1);
        h.state.pending_op_results.insert(tx, waiter_tx);
        let sent = h.mgr.queue_message_for_peer(&mut h.state, addr, msg);
        assert_eq!(sent, outcome);
        assert_eq!(h.state.pending_op_results.contains_key(&tx), !ended);
        assert_eq!(
            matches!(
                waiter.try_recv(),
                Ok(crate::node::WaiterReply::PeerDisconnected { peer }) if peer == addr
            ),
            ended
        );
    }
    assert!(rx.try_recv().is_ok());
}
