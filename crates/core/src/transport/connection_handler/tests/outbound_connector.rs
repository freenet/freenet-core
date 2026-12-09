use super::super::mock_transport::{MockSocket, PacketDelayPolicy, PacketDropPolicy};
use super::super::*;
use crate::transport::OutboundConnector;
use dashmap::DashMap;

type Queue = mpsc::Receiver<(SocketAddr, ConnectionEvent<MockSocket>)>;

fn handler() -> (OutboundConnectionHandler<MockSocket>, Queue) {
    let (send_queue, queue) = mpsc::channel(1);
    let handler = OutboundConnectionHandler {
        send_queue,
        expected_non_gateway: Arc::new(crate::util::CompactDashSet::new()),
        time_source: RealTime::new(),
        quic_availability: crate::transport::quic::QuicAvailabilityWatch::disabled(),
        upgrade_site: Default::default(),
        egress_cap: None,
        quic_endpoint: None,
        quic_stack: std::sync::Weak::new(),
    };
    (handler, queue)
}

fn remote() -> (TransportPublicKey, SocketAddr) {
    (
        TransportKeypair::new().public().clone(),
        "192.0.2.7:31337".parse().unwrap(),
    )
}

/// The first stage queues a start for exactly the key and address given,
/// and registers the remote IP as expected (so the transport accepts the
/// peer's handshake reply); the second stage passes the transport's error
/// through unchanged.
#[tokio::test]
async fn connect_queues_the_start_and_passes_the_transport_error_through() {
    let (handler, mut queue) = handler();
    let (key, addr) = remote();
    let connector: &dyn OutboundConnector = &handler;

    let pending = connector
        .connect(key.clone(), addr, NatAttemptOrigin::ConnectAcceptor)
        .await;

    assert!(handler.expected_non_gateway.contains(&addr.ip()));
    let (
        queued_addr,
        ConnectionEvent::ConnectionStart {
            remote_public_key,
            open_connection,
            origin,
        },
    ) = queue.recv().await.expect("a start is queued");
    assert_eq!(queued_addr, addr);
    assert_eq!(remote_public_key, key);
    assert_eq!(
        origin,
        NatAttemptOrigin::ConnectAcceptor,
        "origin passes through"
    );

    open_connection
        .send(Err(TransportError::ProtocolVersionMismatch {
            expected: "1".into(),
            actual: "2".into(),
        }))
        .ok()
        .expect("the pending connect is still waiting");
    let Err(err) = pending.await else {
        panic!("expected the transport's error");
    };
    assert!(
        matches!(err, TransportError::ProtocolVersionMismatch { .. }),
        "{err:?}"
    );
}

/// If the transport drops the attempt without answering, the connect fails
/// as `ConnectionEstablishmentFailure`.
#[tokio::test]
async fn connect_reports_an_abandoned_attempt_as_an_establishment_failure() {
    let (handler, mut queue) = handler();
    let (key, addr) = remote();
    let connector: &dyn OutboundConnector = &handler;

    let pending = connector
        .connect(key, addr, NatAttemptOrigin::RingPeerNoTransport)
        .await;
    drop(queue.recv().await.expect("a start is queued"));

    let Err(err) = pending.await else {
        panic!("expected a failure");
    };
    assert!(
        matches!(err, TransportError::ConnectionEstablishmentFailure { .. }),
        "{err:?}"
    );
}

/// If the transport's queue is gone, the connect fails as `ChannelClosed`.
#[tokio::test]
async fn connect_reports_a_closed_transport_as_channel_closed() {
    let (handler, queue) = handler();
    drop(queue);
    let (key, addr) = remote();
    let connector: &dyn OutboundConnector = &handler;

    let Err(err) = connector
        .connect(key, addr, NatAttemptOrigin::RingPeerNoTransport)
        .await
        .await
    else {
        panic!("expected a failure");
    };
    assert!(matches!(err, TransportError::ChannelClosed), "{err:?}");
    assert!(
        !handler.expected_non_gateway.contains(&addr.ip()),
        "closed transport must not register remote IP as expected"
    );
}

/// When the UDP listener is alive (receiver not dropped) but stopped draining
/// its send queue, `connect` must fail within the enqueue timeout instead of
/// waiting forever, and must not leak the rejected peer's IP into
/// `expected_non_gateway` (#5947).
#[tokio::test(start_paused = true)]
async fn connect_fails_promptly_when_send_queue_is_full() {
    let (handler, _queue) = handler();
    let (key1, addr1) = remote();
    let key2 = TransportKeypair::new().public().clone();
    let addr2: SocketAddr = "192.0.2.8:31337".parse().unwrap();
    let connector: &dyn OutboundConnector = &handler;

    // Fill the single-slot queue so the next enqueue blocks.
    let _first = connector
        .connect(key1, addr1, NatAttemptOrigin::RingPeerNoTransport)
        .await;

    let start = tokio::time::Instant::now();
    let pending = tokio::time::timeout(
        Duration::from_secs(30),
        connector.connect(key2, addr2, NatAttemptOrigin::RingPeerNoTransport),
    )
    .await
    .expect("connect must not wait forever on a full send_queue");
    let elapsed = start.elapsed();

    let Err(err) = pending.await else {
        panic!("expected queue-full failure");
    };
    assert!(
        matches!(err, TransportError::ConnectQueueFull(addr) if addr == addr2),
        "expected ConnectQueueFull({addr2}), got {err:?}"
    );
    assert_eq!(elapsed, CONNECT_ENQUEUE_TIMEOUT);
    assert!(
        !handler.expected_non_gateway.contains(&addr2.ip()),
        "failed enqueue must not register remote IP as expected"
    );
    assert!(
        handler.expected_non_gateway.contains(&addr1.ip()),
        "earlier queued peer's expected IP must remain intact"
    );
}

/// Externally cancelling a `connect()` while blocked waiting for room in
/// `send_queue` (for example, when the handshake driver's outer timeout fires
/// before `CONNECT_ENQUEUE_TIMEOUT`) must not leak a stale IP into
/// `expected_non_gateway`, queue a ghost `ConnectionStart`, or lose a channel
/// permit.
#[tokio::test(start_paused = true)]
async fn connect_external_cancellation_leaves_no_stale_ip_or_lost_permit() {
    let (handler, mut queue) = handler();
    let (key1, addr1) = remote();
    let key2 = TransportKeypair::new().public().clone();
    let addr2: SocketAddr = "192.0.2.11:31337".parse().unwrap();
    let key3 = TransportKeypair::new().public().clone();
    let addr3: SocketAddr = "192.0.2.12:31337".parse().unwrap();
    let connector: &dyn OutboundConnector = &handler;

    let _first = connector
        .connect(key1, addr1, NatAttemptOrigin::RingPeerNoTransport)
        .await;

    let cancelled = tokio::time::timeout(
        Duration::from_millis(500),
        connector.connect(key2, addr2, NatAttemptOrigin::RingPeerNoTransport),
    )
    .await;
    assert!(cancelled.is_err(), "outer timeout must cancel the wait");
    assert!(
        !handler.expected_non_gateway.contains(&addr2.ip()),
        "cancelled enqueue must not register remote IP as expected"
    );

    // Drain the first slot and confirm no ghost ConnectionStart was queued.
    let (first_addr, _) = queue.recv().await.expect("first item present");
    assert_eq!(first_addr, addr1);
    assert!(
        queue.try_recv().is_err(),
        "cancelled connect must not leave a ghost ConnectionStart in the queue"
    );

    // A third connect must succeed immediately, confirming no permit was leaked.
    let _third = tokio::time::timeout(
        Duration::from_millis(10),
        connector.connect(key3.clone(), addr3, NatAttemptOrigin::ConnectJoiner),
    )
    .await
    .expect("no permit leaked after external cancellation");
    let (queued_addr, _) = queue.recv().await.expect("third item queued");
    assert_eq!(queued_addr, addr3);
}

/// If the listener drops the receiver while a second connect is blocked on a
/// full queue, the connect fails immediately as `ChannelClosed` rather than
/// waiting out `CONNECT_ENQUEUE_TIMEOUT`.
#[tokio::test(start_paused = true)]
async fn connect_reports_channel_closed_if_receiver_drops_while_waiting() {
    let (handler, queue) = handler();
    let (key1, addr1) = remote();
    let key2 = TransportKeypair::new().public().clone();
    let addr2: SocketAddr = "192.0.2.13:31337".parse().unwrap();
    let connector: &dyn OutboundConnector = &handler;

    let _first = connector
        .connect(key1, addr1, NatAttemptOrigin::RingPeerNoTransport)
        .await;

    let start = tokio::time::Instant::now();
    let connect_fut = connector.connect(key2, addr2, NatAttemptOrigin::RingPeerNoTransport);
    let drop_fut = async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        drop(queue);
    };
    let (pending, ()) = tokio::join!(connect_fut, drop_fut);
    let elapsed = start.elapsed();

    let Err(err) = pending.await else {
        panic!("expected ChannelClosed");
    };
    assert!(matches!(err, TransportError::ChannelClosed), "{err:?}");
    assert_eq!(elapsed, Duration::from_millis(500));
    assert!(!handler.expected_non_gateway.contains(&addr2.ip()));
}

/// If the listener drains the queue before the enqueue timeout expires,
/// a transiently blocked connect proceeds normally instead of failing.
#[tokio::test(start_paused = true)]
async fn connect_succeeds_when_send_queue_drains_before_timeout() {
    let (handler, mut queue) = handler();
    let (key1, addr1) = remote();
    let key2 = TransportKeypair::new().public().clone();
    let addr2: SocketAddr = "192.0.2.9:31337".parse().unwrap();
    let connector: &dyn OutboundConnector = &handler;

    // Fill the single-slot queue.
    let _first = connector
        .connect(key1, addr1, NatAttemptOrigin::RingPeerNoTransport)
        .await;

    let start = tokio::time::Instant::now();
    let second_fut = connector.connect(key2.clone(), addr2, NatAttemptOrigin::ConnectJoiner);
    let drain_fut = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        queue.recv().await.expect("first item present")
    };
    let (pending, (first_addr, _)) = tokio::join!(second_fut, drain_fut);
    assert_eq!(first_addr, addr1);
    assert_eq!(start.elapsed(), Duration::from_secs(1));
    assert!(handler.expected_non_gateway.contains(&addr2.ip()));

    let (
        queued_addr,
        ConnectionEvent::ConnectionStart {
            remote_public_key,
            open_connection,
            origin,
        },
    ) = queue.recv().await.expect("second item queued after drain");
    assert_eq!(queued_addr, addr2);
    assert_eq!(remote_public_key, key2);
    assert_eq!(origin, NatAttemptOrigin::ConnectJoiner);
    drop(open_connection);
    assert!(pending.await.is_err());
}

/// The `VirtualTime` `OutboundConnectionHandler::connect` path bounds its
/// send-queue enqueue using its `VirtualTime` clock (not real wall-clock time),
/// stays pending right up to `CONNECT_ENQUEUE_TIMEOUT`, fires at the exact
/// deadline, and cancels its `VirtualTime` wakeup cleanly on drop (#5947).
#[tokio::test]
async fn virtual_time_connect_fails_promptly_when_send_queue_is_full() {
    let vt = crate::simulation::VirtualTime::new();
    let (send_queue, _queue) = mpsc::channel::<(
        SocketAddr,
        ConnectionEvent<MockSocket, crate::simulation::VirtualTime>,
    )>(1);
    let mut handler = OutboundConnectionHandler::<MockSocket, crate::simulation::VirtualTime> {
        send_queue,
        expected_non_gateway: Arc::new(crate::util::CompactDashSet::new()),
        time_source: vt.clone(),
        quic_availability: crate::transport::quic::QuicAvailabilityWatch::disabled(),
        upgrade_site: Default::default(),
        egress_cap: None,
        quic_endpoint: None,
        quic_stack: std::sync::Weak::new(),
    };
    let (key1, addr1) = remote();
    let key2 = TransportKeypair::new().public().clone();
    let addr2: SocketAddr = "192.0.2.10:31337".parse().unwrap();

    let _first = handler.connect(key1, addr1).await;

    // Drive `connect` deterministically on this task via `futures::poll!`
    // (no wall-clock timer or spin loop).
    let pending = {
        let mut fut = Box::pin(handler.connect(key2.clone(), addr2));
        assert!(
            futures::poll!(&mut fut).is_pending(),
            "full queue must block until VirtualTime reaches CONNECT_ENQUEUE_TIMEOUT"
        );
        assert_eq!(
            vt.next_wakeup_deadline(),
            Some(CONNECT_ENQUEUE_TIMEOUT.as_nanos() as u64),
            "enqueue timeout must register a VirtualTime wakeup at CONNECT_ENQUEUE_TIMEOUT"
        );

        // 1 ms before the deadline: still pending.
        vt.advance(CONNECT_ENQUEUE_TIMEOUT - Duration::from_millis(1));
        assert!(
            futures::poll!(&mut fut).is_pending(),
            "must remain pending before CONNECT_ENQUEUE_TIMEOUT"
        );

        // At the exact deadline: resolves with ConnectQueueFull.
        vt.advance(Duration::from_millis(1));
        match futures::poll!(&mut fut) {
            std::task::Poll::Ready(pending) => pending,
            std::task::Poll::Pending => {
                panic!("VirtualTime connect must resolve at CONNECT_ENQUEUE_TIMEOUT")
            }
        }
    };
    assert_eq!(vt.pending_wakeup_count(), 0);

    let Err(err) = pending.await else {
        panic!("expected queue-full failure");
    };
    assert!(
        matches!(err, TransportError::ConnectQueueFull(addr) if addr == addr2),
        "expected ConnectQueueFull({addr2}), got {err:?}"
    );
    assert!(
        !handler.expected_non_gateway.contains(&addr2.ip()),
        "failed enqueue must not register remote IP as expected"
    );

    // Dropping a blocked VirtualTime connect before its deadline must cancel
    // the registered wakeup (`CancelableVirtualSleep::drop`).
    {
        let mut cancelled = Box::pin(handler.connect(key2, addr2));
        assert!(futures::poll!(&mut cancelled).is_pending());
        assert_eq!(vt.pending_wakeup_count(), 1);
    }
    assert_eq!(
        vt.pending_wakeup_count(),
        0,
        "dropping blocked connect must cancel its VirtualTime wakeup"
    );
}

/// If a caller drops its pending connect while the `ConnectionStart` is still
/// sitting in `send_queue`, `UdpPacketsListener` skips starting `traverse_nat`
/// (emitting zero datagrams) and removes the IP from `expected_non_gateway`.
#[tokio::test]
async fn listener_skips_cancelled_connection_start_without_starting_nat_traversal() {
    let channels: mock_transport::Channels = Arc::new(DashMap::new());
    let local_addr: SocketAddr = "192.0.2.50:31337".parse().unwrap();
    let remote_addr: SocketAddr = "192.0.2.51:31337".parse().unwrap();
    let (remote_tx, mut remote_rx) = mpsc::unbounded_channel();
    channels.insert(remote_addr, remote_tx);

    let socket = Arc::new(
        MockSocket::new(
            PacketDropPolicy::ReceiveAll,
            PacketDelayPolicy::NoDelay,
            local_addr,
            channels,
        )
        .await,
    );
    let (mut transport, outbound, _inbound) = OutboundConnectionHandler::new_listener(
        socket,
        TransportKeypair::new(),
        false,
        local_addr,
        UdpTransportConfig::default(),
        None,
        None,
    );
    transport.accepted_keys = AcceptedKeys::for_new_listener();

    // Queue a connect before the listener starts, then immediately cancel it
    // by dropping the returned pending-connection future.
    let expected = outbound.expected_non_gateway.clone();
    let pending = outbound
        .connect(
            TransportKeypair::new().public().clone(),
            remote_addr,
            NatAttemptOrigin::RingPeerNoTransport,
        )
        .await;
    assert!(expected.contains(&remote_addr.ip()));
    drop(pending);

    // Drop the sender so `listen()` drains the cancelled item and exits cleanly.
    drop(outbound);
    let exit = tokio::time::timeout(Duration::from_secs(5), transport.listen())
        .await
        .expect("listener must drain cancelled item and exit");
    assert!(
        matches!(exit, TransportError::ConnectionClosed(addr) if addr == local_addr),
        "{exit:?}"
    );
    // Yield so any erroneously spawned `traverse_nat` task would run and emit a packet.
    tokio::task::yield_now().await;
    assert!(
        remote_rx.try_recv().is_err(),
        "cancelled ConnectionStart must not emit any NAT traversal packets"
    );
    assert!(
        !expected.contains(&remote_addr.ip()),
        "cancelled ConnectionStart must clean up expected_non_gateway"
    );
}

/// If the caller drops its pending connect while `traverse_nat` is already in
/// flight and the handshake subsequently succeeds, `UdpPacketsListener` removes
/// the unclaimed `Established` entry immediately (without leaving a dead
/// `Established` entry that a subsequent inbound datagram turns into a 2 s
/// `RecentlyClosed` grace period blocking immediate retries).
#[tokio::test]
async fn listener_removes_unclaimed_established_entry_when_caller_drops_during_traversal() {
    let channels: mock_transport::Channels = Arc::new(DashMap::new());
    let gw_addr: SocketAddr = "192.0.2.60:31337".parse().unwrap();
    let gw_keys = TransportKeypair::new();
    let gw_pub = gw_keys.public().clone();
    let (_gw_out, mut gw_in) =
        mock_transport::create_mock_node_at_addr(true, gw_addr, gw_keys, channels.clone())
            .await
            .expect("create mock gateway");

    let peer_addr: SocketAddr = "192.0.2.61:31337".parse().unwrap();
    let (peer_out, _peer_in) = mock_transport::create_mock_node_at_addr(
        false,
        peer_addr,
        TransportKeypair::new(),
        channels.clone(),
    )
    .await
    .expect("create mock peer");

    // Intercept packets addressed to `peer_addr` so we can deterministically
    // drop the first `pending` future AFTER `traverse_nat` starts and BEFORE
    // it receives the gateway's ACK.
    let (intercept_tx, mut intercept_rx) = mpsc::unbounded_channel();
    let real_peer_tx = channels
        .insert(peer_addr, intercept_tx)
        .expect("peer socket registered in channels");

    let pending = peer_out
        .connect(gw_pub.clone(), gw_addr, NatAttemptOrigin::Gateway)
        .await;
    let ack = tokio::time::timeout(Duration::from_secs(5), intercept_rx.recv())
        .await
        .expect("gateway must send handshake ACK while traversal is in flight")
        .expect("intercept channel open");

    // Caller times out / drops its receiver right before the ACK lands.
    drop(pending);
    channels.insert(peer_addr, real_peer_tx.clone());
    real_peer_tx.send(ack).expect("deliver ACK to peer");
    while let Ok(extra) = intercept_rx.try_recv() {
        real_peer_tx
            .send(extra)
            .expect("deliver extra datagram to peer");
    }

    // Synchronize deterministically on the peer listener completing the
    // unclaimed traversal: `expected_non_gateway.remove(&gw_addr.ip())` runs in
    // the exact same select arm right before `complete_nat_traversal` +
    // `remove_established`.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while peer_out.expected_non_gateway.contains(&gw_addr.ip()) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "peer listener did not complete unclaimed traversal in time"
        );
        tokio::task::yield_now().await;
    }

    // Have the gateway send a real data packet to `peer_addr`. If the peer
    // listener had leaked a dead `Established` entry instead of calling
    // `remove_established`, receiving this packet would trip
    // `try_send_established -> Err(()) -> mark_closed -> RecentlyClosed` (2 s),
    // causing `start_nat_traversal` to reject the immediate retry below.
    let mut gw_conn = tokio::time::timeout(Duration::from_secs(5), gw_in.recv())
        .await
        .expect("gateway must accept the peer's handshake")
        .expect("gateway inbound channel open");
    let (probe_tx, mut probe_rx) = mpsc::unbounded_channel();
    channels.insert(peer_addr, probe_tx);
    gw_conn
        .send(b"probe-after-drop".to_vec())
        .await
        .expect("gateway sends probe datagram");
    let probe = tokio::time::timeout(Duration::from_secs(5), probe_rx.recv())
        .await
        .expect("gateway probe datagram must arrive")
        .expect("probe channel open");
    channels.insert(peer_addr, real_peer_tx.clone());
    real_peer_tx
        .send(probe)
        .expect("deliver gateway probe to peer listener");
    // Give the peer listener turns to process the inbound datagram before the
    // retry `ConnectionStart` arrives.
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }

    // Intercept packets to `gw_addr` so we can verify immediately (without
    // waiting out the gateway's 1 s `ASYM_DECRYPTION_RATE_LIMIT`) that the
    // peer listener admitted `start_nat_traversal` and emitted a fresh intro.
    let (gw_probe_tx, mut gw_probe_rx) = mpsc::unbounded_channel();
    channels.insert(gw_addr, gw_probe_tx);
    let retry_pending = peer_out
        .connect(gw_pub, gw_addr, NatAttemptOrigin::Gateway)
        .await;
    tokio::select! {
        biased;
        intro = tokio::time::timeout(Duration::from_secs(2), gw_probe_rx.recv()) => {
            let _intro = intro
                .expect("retry must emit a fresh intro (not blocked by RecentlyClosed)")
                .expect("gw probe channel open");
        }
        res = retry_pending => {
            let err = res.err();
            panic!(
                "immediate retry was rejected (likely stale Established -> RecentlyClosed): {err:?}"
            );
        }
    }
}
