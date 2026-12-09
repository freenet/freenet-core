use super::super::mock_transport::MockSocket;
use super::super::*;
use crate::transport::OutboundConnector;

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
/// send-queue enqueue using its `VirtualTime` clock (not real wall-clock time)
/// so virtual-time simulations and benchmarks remain deterministic (#5947).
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

    // Drive the timeout purely by advancing VirtualTime (Tokio time is NOT
    // paused, so wall-clock time stays near zero).
    let vt_advancer = vt.clone();
    let advance_task = tokio::spawn(async move {
        // Yield until `enqueue_connection_start` has registered its VirtualTime
        // wakeup, then advance VirtualTime past `CONNECT_ENQUEUE_TIMEOUT`.
        for _ in 0..100 {
            if vt_advancer.next_wakeup_deadline().is_some() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            vt_advancer.next_wakeup_deadline().is_some(),
            "enqueue timeout must register a VirtualTime wakeup"
        );
        vt_advancer.advance(CONNECT_ENQUEUE_TIMEOUT);
    });

    let wall_start = std::time::Instant::now();
    let pending = tokio::time::timeout(Duration::from_secs(5), handler.connect(key2, addr2))
        .await
        .expect("VirtualTime connect must resolve when VirtualTime advances");
    advance_task.await.unwrap();
    assert!(
        wall_start.elapsed() < Duration::from_secs(1),
        "VirtualTime connect should not wait on wall-clock time"
    );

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
}
