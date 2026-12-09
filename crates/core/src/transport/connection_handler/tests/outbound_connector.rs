use super::super::mock_transport::MockSocket;
use super::super::*;
use crate::transport::OutboundConnector;

type Queue = mpsc::Receiver<(SocketAddr, ConnectionEvent<MockSocket>)>;

fn handler() -> (OutboundConnectionHandler<MockSocket>, Queue) {
    let (send_queue, queue) = mpsc::channel(1);
    let handler = OutboundConnectionHandler {
        send_queue,
        expected_non_gateway: Arc::new(crate::util::CompactDashSet::new()),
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
        matches!(err, TransportError::ConnectionEstablishmentFailure { .. }),
        "expected ConnectionEstablishmentFailure, got {err:?}"
    );
    assert!(
        err.to_string().contains("queue full"),
        "error should explain the full queue: {err}"
    );
    assert_eq!(elapsed, CONNECT_ENQUEUE_TIMEOUT);
    assert!(
        !handler.expected_non_gateway.contains(&addr2.ip()),
        "failed enqueue must not register remote IP as expected"
    );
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
/// send-queue enqueue the same way as the production path (#5947).
#[tokio::test(start_paused = true)]
async fn virtual_time_connect_fails_promptly_when_send_queue_is_full() {
    let (send_queue, _queue) = mpsc::channel::<(
        SocketAddr,
        ConnectionEvent<MockSocket, crate::simulation::VirtualTime>,
    )>(1);
    let mut handler = OutboundConnectionHandler::<MockSocket, crate::simulation::VirtualTime> {
        send_queue,
        expected_non_gateway: Arc::new(crate::util::CompactDashSet::new()),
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

    let start = tokio::time::Instant::now();
    let pending = tokio::time::timeout(Duration::from_secs(30), handler.connect(key2, addr2))
        .await
        .expect("VirtualTime connect must not wait forever on a full send_queue");
    let elapsed = start.elapsed();

    let Err(err) = pending.await else {
        panic!("expected queue-full failure");
    };
    assert!(
        matches!(err, TransportError::ConnectionEstablishmentFailure { .. }),
        "expected ConnectionEstablishmentFailure, got {err:?}"
    );
    assert_eq!(elapsed, CONNECT_ENQUEUE_TIMEOUT);
    assert!(
        !handler.expected_non_gateway.contains(&addr2.ip()),
        "failed enqueue must not register remote IP as expected"
    );
}
