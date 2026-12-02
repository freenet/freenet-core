use super::super::mock_transport::{
    MockSocket, PacketDelayPolicy, PacketDropPolicy, create_mock_gateway, create_mock_peer,
};
use super::super::*;
use crate::transport::InboundAcceptor;
use dashmap::DashMap;

/// A connection a joiner opens to a gateway comes out of the gateway's
/// acceptor, through `&mut dyn InboundAcceptor`, as the same connection the
/// raw handler would have yielded: from the joiner's address, with its
/// version. A `next_connection` dropped before anything arrived (here, by a
/// timeout) loses nothing.
#[tokio::test]
async fn acceptor_yields_the_joiners_connection_and_survives_cancellation() -> anyhow::Result<()> {
    let channels = Arc::new(DashMap::new());
    let (_peer_pub, mut peer, peer_addr) =
        create_mock_peer(Default::default(), channels.clone()).await?;
    let (gw_pub, (_gw_out, gw_inbound), gw_addr) =
        create_mock_gateway(Default::default(), channels).await?;
    let mut handler = InboundConnectionHandler {
        new_connection_notifier: gw_inbound,
        native_joins: None,
        native_first: false,
    };
    let acceptor: &mut dyn InboundAcceptor = &mut handler;

    assert!(
        tokio::time::timeout(Duration::from_millis(20), acceptor.next_connection())
            .await
            .is_err(),
        "premise: nothing to accept yet"
    );

    let joiner = GlobalExecutor::spawn(async move {
        let pending = peer.connect(gw_pub, gw_addr).await;
        let conn = tokio::time::timeout(Duration::from_secs(60), pending).await??;
        Ok::<_, anyhow::Error>(conn)
    });
    let conn = tokio::time::timeout(Duration::from_secs(10), acceptor.next_connection())
        .await?
        .expect("the gateway accepts the joiner");
    let _joiner_side = joiner.await??;

    assert_eq!(conn.remote_addr(), peer_addr);
    assert_eq!(
        conn.remote_version(),
        Some(version_cmp::parse_version_bytes(&PROTOC_VERSION).version)
    );
    Ok(())
}

/// Once the transport stops delivering connections, the acceptor yields
/// `None`, which is what ends the handshake driver's accept loop.
#[tokio::test]
async fn acceptor_yields_none_once_the_transport_stops() {
    let (sender, receiver) = mpsc::channel::<PeerConnection<MockSocket>>(1);
    drop(sender);
    let mut handler = InboundConnectionHandler {
        new_connection_notifier: receiver,
        native_joins: None,
        native_first: false,
    };
    let acceptor: &mut dyn InboundAcceptor = &mut handler;
    assert!(acceptor.next_connection().await.is_none());
}

/// A `next_connection` that was already waiting when a connection arrived,
/// and is then dropped without being polled again, loses nothing: the next
/// call yields that connection.
#[tokio::test]
async fn acceptor_keeps_a_connection_that_arrives_while_a_dropped_call_waited() -> anyhow::Result<()>
{
    let channels = Arc::new(DashMap::new());
    let (_peer_pub, mut peer, peer_addr) =
        create_mock_peer(Default::default(), channels.clone()).await?;
    let (gw_pub, (_gw_out, mut gw_inbound), gw_addr) =
        create_mock_gateway(Default::default(), channels).await?;
    let joiner = GlobalExecutor::spawn(async move {
        let pending = peer.connect(gw_pub, gw_addr).await;
        let conn = tokio::time::timeout(Duration::from_secs(60), pending).await??;
        Ok::<_, anyhow::Error>(conn)
    });
    let real = tokio::time::timeout(Duration::from_secs(10), gw_inbound.recv())
        .await?
        .expect("premise: the gateway accepts the joiner");
    let _joiner_side = joiner.await??;

    // Feed that connection through a queue the test controls.
    let (tx, rx) = mpsc::channel(1);
    let mut handler = InboundConnectionHandler {
        new_connection_notifier: rx,
        native_joins: None,
        native_first: false,
    };
    let acceptor: &mut dyn InboundAcceptor = &mut handler;
    let mut waiting = acceptor.next_connection();
    assert!(
        futures::poll!(&mut waiting).is_pending(),
        "premise: the call is waiting"
    );
    assert!(tx.send(real).await.is_ok(), "queued");
    drop(waiting);

    let conn = tokio::time::timeout(Duration::from_secs(1), acceptor.next_connection())
        .await?
        .expect("the connection is still delivered");
    assert_eq!(conn.remote_addr(), peer_addr);
    Ok(())
}

/// Both the RealTime (`new_listener`) and VirtualTime
/// (`new_listener_with_virtual_time`) listener constructors size
/// `new_connection_notifier` to 64 pending inbound connections (matching
/// `NATIVE_JOIN_HANDOFF`), not 10.
#[tokio::test]
async fn default_new_connection_notifier_capacity_is_64() {
    let channels = Arc::new(DashMap::new());
    let gw_addr: SocketAddr = "192.0.2.20:31337".parse().unwrap();
    let socket = Arc::new(
        MockSocket::new(
            PacketDropPolicy::ReceiveAll,
            PacketDelayPolicy::NoDelay,
            gw_addr,
            channels.clone(),
        )
        .await,
    );
    let (transport, _outbound, _inbound) = OutboundConnectionHandler::new_listener(
        socket,
        TransportKeypair::new(),
        true,
        gw_addr,
        UdpTransportConfig::default(),
        None,
        None,
    );
    assert_eq!(transport.new_connection_notifier.max_capacity(), 64);

    let vt_addr: SocketAddr = "192.0.2.21:31337".parse().unwrap();
    let vt_time = crate::simulation::VirtualTime::new();
    let vt_socket = Arc::new(
        MockSocket::with_time_source(
            PacketDropPolicy::ReceiveAll,
            PacketDelayPolicy::NoDelay,
            vt_addr,
            channels,
            Some(vt_time.clone()),
        )
        .await,
    );
    let (vt_transport, _vt_out, _vt_inbound) =
        OutboundConnectionHandler::new_listener_with_virtual_time(
            vt_socket,
            TransportKeypair::new(),
            true,
            vt_addr,
            None,
            None,
            None,
            vt_time,
            None,
        );
    assert_eq!(vt_transport.new_connection_notifier.max_capacity(), 64);
}

/// Saturating `new_connection_notifier` must not stall `UdpPacketsListener::listen`:
/// an already-established peer continues exchanging packets while the notifier
/// queue is full, and the dropped handshake's `ConnectionState` is cleaned up
/// via `fail_gateway_handshake` (not left as `GatewayHandshake`, `Established`,
/// or `RecentlyClosed`) so that peer can reconnect cleanly once the queue drains.
#[tokio::test]
async fn saturated_new_connection_notifier_does_not_stall_listener_and_cleans_up_state()
-> anyhow::Result<()> {
    let (logs, _log_guard) = crate::util::test_log_capture::install();
    let time = crate::simulation::VirtualTime::new();
    let channels = Arc::new(DashMap::new());
    let gw_addr: SocketAddr = "192.0.2.30:31337".parse().unwrap();
    let gw_keys = TransportKeypair::new();
    let gw_pub = gw_keys.public().clone();
    let gw_socket = Arc::new(
        MockSocket::with_time_source(
            PacketDropPolicy::ReceiveAll,
            PacketDelayPolicy::NoDelay,
            gw_addr,
            channels.clone(),
            Some(time.clone()),
        )
        .await,
    );
    let (mut transport, _gw_out, _default_inbound) =
        OutboundConnectionHandler::new_listener_with_virtual_time(
            gw_socket,
            gw_keys,
            true,
            gw_addr,
            None,
            None,
            None,
            time.clone(),
            None,
        );
    // Replace the notifier with capacity 1 so one unread connection fills it.
    let (notifier_tx, mut notifier_rx) = mpsc::channel(1);
    transport.new_connection_notifier = notifier_tx;
    transport.accepted_keys = AcceptedKeys::for_new_listener();
    let listen_handle = GlobalExecutor::spawn(transport.listen());

    let spawn_vt_peer = |addr: SocketAddr| {
        let channels = channels.clone();
        let time = time.clone();
        async move {
            let socket = Arc::new(
                MockSocket::with_time_source(
                    PacketDropPolicy::ReceiveAll,
                    PacketDelayPolicy::NoDelay,
                    addr,
                    channels,
                    Some(time.clone()),
                )
                .await,
            );
            let (out, _inbound) = OutboundConnectionHandler::new_test_with_congestion_config(
                addr,
                socket,
                TransportKeypair::new(),
                false,
                None,
                time,
                None,
            )?;
            Ok::<_, anyhow::Error>(out)
        }
    };

    // Distinct peer IPs avoid per-IP intro rate-limit interference between peers.
    let peer_a_addr: SocketAddr = "192.0.2.31:40001".parse().unwrap();
    let peer_b_addr: SocketAddr = "192.0.2.32:40002".parse().unwrap();
    let peer_c_addr: SocketAddr = "192.0.2.33:40003".parse().unwrap();
    let mut peer_a_out = spawn_vt_peer(peer_a_addr).await?;
    let mut peer_b_out = spawn_vt_peer(peer_b_addr).await?;
    let mut peer_c_out = spawn_vt_peer(peer_c_addr).await?;

    // 1. Establish Peer A and accept it on the gateway.
    let peer_a_dial = peer_a_out.connect(gw_pub.clone(), gw_addr).await;
    let mut gw_peer_a = tokio::time::timeout(Duration::from_secs(5), notifier_rx.recv())
        .await?
        .expect("gateway accepted peer A");
    let mut peer_a_conn = tokio::time::timeout(Duration::from_secs(5), peer_a_dial).await??;
    assert_eq!(gw_peer_a.remote_addr(), peer_a_addr);

    // 2. Connect Peer B without draining `notifier_rx`, filling its single slot.
    let peer_b_dial = peer_b_out.connect(gw_pub.clone(), gw_addr).await;
    let _peer_b_conn = tokio::time::timeout(Duration::from_secs(5), peer_b_dial).await??;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while notifier_rx.is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "peer B was not queued into new_connection_notifier"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // 3. Connect Peer C while `notifier_rx` is full, and wait deterministically
    // until the listener logs dropping Peer C on `TrySendError::Full`.
    let peer_c_dial = peer_c_out.connect(gw_pub.clone(), gw_addr).await;
    let peer_c_first = tokio::time::timeout(Duration::from_secs(5), peer_c_dial).await??;
    drop(peer_c_first);
    let peer_c_str = peer_c_addr.to_string();
    let drop_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let saw_full = logs.lock().unwrap().iter().any(|line| {
            line.contains("Inbound connection notifier queue full") && line.contains(&peer_c_str)
        });
        if saw_full {
            break;
        }
        assert!(
            tokio::time::Instant::now() < drop_deadline,
            "listener did not report TrySendError::Full for peer C"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // 4. While `notifier_rx` is STILL full, Peer A and the gateway must still
    // exchange packets promptly (proving `UdpPacketsListener::listen` did not stall).
    peer_a_conn.send("ping-while-full".to_string()).await?;
    let from_a = tokio::time::timeout(Duration::from_secs(2), gw_peer_a.recv())
        .await
        .expect("listener must not stall when new_connection_notifier is full")?;
    assert_eq!(bincode::deserialize::<String>(&from_a)?, "ping-while-full");

    gw_peer_a.send("pong-while-full".to_string()).await?;
    let from_gw = tokio::time::timeout(Duration::from_secs(2), peer_a_conn.recv()).await??;
    assert_eq!(bincode::deserialize::<String>(&from_gw)?, "pong-while-full");

    // 5. Drain Peer B from the queue; Peer C must NOT be queued behind it.
    let gw_peer_b = notifier_rx.try_recv().expect("peer B was buffered");
    assert_eq!(gw_peer_b.remote_addr(), peer_b_addr);
    assert!(
        notifier_rx.try_recv().is_err(),
        "peer C must have been dropped when the queue was full"
    );

    // 6. Advance VirtualTime past ASYM_DECRYPTION_RATE_LIMIT (1 s) while
    // keeping it strictly below RECENTLY_CLOSED_DURATION (2 s), then reconnect
    // Peer C from the same address:
    // - If `GatewayHandshake` leaked, reconnect is ignored forever.
    // - If `RecentlyClosed` leaked, frozen VirtualTime (1.1 s < 2 s) blocks it.
    // - If `Established` leaked, reconnect takes the restart path and logs
    //   "Detected peer restart", which we explicitly forbid below.
    time.advance(Duration::from_millis(1100));
    let peer_c_redial = peer_c_out.connect(gw_pub, gw_addr).await;
    let gw_peer_c = tokio::time::timeout(Duration::from_secs(2), notifier_rx.recv())
        .await
        .expect("peer C must reconnect cleanly when state was removed via fail_gateway_handshake")
        .expect("gateway accepted reconnecting peer C");
    let _peer_c_conn = tokio::time::timeout(Duration::from_secs(2), peer_c_redial).await??;
    assert_eq!(gw_peer_c.remote_addr(), peer_c_addr);
    let saw_restart = logs
        .lock()
        .unwrap()
        .iter()
        .any(|line| line.contains("Detected peer restart") && line.contains(&peer_c_str));
    assert!(
        !saw_restart,
        "peer C must not have been left in Established or RecentlyClosed state"
    );

    listen_handle.abort();
    Ok(())
}

/// Closing `new_connection_notifier` causes `UdpPacketsListener::listen` to
/// clean up the handshake state and exit with `TransportError::ConnectionClosed`.
#[tokio::test]
async fn closed_new_connection_notifier_exits_listener_cleanly() -> anyhow::Result<()> {
    let channels = Arc::new(DashMap::new());
    let gw_addr: SocketAddr = "192.0.2.40:31337".parse().unwrap();
    let gw_keys = TransportKeypair::new();
    let gw_pub = gw_keys.public().clone();
    let gw_socket = Arc::new(
        MockSocket::new(
            PacketDropPolicy::ReceiveAll,
            PacketDelayPolicy::NoDelay,
            gw_addr,
            channels.clone(),
        )
        .await,
    );
    let (mut transport, _gw_out, inbound) = OutboundConnectionHandler::new_listener(
        gw_socket,
        gw_keys,
        true,
        gw_addr,
        UdpTransportConfig::default(),
        None,
        None,
    );
    transport.accepted_keys = AcceptedKeys::for_new_listener();
    let listen_handle = GlobalExecutor::spawn(transport.listen());

    // Close the receiver before a joiner completes its handshake.
    drop(inbound);

    let peer_addr: SocketAddr = "192.0.2.41:40010".parse().unwrap();
    let (mut peer_out, _) = mock_transport::create_mock_node_at_addr(
        false,
        peer_addr,
        TransportKeypair::new(),
        channels,
    )
    .await?;
    let _dial = peer_out.connect(gw_pub, gw_addr).await;

    let exit = tokio::time::timeout(Duration::from_secs(5), listen_handle)
        .await
        .expect("listener must exit when new_connection_notifier closes")?;
    assert!(
        matches!(exit, TransportError::ConnectionClosed(addr) if addr == gw_addr),
        "expected ConnectionClosed({gw_addr}), got {exit:?}"
    );
    Ok(())
}

/// With both channels holding connections, `next_of_two` alternates between
/// them, starting from the preferred one: a steady stream on one channel
/// cannot keep the other waiting.
#[tokio::test]
async fn next_of_two_alternates_between_two_busy_channels() {
    let (udp_tx, mut udp) = mpsc::channel::<u32>(8);
    let (native_tx, native_rx) = mpsc::channel::<u32>(8);
    let mut native = Some(native_rx);
    for i in 0..3 {
        udp_tx.try_send(10 + i).unwrap();
        native_tx.try_send(20 + i).unwrap();
    }
    let mut native_first = false;
    let mut got = Vec::new();
    for _ in 0..6 {
        got.push(
            next_of_two(&mut udp, &mut native, &mut native_first)
                .await
                .expect("a connection"),
        );
    }
    assert_eq!(
        got,
        vec![
            Delivered::Udp(10),
            Delivered::Native(20),
            Delivered::Udp(11),
            Delivered::Native(21),
            Delivered::Udp(12),
            Delivered::Native(22),
        ]
    );
}

/// The preference changes only when a connection is delivered: a call
/// dropped before it delivers (its caller chose another arm) leaves it as it
/// was, so whether the caller polled it does not move the order.
#[tokio::test]
async fn next_of_two_changes_preference_only_on_delivery() {
    let (_udp_tx, mut udp) = mpsc::channel::<u32>(1);
    let (_native_tx, native_rx) = mpsc::channel::<u32>(1);
    let mut native = Some(native_rx);
    let mut native_first = false;
    {
        let mut call = std::pin::pin!(next_of_two(&mut udp, &mut native, &mut native_first));
        assert!(
            futures::poll!(&mut call).is_pending(),
            "premise: nothing yet"
        );
    }
    assert!(!native_first, "a dropped call changed nothing");
}

/// A closed native channel falls through to the UDP listener: the wait goes
/// on with UDP alone, and the handle to the gone channel is dropped.
#[tokio::test]
async fn next_of_two_falls_through_to_udp_when_native_closes() {
    let (udp_tx, mut udp) = mpsc::channel::<u32>(1);
    let (native_tx, native_rx) = mpsc::channel::<u32>(1);
    drop(native_tx);
    let mut native = Some(native_rx);
    udp_tx.try_send(7).unwrap();
    let mut native_first = true;
    assert_eq!(
        next_of_two(&mut udp, &mut native, &mut native_first).await,
        Some(Delivered::Udp(7))
    );
    assert!(native.is_none(), "the closed channel is dropped");
    drop(udp_tx);
    assert_eq!(
        next_of_two(&mut udp, &mut native, &mut native_first).await,
        None,
        "UDP gone ends the acceptor"
    );
}

/// The acceptor itself: with the native hand-off closed it falls through to
/// UDP, and yields `None` once UDP is gone too.
#[tokio::test]
async fn acceptor_with_a_closed_native_hand_off_falls_through_to_udp() {
    let (sender, receiver) = mpsc::channel::<PeerConnection<MockSocket>>(1);
    drop(sender);
    let (native_tx, native_rx) = mpsc::channel(1);
    drop(native_tx);
    let mut handler = InboundConnectionHandler {
        new_connection_notifier: receiver,
        native_joins: Some(native_rx),
        native_first: true,
    };
    let acceptor: &mut dyn InboundAcceptor = &mut handler;
    assert!(acceptor.next_connection().await.is_none());
    assert!(handler.native_joins.is_none());
}

/// The acceptor keeps the preference `next_of_two` sets: after it hands out a
/// UDP connection, the handler itself prefers the native hand-off next. A
/// handler that passed a copy of its flag would keep preferring UDP.
#[tokio::test]
async fn acceptor_prefers_native_after_handing_out_a_udp_connection() -> anyhow::Result<()> {
    let channels = Arc::new(DashMap::new());
    let (_peer_pub, mut peer, peer_addr) =
        create_mock_peer(Default::default(), channels.clone()).await?;
    let (gw_pub, (_gw_out, gw_inbound), gw_addr) =
        create_mock_gateway(Default::default(), channels).await?;
    let (_native_tx, native_rx) = mpsc::channel(1);
    let mut handler = InboundConnectionHandler {
        new_connection_notifier: gw_inbound,
        native_joins: Some(native_rx),
        native_first: false,
    };
    let joiner = GlobalExecutor::spawn(async move {
        let pending = peer.connect(gw_pub, gw_addr).await;
        let conn = tokio::time::timeout(Duration::from_secs(60), pending).await??;
        Ok::<_, anyhow::Error>(conn)
    });
    let acceptor: &mut dyn InboundAcceptor = &mut handler;
    let conn = tokio::time::timeout(Duration::from_secs(10), acceptor.next_connection())
        .await?
        .expect("the gateway accepts the joiner");
    let _joiner_side = joiner.await??;
    assert_eq!(conn.remote_addr(), peer_addr);
    assert!(
        handler.native_first,
        "after a UDP delivery the handler prefers native"
    );
    Ok(())
}
