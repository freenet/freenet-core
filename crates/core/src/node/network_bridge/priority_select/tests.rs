//! Nine tests here (those whose spawned task sends on a timer) run on a paused
//! tokio clock (`start_paused = true`) and wait with [`woken_before`] rather
//! than `timeout`.
//!
//! On the real clock, a stall of the test thread longer than the receive
//! timeout (a loaded machine) let the timeout fire before the sender's next
//! send and end the receive loop early (#6803). On the paused clock time only
//! moves when every task is waiting, so load cannot fire a timeout.
//!
//! `woken_before` is what keeps the lost-wakeup check: see its doc.

use super::*;
use crate::config::GlobalExecutor;
use futures::stream::StreamExt;
use std::future::Future;
use tokio::sync::mpsc;
use tokio::time::{Duration, sleep, timeout};

/// Raised by [`woken_before`] when the wait was not woken before its limit.
#[derive(Debug)]
struct NotWoken;

/// `timeout`, except that a result found only when the limit fires counts as
/// not woken. Use it on a paused clock.
///
/// `timeout` polls the inner future again when its deadline fires, before
/// checking the deadline. A stream that lost its waker is therefore still
/// polled once the deadline passes, finds the message the sender has queued
/// by then, and `timeout` returns it as `Ok`: the lost wakeup goes unseen.
/// On a paused clock a stream that keeps its waker returns at the virtual
/// instant the message is sent, and one that lost it only at the limit, so
/// comparing the virtual time elapsed against the limit tells them apart
/// exactly.
///
/// A result found only at the limit is dropped, not returned: tests that
/// tolerate a `NotWoken` and count what they received rely on that, since
/// the dropped message is what makes their count fall short.
async fn woken_before<F: Future>(limit: Duration, fut: F) -> Result<F::Output, NotWoken> {
    let start = tokio::time::Instant::now();
    let out = timeout(limit, fut).await.map_err(|_| NotWoken)?;
    if start.elapsed() >= limit {
        return Err(NotWoken);
    }
    Ok(out)
}

/// `woken_before` returns what a woken wait yields, and counts a result found
/// only when the limit fires as not woken: the lost wakeup that plain
/// `timeout` hands back as `Ok`.
#[tokio::test(start_paused = true)]
async fn woken_before_tells_a_wakeup_from_a_rescue_at_the_limit() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    const LIMIT: Duration = Duration::from_millis(100);

    // Woken: the send wakes the receiver at 50 ms.
    let (tx, mut rx) = mpsc::channel::<u8>(1);
    GlobalExecutor::spawn(async move {
        sleep(Duration::from_millis(50)).await;
        tx.send(1).await.unwrap();
    });
    assert_eq!(woken_before(LIMIT, rx.recv()).await.unwrap(), Some(1));

    // Rescued: a value ready at 50 ms behind a future that never registers its
    // waker, so only the limit's own timer polls it again.
    let lost_waker = || {
        let ready = Arc::new(AtomicBool::new(false));
        GlobalExecutor::spawn({
            let ready = ready.clone();
            async move {
                sleep(Duration::from_millis(50)).await;
                ready.store(true, Ordering::SeqCst);
            }
        });
        std::future::poll_fn(move |_cx| {
            if ready.load(Ordering::SeqCst) {
                Poll::Ready(7)
            } else {
                Poll::Pending
            }
        })
    };
    assert_eq!(
        timeout(LIMIT, lost_waker()).await.ok(),
        Some(7),
        "premise: plain timeout returns the rescued value"
    );
    assert!(woken_before(LIMIT, lost_waker()).await.is_err());

    // Nothing ever arrives.
    assert!(
        woken_before(LIMIT, std::future::pending::<()>())
            .await
            .is_err()
    );
}

/// Mock HandshakeStream for testing that pends forever
struct MockHandshakeStream;

impl Stream for MockHandshakeStream {
    type Item = crate::node::network_bridge::handshake::Event;

    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Pending
    }
}

/// Mock HandshakeStream that immediately returns None (closed)
struct ClosedHandshakeStream;

impl Stream for ClosedHandshakeStream {
    type Item = crate::node::network_bridge::handshake::Event;

    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(None)
    }
}

/// Create a mock HandshakeStream for testing
fn create_mock_handshake_stream() -> MockHandshakeStream {
    MockHandshakeStream
}

/// Mock stream for client transactions that always returns Pending (no messages).
/// Used when tests don't need these channels to receive anything.
struct MockClientStream;

impl Stream for MockClientStream {
    type Item = (ClientId, WaitingTransaction);

    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Pending
    }
}

/// Mock stream for executor transactions that always returns Pending (no messages).
struct MockExecutorStream;

impl Stream for MockExecutorStream {
    type Item = Transaction;

    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Pending
    }
}

/// Mock stream wrapping a receiver for client transactions
struct MockClientReceiverStream {
    rx: mpsc::Receiver<(ClientId, WaitingTransaction)>,
}

impl Stream for MockClientReceiverStream {
    type Item = (ClientId, WaitingTransaction);

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.rx).poll_recv(cx)
    }
}

/// Mock stream wrapping a receiver for executor transactions
struct MockExecutorReceiverStream {
    rx: mpsc::Receiver<Transaction>,
}

impl Stream for MockExecutorReceiverStream {
    type Item = Transaction;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.rx).poll_recv(cx)
    }
}

/// Test PrioritySelectStream with notification arriving after initial poll
#[tokio::test(start_paused = true)]
#[test_log::test]
async fn test_priority_select_future_wakeup() {
    let (notif_tx, notif_rx) = mpsc::channel(10);
    let (_op_tx, op_rx) = mpsc::channel::<OpExecutionPayload>(10);
    let (_conn_event_tx, conn_event_rx) = mpsc::channel(10);
    let (_bridge_tx, bridge_rx) = mpsc::channel(10);
    let (_node_tx, node_rx) = mpsc::channel(10);

    // Spawn task that sends notification after delay
    let notif_tx_clone = notif_tx.clone();
    GlobalExecutor::spawn(async move {
        sleep(Duration::from_millis(50)).await;
        let test_msg = NetMessage::V1(crate::message::NetMessageV1::Aborted(
            crate::message::Transaction::new::<crate::operations::put::PutMsg>(),
        ));
        notif_tx_clone.send(Either::Left(test_msg)).await.unwrap();
    });

    // Create stream - should be pending initially, then wake up when message arrives
    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        create_mock_handshake_stream(),
        node_rx,
        MockClientStream,
        MockExecutorStream,
        conn_event_rx,
    );
    tokio::pin!(stream);

    // Should complete when message arrives (notification has priority over handshake)
    let result = woken_before(Duration::from_millis(200), stream.next()).await;

    assert!(
        result.is_ok(),
        "Select stream should wake up when notification arrives"
    );

    let select_result = result.unwrap().expect("Stream should yield value");
    match select_result {
        SelectResult::Notification(Some(_)) => {}
        SelectResult::Notification(None) => panic!("Got Notification(None)"),
        SelectResult::OpExecution(_) => panic!("Got OpExecution"),
        SelectResult::PeerConnection(_) => panic!("Got PeerConnection"),
        SelectResult::ConnBridge(_) => panic!("Got ConnBridge"),
        SelectResult::Handshake(_) => panic!("Got Handshake"),
        SelectResult::NodeController(_) => panic!("Got NodeController"),
        SelectResult::ClientTransaction(_) => panic!("Got ClientTransaction"),
        SelectResult::ExecutorTransaction(_) => panic!("Got ExecutorTransaction"),
    }
}

/// Test that notification has priority over other channels in PrioritySelectStream
#[tokio::test]
#[test_log::test]
async fn test_priority_select_future_priority_ordering() {
    let (notif_tx, notif_rx) = mpsc::channel(10);
    let (op_tx, op_rx) = mpsc::channel::<OpExecutionPayload>(10);
    let (_conn_event_tx, conn_event_rx) = mpsc::channel(10);
    let (bridge_tx, bridge_rx) = mpsc::channel(10);
    let (_, node_rx) = mpsc::channel(10);

    // Send to multiple channels - notification should be received first
    let (callback_tx, _) = mpsc::channel(1);
    let dummy_msg = NetMessage::V1(crate::message::NetMessageV1::Aborted(
        crate::message::Transaction::new::<crate::operations::put::PutMsg>(),
    ));
    op_tx
        .send((callback_tx, dummy_msg.clone(), None))
        .await
        .unwrap();
    bridge_tx
        .send(P2pBridgeEvent::NodeAction(NodeEvent::Disconnect {
            cause: None,
        }))
        .await
        .unwrap();

    let test_msg = NetMessage::V1(crate::message::NetMessageV1::Aborted(
        crate::message::Transaction::new::<crate::operations::put::PutMsg>(),
    ));
    notif_tx.send(Either::Left(test_msg)).await.unwrap();

    // Create and poll the stream
    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        create_mock_handshake_stream(),
        node_rx,
        MockClientStream,
        MockExecutorStream,
        conn_event_rx,
    );
    tokio::pin!(stream);

    let result = timeout(Duration::from_millis(100), stream.next()).await;
    assert!(result.is_ok());

    match result.unwrap().expect("Stream should yield value") {
        SelectResult::Notification(_) => {}
        SelectResult::OpExecution(_)
        | SelectResult::PeerConnection(_)
        | SelectResult::ConnBridge(_)
        | SelectResult::Handshake(_)
        | SelectResult::NodeController(_)
        | SelectResult::ClientTransaction(_)
        | SelectResult::ExecutorTransaction(_) => {
            panic!("Notification should be received first due to priority")
        }
    }
}

/// Test concurrent messages - simpler version that sends all messages first
#[tokio::test]
#[test_log::test]
async fn test_priority_select_future_concurrent_messages() {
    let (notif_tx, notif_rx) = mpsc::channel(100);
    let (_conn_event_tx, conn_event_rx) = mpsc::channel(10);

    // Send all 15 messages
    for _ in 0..15 {
        let test_msg = NetMessage::V1(crate::message::NetMessageV1::Aborted(
            crate::message::Transaction::new::<crate::operations::put::PutMsg>(),
        ));
        notif_tx.send(Either::Left(test_msg)).await.unwrap();
    }

    // Receive first message
    let (_, op_rx) = mpsc::channel(10);
    let (_, bridge_rx) = mpsc::channel(10);
    let (_, node_rx) = mpsc::channel(10);

    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        create_mock_handshake_stream(),
        node_rx,
        MockClientStream,
        MockExecutorStream,
        conn_event_rx,
    );
    tokio::pin!(stream);

    let result = timeout(Duration::from_millis(100), stream.next()).await;
    assert!(result.is_ok(), "Should receive first message");
    match result.unwrap().expect("Stream should yield value") {
        SelectResult::Notification(Some(_)) => {}
        SelectResult::Notification(_)
        | SelectResult::OpExecution(_)
        | SelectResult::PeerConnection(_)
        | SelectResult::ConnBridge(_)
        | SelectResult::Handshake(_)
        | SelectResult::NodeController(_)
        | SelectResult::ClientTransaction(_)
        | SelectResult::ExecutorTransaction(_) => panic!("Expected notification"),
    }
}

/// Test that messages arrive in buffered channel before receiver polls
#[tokio::test]
#[test_log::test]
async fn test_priority_select_future_buffered_messages() {
    let (notif_tx, notif_rx) = mpsc::channel(10);
    let (_conn_event_tx, conn_event_rx) = mpsc::channel(10);

    // Send message BEFORE creating stream
    let test_msg = NetMessage::V1(crate::message::NetMessageV1::Aborted(
        crate::message::Transaction::new::<crate::operations::put::PutMsg>(),
    ));
    notif_tx.send(Either::Left(test_msg)).await.unwrap();

    // Create stream - should receive the buffered message immediately
    let (_, op_rx) = mpsc::channel(10);
    let (_, bridge_rx) = mpsc::channel(10);
    let (_, node_rx) = mpsc::channel(10);

    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        create_mock_handshake_stream(),
        node_rx,
        MockClientStream,
        MockExecutorStream,
        conn_event_rx,
    );
    tokio::pin!(stream);

    let result = timeout(Duration::from_millis(100), stream.next()).await;
    assert!(
        result.is_ok(),
        "Should receive buffered message immediately"
    );

    match result.unwrap().expect("Stream should yield value") {
        SelectResult::Notification(Some(_)) => {}
        SelectResult::Notification(_)
        | SelectResult::OpExecution(_)
        | SelectResult::PeerConnection(_)
        | SelectResult::ConnBridge(_)
        | SelectResult::Handshake(_)
        | SelectResult::NodeController(_)
        | SelectResult::ClientTransaction(_)
        | SelectResult::ExecutorTransaction(_) => panic!("Expected notification"),
    }
}

/// Test rapid polling of stream with short timeouts
#[tokio::test]
#[test_log::test]
async fn test_priority_select_future_rapid_cancellations() {
    use futures::StreamExt;

    let (notif_tx, notif_rx) = mpsc::channel(100);
    let (_conn_event_tx, conn_event_rx) = mpsc::channel(10);

    // Send 10 messages
    for _ in 0..10 {
        let test_msg = NetMessage::V1(crate::message::NetMessageV1::Aborted(
            crate::message::Transaction::new::<crate::operations::put::PutMsg>(),
        ));
        notif_tx.send(Either::Left(test_msg)).await.unwrap();
    }

    let (_, op_rx) = mpsc::channel(10);
    let (_, bridge_rx) = mpsc::channel(10);
    let (_, node_rx) = mpsc::channel(10);

    // Create stream once - it maintains waker registration across polls
    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        create_mock_handshake_stream(),
        node_rx,
        MockClientStream,
        MockExecutorStream,
        conn_event_rx,
    );
    tokio::pin!(stream);

    // Rapidly poll stream with short timeouts (simulating cancellations)
    let mut received = 0;
    for _ in 0..30 {
        if let Ok(Some(SelectResult::Notification(Some(_)))) =
            timeout(Duration::from_millis(5), stream.as_mut().next()).await
        {
            received += 1;
        }

        if received >= 10 {
            break;
        }
    }

    assert_eq!(
        received, 10,
        "Should receive all messages despite rapid cancellations"
    );
}

/// Test simulating wait_for_event loop behavior - using stream that maintains waker registration
/// This test verifies that PrioritySelectStream properly maintains waker registration across
/// multiple .next().await calls, unlike the old approach that recreated futures each iteration.
///
/// Enhanced version: sends MULTIPLE messages per channel to verify interleaving and priority.
#[tokio::test(start_paused = true)]
#[test_log::test]
async fn test_priority_select_event_loop_simulation() {
    use futures::StreamExt;

    // Create channels once (like in wait_for_event)
    let (notif_tx, notif_rx) = mpsc::channel::<Either<NetMessage, NodeEvent>>(10);
    let (op_tx, op_rx) = mpsc::channel::<OpExecutionPayload>(10);
    let (_conn_event_tx, conn_event_rx) = mpsc::channel(10);
    let (bridge_tx, bridge_rx) = mpsc::channel::<P2pBridgeEvent>(10);
    let (node_tx, node_rx) = mpsc::channel::<NodeEvent>(10);

    // Spawn task that sends MULTIPLE messages to different channels
    let notif_tx_clone = notif_tx.clone();
    let op_tx_clone = op_tx.clone();
    let bridge_tx_clone = bridge_tx.clone();
    let node_tx_clone = node_tx.clone();
    GlobalExecutor::spawn(async move {
        sleep(Duration::from_millis(10)).await;

        // Send 3 notifications
        for i in 0..3 {
            let test_msg = NetMessage::V1(crate::message::NetMessageV1::Aborted(
                crate::message::Transaction::new::<crate::operations::put::PutMsg>(),
            ));
            tracing::info!("Sending notification {}", i);
            notif_tx_clone.send(Either::Left(test_msg)).await.unwrap();
        }

        // Send 2 op execution messages
        for i in 0..2 {
            let test_msg = NetMessage::V1(crate::message::NetMessageV1::Aborted(
                crate::message::Transaction::new::<crate::operations::put::PutMsg>(),
            ));
            let (callback_tx, _) = mpsc::channel(1);
            tracing::info!("Sending op_execution {}", i);
            op_tx_clone
                .send((callback_tx, test_msg, None))
                .await
                .unwrap();
        }

        // Send 2 bridge events
        for i in 0..2 {
            tracing::info!("Sending bridge event {}", i);
            bridge_tx_clone
                .send(P2pBridgeEvent::NodeAction(NodeEvent::Disconnect {
                    cause: None,
                }))
                .await
                .unwrap();
        }

        // Send 1 node controller event
        tracing::info!("Sending node controller event");
        node_tx_clone
            .send(NodeEvent::Disconnect { cause: None })
            .await
            .unwrap();
    });

    // Create stream ONCE - maintains waker registration across iterations
    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        create_mock_handshake_stream(),
        node_rx,
        MockClientStream,
        MockExecutorStream,
        conn_event_rx,
    );
    tokio::pin!(stream);

    let mut received_events = Vec::new();

    // Hang guard, NOT a latency budget. The property under test is that the
    // stream keeps its waker registration across `.next().await` calls; a
    // regression makes iteration 0 hang FOREVER, so any generous bound fails the
    // same way. The previous 50ms bound read like an assertion but only measured
    // whether the producer task got scheduled promptly, so it failed on a loaded
    // machine while the behaviour under test was fine. The clock is now paused
    // (see the module doc), so this bound is virtual time.
    const WAKER_REGISTRATION_HANG_GUARD: Duration = Duration::from_secs(10);

    // Simulate event loop: poll stream until we've received all expected messages (3+2+2+1 = 8)
    let expected_count = 8;
    for iteration in 0..expected_count {
        tracing::info!("Event loop iteration {}", iteration);

        // Poll the SAME stream on each iteration - waker registration is maintained
        let result = woken_before(WAKER_REGISTRATION_HANG_GUARD, stream.as_mut().next()).await;
        assert!(result.is_ok(), "Iteration {} should complete", iteration);

        let event = result.unwrap().expect("Stream should yield value");
        match &event {
            SelectResult::Notification(_) => received_events.push("notification"),
            SelectResult::OpExecution(_) => received_events.push("op_execution"),
            SelectResult::ConnBridge(_) => received_events.push("conn_bridge"),
            SelectResult::Handshake(_) => received_events.push("handshake"),
            SelectResult::NodeController(_) => received_events.push("node_controller"),
            SelectResult::PeerConnection(_)
            | SelectResult::ClientTransaction(_)
            | SelectResult::ExecutorTransaction(_) => received_events.push("other"),
        }

        tracing::info!(
            "Event loop iteration {} received: {:?}",
            iteration,
            received_events.last()
        );
    }

    // Verify we received all expected messages
    assert_eq!(
        received_events.len(),
        expected_count,
        "Should receive all {} messages",
        expected_count
    );

    // Count each type
    let notif_count = received_events
        .iter()
        .filter(|&e| *e == "notification")
        .count();
    let op_count = received_events
        .iter()
        .filter(|&e| *e == "op_execution")
        .count();
    let bridge_count = received_events
        .iter()
        .filter(|&e| *e == "conn_bridge")
        .count();
    let node_count = received_events
        .iter()
        .filter(|&e| *e == "node_controller")
        .count();

    tracing::info!(
        "Received counts - notifications: {}, op_execution: {}, bridge: {}, node_controller: {}",
        notif_count,
        op_count,
        bridge_count,
        node_count
    );

    assert_eq!(notif_count, 3, "Should receive 3 notifications");
    assert_eq!(op_count, 2, "Should receive 2 op_execution messages");
    assert_eq!(bridge_count, 2, "Should receive 2 bridge messages");
    assert_eq!(node_count, 1, "Should receive 1 node_controller message");

    // Verify priority ordering: all notifications should come before any op_execution
    // which should come before any bridge events
    let first_notif_idx = received_events.iter().position(|e| *e == "notification");
    let last_notif_idx = received_events.iter().rposition(|e| *e == "notification");
    let first_op_idx = received_events.iter().position(|e| *e == "op_execution");
    let last_op_idx = received_events.iter().rposition(|e| *e == "op_execution");
    let first_bridge_idx = received_events.iter().position(|e| *e == "conn_bridge");

    // All notifications should come first (indices 0, 1, 2)
    assert_eq!(
        first_notif_idx,
        Some(0),
        "First notification should be at index 0"
    );
    assert_eq!(
        last_notif_idx,
        Some(2),
        "Last notification should be at index 2"
    );

    // All op_executions should come after notifications (indices 3, 4)
    assert!(
        first_op_idx.unwrap() > last_notif_idx.unwrap(),
        "Op execution should come after all notifications"
    );
    assert_eq!(
        first_op_idx,
        Some(3),
        "First op_execution should be at index 3"
    );
    assert_eq!(
        last_op_idx,
        Some(4),
        "Last op_execution should be at index 4"
    );

    // All bridge events should come after op_executions (indices 5, 6)
    assert!(
        first_bridge_idx.unwrap() > last_op_idx.unwrap(),
        "Bridge events should come after all op_executions"
    );

    tracing::info!(
        "✓ All {} messages received in correct priority order: {:?}",
        expected_count,
        received_events
    );

    // Clean up - drop senders to close channels
    drop(notif_tx);
    drop(op_tx);
    drop(bridge_tx);
    drop(node_tx);
    // client_tx and executor_tx were moved into MockClient and MockExecutor
}

/// Stress test: Multiple concurrent tasks sending messages with random delays
/// Each channel has its own task sending messages at random intervals, and we
/// verify every message on every channel is received. It checks counts, not
/// the order messages came out in. Senders on other channels wake the stream
/// every few milliseconds, so a lost waker on one channel is only seen when
/// nothing else is sending.
///
/// Uses seeded RNG for reproducibility - run with 5 different seeds to ensure robustness.
#[tokio::test(start_paused = true)]
#[test_log::test]
async fn test_priority_select_concurrent_random_stress() {
    test_with_seed(42).await;
    test_with_seed(123).await;
    test_with_seed(999).await;
    test_with_seed(7777).await;
    test_with_seed(31415).await;
}

async fn test_with_seed(seed: u64) {
    use rand::Rng;
    use rand::SeedableRng;
    use rand::rngs::StdRng;

    tracing::info!("=== Stress test with seed {} ===", seed);

    // Define how many messages each sender will send
    // Using 2 orders of magnitude more messages to stress test (17 -> 1700)
    const NOTIF_COUNT: usize = 500;
    const OP_COUNT: usize = 400;
    const BRIDGE_COUNT: usize = 300;
    const NODE_COUNT: usize = 200;
    const CLIENT_COUNT: usize = 200;
    const EXECUTOR_COUNT: usize = 100;
    const TOTAL_MESSAGES: usize =
        NOTIF_COUNT + OP_COUNT + BRIDGE_COUNT + NODE_COUNT + CLIENT_COUNT + EXECUTOR_COUNT;

    // Pre-generate all random delays using seeded RNG
    // Most delays are in microseconds (50-500us) with occasional millisecond outliers (1-5ms)
    // This keeps the test fast while still testing timing variations
    let mut rng = StdRng::seed_from_u64(seed);
    let make_delays = |count: usize, rng: &mut StdRng| -> Vec<u64> {
        (0..count)
            .map(|_| {
                // 10% chance of millisecond delay (outlier), 90% microsecond delay
                if rng.random_range(0..10) == 0 {
                    rng.random_range(1000..5000) // 1-5ms outliers
                } else {
                    rng.random_range(50..500) // 50-500us typical
                }
            })
            .collect()
    };

    let notif_delays = make_delays(NOTIF_COUNT, &mut rng);
    let op_delays = make_delays(OP_COUNT, &mut rng);
    let bridge_delays = make_delays(BRIDGE_COUNT, &mut rng);
    let node_delays = make_delays(NODE_COUNT, &mut rng);
    let client_delays = make_delays(CLIENT_COUNT, &mut rng);
    let executor_delays = make_delays(EXECUTOR_COUNT, &mut rng);

    // Create channels once (like in wait_for_event)
    let (notif_tx, notif_rx) = mpsc::channel::<Either<NetMessage, NodeEvent>>(100);
    let (op_tx, op_rx) = mpsc::channel::<OpExecutionPayload>(100);
    let (_conn_event_tx, conn_event_rx) = mpsc::channel(100);
    let (bridge_tx, bridge_rx) = mpsc::channel::<P2pBridgeEvent>(100);
    let (node_tx, node_rx) = mpsc::channel::<NodeEvent>(100);
    // Create channels with the correct types expected by the trait
    let (client_tx, client_rx) = mpsc::channel::<(
        crate::client_events::ClientId,
        crate::contract::WaitingTransaction,
    )>(100);
    let (executor_tx, executor_rx) = mpsc::channel::<Transaction>(100);

    tracing::info!(
        "Starting stress test with {} total messages from 6 concurrent tasks",
        TOTAL_MESSAGES
    );

    // Spawn separate task for each channel with pre-generated delays
    let notif_handle = GlobalExecutor::spawn(async move {
        for (i, &delay_us) in notif_delays.iter().enumerate() {
            sleep(Duration::from_micros(delay_us)).await;
            let test_msg = NetMessage::V1(crate::message::NetMessageV1::Aborted(
                crate::message::Transaction::new::<crate::operations::put::PutMsg>(),
            ));
            tracing::debug!(
                "Notification task sending message {} after {}us delay",
                i,
                delay_us
            );
            notif_tx.send(Either::Left(test_msg)).await.unwrap();
        }
        tracing::info!("Notification task sent all {} messages", NOTIF_COUNT);
        NOTIF_COUNT
    });

    let op_handle = GlobalExecutor::spawn(async move {
        for (i, &delay_us) in op_delays.iter().enumerate() {
            sleep(Duration::from_micros(delay_us)).await;
            let test_msg = NetMessage::V1(crate::message::NetMessageV1::Aborted(
                crate::message::Transaction::new::<crate::operations::put::PutMsg>(),
            ));
            let (callback_tx, _) = mpsc::channel(1);
            tracing::debug!(
                "OpExecution task sending message {} after {}us delay",
                i,
                delay_us
            );
            op_tx.send((callback_tx, test_msg, None)).await.unwrap();
        }
        tracing::info!("OpExecution task sent all {} messages", OP_COUNT);
        OP_COUNT
    });

    let bridge_handle = GlobalExecutor::spawn(async move {
        for (i, &delay_us) in bridge_delays.iter().enumerate() {
            sleep(Duration::from_micros(delay_us)).await;
            tracing::debug!(
                "Bridge task sending message {} after {}us delay",
                i,
                delay_us
            );
            bridge_tx
                .send(P2pBridgeEvent::NodeAction(NodeEvent::Disconnect {
                    cause: None,
                }))
                .await
                .unwrap();
        }
        tracing::info!("Bridge task sent all {} messages", BRIDGE_COUNT);
        BRIDGE_COUNT
    });

    let node_handle = GlobalExecutor::spawn(async move {
        for (i, &delay_us) in node_delays.iter().enumerate() {
            sleep(Duration::from_micros(delay_us)).await;
            tracing::debug!(
                "NodeController task sending message {} after {}us delay",
                i,
                delay_us
            );
            node_tx
                .send(NodeEvent::Disconnect { cause: None })
                .await
                .unwrap();
        }
        tracing::info!("NodeController task sent all {} messages", NODE_COUNT);
        NODE_COUNT
    });

    let client_handle = GlobalExecutor::spawn(async move {
        for (i, &delay_us) in client_delays.iter().enumerate() {
            sleep(Duration::from_micros(delay_us)).await;
            let client_id = crate::client_events::ClientId::next();
            let waiting_tx = crate::contract::WaitingTransaction::Transaction(Transaction::new::<
                crate::operations::put::PutMsg,
            >());
            tracing::debug!(
                "Client task sending message {} after {}us delay",
                i,
                delay_us
            );
            client_tx.send((client_id, waiting_tx)).await.unwrap();
        }
        tracing::info!("Client task sent all {} messages", CLIENT_COUNT);
        CLIENT_COUNT
    });

    let executor_handle = GlobalExecutor::spawn(async move {
        for (i, &delay_us) in executor_delays.iter().enumerate() {
            sleep(Duration::from_micros(delay_us)).await;
            tracing::debug!(
                "Executor task sending message {} after {}us delay",
                i,
                delay_us
            );
            executor_tx
                .send(Transaction::new::<crate::operations::put::PutMsg>())
                .await
                .unwrap();
        }
        tracing::info!("Executor task sent all {} messages", EXECUTOR_COUNT);
        EXECUTOR_COUNT
    });

    // Wait a bit for senders to start sending (shorter delay since we're using microseconds now)
    sleep(Duration::from_micros(100)).await;

    // Create stream ONCE - it maintains waker registration and handles channel closures
    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        create_mock_handshake_stream(),
        node_rx,
        MockClientReceiverStream { rx: client_rx },
        MockExecutorReceiverStream { rx: executor_rx },
        conn_event_rx,
    );
    tokio::pin!(stream);

    // Collect all messages from the event loop (run concurrently with senders)
    let mut received_events = Vec::new();
    let mut iteration = 0;

    // Continue until we've received all expected messages
    use futures::StreamExt;
    while received_events.len() < TOTAL_MESSAGES {
        // Poll the SAME stream on each iteration - maintains waker registration
        let result = woken_before(Duration::from_millis(100), stream.as_mut().next()).await;
        assert!(result.is_ok(), "Iteration {} timed out", iteration);

        // Stream returns None when there are no more events
        let Some(event) = result.unwrap() else {
            tracing::debug!("Stream ended (all channels closed)");
            break;
        };

        // Check if this is a real message or a channel close
        let (event_name, is_real_message) = match &event {
            SelectResult::Notification(msg) => {
                if msg.is_some() {
                    tracing::debug!("Received Notification message");
                    ("notification", true)
                } else {
                    tracing::debug!("Notification channel closed");
                    ("notification", false)
                }
            }
            SelectResult::OpExecution(msg) => {
                if msg.is_some() {
                    tracing::debug!("Received OpExecution message");
                    ("op_execution", true)
                } else {
                    tracing::debug!("OpExecution channel closed");
                    ("op_execution", false)
                }
            }
            SelectResult::PeerConnection(msg) => ("peer_connection", msg.is_some()),
            SelectResult::ConnBridge(msg) => {
                if msg.is_some() {
                    tracing::debug!("Received ConnBridge message");
                    ("conn_bridge", true)
                } else {
                    tracing::debug!("ConnBridge channel closed");
                    ("conn_bridge", false)
                }
            }
            SelectResult::Handshake(_) => {
                ("handshake", false) // No real messages on this channel in this test
            }
            SelectResult::NodeController(msg) => {
                if msg.is_some() {
                    tracing::debug!("Received NodeController message");
                    ("node_controller", true)
                } else {
                    tracing::debug!("NodeController channel closed");
                    ("node_controller", false)
                }
            }
            SelectResult::ClientTransaction(result) => {
                if result.is_ok() {
                    tracing::debug!("Received ClientTransaction message");
                    ("client_transaction", true)
                } else {
                    tracing::debug!("ClientTransaction channel closed or error");
                    ("client_transaction", false)
                }
            }
            SelectResult::ExecutorTransaction(result) => {
                if result.is_ok() {
                    tracing::debug!("Received ExecutorTransaction message");
                    ("executor_transaction", true)
                } else {
                    tracing::debug!("ExecutorTransaction channel closed or error");
                    ("executor_transaction", false)
                }
            }
        };

        // Only count real messages, not channel closures
        if is_real_message {
            received_events.push(event_name);
            // Log every 100 messages to avoid spam with 1700 total messages
            if received_events.len() % 100 == 0 {
                tracing::info!(
                    "Received {} of {} real messages",
                    received_events.len(),
                    TOTAL_MESSAGES
                );
            }
        } else {
            tracing::debug!(
                "Iteration {}: Received channel close from {}",
                iteration,
                event_name
            );
        }

        iteration += 1;

        // Safety check to prevent infinite loop
        if iteration > TOTAL_MESSAGES * 3 {
            tracing::error!(
                "Receiver loop exceeded maximum iterations. Received {} of {} messages after {} iterations",
                received_events.len(),
                TOTAL_MESSAGES,
                iteration
            );
            panic!("Receiver loop exceeded maximum iterations - possible deadlock");
        }
    }

    // Join all sender tasks and get the count of messages they sent
    let sent_notif_count = notif_handle.await.unwrap();
    let sent_op_count = op_handle.await.unwrap();
    let sent_bridge_count = bridge_handle.await.unwrap();
    let sent_node_count = node_handle.await.unwrap();
    let sent_client_count = client_handle.await.unwrap();
    let sent_executor_count = executor_handle.await.unwrap();

    let total_sent = sent_notif_count
        + sent_op_count
        + sent_bridge_count
        + sent_node_count
        + sent_client_count
        + sent_executor_count;
    tracing::info!("All sender tasks completed. Total sent: {}", total_sent);
    tracing::info!(
        "Receiver completed. Total received: {}",
        received_events.len()
    );

    // Verify we received all expected messages
    assert_eq!(
        received_events.len(),
        total_sent,
        "Should receive all {} sent messages",
        total_sent
    );
    assert_eq!(
        received_events.len(),
        TOTAL_MESSAGES,
        "Total received should match expected total"
    );

    // Count each received type
    let recv_notif_count = received_events
        .iter()
        .filter(|&e| *e == "notification")
        .count();
    let recv_op_count = received_events
        .iter()
        .filter(|&e| *e == "op_execution")
        .count();
    let recv_bridge_count = received_events
        .iter()
        .filter(|&e| *e == "conn_bridge")
        .count();
    let recv_node_count = received_events
        .iter()
        .filter(|&e| *e == "node_controller")
        .count();
    let recv_client_count = received_events
        .iter()
        .filter(|&e| *e == "client_transaction")
        .count();
    let recv_executor_count = received_events
        .iter()
        .filter(|&e| *e == "executor_transaction")
        .count();

    tracing::info!("Sent vs Received:");
    tracing::info!(
        "  notifications: sent={}, received={}",
        sent_notif_count,
        recv_notif_count
    );
    tracing::info!(
        "  op_execution: sent={}, received={}",
        sent_op_count,
        recv_op_count
    );
    tracing::info!(
        "  bridge: sent={}, received={}",
        sent_bridge_count,
        recv_bridge_count
    );
    tracing::info!(
        "  node_controller: sent={}, received={}",
        sent_node_count,
        recv_node_count
    );
    tracing::info!(
        "  client: sent={}, received={}",
        sent_client_count,
        recv_client_count
    );
    tracing::info!(
        "  executor: sent={}, received={}",
        sent_executor_count,
        recv_executor_count
    );

    // Assert sent == received for each type
    assert_eq!(
        recv_notif_count, sent_notif_count,
        "Notification count mismatch"
    );
    assert_eq!(recv_op_count, sent_op_count, "OpExecution count mismatch");
    assert_eq!(
        recv_bridge_count, sent_bridge_count,
        "Bridge count mismatch"
    );
    assert_eq!(
        recv_node_count, sent_node_count,
        "NodeController count mismatch"
    );
    assert_eq!(
        recv_client_count, sent_client_count,
        "Client count mismatch"
    );
    assert_eq!(
        recv_executor_count, sent_executor_count,
        "Executor count mismatch"
    );

    tracing::info!("✓ STRESS TEST PASSED for seed {}!", seed);
    tracing::info!(
        "  All {} messages received correctly from 6 concurrent senders with random delays",
        TOTAL_MESSAGES
    );
    tracing::info!("  Received events: {:?}", received_events);
    tracing::info!(
        "  Priority ordering respected: when multiple messages buffered, highest priority selected first"
    );
}

/// All channels Pending, then messages sent to several at once: the stream is
/// woken and returns the highest-priority one. The sender sends without yielding,
/// so only the waker of the first channel sent to (executor) decides whether
/// the stream wakes; the others are not each checked here.
#[tokio::test(start_paused = true)]
#[test_log::test]
async fn test_priority_select_all_pending_waker_registration() {
    use futures::StreamExt;

    // Create all 8 channels
    let (notif_tx, notif_rx) = mpsc::channel::<Either<NetMessage, NodeEvent>>(10);
    let (op_tx, op_rx) = mpsc::channel::<OpExecutionPayload>(10);
    let (_conn_event_tx, conn_event_rx) = mpsc::channel(10);
    let (bridge_tx, bridge_rx) = mpsc::channel::<P2pBridgeEvent>(10);
    let (node_tx, node_rx) = mpsc::channel::<NodeEvent>(10);
    let (client_tx, client_rx) = mpsc::channel::<(ClientId, WaitingTransaction)>(10);
    let (executor_tx, executor_rx) = mpsc::channel::<Transaction>(10);

    // Start with NO messages buffered - this will cause all channels to return Pending on first poll
    tracing::info!("Creating PrioritySelectStream with all channels empty");

    // Spawn a task that will send messages after a delay
    // This gives the stream time to poll all channels and register wakers
    GlobalExecutor::spawn(async move {
        sleep(Duration::from_millis(10)).await;
        tracing::info!("All wakers should now be registered, sending messages");

        // Send to multiple channels simultaneously (in reverse priority order)
        tracing::info!("Sending to executor channel (lowest priority)");
        executor_tx
            .send(Transaction::new::<crate::operations::put::PutMsg>())
            .await
            .unwrap();

        tracing::info!("Sending to client channel");
        let client_id = crate::client_events::ClientId::next();
        let waiting_tx = crate::contract::WaitingTransaction::Transaction(Transaction::new::<
            crate::operations::put::PutMsg,
        >());
        client_tx.send((client_id, waiting_tx)).await.unwrap();

        tracing::info!("Sending to node controller channel");
        node_tx
            .send(NodeEvent::Disconnect { cause: None })
            .await
            .unwrap();

        tracing::info!("Sending to bridge channel");
        bridge_tx
            .send(P2pBridgeEvent::NodeAction(NodeEvent::Disconnect {
                cause: None,
            }))
            .await
            .unwrap();

        tracing::info!("Sending to op execution channel (second priority)");
        let test_msg = NetMessage::V1(crate::message::NetMessageV1::Aborted(
            crate::message::Transaction::new::<crate::operations::put::PutMsg>(),
        ));
        let (callback_tx, _) = mpsc::channel(1);
        op_tx
            .send((callback_tx, test_msg.clone(), None))
            .await
            .unwrap();

        tracing::info!("Sending to notification channel (highest priority)");
        notif_tx.send(Either::Left(test_msg)).await.unwrap();
    });

    // Create the stream - it will poll all channels, find them all Pending,
    // and register wakers for all of them
    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        create_mock_handshake_stream(),
        node_rx,
        MockClientReceiverStream { rx: client_rx },
        MockExecutorReceiverStream { rx: executor_rx },
        conn_event_rx,
    );
    tokio::pin!(stream);

    // Poll the stream - it should wake up and return the NOTIFICATION (highest priority)
    // despite all other channels also having messages
    tracing::info!("PrioritySelectStream started, should poll all channels and go Pending");
    let result = woken_before(Duration::from_millis(100), stream.next()).await;
    assert!(
        result.is_ok(),
        "Select should wake up when any message arrives"
    );

    let select_result = result.unwrap().expect("Stream should yield value");
    match select_result {
        SelectResult::Notification(_) => {
            tracing::info!(
                "✓ Correctly received Notification despite 5 other channels having messages"
            );
        }
        SelectResult::OpExecution(_) => {
            panic!("Should prioritize Notification over OpExecution")
        }
        SelectResult::ConnBridge(_) => panic!("Should prioritize Notification over ConnBridge"),
        SelectResult::NodeController(_) => {
            panic!("Should prioritize Notification over NodeController")
        }
        SelectResult::ClientTransaction(_) => {
            panic!("Should prioritize Notification over ClientTransaction")
        }
        SelectResult::ExecutorTransaction(_) => {
            panic!("Should prioritize Notification over ExecutorTransaction")
        }
        SelectResult::PeerConnection(_) | SelectResult::Handshake(_) => panic!("Unexpected result"),
    }
}

/// Test that reproduces the lost wakeup race condition from issue #1932
///
/// This test demonstrates the bug where recreating PrioritySelectFuture on every
/// iteration loses waker registration, causing messages to be missed.
///
/// This test verifies the fix using PrioritySelectStream which maintains waker registration.
#[tokio::test(start_paused = true)]
#[test_log::test]
async fn test_sparse_messages_reproduce_race() {
    tracing::info!(
        "=== Testing sparse messages with PrioritySelectStream (verifying fix for #1932) ==="
    );

    // Mock implementations for testing

    let (notif_tx, notif_rx) = mpsc::channel::<Either<NetMessage, NodeEvent>>(10);
    let (_, op_rx) = mpsc::channel(1);
    let (_conn_event_tx, conn_event_rx) = mpsc::channel(10);
    let (_, bridge_rx) = mpsc::channel(1);
    let (_, node_rx) = mpsc::channel(1);

    // Spawn sender that sends 5 messages with 200ms gaps
    let sender = GlobalExecutor::spawn(async move {
        for i in 0..5 {
            sleep(Duration::from_millis(200)).await;
            tracing::info!(
                "Sender: Sending message {} at {:?}",
                i,
                tokio::time::Instant::now()
            );
            let test_msg = NetMessage::V1(crate::message::NetMessageV1::Aborted(
                crate::message::Transaction::new::<crate::operations::put::PutMsg>(),
            ));
            match notif_tx.send(Either::Left(test_msg)).await {
                Ok(_) => tracing::info!("Sender: Message {} sent successfully", i),
                Err(e) => {
                    tracing::error!("Sender: Failed to send message {}: {:?}", i, e);
                    break;
                }
            }
        }
        tracing::info!("Sender: Finished sending all messages");
    });

    // Create the stream ONCE - this is the fix!
    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        create_mock_handshake_stream(),
        node_rx,
        MockClientStream,
        MockExecutorStream,
        conn_event_rx,
    );
    tokio::pin!(stream);

    let mut received = 0;
    let mut iteration = 0;

    // Receiver polls the SAME stream repeatedly (the fix - maintains waker registration)
    while received < 5 && iteration < 20 {
        iteration += 1;
        tracing::info!(
            "Iteration {}: Polling PrioritySelectStream (reusing same stream)",
            iteration
        );

        match woken_before(Duration::from_millis(300), stream.as_mut().next()).await {
            Ok(Some(SelectResult::Notification(Some(_)))) => {
                received += 1;
                tracing::info!(
                    "✅ Iteration {}: Received message {} of 5",
                    iteration,
                    received
                );
            }
            Ok(Some(_)) => {
                tracing::debug!("Iteration {}: Got other event", iteration);
            }
            Ok(None) => {
                tracing::error!("Stream ended unexpectedly");
                break;
            }
            Err(_) => {
                tracing::warn!("Iteration {}: Timeout waiting for message", iteration);
            }
        }
    }

    // Wait for sender to finish
    sender.await.unwrap();
    tracing::info!("Sender task completed, received {} messages", received);

    assert_eq!(
        received, 5,
        "❌ FAIL: PrioritySelectStream still lost messages! Expected 5 but received {} in {} iterations.\n\
             The fix should prevent lost wakeups by keeping the stream alive.",
        received, iteration
    );
    tracing::info!("✅ PASS: All 5 messages received without loss using PrioritySelectStream!");
}

/// Test that stream-based approach doesn't lose messages with sparse arrivals
/// This reproduces the race condition scenario but with the stream-based fix
#[tokio::test(start_paused = true)]
#[test_log::test]
async fn test_stream_no_lost_messages_sparse_arrivals() {
    use tokio_stream::wrappers::ReceiverStream;

    tracing::info!("=== Testing stream approach doesn't lose messages (sparse arrivals) ===");

    let (tx, rx) = mpsc::channel::<String>(10);

    // Convert receiver to stream
    let stream = ReceiverStream::new(rx);

    // Simple stream wrapper that yields items
    struct MessageStream<S> {
        inner: S,
    }

    impl<S: Stream + Unpin> Stream for MessageStream<S> {
        type Item = S::Item;

        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Pin::new(&mut self.inner).poll_next(cx)
        }
    }

    let mut message_stream = MessageStream { inner: stream };

    // Spawn sender that sends 5 messages with 200ms gaps (sparse arrivals)
    let sender = GlobalExecutor::spawn(async move {
        for i in 0..5 {
            sleep(Duration::from_millis(200)).await;
            tracing::info!(
                "Sender: Sending message {} at {:?}",
                i,
                tokio::time::Instant::now()
            );
            tx.send(format!("msg{}", i)).await.unwrap();
            tracing::info!("Sender: Message {} sent successfully", i);
        }
    });

    // Receiver loop: call stream.next().await repeatedly
    // The stream should maintain waker registration across iterations
    let mut received = 0;
    for iteration in 1..=20 {
        tracing::info!("Iteration {}: Calling stream.next().await", iteration);

        let msg = woken_before(Duration::from_millis(300), message_stream.next()).await;

        match msg {
            Ok(Some(msg)) => {
                received += 1;
                tracing::info!("✓ Received: {} (total: {})", msg, received);
            }
            Ok(None) => {
                tracing::info!("Stream ended");
                break;
            }
            Err(_) => {
                tracing::info!(
                    "Timeout on iteration {} (received {} so far)",
                    iteration,
                    received
                );
                if received >= 5 {
                    break; // All messages received
                }
            }
        }
    }

    sender.await.unwrap();
    tracing::info!("Sender task completed, received {} messages", received);

    assert_eq!(
        received, 5,
        "Stream approach should receive ALL messages! Expected 5 but got {}.\n\
             The stream maintains waker registration across .next().await calls.",
        received
    );

    tracing::info!(
        "✓ SUCCESS: Stream-based approach received all 5 messages with sparse arrivals!"
    );
    tracing::info!("✓ Waker registration was maintained across stream.next().await iterations!");
}

/// Test that recreating futures on each poll maintains waker registration
/// This tests the hypothesis for "special" types with async methods
#[tokio::test(start_paused = true)]
#[test_log::test]
async fn test_recreating_futures_maintains_waker() {
    tracing::info!("=== Testing that recreating futures on each poll maintains waker ===");

    // Mock "special" type with an async method and internal state
    struct MockSpecial {
        counter: std::sync::Arc<std::sync::Mutex<usize>>,
        rx: tokio::sync::mpsc::Receiver<String>,
    }

    impl MockSpecial {
        // Async method that borrows &mut self
        async fn wait_for_event(&mut self) -> Option<String> {
            tracing::info!("MockSpecial::wait_for_event called");
            let msg = self.rx.recv().await?;
            let mut counter = self.counter.lock().unwrap();
            *counter += 1;
            tracing::info!("MockSpecial: received '{}', counter now {}", msg, *counter);
            Some(msg)
        }
    }

    // Stream that owns MockSpecial and recreates futures on each poll
    struct TestStream {
        special: MockSpecial,
    }

    impl Stream for TestStream {
        type Item = String;

        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            // KEY: Create fresh future on EVERY poll
            let fut = self.special.wait_for_event();
            tokio::pin!(fut);

            match fut.poll(cx) {
                Poll::Ready(Some(msg)) => Poll::Ready(Some(msg)),
                Poll::Ready(None) => Poll::Ready(None), // Channel closed
                Poll::Pending => Poll::Pending,
            }
        }
    }

    let counter = std::sync::Arc::new(std::sync::Mutex::new(0));
    let (tx, rx) = mpsc::channel::<String>(10);

    let mut test_stream = TestStream {
        special: MockSpecial {
            counter: counter.clone(),
            rx,
        },
    };

    // Spawn sender with sparse arrivals (200ms gaps)
    let sender = GlobalExecutor::spawn(async move {
        for i in 0..5 {
            sleep(Duration::from_millis(200)).await;
            tracing::info!("Sender: Sending message {}", i);
            tx.send(format!("msg{}", i)).await.unwrap();
        }
    });

    // Receive using stream.next().await in loop
    let mut received = 0;
    for iteration in 1..=20 {
        tracing::info!("Iteration {}: Calling stream.next().await", iteration);

        let msg = woken_before(Duration::from_millis(300), test_stream.next()).await;

        match msg {
            Ok(Some(msg)) => {
                received += 1;
                tracing::info!("✓ Received: {} (total: {})", msg, received);
            }
            Ok(None) => {
                tracing::info!("Stream ended");
                break;
            }
            Err(_) => {
                tracing::info!(
                    "Timeout on iteration {} (received {} so far)",
                    iteration,
                    received
                );
                if received >= 5 {
                    break;
                }
            }
        }
    }

    sender.await.unwrap();

    assert_eq!(
        received, 5,
        "Recreating futures on each poll should STILL receive all messages! Got {}",
        received
    );

    let final_counter = *counter.lock().unwrap();
    assert_eq!(final_counter, 5, "Counter should be 5");

    tracing::info!("✓ SUCCESS: Recreating futures on each poll MAINTAINS waker registration!");
    tracing::info!(
        "✓ The stream struct staying alive is what matters, not the individual futures!"
    );
}

/// Test that nested tokio::select! works correctly with stream approach
/// This is critical because HandshakeHandler::wait_for_events has a nested select!
///
/// This verifies that even when async methods contain nested selects,
/// the stream maintains waker registration and doesn't lose messages.
#[tokio::test]
#[test_log::test]
async fn test_recreating_futures_with_nested_select() {
    use futures::StreamExt;

    tracing::info!("=== Testing stream with NESTED select (like HandshakeHandler) ===");

    // Mock type with nested select (simulating HandshakeHandler pattern)
    struct MockWithNestedSelect {
        rx1: tokio::sync::mpsc::Receiver<String>,
        rx2: tokio::sync::mpsc::Receiver<String>,
        counter: std::sync::Arc<std::sync::Mutex<usize>>,
        rx1_closed: bool,
        rx2_closed: bool,
    }

    impl MockWithNestedSelect {
        // Async method with nested tokio::select! (like wait_for_events)
        async fn wait_for_event(&mut self) -> String {
            loop {
                // NESTED SELECT - just like HandshakeHandler::wait_for_events
                tokio::select! {
                    msg1 = self.rx1.recv(), if !self.rx1_closed => {
                        match msg1 {
                            Some(msg) => {
                                let mut counter = self.counter.lock().unwrap();
                                *counter += 1;
                                tracing::info!("Nested select: rx1 received '{}', counter {}", msg, *counter);
                                return format!("rx1:{}", msg);
                            }
                            None => {
                                self.rx1_closed = true;
                                if self.rx2_closed {
                                    return "rx1:closed".to_string();
                                }
                                continue;
                            }
                        }
                    }
                    msg2 = self.rx2.recv(), if !self.rx2_closed => {
                        match msg2 {
                            Some(msg) => {
                                let mut counter = self.counter.lock().unwrap();
                                *counter += 1;
                                tracing::info!("Nested select: rx2 received '{}', counter {}", msg, *counter);
                                return format!("rx2:{}", msg);
                            }
                            None => {
                                self.rx2_closed = true;
                                if self.rx1_closed {
                                    return "rx2:closed".to_string();
                                }
                                continue;
                            }
                        }
                    }
                    // If both channels are closed we break out with a final notification
                    else => {
                        return "both_closed".to_string();
                    }
                }
            }
        }
    }

    // Stream that creates fresh futures on each poll - just like PrioritySelectStream
    struct TestStream {
        special: MockWithNestedSelect,
    }

    impl Stream for TestStream {
        type Item = String;

        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            // Create fresh future on EVERY poll - this is what PrioritySelectStream does
            let fut = self.special.wait_for_event();
            tokio::pin!(fut);

            match fut.poll(cx) {
                Poll::Ready(msg) => Poll::Ready(Some(msg)),
                Poll::Pending => Poll::Pending,
            }
        }
    }

    let counter = std::sync::Arc::new(std::sync::Mutex::new(0));
    let (tx1, rx1) = mpsc::channel::<String>(10);
    let (tx2, rx2) = mpsc::channel::<String>(10);

    // KEY FIX: Send all messages BEFORE starting to receive
    // This eliminates the race between sender and receiver
    for i in 0..3 {
        if i % 2 == 0 {
            tracing::info!("Sending to rx1: msg{}", i);
            tx1.send(format!("msg{}", i)).await.unwrap();
        } else {
            tracing::info!("Sending to rx2: msg{}", i);
            tx2.send(format!("msg{}", i)).await.unwrap();
        }
    }
    tracing::info!("All 3 messages sent, now dropping senders");
    drop(tx1);
    drop(tx2);

    // Create the stream ONCE and reuse it - key to maintaining waker registration
    let test_stream = TestStream {
        special: MockWithNestedSelect {
            rx1,
            rx2,
            counter: counter.clone(),
            rx1_closed: false,
            rx2_closed: false,
        },
    };
    tokio::pin!(test_stream);

    // Receive all messages
    let mut received = Vec::new();
    for iteration in 1..=10 {
        tracing::info!("Iteration {}: Calling stream.next().await", iteration);

        let msg = timeout(Duration::from_millis(100), test_stream.as_mut().next()).await;

        match msg {
            Ok(Some(msg)) => {
                if msg.contains("closed") {
                    tracing::info!("Channel closed: {}", msg);
                    // Continue to check if other channel has messages
                    continue;
                }
                received.push(msg.clone());
                tracing::info!("✓ Received: {} (total: {})", msg, received.len());

                if received.len() >= 3 {
                    break;
                }
            }
            Ok(None) => {
                tracing::info!("Stream ended");
                break;
            }
            Err(_) => {
                tracing::info!(
                    "Timeout on iteration {} (received {} so far)",
                    iteration,
                    received.len()
                );
                break;
            }
        }
    }

    assert_eq!(
        received.len(),
        3,
        "Stream with NESTED select should receive all messages! Got {} messages: {:?}",
        received.len(),
        received
    );

    let final_counter = *counter.lock().unwrap();
    assert_eq!(final_counter, 3, "Counter should be 3");

    tracing::info!(
        "✅ SUCCESS: Stream with NESTED select (like HandshakeHandler) maintains waker registration!"
    );
    tracing::info!("✅ Received all messages: {:?}", received);
}

/// Test the critical edge case: messages arrive with very tight timing
/// This simulates what happens in production when messages arrive rapidly
/// while the nested select is processing.
#[tokio::test(start_paused = true)]
#[test_log::test]
async fn test_nested_select_concurrent_arrivals() {
    use futures::StreamExt;

    tracing::info!("=== Testing nested select with rapid concurrent arrivals ===");

    struct MockWithNestedSelect {
        rx1: tokio::sync::mpsc::Receiver<String>,
        rx2: tokio::sync::mpsc::Receiver<String>,
        rx1_closed: bool,
        rx2_closed: bool,
    }

    impl MockWithNestedSelect {
        async fn wait_for_event(&mut self) -> String {
            loop {
                tokio::select! {
                    msg1 = self.rx1.recv(), if !self.rx1_closed => {
                        match msg1 {
                            Some(msg) => {
                                tracing::info!("Nested select: rx1 received '{}'", msg);
                                return format!("rx1:{}", msg);
                            }
                            None => {
                                self.rx1_closed = true;
                                if self.rx2_closed {
                                    return "rx1:closed".to_string();
                                }
                                continue;
                            }
                        }
                    }
                    msg2 = self.rx2.recv(), if !self.rx2_closed => {
                        match msg2 {
                            Some(msg) => {
                                tracing::info!("Nested select: rx2 received '{}'", msg);
                                return format!("rx2:{}", msg);
                            }
                            None => {
                                self.rx2_closed = true;
                                if self.rx1_closed {
                                    return "rx2:closed".to_string();
                                }
                                continue;
                            }
                        }
                    }
                    else => {
                        return "both_closed".to_string();
                    }
                }
            }
        }
    }

    struct TestStream {
        special: MockWithNestedSelect,
    }

    impl Stream for TestStream {
        type Item = String;

        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            let fut = self.special.wait_for_event();
            tokio::pin!(fut);
            match fut.poll(cx) {
                Poll::Ready(msg) => Poll::Ready(Some(msg)),
                Poll::Pending => Poll::Pending,
            }
        }
    }

    let (tx1, rx1) = mpsc::channel::<String>(10);
    let (tx2, rx2) = mpsc::channel::<String>(10);

    let test_stream = TestStream {
        special: MockWithNestedSelect {
            rx1,
            rx2,
            rx1_closed: false,
            rx2_closed: false,
        },
    };
    tokio::pin!(test_stream);

    // STRESS TEST: 1000 messages (100x more than original)
    // Spawn a sender that rapidly sends messages alternating between channels
    const MESSAGE_COUNT: usize = 1000;
    GlobalExecutor::spawn(async move {
        for i in 0..MESSAGE_COUNT {
            // Send to alternating channels with minimal delay
            if i % 2 == 0 {
                if i % 100 == 0 {
                    tracing::info!("Sending msg{} to rx1 ({} sent)", i, i);
                }
                tx1.send(format!("msg{}", i)).await.unwrap();
            } else {
                if i % 100 == 0 {
                    tracing::info!("Sending msg{} to rx2 ({} sent)", i, i);
                }
                tx2.send(format!("msg{}", i)).await.unwrap();
            }
            // Tiny delay to allow some interleaving and race conditions
            sleep(Duration::from_micros(10)).await;
        }
        tracing::info!("Sender finished: sent all {} messages", MESSAGE_COUNT);
    });

    // Receive all messages - if wakers are maintained, we should get all 1000
    let mut received = Vec::new();
    for iteration in 0..(MESSAGE_COUNT + 100) {
        match woken_before(Duration::from_millis(100), test_stream.as_mut().next()).await {
            Ok(Some(msg)) => {
                if !msg.contains("closed") {
                    received.push(msg);
                    if received.len() % 100 == 0 {
                        tracing::info!("Received {} of {} messages", received.len(), MESSAGE_COUNT);
                    }
                }
                if received.len() >= MESSAGE_COUNT {
                    break;
                }
            }
            Ok(None) => break,
            Err(_) => {
                tracing::info!(
                    "Timeout on iteration {} after receiving {} messages",
                    iteration,
                    received.len()
                );
                break;
            }
        }
    }

    assert_eq!(
        received.len(),
        MESSAGE_COUNT,
        "Should receive all {} messages even with rapid arrivals! Got {}. First 10: {:?}, Last 10: {:?}",
        MESSAGE_COUNT,
        received.len(),
        &received[..received.len().min(10)],
        &received[received.len().saturating_sub(10)..]
    );

    tracing::info!("✅ SUCCESS: All {} rapid messages received!", MESSAGE_COUNT);
    tracing::info!(
        "✅ Nested select with stream maintains waker registration under high concurrent load!"
    );
}

/// Regression test for issue #2253 - Waker registration lost when futures recreated in poll()
///
/// This test specifically targets the bug pattern that caused intermittent message loss:
/// A custom Future that recreates internal futures on each poll() call breaks async waker
/// registration. When a future is dropped, any waker registered with it becomes invalid,
/// so if we recreate futures in poll(), we lose wakeup notifications.
///
/// WRONG pattern (causes lost wakeups):
/// ```ignore
/// impl Future for BadSelect {
///     fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
///         // BUG: Creates NEW future each poll - old waker registration is lost!
///         let fut = self.rx.recv();
///         tokio::pin!(fut);
///         fut.poll(cx) // <-- Registers waker, but fut is dropped after this poll
///     }
/// }
/// ```
///
/// CORRECT pattern (maintains waker registration):
/// - Use `tokio::select! { biased; ... }` which maintains futures across polls
/// - Or convert receivers to streams with `ReceiverStream::new()` and poll them as streams
///
/// This test verifies that messages sent AFTER the initial poll are received correctly,
/// which would fail if wakers were being lost due to future recreation.
#[tokio::test(start_paused = true)]
#[test_log::test]
async fn test_waker_registration_after_pending_poll() {
    // This test catches the specific bug pattern from issue #2253:
    // - First poll returns Pending (no messages yet)
    // - Message is sent while awaiting
    // - Second poll should receive the message via proper waker notification
    //
    // If futures are recreated in poll(), the waker from the first poll is lost,
    // and the task is never woken when the message arrives.

    let (tx, rx) = mpsc::channel::<Either<NetMessage, NodeEvent>>(10);
    let (_conn_event_tx, conn_event_rx) = mpsc::channel(10);
    // Keep senders alive to prevent channel closure
    let (op_tx, op_rx) = mpsc::channel::<OpExecutionPayload>(10);
    let (bridge_tx, bridge_rx) = mpsc::channel(10);
    let (node_tx, node_rx) = mpsc::channel(10);

    // Create stream
    let stream = PrioritySelectStream::new(
        rx,
        op_rx,
        bridge_rx,
        create_mock_handshake_stream(),
        node_rx,
        MockClientStream,
        MockExecutorStream,
        conn_event_rx,
    );
    tokio::pin!(stream);

    // Spawn a task that sends a message after a delay
    // This delay ensures the stream has already been polled once and returned Pending
    let tx_clone = tx.clone();
    let sender = GlobalExecutor::spawn(async move {
        // Wait long enough for the stream to be polled and return Pending
        sleep(Duration::from_millis(50)).await;
        let test_msg = NetMessage::V1(crate::message::NetMessageV1::Aborted(
            crate::message::Transaction::new::<crate::operations::put::PutMsg>(),
        ));
        tx_clone.send(Either::Left(test_msg)).await.unwrap();
        tracing::info!("Message sent after delay");
    });

    // Poll the stream - should block until the message arrives
    // If wakers are being lost (bug pattern), this would timeout
    let result = woken_before(Duration::from_millis(200), stream.next()).await;

    assert!(
        result.is_ok(),
        "Stream should wake up when message arrives after initial Pending poll. \
         If this times out, waker registration is being lost (futures recreated in poll)"
    );

    match result.unwrap() {
        Some(SelectResult::Notification(Some(_))) => {
            tracing::info!("✅ Waker registration maintained - message received correctly");
        }
        other => panic!(
            "Expected Notification(Some(_)), got {:?}. \
             Waker registration may be broken.",
            other
        ),
    }

    sender.await.unwrap();

    // Keep senders alive until end of test
    drop(tx);
    drop(op_tx);
    drop(bridge_tx);
    drop(node_tx);
}

/// Test that multiple poll cycles with Pending results don't lose waker registrations
/// This is a more aggressive version of test_waker_registration_after_pending_poll
#[tokio::test]
#[test_log::test]
async fn test_waker_survives_multiple_pending_polls() {
    let (tx, rx) = mpsc::channel::<Either<NetMessage, NodeEvent>>(10);
    let (_conn_event_tx, conn_event_rx) = mpsc::channel(10);
    // Keep senders alive to prevent channel closure
    let (op_tx, op_rx) = mpsc::channel::<OpExecutionPayload>(10);
    let (bridge_tx, bridge_rx) = mpsc::channel(10);
    let (node_tx, node_rx) = mpsc::channel(10);

    let stream = PrioritySelectStream::new(
        rx,
        op_rx,
        bridge_rx,
        create_mock_handshake_stream(),
        node_rx,
        MockClientStream,
        MockExecutorStream,
        conn_event_rx,
    );
    tokio::pin!(stream);

    // Do multiple short polls that will timeout (no messages yet)
    // Note: These will return Err(Elapsed) from timeout, not Pending from poll
    for i in 0..5 {
        let poll_result = timeout(Duration::from_millis(5), stream.as_mut().next()).await;
        assert!(
            poll_result.is_err(),
            "Poll {} should timeout (no messages yet)",
            i
        );
    }

    // Now send a message
    let test_msg = NetMessage::V1(crate::message::NetMessageV1::Aborted(
        crate::message::Transaction::new::<crate::operations::put::PutMsg>(),
    ));
    tx.send(Either::Left(test_msg)).await.unwrap();

    // The next poll should receive it despite the previous timeout/pending results
    let result = timeout(Duration::from_millis(100), stream.as_mut().next()).await;

    assert!(
        result.is_ok(),
        "Stream should receive message even after multiple Pending polls. \
         If this fails, waker registration is being lost across poll cycles."
    );

    match result.unwrap() {
        Some(SelectResult::Notification(Some(_))) => {
            tracing::info!(
                "✅ Waker registration maintained across {} Pending polls",
                5
            );
        }
        other => panic!("Expected Notification(Some(_)), got {:?}", other),
    }

    // Keep senders alive until end of test
    drop(op_tx);
    drop(bridge_tx);
    drop(node_tx);
}

/// Regression test for diagnostic report 9F733U: closed handshake stream caused
/// infinite log spam (~3,600 WARN messages/second) because it was re-polled every cycle.
/// Verifies that a closed handshake stream produces exactly one Handshake(None) and
/// does not spin, allowing other channels to continue working.
#[tokio::test]
#[test_log::test]
async fn test_closed_handshake_stream_no_spin() {
    let (notif_tx, notif_rx) = mpsc::channel(10);
    let (_op_tx, op_rx) = mpsc::channel::<OpExecutionPayload>(10);
    let (_conn_event_tx, conn_event_rx) = mpsc::channel(10);
    let (_bridge_tx, bridge_rx) = mpsc::channel(10);
    let (_node_tx, node_rx) = mpsc::channel(10);

    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        ClosedHandshakeStream,
        node_rx,
        MockClientStream,
        MockExecutorStream,
        conn_event_rx,
    );
    tokio::pin!(stream);

    // First poll should yield exactly one Handshake(None) closure notification
    let result = timeout(Duration::from_millis(100), stream.as_mut().next()).await;
    assert!(
        result.is_ok(),
        "Should get closure notification immediately"
    );
    match result.unwrap() {
        Some(SelectResult::Handshake(None)) => {}
        other => panic!("Expected Handshake(None), got {:?}", other),
    }

    // Next poll should NOT yield another Handshake(None) — it should pend
    // (all other channels are open but empty)
    let result = timeout(Duration::from_millis(50), stream.as_mut().next()).await;
    assert!(
        result.is_err(),
        "Should not get another event — stream should be pending, not spinning"
    );

    // Verify other channels still work after handshake closes
    let test_msg = NetMessage::V1(crate::message::NetMessageV1::Aborted(
        crate::message::Transaction::new::<crate::operations::put::PutMsg>(),
    ));
    notif_tx.send(Either::Left(test_msg)).await.unwrap();

    let result = timeout(Duration::from_millis(100), stream.as_mut().next()).await;
    assert!(result.is_ok(), "Notification should still arrive");
    match result.unwrap() {
        Some(SelectResult::Notification(Some(_))) => {}
        other => panic!("Expected Notification(Some(_)), got {:?}", other),
    }
}

// =============================================================================
// Anti-starvation tests (issue #3074)
// =============================================================================

/// Helper: create a dummy notification message
fn dummy_notif_msg() -> Either<NetMessage, NodeEvent> {
    Either::Left(NetMessage::V1(crate::message::NetMessageV1::Aborted(
        crate::message::Transaction::new::<crate::operations::put::PutMsg>(),
    )))
}

/// Helper: create a dummy client transaction tuple
fn dummy_client_tx() -> (ClientId, WaitingTransaction) {
    let client_id = crate::client_events::ClientId::next();
    let waiting_tx = crate::contract::WaitingTransaction::Transaction(Transaction::new::<
        crate::operations::put::PutMsg,
    >());
    (client_id, waiting_tx)
}

/// Helper: drain all ready messages from a PrioritySelectStream synchronously.
/// Pre-fills channels then polls until Pending. Returns the event names in order.
async fn drain_stream<H, C, E>(
    stream: &mut Pin<&mut PrioritySelectStream<H, C, E>>,
    max_items: usize,
) -> Vec<&'static str>
where
    H: Stream<Item = crate::node::network_bridge::handshake::Event> + Unpin,
    C: Stream<Item = (ClientId, WaitingTransaction)> + Unpin,
    E: Stream<Item = Transaction> + Unpin,
{
    use futures::StreamExt;
    let mut events = Vec::new();
    for _ in 0..max_items {
        match timeout(Duration::from_millis(50), stream.as_mut().next()).await {
            Ok(Some(ref r)) => {
                let name = match r {
                    SelectResult::Notification(Some(_)) => "notification",
                    SelectResult::OpExecution(Some(_)) => "op_execution",
                    SelectResult::PeerConnection(Some(_)) => "peer_connection",
                    SelectResult::ConnBridge(Some(_)) => "conn_bridge",
                    SelectResult::Handshake(Some(_)) => "handshake",
                    SelectResult::NodeController(Some(_)) => "node_controller",
                    SelectResult::ClientTransaction(Ok(_)) => "client_transaction",
                    SelectResult::ExecutorTransaction(Ok(_)) => "executor_transaction",
                    // Channel closures — skip
                    SelectResult::Notification(_)
                    | SelectResult::OpExecution(_)
                    | SelectResult::PeerConnection(_)
                    | SelectResult::ConnBridge(_)
                    | SelectResult::Handshake(_)
                    | SelectResult::NodeController(_)
                    | SelectResult::ClientTransaction(_)
                    | SelectResult::ExecutorTransaction(_) => continue,
                };
                events.push(name);
            }
            _ => break,
        }
    }
    events
}

/// Test 1: P7 is serviced under sustained P1 load.
/// Pre-fill 100 P1 (notification) messages and 10 P7 (client tx) messages.
/// Verify P7 appears interleaved, not all at the end.
#[tokio::test]
#[test_log::test]
async fn test_anti_starvation_p7_serviced_under_load() {
    const P1_COUNT: usize = 100;
    const P7_COUNT: usize = 10;
    let burst = PrioritySelectStream::<MockHandshakeStream, MockClientStream, MockExecutorStream>::MAX_HIGH_PRIORITY_BURST as usize;

    let (notif_tx, notif_rx) = mpsc::channel(P1_COUNT + 10);
    let (_, op_rx) = mpsc::channel(1);
    let (_, conn_event_rx) = mpsc::channel(1);
    let (_, bridge_rx) = mpsc::channel(1);
    let (_, node_rx) = mpsc::channel(1);
    let (client_tx, client_rx) = mpsc::channel(P7_COUNT + 10);
    let (_, executor_rx) = mpsc::channel::<Transaction>(1);

    // Pre-fill channels
    for _ in 0..P1_COUNT {
        notif_tx.send(dummy_notif_msg()).await.unwrap();
    }
    for _ in 0..P7_COUNT {
        client_tx.send(dummy_client_tx()).await.unwrap();
    }
    // Drop senders so channels close after draining
    drop(notif_tx);
    drop(client_tx);

    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        create_mock_handshake_stream(),
        node_rx,
        MockClientReceiverStream { rx: client_rx },
        MockExecutorReceiverStream { rx: executor_rx },
        conn_event_rx,
    );
    tokio::pin!(stream);

    let events = drain_stream(&mut stream, P1_COUNT + P7_COUNT + 20).await;

    let total_notif = events.iter().filter(|&&e| e == "notification").count();
    let total_client = events
        .iter()
        .filter(|&&e| e == "client_transaction")
        .count();

    assert_eq!(total_notif, P1_COUNT, "All P1 messages received");
    assert_eq!(total_client, P7_COUNT, "All P7 messages received");

    // The first P7 message must appear no later than burst + 1 (0-indexed position burst)
    let first_p7_idx = events
        .iter()
        .position(|&e| e == "client_transaction")
        .expect("P7 messages must exist");

    assert!(
        first_p7_idx <= burst,
        "First P7 message at index {} but should be at most {} (MAX_HIGH_PRIORITY_BURST)",
        first_p7_idx,
        burst
    );

    // Verify P7 messages are NOT all clustered at the end
    let last_p7_idx = events
        .iter()
        .rposition(|&e| e == "client_transaction")
        .unwrap();
    let last_notif_idx = events.iter().rposition(|&e| e == "notification").unwrap();

    // At least one P7 message must appear before the last notification
    assert!(
        first_p7_idx < last_notif_idx,
        "P7 messages should be interleaved with P1, not all at the end"
    );

    tracing::info!(
        "Anti-starvation: first P7 at index {}, last P7 at {}, last P1 at {}",
        first_p7_idx,
        last_p7_idx,
        last_notif_idx
    );
}

/// Test 2: After exactly MAX_HIGH_PRIORITY_BURST P1 messages, P7 is serviced next.
#[tokio::test]
#[test_log::test]
async fn test_anti_starvation_counter_reset_on_tier2() {
    let burst = PrioritySelectStream::<MockHandshakeStream, MockClientStream, MockExecutorStream>::MAX_HIGH_PRIORITY_BURST as usize;
    let p1_count = burst + 1; // One more than burst limit

    let (notif_tx, notif_rx) = mpsc::channel(p1_count + 10);
    let (_, op_rx) = mpsc::channel(1);
    let (_, conn_event_rx) = mpsc::channel(1);
    let (_, bridge_rx) = mpsc::channel(1);
    let (_, node_rx) = mpsc::channel(1);
    let (client_tx, client_rx) = mpsc::channel(10);
    let (_, executor_rx) = mpsc::channel::<Transaction>(1);

    // Pre-fill: burst+1 P1 messages and 1 P7 message
    for _ in 0..p1_count {
        notif_tx.send(dummy_notif_msg()).await.unwrap();
    }
    client_tx.send(dummy_client_tx()).await.unwrap();

    drop(notif_tx);
    drop(client_tx);

    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        create_mock_handshake_stream(),
        node_rx,
        MockClientReceiverStream { rx: client_rx },
        MockExecutorReceiverStream { rx: executor_rx },
        conn_event_rx,
    );
    tokio::pin!(stream);

    let events = drain_stream(&mut stream, p1_count + 10).await;

    // The P7 message must appear at exactly index `burst` (after `burst` P1 messages)
    assert_eq!(
        events.get(burst),
        Some(&"client_transaction"),
        "P7 should appear at index {} (right after {} consecutive P1 items), got events: {:?}",
        burst,
        burst,
        &events[..std::cmp::min(events.len(), burst + 3)]
    );
}

/// Test 3: Under burst limit, strict priority is preserved.
/// With fewer than MAX_HIGH_PRIORITY_BURST P1 messages, all P1 come before any P7.
#[tokio::test]
#[test_log::test]
async fn test_anti_starvation_preserves_priority_under_burst_limit() {
    let burst = PrioritySelectStream::<MockHandshakeStream, MockClientStream, MockExecutorStream>::MAX_HIGH_PRIORITY_BURST as usize;
    let p1_count = 20; // Well under the burst limit
    let p7_count = 5;
    assert!(p1_count < burst, "Test requires P1 count < burst limit");

    let (notif_tx, notif_rx) = mpsc::channel(p1_count + 10);
    let (_, op_rx) = mpsc::channel(1);
    let (_, conn_event_rx) = mpsc::channel(1);
    let (_, bridge_rx) = mpsc::channel(1);
    let (_, node_rx) = mpsc::channel(1);
    let (client_tx, client_rx) = mpsc::channel(p7_count + 10);
    let (_, executor_rx) = mpsc::channel::<Transaction>(1);

    for _ in 0..p1_count {
        notif_tx.send(dummy_notif_msg()).await.unwrap();
    }
    for _ in 0..p7_count {
        client_tx.send(dummy_client_tx()).await.unwrap();
    }
    drop(notif_tx);
    drop(client_tx);

    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        create_mock_handshake_stream(),
        node_rx,
        MockClientReceiverStream { rx: client_rx },
        MockExecutorReceiverStream { rx: executor_rx },
        conn_event_rx,
    );
    tokio::pin!(stream);

    let events = drain_stream(&mut stream, p1_count + p7_count + 10).await;

    let total_notif = events.iter().filter(|&&e| e == "notification").count();
    let total_client = events
        .iter()
        .filter(|&&e| e == "client_transaction")
        .count();

    assert_eq!(total_notif, p1_count);
    assert_eq!(total_client, p7_count);

    // All P1 must come before any P7
    let last_notif = events.iter().rposition(|&e| e == "notification").unwrap();
    let first_client = events
        .iter()
        .position(|&e| e == "client_transaction")
        .unwrap();

    assert!(
        last_notif < first_client,
        "Under burst limit, all P1 (last at {}) should precede all P7 (first at {})",
        last_notif,
        first_client
    );
}

/// Test 4: When burst threshold is reached but P7/P8 are both Pending,
/// P1-P6 resume normally without blocking.
#[tokio::test]
#[test_log::test]
async fn test_anti_starvation_force_poll_tier2_pending_falls_through() {
    let burst = PrioritySelectStream::<MockHandshakeStream, MockClientStream, MockExecutorStream>::MAX_HIGH_PRIORITY_BURST as usize;
    let p1_count = burst * 2; // Double the burst limit

    let (notif_tx, notif_rx) = mpsc::channel(p1_count + 10);
    let (_, op_rx) = mpsc::channel(1);
    let (_, conn_event_rx) = mpsc::channel(1);
    let (_, bridge_rx) = mpsc::channel(1);
    let (_, node_rx) = mpsc::channel(1);

    for _ in 0..p1_count {
        notif_tx.send(dummy_notif_msg()).await.unwrap();
    }
    drop(notif_tx);

    // Use always-Pending mock streams for P7/P8
    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        create_mock_handshake_stream(),
        node_rx,
        MockClientStream,   // Always Pending
        MockExecutorStream, // Always Pending
        conn_event_rx,
    );
    tokio::pin!(stream);

    // Wrap the entire drain in a timeout to catch hangs caused by
    // force-poll blocking when Tier-2 channels are Pending.
    let events = timeout(Duration::from_secs(5), async {
        drain_stream(&mut stream, p1_count + 10).await
    })
    .await
    .expect("drain_stream should complete within 5s — force-poll must not block on Pending Tier-2");

    let total_notif = events.iter().filter(|&&e| e == "notification").count();
    assert_eq!(
        total_notif, p1_count,
        "All {} P1 messages should be received even when P7/P8 are always Pending",
        p1_count
    );
}

/// Test 5: Mixed scenario where P7 is closed but P8 is open-and-Pending.
/// When force-poll fires, it should skip P7 (closed) and try P8 (Pending),
/// then fall through to normal priority polling without blocking.
#[tokio::test]
#[test_log::test]
async fn test_anti_starvation_mixed_p7_closed_p8_pending() {
    let burst = PrioritySelectStream::<MockHandshakeStream, MockClientStream, MockExecutorStream>::MAX_HIGH_PRIORITY_BURST as usize;
    let p1_count = burst * 2;

    let (notif_tx, notif_rx) = mpsc::channel(p1_count + 10);
    let (_, op_rx) = mpsc::channel(1);
    let (_, conn_event_rx) = mpsc::channel(1);
    let (_, bridge_rx) = mpsc::channel(1);
    let (_, node_rx) = mpsc::channel(1);

    // P7: create channel and immediately close sender so stream yields None
    let (client_tx, client_rx) = mpsc::channel::<(ClientId, WaitingTransaction)>(1);
    drop(client_tx);

    for _ in 0..p1_count {
        notif_tx.send(dummy_notif_msg()).await.unwrap();
    }
    drop(notif_tx);

    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        create_mock_handshake_stream(),
        node_rx,
        MockClientReceiverStream { rx: client_rx }, // Closed immediately
        MockExecutorStream,                         // Always Pending
        conn_event_rx,
    );
    tokio::pin!(stream);

    let events = timeout(Duration::from_secs(5), async {
        drain_stream(&mut stream, p1_count + 10).await
    })
    .await
    .expect("drain_stream should complete — mixed closed/pending Tier-2 must not block");

    let total_notif = events.iter().filter(|&&e| e == "notification").count();
    assert_eq!(
        total_notif, p1_count,
        "All {} P1 messages should be received with P7 closed and P8 Pending",
        p1_count
    );
}

// =============================================================================
// High-load fairness stress test (issue #3074)
// =============================================================================

/// High-load deterministic fairness test: pre-fill many channels and verify
/// that P7 (client transaction) messages are interleaved throughout, not starved.
/// Uses multiple configurations to stress different scenarios.
#[tokio::test]
#[test_log::test]
async fn test_anti_starvation_high_load_fairness() {
    // Config 1: Heavy P1 load, moderate P7
    test_high_load_fairness_config(500, 200, 150, 100, 200, 50).await;
    // Config 2: Spread across all tier-1 channels
    test_high_load_fairness_config(100, 100, 100, 100, 150, 30).await;
    // Config 3: Heavy single tier-1 channel, many P7
    test_high_load_fairness_config(800, 0, 0, 0, 300, 10).await;
    // Config 4: Minimal tier-2 (edge case)
    test_high_load_fairness_config(200, 200, 100, 100, 5, 2).await;
}

async fn test_high_load_fairness_config(
    n_notif: usize,
    n_op: usize,
    n_bridge: usize,
    n_node: usize,
    n_client: usize,
    n_executor: usize,
) {
    let burst = PrioritySelectStream::<MockHandshakeStream, MockClientStream, MockExecutorStream>::MAX_HIGH_PRIORITY_BURST as usize;
    let total_tier1 = n_notif + n_op + n_bridge + n_node;
    let total_tier2 = n_client + n_executor;
    let total = total_tier1 + total_tier2;

    let tiers = run_prefilled_stream(n_notif, n_op, n_bridge, n_node, n_client, n_executor).await;

    // Completeness
    assert_eq!(
        tiers.len(),
        total,
        "config=({n_notif},{n_op},{n_bridge},{n_node},{n_client},{n_executor}): expected {total} items, got {}",
        tiers.len()
    );

    let recv_tier1 = tiers.iter().filter(|&&t| !t).count();
    let recv_tier2 = tiers.iter().filter(|&&t| t).count();
    assert_eq!(recv_tier1, total_tier1, "tier-1 count mismatch");
    assert_eq!(recv_tier2, total_tier2, "tier-2 count mismatch");

    if total_tier2 == 0 || total_tier1 == 0 {
        return;
    }

    // Bounded latency: first tier-2 appears within burst+1
    let first_t2 = tiers.iter().position(|&t| t).unwrap();
    assert!(
        first_t2 <= burst,
        "config=({n_notif},{n_op},{n_bridge},{n_node},{n_client},{n_executor}): first tier-2 at index {first_t2}, limit {burst}"
    );

    // Max gap: no run of tier-1-only items exceeding burst while tier-2 items are pending
    let mut max_run = 0usize;
    let mut current_run = 0usize;
    let mut tier2_remaining = total_tier2;
    for &is_t2 in &tiers {
        if is_t2 {
            tier2_remaining -= 1;
            current_run = 0;
        } else if tier2_remaining > 0 {
            current_run += 1;
            max_run = max_run.max(current_run);
        } else {
            current_run = 0;
        }
    }
    assert!(
        max_run <= burst,
        "config=({n_notif},{n_op},{n_bridge},{n_node},{n_client},{n_executor}): max tier-1 run {max_run} exceeds burst {burst}"
    );

    tracing::info!(
        "config=({},{},{},{},{},{}): fairness OK — {} events, max tier-1 run={}",
        n_notif,
        n_op,
        n_bridge,
        n_node,
        n_client,
        n_executor,
        total,
        max_run
    );
}

/// Regression test for issue #4056: a backlog of P7 (client transaction) items
/// must drain at most O(burst + N) events behind a flood of tier-1 traffic, not
/// O(burst × N).
///
/// Before #4056, each Phase 1 force-poll only released a single P7 item, so a
/// backlog of N items needed N × MAX_HIGH_PRIORITY_BURST events to clear —
/// causing the producer side (`waiting_for_transaction_result`, capacity 1000,
/// 30s send-timeout) to saturate and time out under realistic concurrent
/// multi-WebSocket PUT load on the production gateway.
///
/// The fix drains all currently-available P7 items into a per-stream buffer in
/// a single Phase 1 entry, then returns them with absolute priority on
/// subsequent `poll_next` calls (via Phase 0). Once the burst limit is hit,
/// the queued P7 items appear within `burst + p7_count` indices.
#[tokio::test]
#[test_log::test]
async fn test_p7_backlog_drains_in_one_burst_cycle() {
    const P1_COUNT: usize = 5_000;
    const P7_COUNT: usize = 200;
    let burst = PrioritySelectStream::<MockHandshakeStream, MockClientStream, MockExecutorStream>::MAX_HIGH_PRIORITY_BURST as usize;

    let (notif_tx, notif_rx) = mpsc::channel(P1_COUNT + 10);
    let (_, op_rx) = mpsc::channel(1);
    let (_, conn_event_rx) = mpsc::channel(1);
    let (_, bridge_rx) = mpsc::channel(1);
    let (_, node_rx) = mpsc::channel(1);
    let (client_tx, client_rx) = mpsc::channel(P7_COUNT + 10);
    let (_, executor_rx) = mpsc::channel::<Transaction>(1);

    for _ in 0..P1_COUNT {
        notif_tx.send(dummy_notif_msg()).await.unwrap();
    }
    for _ in 0..P7_COUNT {
        client_tx.send(dummy_client_tx()).await.unwrap();
    }
    drop(notif_tx);
    drop(client_tx);

    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        create_mock_handshake_stream(),
        node_rx,
        MockClientReceiverStream { rx: client_rx },
        MockExecutorReceiverStream { rx: executor_rx },
        conn_event_rx,
    );
    tokio::pin!(stream);

    let events = drain_stream(&mut stream, P1_COUNT + P7_COUNT + 20).await;

    let total_notif = events.iter().filter(|&&e| e == "notification").count();
    let total_client = events
        .iter()
        .filter(|&&e| e == "client_transaction")
        .count();
    assert_eq!(total_notif, P1_COUNT, "All P1 messages received");
    assert_eq!(total_client, P7_COUNT, "All P7 messages received");

    // The first P7 must appear no later than `burst` (anti-starvation kicks
    // in after MAX_HIGH_PRIORITY_BURST tier-1 items).
    let first_p7 = events
        .iter()
        .position(|&e| e == "client_transaction")
        .unwrap();
    assert!(
        first_p7 <= burst,
        "first P7 at index {first_p7} exceeds burst {burst}"
    );

    // The whole P7 backlog must clear in O(burst + P7_COUNT) events, not the
    // O(burst × P7_COUNT) the pre-fix single-item drain produced. Tokio's
    // mpsc cooperative budget yields `Pending` after a bounded number of
    // `poll_recv` calls, so the backlog drains over a few burst windows
    // rather than a single Phase 1 entry — the ×3 headroom absorbs that.
    let last_p7 = events
        .iter()
        .rposition(|&e| e == "client_transaction")
        .unwrap();
    let expected_last_p7_max = (P7_COUNT + burst) * 3;
    assert!(
        last_p7 <= expected_last_p7_max,
        "last P7 at index {last_p7} exceeds expected max {expected_last_p7_max} — \
         backlog is not draining as a batch (regression of #4056). \
         Pre-fix single-item drain landed last P7 at ≈P7_COUNT × burst = {}.",
        P7_COUNT * burst
    );
}

/// P8 (executor transaction) symmetric regression test for #4056. The fix
/// applies the same drain-into-buffer pattern to both Tier-2 channels; this
/// pins the P8 path so a future refactor that diverges them fails CI.
#[tokio::test]
#[test_log::test]
async fn test_p8_backlog_drains_in_one_burst_cycle() {
    const P1_COUNT: usize = 5_000;
    const P8_COUNT: usize = 200;
    let burst = PrioritySelectStream::<MockHandshakeStream, MockClientStream, MockExecutorStream>::MAX_HIGH_PRIORITY_BURST as usize;

    let (notif_tx, notif_rx) = mpsc::channel(P1_COUNT + 10);
    let (_, op_rx) = mpsc::channel(1);
    let (_, conn_event_rx) = mpsc::channel(1);
    let (_, bridge_rx) = mpsc::channel(1);
    let (_, node_rx) = mpsc::channel(1);
    let (_, client_rx) = mpsc::channel(1);
    let (executor_tx, executor_rx) = mpsc::channel::<Transaction>(P8_COUNT + 10);

    for _ in 0..P1_COUNT {
        notif_tx.send(dummy_notif_msg()).await.unwrap();
    }
    for _ in 0..P8_COUNT {
        executor_tx
            .send(crate::message::Transaction::new::<
                crate::operations::put::PutMsg,
            >())
            .await
            .unwrap();
    }
    drop(notif_tx);
    drop(executor_tx);

    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        create_mock_handshake_stream(),
        node_rx,
        MockClientReceiverStream { rx: client_rx },
        MockExecutorReceiverStream { rx: executor_rx },
        conn_event_rx,
    );
    tokio::pin!(stream);

    let events = drain_stream(&mut stream, P1_COUNT + P8_COUNT + 20).await;

    let total_notif = events.iter().filter(|&&e| e == "notification").count();
    let total_executor = events
        .iter()
        .filter(|&&e| e == "executor_transaction")
        .count();
    assert_eq!(total_notif, P1_COUNT);
    assert_eq!(total_executor, P8_COUNT);

    let last_p8 = events
        .iter()
        .rposition(|&e| e == "executor_transaction")
        .unwrap();
    let expected_max = (P8_COUNT + burst) * 3;
    assert!(
        last_p8 <= expected_max,
        "last P8 at index {} exceeds expected max {} — P8 drain regression",
        last_p8,
        expected_max
    );
}

/// Regression test for review feedback on #4056: a handshake event arriving
/// AFTER the P7 buffer is loaded must NOT wait for the entire buffer to
/// drain. The Phase 0 handshake yield restores the bounded
/// handshake-latency invariant added in #3224.
///
/// To deterministically trigger the buggy ordering, we wrap the handshake
/// receiver in a custom stream that holds back the event until the P7
/// buffer is in mid-drain (signalled by an external counter the
/// PrioritySelectStream's P7 polls increment).
#[tokio::test]
#[test_log::test]
async fn test_handshake_yields_during_p7_buffer_drain() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const P1_COUNT: usize = 100;
    const P7_COUNT: usize = 200;
    // Release the handshake event after the Phase 1 force-poll has loaded
    // the buffer and Phase 0 has returned at least 5 items — i.e. clearly
    // mid-drain, so the regression behaviour (handshake waits for full
    // drain) would land it at index ≥ burst + P7_COUNT.
    const RELEASE_AFTER: usize = 5;

    /// Wrapper that releases the wrapped event only after `counter` reaches
    /// `release_after`.
    struct GatedHandshakeStream {
        event: Option<crate::node::network_bridge::handshake::Event>,
        counter: Arc<AtomicUsize>,
        release_after: usize,
        emitted: bool,
    }
    impl Stream for GatedHandshakeStream {
        type Item = crate::node::network_bridge::handshake::Event;
        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            if self.emitted {
                return Poll::Pending;
            }
            if self.counter.load(Ordering::SeqCst) >= self.release_after {
                self.emitted = true;
                let ev = self.event.take().expect("event was already taken");
                return Poll::Ready(Some(ev));
            }
            // Make sure we get re-polled.
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }

    /// Wrapper that increments a counter on every successful poll_next, so
    /// the gated handshake can know when P7 drains have started.
    struct CountingClientStream {
        rx: mpsc::Receiver<(ClientId, WaitingTransaction)>,
        counter: Arc<AtomicUsize>,
    }
    impl Stream for CountingClientStream {
        type Item = (ClientId, WaitingTransaction);
        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            match Pin::new(&mut self.rx).poll_recv(cx) {
                Poll::Ready(Some(item)) => {
                    self.counter.fetch_add(1, Ordering::SeqCst);
                    Poll::Ready(Some(item))
                }
                other @ Poll::Ready(None) | other @ Poll::Pending => other,
            }
        }
    }

    let counter = Arc::new(AtomicUsize::new(0));

    let (notif_tx, notif_rx) = mpsc::channel(P1_COUNT + 10);
    let (_, op_rx) = mpsc::channel(1);
    let (_, conn_event_rx) = mpsc::channel(1);
    let (_, bridge_rx) = mpsc::channel(1);
    let (_, node_rx) = mpsc::channel(1);
    let (client_tx, client_rx) = mpsc::channel(P7_COUNT + 10);
    let (_, executor_rx) = mpsc::channel::<Transaction>(1);

    for _ in 0..P1_COUNT {
        notif_tx.send(dummy_notif_msg()).await.unwrap();
    }
    for _ in 0..P7_COUNT {
        client_tx.send(dummy_client_tx()).await.unwrap();
    }
    drop(notif_tx);
    drop(client_tx);

    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        GatedHandshakeStream {
            event: Some(dummy_handshake_event()),
            counter: counter.clone(),
            release_after: RELEASE_AFTER,
            emitted: false,
        },
        node_rx,
        CountingClientStream {
            rx: client_rx,
            counter: counter.clone(),
        },
        MockExecutorReceiverStream { rx: executor_rx },
        conn_event_rx,
    );
    tokio::pin!(stream);

    let events = drain_stream(&mut stream, P1_COUNT + P7_COUNT + 20).await;

    let hs_idx = events
        .iter()
        .position(|&e| e == "handshake")
        .expect("handshake event must be delivered");
    let burst = PrioritySelectStream::<MockHandshakeStream, MockClientStream, MockExecutorStream>::MAX_HIGH_PRIORITY_BURST as usize;
    // With the Phase 0 handshake yield, the handshake fires within
    // `burst + RELEASE_AFTER + 1` events — the burst's worth of P1, the
    // first P7 returned by Phase 1 plus a few buffered drains, then the
    // very next Phase 0 call yields the handshake. Without the yield,
    // handshake would wait until the entire P7 buffer flushed and would
    // land near `burst + P7_COUNT`.
    let hs_max_acceptable = burst + RELEASE_AFTER + 4;
    assert!(
        hs_idx <= hs_max_acceptable,
        "handshake delivered at index {} but should land within {} \
         (burst {} + release-after {} + epsilon). Without the Phase 0 \
         yield, handshake waits for the full P7 buffer to drain (~{}).",
        hs_idx,
        hs_max_acceptable,
        burst,
        RELEASE_AFTER,
        burst + P7_COUNT
    );
}

/// Regression test for review feedback on #4056: when P7 channel closes
/// while the buffer holds drained items, the closure-signal `Err` must
/// still be emitted exactly once after the buffer drains. The pre-fix
/// "set client_transaction_closed = true" + "first_closed_channel" path
/// silently lost the signal because the buffer return preempted it and
/// future polls don't re-poll the closed receiver.
#[tokio::test]
#[test_log::test]
async fn test_p7_close_signal_emitted_after_buffer_drain() {
    const P1_COUNT: usize = 50;
    const P7_COUNT: usize = 5;
    let burst = PrioritySelectStream::<MockHandshakeStream, MockClientStream, MockExecutorStream>::MAX_HIGH_PRIORITY_BURST as usize;
    assert!(P1_COUNT > burst, "need a force-poll trigger");

    let (notif_tx, notif_rx) = mpsc::channel(P1_COUNT + 10);
    let (_, op_rx) = mpsc::channel(1);
    let (_, conn_event_rx) = mpsc::channel(1);
    let (_, bridge_rx) = mpsc::channel(1);
    let (_, node_rx) = mpsc::channel(1);
    let (client_tx, client_rx) = mpsc::channel(P7_COUNT + 10);
    let (_, executor_rx) = mpsc::channel::<Transaction>(1);

    for _ in 0..P1_COUNT {
        notif_tx.send(dummy_notif_msg()).await.unwrap();
    }
    for _ in 0..P7_COUNT {
        client_tx.send(dummy_client_tx()).await.unwrap();
    }
    drop(notif_tx);
    drop(client_tx); // Closure happens AFTER P7 items are queued.

    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        create_mock_handshake_stream(),
        node_rx,
        MockClientReceiverStream { rx: client_rx },
        MockExecutorReceiverStream { rx: executor_rx },
        conn_event_rx,
    );
    tokio::pin!(stream);

    // Drive the stream and capture whether the closure signal `Err` was
    // delivered. `drain_stream` skips closure signals; use a direct loop
    // instead so we can detect them.
    use futures::StreamExt;
    let mut p7_oks = 0usize;
    let mut p7_close_seen = false;
    for _ in 0..(P1_COUNT + P7_COUNT + 20) {
        match tokio::time::timeout(std::time::Duration::from_millis(50), stream.as_mut().next())
            .await
        {
            Ok(Some(SelectResult::ClientTransaction(Ok(_)))) => p7_oks += 1,
            Ok(Some(SelectResult::ClientTransaction(Err(_)))) => p7_close_seen = true,
            Ok(Some(_)) => {}
            _ => break,
        }
    }

    assert_eq!(p7_oks, P7_COUNT, "all P7 items must be delivered");
    assert!(
        p7_close_seen,
        "P7 channel-closed Err must be emitted after the buffer drains \
         (regression of the lost-closure-signal review finding)"
    );
}

// =============================================================================
// Handshake starvation tests (issue #3224)
// =============================================================================

/// Mock PeerConnectionApi for testing — no real transport needed
struct MockPeerConnection {
    addr: std::net::SocketAddr,
}

impl crate::transport::PeerConnectionApi for MockPeerConnection {
    fn set_peer_identity(&mut self, _key: crate::transport::TransportPublicKey) {}

    fn remote_addr(&self) -> std::net::SocketAddr {
        self.addr
    }

    fn remote_version(&self) -> Option<(u8, u8, u16)> {
        None
    }

    fn send_bytes(
        &mut self,
        _data: Vec<u8>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<(), crate::transport::TransportError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async { Ok(()) })
    }

    fn recv(
        &mut self,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<Vec<u8>, crate::transport::TransportError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async { Ok(vec![]) })
    }

    fn set_inbound_stream_registry(
        &mut self,
        _registry: std::sync::Arc<dyn crate::transport::InboundStreamRegistry>,
    ) {
    }

    fn send_stream_data(
        &mut self,
        _stream_id: crate::transport::StreamId,
        _data: bytes::Bytes,
        _metadata: Option<bytes::Bytes>,
        _completion_tx: Option<tokio::sync::oneshot::Sender<crate::transport::StreamSendOutcome>>,
        _progress: Option<std::sync::Arc<dyn crate::transport::StreamProgressObserver>>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<(), crate::transport::TransportError>>
                + Send
                + '_,
        >,
    > {
        // Signal completion so callers awaiting the oneshot don't hang. The mock
        // stands in for a successful transfer, so report a delivery (#4235).
        if let Some(tx) = _completion_tx {
            let _ignored = tx.send(crate::transport::StreamSendOutcome::Delivered);
        }
        Box::pin(async { Ok(()) })
    }

    fn pipe_stream_data(
        &mut self,
        _outbound_stream_id: crate::transport::StreamId,
        _inbound_handle: crate::transport::IncomingStream,
        _metadata: Option<bytes::Bytes>,
        _progress: Option<std::sync::Arc<dyn crate::transport::StreamProgressObserver>>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<(), crate::transport::TransportError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async { Ok(()) })
    }
}

/// Mock handshake stream that wraps a receiver, allowing test to inject events
struct MockHandshakeReceiverStream {
    rx: mpsc::Receiver<crate::node::network_bridge::handshake::Event>,
}

impl Stream for MockHandshakeReceiverStream {
    type Item = crate::node::network_bridge::handshake::Event;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.rx).poll_recv(cx)
    }
}

/// Helper: create a dummy handshake event (InboundConnection)
fn dummy_handshake_event() -> crate::node::network_bridge::handshake::Event {
    crate::node::network_bridge::handshake::Event::InboundConnection {
        transaction: None,
        matched: crate::node::network_bridge::handshake::InboundMatch::Unexpected,
        connection: Box::new(MockPeerConnection {
            addr: "127.0.0.1:9999".parse().unwrap(),
        }),
        transient: false,
    }
}

/// Handshake events are delivered under sustained P1 (notification) load.
/// Before the fix (#3224), handshake was at P5 and would be starved indefinitely
/// when the notification channel was always ready. After promotion to P2, the
/// handshake event should appear early in the output sequence.
#[tokio::test]
#[test_log::test]
async fn test_handshake_not_starved_under_notification_load() {
    const P1_COUNT: usize = 100;
    const HS_COUNT: usize = 1;
    let burst = PrioritySelectStream::<MockHandshakeStream, MockClientStream, MockExecutorStream>::MAX_HIGH_PRIORITY_BURST as usize;

    let (notif_tx, notif_rx) = mpsc::channel(P1_COUNT + 10);
    let (_, op_rx) = mpsc::channel(1);
    let (_, conn_event_rx) = mpsc::channel(1);
    let (_, bridge_rx) = mpsc::channel(1);
    let (_, node_rx) = mpsc::channel(1);
    let (hs_tx, hs_rx) = mpsc::channel(HS_COUNT + 1);

    // Pre-fill: 100 P1 messages and 1 handshake event
    for _ in 0..P1_COUNT {
        notif_tx.send(dummy_notif_msg()).await.unwrap();
    }
    hs_tx.send(dummy_handshake_event()).await.unwrap();

    drop(notif_tx);
    drop(hs_tx);

    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        MockHandshakeReceiverStream { rx: hs_rx },
        node_rx,
        MockClientStream,
        MockExecutorStream,
        conn_event_rx,
    );
    tokio::pin!(stream);

    let events = drain_stream(&mut stream, P1_COUNT + HS_COUNT + 20).await;

    let total_notif = events.iter().filter(|&&e| e == "notification").count();
    let total_hs = events.iter().filter(|&&e| e == "handshake").count();

    assert_eq!(total_notif, P1_COUNT, "All P1 messages received");
    assert_eq!(total_hs, HS_COUNT, "All handshake events received");

    // With strict priority polling, P1 (notification) returns immediately when Ready,
    // so P2 (handshake) is only reached when P1 is Pending. Since all P1 messages are
    // pre-filled, handshake is delivered via the Phase 1 anti-starvation force-poll
    // after MAX_HIGH_PRIORITY_BURST consecutive tier-1 items.
    //
    // Before this fix, handshake (at old P5) was NOT in the force-poll group and would
    // be starved INDEFINITELY. Now it appears at exactly the burst limit.
    let first_hs_idx = events
        .iter()
        .position(|&e| e == "handshake")
        .expect("Handshake event must exist");

    assert!(
        first_hs_idx <= burst,
        "Handshake event at index {} but should appear within {} polls (was starved!)",
        first_hs_idx,
        burst
    );

    assert_eq!(
        first_hs_idx, burst,
        "Handshake should appear at exactly index {} (anti-starvation trigger), got {}",
        burst, first_hs_idx
    );

    tracing::info!(
        "Handshake starvation test: handshake at index {}, {} notifications total",
        first_hs_idx,
        total_notif
    );
}

/// Handshake at P2 is polled before op_execution at P3 in normal Phase 2 polling.
/// This tests the priority promotion (P5→P2) when P1 is Pending (empty).
#[tokio::test]
#[test_log::test]
async fn test_handshake_p2_before_op_execution_p3() {
    // P1 is empty, so Phase 2 normal polling applies.
    // Handshake (P2) and op_execution (P3) both have one event ready.
    // Handshake should be returned first.
    let (_, notif_rx) = mpsc::channel(1);
    let (op_tx, op_rx) = mpsc::channel::<OpExecutionPayload>(1);
    let (_, conn_event_rx) = mpsc::channel(1);
    let (_, bridge_rx) = mpsc::channel(1);
    let (_, node_rx) = mpsc::channel(1);
    let (hs_tx, hs_rx) = mpsc::channel(1);

    hs_tx.send(dummy_handshake_event()).await.unwrap();
    let dummy_msg = NetMessage::V1(crate::message::NetMessageV1::Aborted(
        crate::message::Transaction::new::<crate::operations::put::PutMsg>(),
    ));
    let (callback_tx, _) = mpsc::channel(1);
    op_tx.send((callback_tx, dummy_msg, None)).await.unwrap();

    drop(hs_tx);
    drop(op_tx);

    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        MockHandshakeReceiverStream { rx: hs_rx },
        node_rx,
        MockClientStream,
        MockExecutorStream,
        conn_event_rx,
    );
    tokio::pin!(stream);

    let events = drain_stream(&mut stream, 10).await;

    assert_eq!(events.len(), 2, "Should receive both events");
    assert_eq!(
        events[0], "handshake",
        "Handshake (P2) should be returned before op_execution (P3)"
    );
    assert_eq!(events[1], "op_execution");
}

/// Anti-starvation force-polls handshake even when P1 is continuously ready.
/// This tests the Phase 1 mechanism — after MAX_HIGH_PRIORITY_BURST consecutive
/// tier-1 items, the handshake channel is force-polled.
#[tokio::test]
#[test_log::test]
async fn test_anti_starvation_includes_handshake() {
    let burst = PrioritySelectStream::<MockHandshakeStream, MockClientStream, MockExecutorStream>::MAX_HIGH_PRIORITY_BURST as usize;
    // Pre-fill P1 with enough messages to trigger anti-starvation multiple times.
    // Both handshake and client_tx are in the Phase 1 force-poll group, with
    // handshake polled first. Verify both are delivered and handshake precedes
    // client_tx (reflecting force-poll ordering).
    let p1_count = burst * 3;

    let (notif_tx, notif_rx) = mpsc::channel(p1_count + 10);
    let (_, op_rx) = mpsc::channel(1);
    let (_, conn_event_rx) = mpsc::channel(1);
    let (_, bridge_rx) = mpsc::channel(1);
    let (_, node_rx) = mpsc::channel(1);
    let (hs_tx, hs_rx) = mpsc::channel(5);
    let (client_tx, client_rx) = mpsc::channel(5);

    for _ in 0..p1_count {
        notif_tx.send(dummy_notif_msg()).await.unwrap();
    }
    hs_tx.send(dummy_handshake_event()).await.unwrap();
    client_tx.send(dummy_client_tx()).await.unwrap();

    drop(notif_tx);
    drop(hs_tx);
    drop(client_tx);

    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        MockHandshakeReceiverStream { rx: hs_rx },
        node_rx,
        MockClientReceiverStream { rx: client_rx },
        MockExecutorStream,
        conn_event_rx,
    );
    tokio::pin!(stream);

    let events = drain_stream(&mut stream, p1_count + 10).await;

    let total_hs = events.iter().filter(|&&e| e == "handshake").count();
    let total_client = events
        .iter()
        .filter(|&&e| e == "client_transaction")
        .count();

    assert_eq!(total_hs, 1, "Handshake event must be delivered");
    assert_eq!(total_client, 1, "Client transaction must be delivered");

    // Both should appear well before all P1 messages are drained
    let hs_idx = events.iter().position(|&e| e == "handshake").unwrap();
    let client_idx = events
        .iter()
        .position(|&e| e == "client_transaction")
        .unwrap();

    // In Phase 1 force-poll, handshake is polled before client_tx
    assert!(
        hs_idx < client_idx,
        "Handshake (idx={}) should appear before client tx (idx={}) in force-poll order",
        hs_idx,
        client_idx
    );
}

/// Regression test (Fix 2a): sustained P1 (Notification) traffic must not starve
/// P5 (`ConnBridge` / `rx_bridge_cmd`). Before this fix, P5 had no anti-starvation
/// protection, so all 200 P1 items drained before the first `ConnBridge` item.
#[tokio::test]
#[test_log::test]
async fn test_anti_starvation_conn_bridge_serviced_under_p1_load() {
    const P1_COUNT: usize = 200;
    const P5_COUNT: usize = 20;

    let (notif_tx, notif_rx) = mpsc::channel(P1_COUNT + 10);
    let (_, op_rx) = mpsc::channel(1);
    let (_, conn_event_rx) = mpsc::channel(1);
    let (bridge_tx, bridge_rx) = mpsc::channel(P5_COUNT + 10);
    let (_, node_rx) = mpsc::channel(1);

    for _ in 0..P1_COUNT {
        notif_tx.send(dummy_notif_msg()).await.unwrap();
    }
    for _ in 0..P5_COUNT {
        bridge_tx
            .send(P2pBridgeEvent::NodeAction(NodeEvent::Disconnect {
                cause: None,
            }))
            .await
            .unwrap();
    }
    drop(notif_tx);
    drop(bridge_tx);

    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        create_mock_handshake_stream(),
        node_rx,
        MockClientStream,
        MockExecutorStream,
        conn_event_rx,
    );
    tokio::pin!(stream);

    let events = drain_stream(&mut stream, P1_COUNT + P5_COUNT + 20).await;

    let total_notif = events.iter().filter(|&&e| e == "notification").count();
    let total_bridge = events.iter().filter(|&&e| e == "conn_bridge").count();
    assert_eq!(total_notif, P1_COUNT, "all P1 notifications received");
    assert_eq!(total_bridge, P5_COUNT, "all P5 conn_bridge events received");

    let first_bridge_idx = events
        .iter()
        .position(|&e| e == "conn_bridge")
        .expect("ConnBridge events must be present");
    let last_notif_idx = events
        .iter()
        .rposition(|&e| e == "notification")
        .expect("Notification events must be present");

    let pre_bridge_burst = PrioritySelectStream::<
        MockHandshakeStream,
        MockClientStream,
        MockExecutorStream,
    >::MAX_PRE_BRIDGE_BURST as usize;
    let bridge_quota = PrioritySelectStream::<
        MockHandshakeStream,
        MockClientStream,
        MockExecutorStream,
    >::CONN_BRIDGE_FAIR_QUOTA as usize;

    assert_eq!(
        first_bridge_idx, pre_bridge_burst,
        "First ConnBridge must fire at exact MAX_PRE_BRIDGE_BURST ({pre_bridge_burst}), got {first_bridge_idx}"
    );
    assert!(
        first_bridge_idx < last_notif_idx,
        "ConnBridge must interleave with P1, not wait until all P1 drain"
    );
    // Verify the first fair turn drains exactly `CONN_BRIDGE_FAIR_QUOTA`
    // consecutive ConnBridge items and then yields back to P1.
    for offset in 0..bridge_quota {
        assert_eq!(
            events[pre_bridge_burst + offset],
            "conn_bridge",
            "fair turn item {offset} should be conn_bridge"
        );
    }
    assert_eq!(
        events[pre_bridge_burst + bridge_quota],
        "notification",
        "after draining CONN_BRIDGE_FAIR_QUOTA ({bridge_quota}) items, stream must yield back to P1"
    );
}

/// Regression test (Phase 1b closure): when `conn_bridge` closes while P1 has
/// ready items, `SelectResult::ConnBridge(None)` must be emitted immediately
/// and exactly once (never swallowed by Phase 2 returning a P1 item).
#[tokio::test]
#[test_log::test]
async fn test_conn_bridge_closure_emitted_once_under_p1_load() {
    use futures::StreamExt;

    const P1_COUNT: usize = 64;
    let pre_bridge_burst = PrioritySelectStream::<
        MockHandshakeStream,
        MockClientStream,
        MockExecutorStream,
    >::MAX_PRE_BRIDGE_BURST as usize;

    let (notif_tx, notif_rx) = mpsc::channel(P1_COUNT + 4);
    let (_, op_rx) = mpsc::channel(1);
    let (_, conn_event_rx) = mpsc::channel(1);
    let (bridge_tx, bridge_rx) = mpsc::channel::<P2pBridgeEvent>(1);
    let (_, node_rx) = mpsc::channel(1);

    for _ in 0..P1_COUNT {
        notif_tx.send(dummy_notif_msg()).await.unwrap();
    }
    // Close conn_bridge immediately while P1 is saturated.
    drop(bridge_tx);
    drop(notif_tx);

    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        create_mock_handshake_stream(),
        node_rx,
        MockClientStream,
        MockExecutorStream,
        conn_event_rx,
    );
    tokio::pin!(stream);

    let mut notif_seen = 0usize;
    let mut bridge_close_positions = Vec::new();
    let mut step = 0usize;
    while let Ok(Some(item)) = timeout(Duration::from_millis(100), stream.as_mut().next()).await {
        match item {
            SelectResult::Notification(Some(_)) => notif_seen += 1,
            SelectResult::ConnBridge(None) => bridge_close_positions.push(step),
            SelectResult::Notification(None)
            | SelectResult::OpExecution(_)
            | SelectResult::PeerConnection(_)
            | SelectResult::ConnBridge(Some(_))
            | SelectResult::Handshake(_)
            | SelectResult::NodeController(_)
            | SelectResult::ClientTransaction(_)
            | SelectResult::ExecutorTransaction(_) => {}
        }
        step += 1;
        if notif_seen == P1_COUNT && !bridge_close_positions.is_empty() {
            break;
        }
    }

    assert_eq!(notif_seen, P1_COUNT, "all P1 notifications must drain");
    assert_eq!(
        bridge_close_positions,
        vec![pre_bridge_burst],
        "SelectResult::ConnBridge(None) must be emitted exactly once at MAX_PRE_BRIDGE_BURST ({pre_bridge_burst})"
    );
}

/// Regression test (Phase 1b Pending reset): when `pre_bridge_streak` reaches
/// `MAX_PRE_BRIDGE_BURST` while `conn_bridge` is Pending (not starved), the
/// streak resets so a subsequent `conn_bridge` arrival does NOT immediately
/// invert priority ahead of P1-P4 until P1-P4 sustain another full burst.
#[tokio::test]
#[test_log::test]
async fn test_conn_bridge_pending_resets_streak_and_preserves_p1_priority() {
    use futures::StreamExt;

    let pre_bridge_burst = PrioritySelectStream::<
        MockHandshakeStream,
        MockClientStream,
        MockExecutorStream,
    >::MAX_PRE_BRIDGE_BURST as usize;

    let (notif_tx, notif_rx) = mpsc::channel(pre_bridge_burst * 3);
    let (_, op_rx) = mpsc::channel(1);
    let (_, conn_event_rx) = mpsc::channel(1);
    let (bridge_tx, bridge_rx) = mpsc::channel::<P2pBridgeEvent>(4);
    let (_, node_rx) = mpsc::channel(1);

    for _ in 0..(pre_bridge_burst * 2 + 4) {
        notif_tx.send(dummy_notif_msg()).await.unwrap();
    }

    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        create_mock_handshake_stream(),
        node_rx,
        MockClientStream,
        MockExecutorStream,
        conn_event_rx,
    );
    tokio::pin!(stream);

    // Poll `pre_bridge_burst + 2` times while `conn_bridge` is open & Pending:
    // at poll `pre_bridge_burst`, Phase 1b sees Pending and resets
    // `pre_bridge_streak` to 0, then Phase 2 delivers P1 (streak becomes 1,
    // then 2 on the next poll).
    for i in 0..(pre_bridge_burst + 2) {
        let item = timeout(Duration::from_millis(100), stream.as_mut().next())
            .await
            .expect("must not block when conn_bridge is Pending")
            .expect("stream must yield P1");
        assert!(
            matches!(item, SelectResult::Notification(Some(_))),
            "expected P1 notification at poll {i}, got {item:?}"
        );
    }

    // Now enqueue a single ConnBridge item while P1 still has items ready:
    // because `pre_bridge_streak` reset when ConnBridge was Pending (currently
    // 2 < MAX_PRE_BRIDGE_BURST), P1 must stay preferred until the remaining
    // `pre_bridge_burst - 2` P1 items drain.
    bridge_tx
        .send(P2pBridgeEvent::NodeAction(NodeEvent::Disconnect {
            cause: None,
        }))
        .await
        .unwrap();
    for i in 0..(pre_bridge_burst - 2) {
        let item = timeout(Duration::from_millis(100), stream.as_mut().next())
            .await
            .expect("must yield immediately")
            .expect("stream must yield P1");
        assert!(
            matches!(item, SelectResult::Notification(Some(_))),
            "P1 priority must be preserved at post-reset poll {i}, got {item:?}"
        );
    }
    let item = timeout(Duration::from_millis(100), stream.as_mut().next())
        .await
        .expect("must yield immediately")
        .expect("stream must yield ConnBridge");
    assert!(
        matches!(item, SelectResult::ConnBridge(Some(_))),
        "expected ConnBridge service once post-reset streak reaches MAX_PRE_BRIDGE_BURST, got {item:?}"
    );
}

/// Regression test (Phase 1b Handshake precedence): P2 Handshake must preempt
/// P5 ConnBridge during Phase 1b continuation turns, and Handshake closure must
/// be emitted immediately rather than swallowed by ready ConnBridge items.
#[tokio::test]
#[test_log::test]
async fn test_phase1b_handshake_preempts_conn_bridge_continuation_and_closure() {
    use futures::StreamExt;

    let pre_bridge_burst = PrioritySelectStream::<
        MockHandshakeStream,
        MockClientStream,
        MockExecutorStream,
    >::MAX_PRE_BRIDGE_BURST as usize;

    let (notif_tx, notif_rx) = mpsc::channel(pre_bridge_burst + 10);
    let (_, op_rx) = mpsc::channel(1);
    let (_, conn_event_rx) = mpsc::channel(1);
    let (bridge_tx, bridge_rx) = mpsc::channel::<P2pBridgeEvent>(16);
    let (_, node_rx) = mpsc::channel(1);
    let (hs_tx, hs_rx) = mpsc::channel(4);

    for _ in 0..(pre_bridge_burst + 4) {
        notif_tx.send(dummy_notif_msg()).await.unwrap();
    }
    for _ in 0..8 {
        bridge_tx
            .send(P2pBridgeEvent::NodeAction(NodeEvent::Disconnect {
                cause: None,
            }))
            .await
            .unwrap();
    }

    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        MockHandshakeReceiverStream { rx: hs_rx },
        node_rx,
        MockClientStream,
        MockExecutorStream,
        conn_event_rx,
    );
    tokio::pin!(stream);

    // Drain MAX_PRE_BRIDGE_BURST P1 notifications, then 1 ConnBridge item to
    // enter a Phase 1b continuation turn (`conn_bridge_fair_remaining > 0`).
    for _ in 0..pre_bridge_burst {
        let item = timeout(Duration::from_millis(100), stream.as_mut().next())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(item, SelectResult::Notification(Some(_))));
    }
    let first_bridge = timeout(Duration::from_millis(100), stream.as_mut().next())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(first_bridge, SelectResult::ConnBridge(Some(_))));

    // First Handshake event is served by Phase 1a (which also resets
    // `high_priority_streak` to 0 while keeping `conn_bridge_fair_remaining > 0`).
    hs_tx.send(dummy_handshake_event()).await.unwrap();
    let hs_item_phase1a = timeout(Duration::from_millis(100), stream.as_mut().next())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(hs_item_phase1a, SelectResult::Handshake(Some(_))),
        "P2 Handshake must preempt on Phase 1a, got {hs_item_phase1a:?}"
    );

    // Second Handshake event enters Phase 1b directly (`high_priority_streak == 0`,
    // so Phase 1a is skipped while `conn_bridge_fair_remaining > 0` and
    // `conn_bridge` still has ready items): P2 must preempt P5 continuation in Phase 1b.
    hs_tx.send(dummy_handshake_event()).await.unwrap();
    let hs_item_phase1b = timeout(Duration::from_millis(100), stream.as_mut().next())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(hs_item_phase1b, SelectResult::Handshake(Some(_))),
        "P2 Handshake must preempt P5 ConnBridge continuation in Phase 1b, got {hs_item_phase1b:?}"
    );

    // Close Handshake while ConnBridge still has ready items in its fair quota:
    // Handshake(None) must be emitted immediately, never swallowed.
    drop(hs_tx);
    let hs_close = timeout(Duration::from_millis(100), stream.as_mut().next())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(hs_close, SelectResult::Handshake(None)),
        "Handshake(None) must be emitted immediately during Phase 1b, got {hs_close:?}"
    );

    // Next poll resumes the remaining ConnBridge fair quota.
    let next_bridge = timeout(Duration::from_millis(100), stream.as_mut().next())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(next_bridge, SelectResult::ConnBridge(Some(_))),
        "ConnBridge fair turn must resume after Handshake closure, got {next_bridge:?}"
    );
}

/// Regression test: when `conn_bridge` is empty after Phase 1a resets
/// `high_priority_streak`, Phase 1b must not poll P2 Handshake ahead of P1.
#[tokio::test]
#[test_log::test]
async fn test_phase1b_empty_conn_bridge_does_not_invert_p2_over_p1() {
    use futures::StreamExt;

    let burst = PrioritySelectStream::<
        MockHandshakeReceiverStream,
        MockClientStream,
        MockExecutorStream,
    >::MAX_PRE_BRIDGE_BURST as usize;

    let (notif_tx, notif_rx) = mpsc::channel(64);
    let (_, op_rx) = mpsc::channel(1);
    let (_, conn_event_rx) = mpsc::channel(1);
    let (_bridge_tx, bridge_rx) = mpsc::channel::<P2pBridgeEvent>(8);
    let (hs_tx, hs_rx) = mpsc::channel(8);
    let (_, node_rx) = mpsc::channel(1);

    for _ in 0..(burst + 4) {
        notif_tx.send(dummy_notif_msg()).await.unwrap();
    }

    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        MockHandshakeReceiverStream { rx: hs_rx },
        node_rx,
        MockClientStream,
        MockExecutorStream,
        conn_event_rx,
    );
    tokio::pin!(stream);

    // Drain MAX_PRE_BRIDGE_BURST P1 notifications so both streaks reach 32.
    for _ in 0..burst {
        let item = timeout(Duration::from_millis(100), stream.as_mut().next())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(item, SelectResult::Notification(Some(_))));
    }

    // Queue 2 Handshake items while keeping `conn_bridge` empty.
    hs_tx.send(dummy_handshake_event()).await.unwrap();
    hs_tx.send(dummy_handshake_event()).await.unwrap();

    // Poll 32: Phase 1a serves Handshake #1 and resets `high_priority_streak = 0`,
    // leaving `pre_bridge_streak == 33`.
    let hs1 = timeout(Duration::from_millis(100), stream.as_mut().next())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(hs1, SelectResult::Handshake(Some(_))));

    // Poll 33: `conn_bridge` is empty, so Phase 1b must not invert P2 over P1.
    let next = timeout(Duration::from_millis(100), stream.as_mut().next())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(next, SelectResult::Notification(Some(_))),
        "empty conn_bridge in Phase 1b must preserve P1 > P2 ordering, got {next:?}"
    );
}

/// Regression test: reaching Phase 2 P5 `conn_bridge` while empty resets
/// `pre_bridge_streak` so a subsequent P1+P5 burst gets a full P1 burst first.
#[tokio::test]
#[test_log::test]
async fn test_phase2_conn_bridge_pending_resets_pre_bridge_streak() {
    use futures::{Stream, StreamExt};
    use std::task::{Context, Poll};

    let burst = PrioritySelectStream::<
        MockHandshakeStream,
        MockClientStream,
        MockExecutorStream,
    >::MAX_PRE_BRIDGE_BURST as usize;

    let (notif_tx, notif_rx) = mpsc::channel(64);
    let (_op_tx, op_rx) = mpsc::channel(1);
    let (_conn_event_tx, conn_event_rx) = mpsc::channel(1);
    let (bridge_tx, bridge_rx) = mpsc::channel::<P2pBridgeEvent>(8);
    let (_node_tx, node_rx) = mpsc::channel(1);

    for _ in 0..(burst - 1) {
        notif_tx.send(dummy_notif_msg()).await.unwrap();
    }

    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        create_mock_handshake_stream(),
        node_rx,
        MockClientStream,
        MockExecutorStream,
        conn_event_rx,
    );
    tokio::pin!(stream);

    // Drain (burst - 1) P1 items so `pre_bridge_streak == burst - 1`.
    for _ in 0..(burst - 1) {
        let item = timeout(Duration::from_millis(100), stream.as_mut().next())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(item, SelectResult::Notification(Some(_))));
    }

    // Idle poll reaches Phase 2 P5 (`conn_bridge`), observes Pending + empty,
    // and resets `pre_bridge_streak` to 0.
    let waker = futures::task::noop_waker();
    let mut cx = Context::from_waker(&waker);
    assert!(matches!(stream.as_mut().poll_next(&mut cx), Poll::Pending));

    // Enqueue a full burst of P1 notifications plus 1 ConnBridge item.
    for _ in 0..burst {
        notif_tx.send(dummy_notif_msg()).await.unwrap();
    }
    bridge_tx
        .send(P2pBridgeEvent::NodeAction(NodeEvent::Disconnect {
            cause: None,
        }))
        .await
        .unwrap();

    // All `burst` P1 items must be served before ConnBridge.
    for i in 0..burst {
        let item = timeout(Duration::from_millis(100), stream.as_mut().next())
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(item, SelectResult::Notification(Some(_))),
            "item {i} must be P1 Notification after Phase 2 idle reset, got {item:?}"
        );
    }
    let bridge_item = timeout(Duration::from_millis(100), stream.as_mut().next())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(bridge_item, SelectResult::ConnBridge(Some(_))));
}

/// Regression test: if tokio cooperative budget exhaustion causes `conn_bridge`
/// to return `Poll::Pending` while items remain queued, Phase 1b must preserve
/// `conn_bridge_fair_remaining` so the fair turn resumes on the next poll.
#[tokio::test(flavor = "current_thread")]
#[test_log::test]
async fn test_phase1b_coop_budget_pending_preserves_conn_bridge_fair_turn() {
    use futures::{Stream, StreamExt};
    use std::task::Poll;

    let burst = PrioritySelectStream::<
        MockHandshakeStream,
        MockClientStream,
        MockExecutorStream,
    >::MAX_PRE_BRIDGE_BURST as usize;

    let (notif_tx, notif_rx) = mpsc::channel(64);
    let (_, op_rx) = mpsc::channel(1);
    let (_, conn_event_rx) = mpsc::channel(1);
    let (bridge_tx, bridge_rx) = mpsc::channel::<P2pBridgeEvent>(16);
    let (_, node_rx) = mpsc::channel(1);

    for _ in 0..(burst + 8) {
        notif_tx.send(dummy_notif_msg()).await.unwrap();
    }
    for _ in 0..4 {
        bridge_tx
            .send(P2pBridgeEvent::NodeAction(NodeEvent::Disconnect {
                cause: None,
            }))
            .await
            .unwrap();
    }

    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        create_mock_handshake_stream(),
        node_rx,
        MockClientStream,
        MockExecutorStream,
        conn_event_rx,
    );
    tokio::pin!(stream);

    // Enter a Phase 1b continuation turn (`conn_bridge_fair_remaining > 0`)
    // with 3 ConnBridge items still queued and P1 saturated.
    for _ in 0..burst {
        let item = stream.as_mut().next().await.unwrap();
        assert!(matches!(item, SelectResult::Notification(Some(_))));
    }
    let first_bridge = stream.as_mut().next().await.unwrap();
    assert!(matches!(first_bridge, SelectResult::ConnBridge(Some(_))));

    // Exhaust tokio's per-poll cooperative budget inside a single poll_fn,
    // then poll `stream` once so `conn_bridge.poll_next` returns Pending due
    // to coop exhaustion while non-empty.
    let (burn_tx, mut burn_rx) = mpsc::channel::<()>(256);
    for _ in 0..256 {
        burn_tx.send(()).await.unwrap();
    }
    let mut hit_coop_pending = false;
    std::future::poll_fn(|cx| {
        while matches!(burn_rx.poll_recv(cx), Poll::Ready(Some(()))) {}
        assert!(
            !burn_rx.is_empty(),
            "burner channel must still have items, proving coop budget was exhausted"
        );
        let polled = stream.as_mut().poll_next(cx);
        hit_coop_pending = matches!(polled, Poll::Pending);
        Poll::Ready(())
    })
    .await;
    assert!(
        hit_coop_pending,
        "stream.poll_next must return Pending under exhausted coop budget"
    );

    // Yield once so tokio refreshes the task's cooperative budget; the next
    // poll must still resume ConnBridge's fair continuation turn, not fall back to P1.
    tokio::task::yield_now().await;
    let resumed = timeout(Duration::from_millis(100), stream.as_mut().next())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(resumed, SelectResult::ConnBridge(Some(_))),
        "coop-budget Pending on non-empty conn_bridge must preserve fair turn, got {resumed:?}"
    );
}

/// Regression test (Phase 1b partial drain): when `conn_bridge` holds fewer
/// than `CONN_BRIDGE_FAIR_QUOTA` items (e.g. 3), draining them to Pending
/// clears `conn_bridge_fair_remaining` and returns cleanly to P1.
#[tokio::test]
#[test_log::test]
async fn test_conn_bridge_partial_drain_below_quota_resumes_p1() {
    use futures::StreamExt;

    let pre_bridge_burst = PrioritySelectStream::<
        MockHandshakeStream,
        MockClientStream,
        MockExecutorStream,
    >::MAX_PRE_BRIDGE_BURST as usize;
    const PARTIAL_BRIDGE: usize = 3;

    let (notif_tx, notif_rx) = mpsc::channel(64);
    let (_, op_rx) = mpsc::channel(1);
    let (_, conn_event_rx) = mpsc::channel(1);
    let (bridge_tx, bridge_rx) = mpsc::channel::<P2pBridgeEvent>(8);
    let (_, node_rx) = mpsc::channel(1);

    for _ in 0..(pre_bridge_burst + 20) {
        notif_tx.send(dummy_notif_msg()).await.unwrap();
    }
    for _ in 0..PARTIAL_BRIDGE {
        bridge_tx
            .send(P2pBridgeEvent::NodeAction(NodeEvent::Disconnect {
                cause: None,
            }))
            .await
            .unwrap();
    }

    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        create_mock_handshake_stream(),
        node_rx,
        MockClientStream,
        MockExecutorStream,
        conn_event_rx,
    );
    tokio::pin!(stream);

    // `pre_bridge_burst` P1s, then 3 ConnBridge items, then P1 resumes cleanly for another full burst.
    let mut seq = Vec::new();
    for _ in 0..(pre_bridge_burst + PARTIAL_BRIDGE + 4) {
        let item = timeout(Duration::from_millis(100), stream.as_mut().next())
            .await
            .expect("must not stall")
            .expect("stream yields");
        match item {
            SelectResult::Notification(Some(_)) => seq.push("notification"),
            SelectResult::ConnBridge(Some(_)) => seq.push("conn_bridge"),
            other @ (SelectResult::Notification(None)
            | SelectResult::OpExecution(_)
            | SelectResult::PeerConnection(_)
            | SelectResult::ConnBridge(None)
            | SelectResult::Handshake(_)
            | SelectResult::NodeController(_)
            | SelectResult::ClientTransaction(_)
            | SelectResult::ExecutorTransaction(_)) => panic!("unexpected event {other:?}"),
        }
    }

    assert!(seq[..pre_bridge_burst].iter().all(|&e| e == "notification"));
    assert!(
        seq[pre_bridge_burst..pre_bridge_burst + PARTIAL_BRIDGE]
            .iter()
            .all(|&e| e == "conn_bridge")
    );
    assert!(
        seq[pre_bridge_burst + PARTIAL_BRIDGE..]
            .iter()
            .all(|&e| e == "notification"),
        "P1 must resume once partial ConnBridge backlog hits Pending"
    );

    // Send one more ConnBridge item now: `conn_bridge_fair_remaining` was
    // cleared on Pending, so P1 must remain preferred until the next burst.
    bridge_tx
        .send(P2pBridgeEvent::NodeAction(NodeEvent::Disconnect {
            cause: None,
        }))
        .await
        .unwrap();
    let next = timeout(Duration::from_millis(100), stream.as_mut().next())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(next, SelectResult::Notification(Some(_))),
        "remaining fair quota must have been cleared when ConnBridge returned Pending"
    );
}

/// Regression test (Phase 1b P2/P3/P4 triggers): sustained P3 (`OpExecution`)
/// and P4 (`PeerConnection`) traffic also increment `pre_bridge_streak` and
/// trigger P5 `ConnBridge` fairness at `MAX_PRE_BRIDGE_BURST`.
#[tokio::test]
#[test_log::test]
async fn test_anti_starvation_conn_bridge_serviced_under_p3_and_p4_load() {
    let pre_bridge_burst = PrioritySelectStream::<
        MockHandshakeStream,
        MockClientStream,
        MockExecutorStream,
    >::MAX_PRE_BRIDGE_BURST as usize;

    // Case A: P3 OpExecution flood
    {
        let (_, notif_rx) = mpsc::channel(1);
        let (op_tx, op_rx) = mpsc::channel::<OpExecutionPayload>(64);
        let (_, conn_event_rx) = mpsc::channel(1);
        let (bridge_tx, bridge_rx) = mpsc::channel(8);
        let (_, node_rx) = mpsc::channel(1);

        for _ in 0..(pre_bridge_burst + 10) {
            let msg = NetMessage::V1(crate::message::NetMessageV1::Aborted(
                crate::message::Transaction::new::<crate::operations::put::PutMsg>(),
            ));
            let (cb, _) = mpsc::channel(1);
            op_tx.send((cb, msg, None)).await.unwrap();
        }
        bridge_tx
            .send(P2pBridgeEvent::NodeAction(NodeEvent::Disconnect {
                cause: None,
            }))
            .await
            .unwrap();
        drop(op_tx);
        drop(bridge_tx);

        let stream = PrioritySelectStream::new(
            notif_rx,
            op_rx,
            bridge_rx,
            create_mock_handshake_stream(),
            node_rx,
            MockClientStream,
            MockExecutorStream,
            conn_event_rx,
        );
        tokio::pin!(stream);
        let events = drain_stream(&mut stream, pre_bridge_burst + 20).await;
        let idx = events
            .iter()
            .position(|&e| e == "conn_bridge")
            .expect("ConnBridge must be serviced under P3 flood");
        assert_eq!(
            idx, pre_bridge_burst,
            "P3 load must trigger ConnBridge fairness at MAX_PRE_BRIDGE_BURST"
        );
    }

    // Case B: P4 PeerConnection flood
    {
        let (_, notif_rx) = mpsc::channel(1);
        let (_, op_rx) = mpsc::channel::<OpExecutionPayload>(1);
        let (conn_event_tx, conn_event_rx) = mpsc::channel(64);
        let (bridge_tx, bridge_rx) = mpsc::channel(8);
        let (_, node_rx) = mpsc::channel(1);

        for _ in 0..(pre_bridge_burst + 10) {
            conn_event_tx
                .send(ConnEvent::NodeAction(NodeEvent::Disconnect { cause: None }))
                .await
                .unwrap();
        }
        bridge_tx
            .send(P2pBridgeEvent::NodeAction(NodeEvent::Disconnect {
                cause: None,
            }))
            .await
            .unwrap();
        drop(conn_event_tx);
        drop(bridge_tx);

        let stream = PrioritySelectStream::new(
            notif_rx,
            op_rx,
            bridge_rx,
            create_mock_handshake_stream(),
            node_rx,
            MockClientStream,
            MockExecutorStream,
            conn_event_rx,
        );
        tokio::pin!(stream);
        let events = drain_stream(&mut stream, pre_bridge_burst + 20).await;
        let idx = events
            .iter()
            .position(|&e| e == "conn_bridge")
            .expect("ConnBridge must be serviced under P4 flood");
        assert_eq!(
            idx, pre_bridge_burst,
            "P4 load must trigger ConnBridge fairness at MAX_PRE_BRIDGE_BURST"
        );
    }
}

/// Regression test (Fix 2b): protecting P5 (`ConnBridge`) must preserve existing
/// Handshake and Tier-2 (P7/P8) anti-starvation bounds simultaneously.
#[tokio::test]
#[test_log::test]
async fn test_anti_starvation_conn_bridge_preserves_tier2_and_handshake_bounds() {
    const P1_COUNT: usize = 200;
    const P5_COUNT: usize = 100;
    const P7_COUNT: usize = 10;
    let burst = PrioritySelectStream::<MockHandshakeStream, MockClientStream, MockExecutorStream>::MAX_HIGH_PRIORITY_BURST as usize;

    let (notif_tx, notif_rx) = mpsc::channel(P1_COUNT + 10);
    let (_, op_rx) = mpsc::channel(1);
    let (_, conn_event_rx) = mpsc::channel(1);
    let (bridge_tx, bridge_rx) = mpsc::channel(P5_COUNT + 10);
    let (_, node_rx) = mpsc::channel(1);
    let (hs_tx, hs_rx) = mpsc::channel(5);
    let (client_tx, client_rx) = mpsc::channel(P7_COUNT + 10);

    for _ in 0..P1_COUNT {
        notif_tx.send(dummy_notif_msg()).await.unwrap();
    }
    for _ in 0..P5_COUNT {
        bridge_tx
            .send(P2pBridgeEvent::NodeAction(NodeEvent::Disconnect {
                cause: None,
            }))
            .await
            .unwrap();
    }
    hs_tx.send(dummy_handshake_event()).await.unwrap();
    for _ in 0..P7_COUNT {
        client_tx.send(dummy_client_tx()).await.unwrap();
    }
    drop(notif_tx);
    drop(bridge_tx);
    drop(hs_tx);
    drop(client_tx);

    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        MockHandshakeReceiverStream { rx: hs_rx },
        node_rx,
        MockClientReceiverStream { rx: client_rx },
        MockExecutorStream,
        conn_event_rx,
    );
    tokio::pin!(stream);

    let events = drain_stream(&mut stream, P1_COUNT + P5_COUNT + P7_COUNT + 20).await;

    let first_bridge = events.iter().position(|&e| e == "conn_bridge").unwrap();
    let first_hs = events.iter().position(|&e| e == "handshake").unwrap();
    let first_p7 = events
        .iter()
        .position(|&e| e == "client_transaction")
        .unwrap();

    assert_eq!(
        first_hs, burst,
        "first Handshake at {first_hs} must preempt ConnBridge at burst {burst}"
    );
    assert!(
        first_bridge <= burst + 1,
        "first ConnBridge at {first_bridge} exceeds burst + 1 ({})",
        burst + 1
    );
    // Handshake is served at `burst`, resetting streak; P7 is served no later
    // than `2 * burst + 1` (existing invariant when Handshake preempts Phase 1).
    assert!(
        first_p7 <= burst * 2 + 1,
        "first P7 at {first_p7} exceeds bound {}",
        burst * 2 + 1
    );
}

// =============================================================================
// Channel closure delivery: every closure is reported exactly once
// =============================================================================

/// The sources of a `PrioritySelectStream`, in P1-P8 order.
const SOURCES: [&str; 8] = [
    "notification",
    "handshake",
    "op_execution",
    "peer_connection",
    "conn_bridge",
    "node_controller",
    "client_transaction",
    "executor_transaction",
];

/// Senders for every source of a stream built by [`all_receiver_stream`].
/// Setting one to `None` closes that source.
struct AllSenders {
    notification: Option<mpsc::Sender<Either<NetMessage, NodeEvent>>>,
    handshake: Option<mpsc::Sender<crate::node::network_bridge::handshake::Event>>,
    op_execution: Option<mpsc::Sender<OpExecutionPayload>>,
    peer_connection: Option<mpsc::Sender<ConnEvent>>,
    conn_bridge: Option<mpsc::Sender<P2pBridgeEvent>>,
    node_controller: Option<mpsc::Sender<NodeEvent>>,
    client_transaction: Option<mpsc::Sender<(ClientId, WaitingTransaction)>>,
    executor_transaction: Option<mpsc::Sender<Transaction>>,
}

impl AllSenders {
    fn close(&mut self, source: &str) {
        match source {
            "notification" => self.notification = None,
            "handshake" => self.handshake = None,
            "op_execution" => self.op_execution = None,
            "peer_connection" => self.peer_connection = None,
            "conn_bridge" => self.conn_bridge = None,
            "node_controller" => self.node_controller = None,
            "client_transaction" => self.client_transaction = None,
            "executor_transaction" => self.executor_transaction = None,
            other => panic!("unknown source {other}"),
        }
    }

    /// Queue one item on `source`.
    fn send(&self, source: &str) {
        let disconnect = || NodeEvent::Disconnect { cause: None };
        let tx = || Transaction::new::<crate::operations::put::PutMsg>();
        let sent = match source {
            "notification" => self
                .notification
                .as_ref()
                .map(|s| s.try_send(dummy_notif_msg()).is_ok()),
            "handshake" => self
                .handshake
                .as_ref()
                .map(|s| s.try_send(dummy_handshake_event()).is_ok()),
            "op_execution" => self.op_execution.as_ref().map(|s| {
                let msg = NetMessage::V1(crate::message::NetMessageV1::Aborted(tx()));
                s.try_send((mpsc::channel(1).0, msg, None)).is_ok()
            }),
            "peer_connection" => self
                .peer_connection
                .as_ref()
                .map(|s| s.try_send(ConnEvent::NodeAction(disconnect())).is_ok()),
            "conn_bridge" => self
                .conn_bridge
                .as_ref()
                .map(|s| s.try_send(P2pBridgeEvent::NodeAction(disconnect())).is_ok()),
            "node_controller" => self
                .node_controller
                .as_ref()
                .map(|s| s.try_send(disconnect()).is_ok()),
            "client_transaction" => self
                .client_transaction
                .as_ref()
                .map(|s| s.try_send(dummy_client_tx()).is_ok()),
            "executor_transaction" => self
                .executor_transaction
                .as_ref()
                .map(|s| s.try_send(tx()).is_ok()),
            other => panic!("unknown source {other}"),
        };
        assert_eq!(sent, Some(true), "could not queue an item on {source}");
    }
}

type AllReceiverStream = PrioritySelectStream<
    MockHandshakeReceiverStream,
    MockClientReceiverStream,
    MockExecutorReceiverStream,
>;

fn all_receiver_stream() -> (AllSenders, AllReceiverStream) {
    const CAPACITY: usize = 128;
    let (notification, notif_rx) = mpsc::channel(CAPACITY);
    let (handshake, hs_rx) = mpsc::channel(CAPACITY);
    let (op_execution, op_rx) = mpsc::channel(CAPACITY);
    let (peer_connection, conn_event_rx) = mpsc::channel(CAPACITY);
    let (conn_bridge, bridge_rx) = mpsc::channel(CAPACITY);
    let (node_controller, node_rx) = mpsc::channel(CAPACITY);
    let (client_transaction, client_rx) = mpsc::channel(CAPACITY);
    let (executor_transaction, executor_rx) = mpsc::channel(CAPACITY);
    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        MockHandshakeReceiverStream { rx: hs_rx },
        node_rx,
        MockClientReceiverStream { rx: client_rx },
        MockExecutorReceiverStream { rx: executor_rx },
        conn_event_rx,
    );
    let senders = AllSenders {
        notification: Some(notification),
        handshake: Some(handshake),
        op_execution: Some(op_execution),
        peer_connection: Some(peer_connection),
        conn_bridge: Some(conn_bridge),
        node_controller: Some(node_controller),
        client_transaction: Some(client_transaction),
        executor_transaction: Some(executor_transaction),
    };
    (senders, stream)
}

/// The source of a result, and whether it reports that source's closure.
fn classify(result: &SelectResult) -> (&'static str, bool) {
    match result {
        SelectResult::Notification(m) => ("notification", m.is_none()),
        SelectResult::Handshake(m) => ("handshake", m.is_none()),
        SelectResult::OpExecution(m) => ("op_execution", m.is_none()),
        SelectResult::PeerConnection(m) => ("peer_connection", m.is_none()),
        SelectResult::ConnBridge(m) => ("conn_bridge", m.is_none()),
        SelectResult::NodeController(m) => ("node_controller", m.is_none()),
        SelectResult::ClientTransaction(r) => ("client_transaction", r.is_err()),
        SelectResult::ExecutorTransaction(r) => ("executor_transaction", r.is_err()),
    }
}

/// Poll until `Pending`, returning `(source, is_closure)` in order.
/// Panics if the stream is still ready after `max_polls`, i.e. it spins.
fn poll_until_pending(
    stream: &mut AllReceiverStream,
    max_polls: usize,
) -> Vec<(&'static str, bool)> {
    let mut cx = Context::from_waker(futures::task::noop_waker_ref());
    let mut seen = Vec::new();
    for _ in 0..max_polls {
        match Pin::new(&mut *stream).poll_next(&mut cx) {
            Poll::Ready(Some(result)) => seen.push(classify(&result)),
            Poll::Ready(None) => panic!("the stream itself never ends"),
            Poll::Pending => return seen,
        }
    }
    panic!("stream still ready after {max_polls} polls: {seen:?}");
}

/// A source that closes while another has items queued must still report its
/// closure. The closure used to live in a local variable of one `poll_next`
/// call, so any item that call returned discarded it for good, and the event
/// loop never learned that, say, the notification channel was gone.
#[test]
fn closure_is_reported_when_another_source_has_items() {
    const ITEMS: usize = 3;
    for closed in SOURCES {
        for busy in SOURCES.into_iter().filter(|s| *s != closed) {
            let (mut senders, mut stream) = all_receiver_stream();
            for _ in 0..ITEMS {
                senders.send(busy);
            }
            senders.close(closed);

            let position = |s| SOURCES.iter().position(|x| *x == s);
            let mut expected = vec![(busy, false); ITEMS];
            if position(closed) < position(busy) {
                // A closure does not wait for lower-priority items.
                expected.insert(0, (closed, true));
            } else {
                expected.push((closed, true));
            }
            assert_eq!(
                poll_until_pending(&mut stream, ITEMS + 5),
                expected,
                "{closed} closed while {busy} was busy"
            );
        }
    }
}

/// Items queued before a source closed come out before its closure does.
#[test]
fn closure_is_reported_after_the_items_of_its_own_source() {
    for closed in SOURCES {
        let (mut senders, mut stream) = all_receiver_stream();
        senders.send(closed);
        senders.send(closed);
        senders.close(closed);
        assert_eq!(
            poll_until_pending(&mut stream, 10),
            [(closed, false), (closed, false), (closed, true)]
        );
    }
}

/// Sources that close together are each reported, once, both from a fresh
/// stream and on the anti-starvation path (Phase 1). One `poll_next` call
/// used to keep only the first closure it found and drop the others.
#[test]
fn simultaneous_closures_are_each_reported_once() {
    let burst = AllReceiverStream::MAX_HIGH_PRIORITY_BURST;
    for streak in [0, burst - 1, burst, u32::MAX] {
        let (mut senders, mut stream) = all_receiver_stream();
        stream.high_priority_streak = streak;
        for source in SOURCES {
            senders.close(source);
        }
        let mut seen = poll_until_pending(&mut stream, SOURCES.len() + 5);
        seen.sort_unstable();
        let mut expected = SOURCES.map(|s| (s, true));
        expected.sort_unstable();
        assert_eq!(seen, expected, "streak {streak}");
    }
}

/// The force-poll in Phase 1 finds a source closed and empty while every other
/// source is open and idle. Nothing else will wake the stream, so that same
/// poll must report the closure.
#[test]
fn closure_found_by_the_force_poll_is_reported_on_an_idle_stream() {
    for closed in ["handshake", "client_transaction", "executor_transaction"] {
        let (mut senders, mut stream) = all_receiver_stream();
        stream.high_priority_streak = AllReceiverStream::MAX_HIGH_PRIORITY_BURST;
        senders.close(closed);
        assert_eq!(poll_until_pending(&mut stream, 5), [(closed, true)]);
    }
}

/// The force-poll in Phase 1 finds Handshake, P7 and P8 closed while P1 is
/// flooded. All three closures must come out, each after every item its source
/// had left, and no P1 item may be lost.
#[test]
fn closures_found_by_the_force_poll_survive_a_notification_flood() {
    const FLOOD: usize = 100;
    for (p7_items, p8_items) in [(0, 0), (2, 0), (0, 2), (2, 2)] {
        let (mut senders, mut stream) = all_receiver_stream();
        for _ in 0..FLOOD {
            senders.send("notification");
        }
        let protected = [
            ("handshake", 0),
            ("client_transaction", p7_items),
            ("executor_transaction", p8_items),
        ];
        for (source, items) in protected {
            for _ in 0..items {
                senders.send(source);
            }
            senders.close(source);
        }

        let seen = poll_until_pending(&mut stream, FLOOD + 10);
        for (source, items) in protected {
            let of_source: Vec<_> = seen.iter().copied().filter(|s| s.0 == source).collect();
            let mut expected = vec![(source, false); items];
            expected.push((source, true));
            assert_eq!(of_source, expected, "P7 {p7_items}, P8 {p8_items}");
        }
        assert_eq!(
            seen.iter()
                .filter(|s| **s == ("notification", false))
                .count(),
            FLOOD
        );
    }
}

/// The handshake stream can close while Phase 0 is handing out the P7/P8
/// items that a force-poll buffered. `Handshake(None)` is what fails the
/// connection attempts that are waiting, so losing it left them waiting
/// forever: Phase 0 marked the stream closed without reporting it, and no
/// later phase polls a stream marked closed.
#[test]
fn handshake_closure_during_buffer_drain_is_reported() {
    for buffered in ["client_transaction", "executor_transaction"] {
        let (mut senders, mut stream) = all_receiver_stream();
        for _ in 0..3 {
            senders.send(buffered);
        }
        stream.high_priority_streak = AllReceiverStream::MAX_HIGH_PRIORITY_BURST;
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        let first = Pin::new(&mut stream).poll_next(&mut cx);
        assert!(
            matches!(&first, Poll::Ready(Some(r)) if classify(r) == (buffered, false)),
            "got {first:?}"
        );
        assert_eq!(
            stream.p7_buffer.len() + stream.p8_buffer.len(),
            2,
            "premise: the force-poll left items in the buffer"
        );

        senders.close("handshake");
        assert_eq!(
            poll_until_pending(&mut stream, 10),
            [("handshake", true), (buffered, false), (buffered, false)]
        );
    }
}

/// The streak keeps growing while a protected source is open but idle, so it
/// must saturate: overflowing would panic in a debug build, and in a release
/// build wrap to 0 and switch the anti-starvation protection off.
#[test]
fn high_priority_streak_saturates() {
    for source in [
        "notification",
        "op_execution",
        "peer_connection",
        "conn_bridge",
        "node_controller",
    ] {
        let (senders, mut stream) = all_receiver_stream();
        stream.high_priority_streak = u32::MAX;
        senders.send(source);
        assert_eq!(poll_until_pending(&mut stream, 5), [(source, false)]);
        assert_eq!(stream.high_priority_streak, u32::MAX, "after {source}");
    }
}

// =============================================================================
// Property-based tests (issue #3074)
// =============================================================================

/// Helper: create a PrioritySelectStream from pre-filled channels and drain it,
/// returning the event tier sequence (true = tier2, false = tier1).
async fn run_prefilled_stream(
    n_notif: usize,
    n_op: usize,
    n_bridge: usize,
    n_node: usize,
    n_client: usize,
    n_executor: usize,
) -> Vec<bool> {
    let total = n_notif + n_op + n_bridge + n_node + n_client + n_executor;
    if total == 0 {
        return vec![];
    }

    let (notif_tx, notif_rx) = mpsc::channel(n_notif.max(1));
    let (op_tx, op_rx) = mpsc::channel::<OpExecutionPayload>(n_op.max(1));
    let (_, conn_event_rx) = mpsc::channel(1);
    let (bridge_tx, bridge_rx) = mpsc::channel(n_bridge.max(1));
    let (node_tx, node_rx) = mpsc::channel(n_node.max(1));
    let (client_tx, client_rx) = mpsc::channel(n_client.max(1));
    let (executor_tx, executor_rx) = mpsc::channel(n_executor.max(1));

    for _ in 0..n_notif {
        notif_tx.send(dummy_notif_msg()).await.unwrap();
    }
    for _ in 0..n_op {
        let msg = NetMessage::V1(crate::message::NetMessageV1::Aborted(
            crate::message::Transaction::new::<crate::operations::put::PutMsg>(),
        ));
        let (cb, _) = mpsc::channel(1);
        op_tx.send((cb, msg, None)).await.unwrap();
    }
    for _ in 0..n_bridge {
        bridge_tx
            .send(P2pBridgeEvent::NodeAction(NodeEvent::Disconnect {
                cause: None,
            }))
            .await
            .unwrap();
    }
    for _ in 0..n_node {
        node_tx
            .send(NodeEvent::Disconnect { cause: None })
            .await
            .unwrap();
    }
    for _ in 0..n_client {
        client_tx.send(dummy_client_tx()).await.unwrap();
    }
    for _ in 0..n_executor {
        executor_tx
            .send(Transaction::new::<crate::operations::put::PutMsg>())
            .await
            .unwrap();
    }

    drop(notif_tx);
    drop(op_tx);
    drop(bridge_tx);
    drop(node_tx);
    drop(client_tx);
    drop(executor_tx);

    let stream = PrioritySelectStream::new(
        notif_rx,
        op_rx,
        bridge_rx,
        create_mock_handshake_stream(),
        node_rx,
        MockClientReceiverStream { rx: client_rx },
        MockExecutorReceiverStream { rx: executor_rx },
        conn_event_rx,
    );
    tokio::pin!(stream);

    let mut tiers = Vec::with_capacity(total);
    use futures::StreamExt;

    // Each source also reports its closure, which takes a poll of its own.
    for _ in 0..(total + SOURCES.len()) {
        match timeout(Duration::from_millis(50), stream.as_mut().next()).await {
            Ok(Some(ref r)) => {
                let tier = match r {
                    SelectResult::Notification(Some(_)) => Some(false),
                    SelectResult::OpExecution(Some(_)) => Some(false),
                    SelectResult::PeerConnection(Some(_)) => Some(false),
                    SelectResult::ConnBridge(Some(_)) => Some(false),
                    SelectResult::Handshake(Some(_)) => Some(false),
                    SelectResult::NodeController(Some(_)) => Some(false),
                    SelectResult::ClientTransaction(Ok(_)) => Some(true),
                    SelectResult::ExecutorTransaction(Ok(_)) => Some(true),
                    SelectResult::Notification(_)
                    | SelectResult::OpExecution(_)
                    | SelectResult::PeerConnection(_)
                    | SelectResult::ConnBridge(_)
                    | SelectResult::Handshake(_)
                    | SelectResult::NodeController(_)
                    | SelectResult::ClientTransaction(_)
                    | SelectResult::ExecutorTransaction(_) => None, // Channel closure
                };
                if let Some(t) = tier {
                    tiers.push(t);
                }
            }
            _ => break,
        }
    }
    tiers
}

/// The closures of the empty sources must not use up the polls meant for the
/// items, which shows with few items: the property tests draw those rarely.
#[tokio::test]
async fn run_prefilled_stream_returns_every_item_of_a_tiny_load() {
    assert_eq!(run_prefilled_stream(0, 0, 0, 1, 0, 0).await, [false]);
    assert_eq!(run_prefilled_stream(0, 0, 0, 0, 0, 1).await, [true]);
    assert_eq!(run_prefilled_stream(1, 0, 0, 0, 0, 1).await, [false, true]);
    assert_eq!(run_prefilled_stream(0, 0, 0, 1, 1, 0).await, [false, true]);
}

mod prop_tests {
    use super::*;
    use proptest::prelude::*;

    /// Max consecutive tier-1 run when tier-2 items are pending.
    /// In a pre-filled scenario, all items are immediately available,
    /// so the max run should be bounded by MAX_HIGH_PRIORITY_BURST.
    fn max_tier1_run_while_tier2_pending(tiers: &[bool], total_tier2: usize) -> usize {
        if total_tier2 == 0 {
            return 0;
        }
        let mut max_run = 0;
        let mut current_run = 0;
        let mut tier2_remaining = total_tier2;

        for &is_t2 in tiers {
            if is_t2 {
                tier2_remaining -= 1;
                current_run = 0;
            } else if tier2_remaining > 0 {
                // Only count tier-1 runs while there are still tier-2 items pending
                current_run += 1;
                max_run = max_run.max(current_run);
            } else {
                current_run = 0;
            }
        }
        max_run
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(50))]

        /// Property: no starvation under any load distribution.
        /// Generates random channel counts and verifies:
        /// 1. Completeness: all messages received
        /// 2. Bounded latency: first tier-2 appears within burst+1
        /// 3. No indefinite gap: max tier-1 run ≤ MAX_HIGH_PRIORITY_BURST
        #[test]
        fn proptest_no_starvation_under_any_load(
            n_notif in 0usize..200,
            n_op in 0usize..200,
            n_bridge in 0usize..200,
            n_node in 0usize..200,
            n_client in 0usize..100,
            n_executor in 0usize..100,
        ) {
            let burst = PrioritySelectStream::<MockHandshakeStream, MockClientStream, MockExecutorStream>::MAX_HIGH_PRIORITY_BURST as usize;
            let total_tier1 = n_notif + n_op + n_bridge + n_node;
            let total_tier2 = n_client + n_executor;
            let total = total_tier1 + total_tier2;

            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();

            let tiers = rt.block_on(run_prefilled_stream(
                n_notif, n_op, n_bridge, n_node, n_client, n_executor,
            ));

            // Property 1: Completeness
            prop_assert_eq!(tiers.len(), total,
                "Expected {} total messages, got {}", total, tiers.len());

            let recv_tier1 = tiers.iter().filter(|&&t| !t).count();
            let recv_tier2 = tiers.iter().filter(|&&t| t).count();
            prop_assert_eq!(recv_tier1, total_tier1);
            prop_assert_eq!(recv_tier2, total_tier2);

            if total_tier2 > 0 {
                // Property 2: Bounded latency — first tier-2 within burst+1
                let first_t2 = tiers.iter().position(|&t| t).unwrap();
                prop_assert!(first_t2 <= burst,
                    "First tier-2 at index {} exceeds burst limit {}", first_t2, burst);

                // Property 3: No indefinite gap
                let max_run = max_tier1_run_while_tier2_pending(&tiers, total_tier2);
                prop_assert!(max_run <= burst,
                    "Max tier-1 run {} exceeds burst limit {}", max_run, burst);
            }
        }

        /// Property: priority preserved when total tier-1 count < burst limit.
        #[test]
        fn proptest_priority_preserved_under_burst_limit(
            n_notif in 0usize..8,
            n_op in 0usize..8,
            n_bridge in 0usize..8,
            n_node in 0usize..8,
            n_client in 0usize..50,
            n_executor in 0usize..50,
        ) {
            let burst = PrioritySelectStream::<MockHandshakeStream, MockClientStream, MockExecutorStream>::MAX_HIGH_PRIORITY_BURST as usize;
            let total_tier1 = n_notif + n_op + n_bridge + n_node;
            let total_tier2 = n_client + n_executor;

            // Only test when tier-1 count is under burst limit and both tiers have items
            prop_assume!(total_tier1 < burst && total_tier1 > 0 && total_tier2 > 0);

            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();

            let tiers = rt.block_on(run_prefilled_stream(
                n_notif, n_op, n_bridge, n_node, n_client, n_executor,
            ));

            prop_assert_eq!(tiers.len(), total_tier1 + total_tier2);

            // Under burst limit: all tier-1 must precede all tier-2
            let last_tier1 = tiers.iter().rposition(|&t| !t);
            let first_tier2 = tiers.iter().position(|&t| t);

            if let (Some(last_t1), Some(first_t2)) = (last_tier1, first_tier2) {
                prop_assert!(last_t1 < first_t2,
                    "Under burst limit: last tier-1 at {} should precede first tier-2 at {}",
                    last_t1, first_t2);
            }
        }
    }
}
