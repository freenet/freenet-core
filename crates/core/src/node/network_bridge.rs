//! Types and definitions to handle all inter-peer communication.
//!
//! This module provides the `NetworkBridge` trait, an abstraction layer for network interactions.
//! Implementations manage peer connections, message serialization, and routing.
//! It receives outgoing messages from the `Node` and `OpManager` event loops and forwards
//! incoming network messages (`NetMessage`) to the `Node`'s event loop via channels.
//!
//! See [`../../architecture.md`](../../architecture.md) for its interactions with event loops and other components.

use std::future::Future;
use std::net::SocketAddr;

use either::Either;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc::{self, Receiver, Sender};

use crate::message::{MessageStats, NetMessage, NodeEvent};

pub(crate) mod broadcast_budget;
pub(crate) mod broadcast_payload_mix;
pub(crate) mod broadcast_queue;
pub(crate) mod broadcast_queue_metrics;
pub(crate) mod broadcast_spacing;
mod handshake;
pub(crate) mod in_memory;
pub(crate) mod outbound_message_mix;
pub(crate) mod p2p_protoc;
pub(crate) mod priority_select;

// Re-export fault injection types and functions for testing
pub use in_memory::{FaultInjectorState, NetworkStats, get_fault_injector, set_fault_injector};
// Re-export event loop exit reason for graceful shutdown handling
pub use p2p_protoc::EventLoopExitReason;

pub(crate) type ConnResult<T> = std::result::Result<T, ConnectionError>;

/// Allows handling of connections to the network as well as sending messages
/// to other peers in the network with whom connection has been established.
///
/// Connections are keyed by socket address since that's what identifies
/// a network connection. The cryptographic identity is handled separately
/// at the transport layer.
pub(crate) trait NetworkBridge: Send + Sync {
    #[allow(dead_code)]
    fn drop_connection(
        &mut self,
        peer_addr: SocketAddr,
    ) -> impl Future<Output = ConnResult<()>> + Send;

    fn send(
        &self,
        target_addr: SocketAddr,
        msg: NetMessage,
    ) -> impl Future<Output = ConnResult<()>> + Send;

    /// Send raw stream data to a peer using operations-level streaming.
    ///
    /// The `stream_id` should be created via `StreamId::next()` so the
    /// receiver skips legacy InboundStream decoding. The data is fragmented and
    /// sent via the transport's streaming mechanism.
    fn send_stream(
        &self,
        target_addr: SocketAddr,
        stream_id: crate::transport::StreamId,
        data: bytes::Bytes,
        metadata: Option<bytes::Bytes>,
        stream_kind: outbound_message_mix::OutboundStreamKind,
    ) -> impl Future<Output = ConnResult<()>> + Send;

    /// Like [`Self::send_stream`] but attaches an optional stream-progress
    /// liveness handle (#4001) so the transport records a tick per dispatched
    /// fragment, and an optional `completion_tx` the transport answers with
    /// how the transfer ended. Used by PUT relays. At the originator the progress
    /// handle lets the retry-loop task apply a true stream-inactivity timeout,
    /// and the completion tells it promptly when the transport gave the transfer
    /// up (#6592); at a later hop the handle shows whether a silent next hop
    /// got the payload in time (#5446). The default delegates to
    /// [`Self::send_stream`] (handle and `completion_tx` dropped, so a waiter
    /// sees the channel close and learns nothing), keeping mock and
    /// non-streaming bridges unchanged.
    #[allow(clippy::too_many_arguments)]
    fn send_stream_with_progress(
        &self,
        target_addr: SocketAddr,
        stream_id: crate::transport::StreamId,
        data: bytes::Bytes,
        metadata: Option<bytes::Bytes>,
        _progress: Option<crate::operations::stream_progress::StreamProgressHandle>,
        _completion_tx: Option<tokio::sync::oneshot::Sender<crate::transport::StreamSendOutcome>>,
        stream_kind: outbound_message_mix::OutboundStreamKind,
    ) -> impl Future<Output = ConnResult<()>> + Send {
        self.send_stream(target_addr, stream_id, data, metadata, stream_kind)
    }

    /// Pipe an inbound stream to a peer, forwarding fragments as they arrive.
    ///
    /// Unlike `send_stream` which takes complete data and fragments it, this forwards
    /// data from an existing `IncomingStream` incrementally without waiting for
    /// full reassembly. This enables low-latency forwarding at intermediate nodes.
    ///
    /// The `outbound_stream_id` should be created via `StreamId::next()`.
    fn pipe_stream(
        &self,
        target_addr: SocketAddr,
        outbound_stream_id: crate::transport::StreamId,
        inbound_handle: crate::transport::IncomingStream,
        metadata: Option<bytes::Bytes>,
        stream_kind: outbound_message_mix::OutboundStreamKind,
    ) -> impl Future<Output = ConnResult<()>> + Send;

    /// Like [`Self::pipe_stream`], but the transport records a tick on
    /// `progress` for each fragment it sends. A PUT relay uses it to decide
    /// whether a silent next hop got the payload early enough to be blamed
    /// (#5446). The default drops the handle.
    fn pipe_stream_with_progress(
        &self,
        target_addr: SocketAddr,
        outbound_stream_id: crate::transport::StreamId,
        inbound_handle: crate::transport::IncomingStream,
        metadata: Option<bytes::Bytes>,
        _progress: Option<crate::operations::stream_progress::StreamProgressHandle>,
        stream_kind: outbound_message_mix::OutboundStreamKind,
    ) -> impl Future<Output = ConnResult<()>> + Send {
        self.pipe_stream(
            target_addr,
            outbound_stream_id,
            inbound_handle,
            metadata,
            stream_kind,
        )
    }
}

#[derive(Debug, thiserror::Error, Serialize, Deserialize)]
pub(crate) enum ConnectionError {
    #[error("location unknown for this node")]
    LocationUnknown,
    #[error("unable to send message to {0}")]
    SendNotCompleted(SocketAddr),
    #[error("Unexpected connection req")]
    UnexpectedReq,
    #[error("error while de/serializing message")]
    #[serde(skip)]
    Serialization(#[from] Option<Box<bincode::ErrorKind>>),
    #[error("{0}")]
    TransportError(String),
    #[error("failed connect")]
    FailedConnectOp,
    #[error("unwanted connection")]
    UnwantedConnection,
    #[error("connection to/from address {0} blocked by local policy")]
    AddressBlocked(std::net::SocketAddr),

    // errors produced while handling the connection:
    #[error("IO error: {0}")]
    IOError(String),
    #[error("timeout error while waiting for a message")]
    Timeout,
    /// Local transport connect queue remained full past the enqueue bound
    /// (#5947). Releases pending-connect bookkeeping without penalizing the
    /// remote peer with backoff or failed-address marks.
    #[error("outbound connection to {0} not queued: transport connection queue full")]
    ConnectQueueFull(SocketAddr),
}

impl From<std::io::Error> for ConnectionError {
    fn from(err: std::io::Error) -> Self {
        Self::IOError(format!("{err}"))
    }
}

impl From<crate::transport::TransportError> for ConnectionError {
    fn from(err: crate::transport::TransportError) -> Self {
        use crate::transport::TransportError;
        match err {
            TransportError::ConnectQueueFull(addr) => Self::ConnectQueueFull(addr),
            other @ (TransportError::ChannelClosed
            | TransportError::ConnectionClosed(_)
            | TransportError::ConnectionEstablishmentFailure { .. }
            | TransportError::ProtocolVersionMismatch { .. }
            | TransportError::PeerVersionOutdated { .. }
            | TransportError::OutboundStreamFailed(_)
            | TransportError::OutboundStreamInvalidLength(..)
            | TransportError::SendQueueFull(_)
            | TransportError::Other(_)
            | TransportError::Udp(_)
            | TransportError::Quic(_)) => Self::TransportError(other.to_string()),
        }
    }
}

impl Clone for ConnectionError {
    fn clone(&self) -> Self {
        match self {
            Self::LocationUnknown => Self::LocationUnknown,
            Self::Serialization(_) => Self::Serialization(None),
            Self::SendNotCompleted(addr) => Self::SendNotCompleted(*addr),
            Self::IOError(err) => Self::IOError(err.clone()),
            Self::Timeout => Self::Timeout,
            Self::ConnectQueueFull(addr) => Self::ConnectQueueFull(*addr),
            Self::UnexpectedReq => Self::UnexpectedReq,
            Self::TransportError(err) => Self::TransportError(err.clone()),
            Self::FailedConnectOp => Self::FailedConnectOp,
            Self::UnwantedConnection => Self::UnwantedConnection,
            Self::AddressBlocked(addr) => Self::AddressBlocked(*addr),
        }
    }
}

use std::cell::Cell;

const CHANNEL_ID_BLOCK: u64 = 1_000_000;

thread_local! {
    static CHANNEL_ID_COUNTER: Cell<u64> = {
        let idx = crate::config::GlobalRng::thread_index();
        Cell::new(idx * CHANNEL_ID_BLOCK)
    };
}

/// Reset the channel ID counter to initial state for this thread.
/// Thread-local, so safe for parallel test execution.
pub fn reset_channel_id_counter() {
    let idx = crate::config::GlobalRng::thread_index();
    CHANNEL_ID_COUNTER.with(|c| c.set(idx * CHANNEL_ID_BLOCK));
}

/// Default channel capacity for event loop notification and op execution channels.
const DEFAULT_EVENT_LOOP_CHANNEL_CAPACITY: usize = 2048;

/// Create an event loop notification channel pair with the default capacity.
pub(crate) fn event_loop_notification_channel()
-> (EventLoopNotificationsReceiver, EventLoopNotificationsSender) {
    event_loop_notification_channel_with_capacity(DEFAULT_EVENT_LOOP_CHANNEL_CAPACITY)
}

/// Create an event loop notification channel pair with a specific capacity.
///
/// Use [`event_loop_notification_channel`] for the default capacity (2048).
pub(crate) fn event_loop_notification_channel_with_capacity(
    capacity: usize,
) -> (EventLoopNotificationsReceiver, EventLoopNotificationsSender) {
    let _channel_id = CHANNEL_ID_COUNTER.with(|c| {
        let v = c.get();
        c.set(v + 1);
        v
    });
    let (notification_tx, notification_rx) = mpsc::channel(capacity);
    let (op_execution_tx, op_execution_rx) = mpsc::channel(capacity);

    tracing::info!(
        channel_id = _channel_id,
        capacity,
        "Created event loop notification channel pair"
    );

    (
        EventLoopNotificationsReceiver {
            notifications_receiver: notification_rx,
            op_execution_receiver: op_execution_rx,
        },
        EventLoopNotificationsSender {
            notifications_sender: notification_tx,
            op_execution_sender: op_execution_tx,
        },
    )
}

/// Payload shared between [`EventLoopNotificationsSender::op_execution_sender`]
/// and the event loop's `handle_op_execution` receiver.
///
/// `target_addr` carries the peer the driver wants the Request to reach on
/// the wire. When `Some`, `handle_op_execution` emits
/// [`ConnEvent::OutboundMessageWithTarget`] so the message is dispatched
/// directly to that peer's connection. When `None`, the message loops back
/// as a local [`ConnEvent::InboundMessage`] (the original Phase 2b behavior,
/// used by non-routed call sites and tests).
///
/// The target-aware path was added for issue #3838: when a client-initiated
/// SUBSCRIBE has the contract cached locally, the loop-back `InboundMessage`
/// was short-circuiting in `process_message` instead of propagating upstream
/// to register as a downstream subscriber on the home node.
/// Item delivered on a `pending_op_results[tx]` waiter channel.
///
/// The terminal `PeerDisconnected` variant lets a prune deliver the
/// disconnect *cause* through the channel itself (sent before the sender
/// drops), so the parked driver reads it deterministically — no side
/// registry, no race (#4313).
///
/// `Reply` is the hot path (every op reply) and is intentionally NOT boxed:
/// the channel previously carried `NetMessage` by value, so the enum's
/// footprint is unchanged. Boxing to satisfy `large_enum_variant` would add
/// an allocation per reply to save space only on the rare `PeerDisconnected`.
#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
pub(crate) enum WaiterReply {
    /// A terminal op reply routed back to the parked driver.
    Reply(NetMessage),
    /// As `Reply`, naming the peer it came from. Sent to GET drivers only: a
    /// GET may have the same request outstanding at two peers
    /// (`get::op_ctx_task::hedge_delay`), and must know which one answered to
    /// claim the stream from it and to credit or blame it.
    ReplyFrom {
        reply: NetMessage,
        source: SocketAddr,
    },
    /// The peer this op was awaiting was pruned before it replied; the
    /// driver should advance to another route.
    PeerDisconnected { peer: SocketAddr },
    /// Relay CONNECT only: the peer that sent this node the request reports
    /// that the joiner could not reach `failed_acceptor`. The same message
    /// from the hop the request was forwarded to arrives as a `Reply`: only
    /// the joiner's side learns that an acceptor failed, so only this one
    /// counts against the acceptor.
    UpstreamConnectFailed { failed_acceptor: SocketAddr },
}

impl From<NetMessage> for WaiterReply {
    fn from(reply: NetMessage) -> Self {
        Self::Reply(reply)
    }
}

impl WaiterReply {
    /// A reply from `source`, or one this node produced itself (`None`).
    pub(crate) fn from_peer(reply: NetMessage, source: Option<SocketAddr>) -> Self {
        match source {
            Some(source) => Self::ReplyFrom { reply, source },
            None => Self::Reply(reply),
        }
    }

    /// The transaction of the reply this carries, if it carries one.
    pub(crate) fn reply_tx(&self) -> Option<crate::message::Transaction> {
        match self {
            Self::Reply(reply) | Self::ReplyFrom { reply, .. } => Some(*reply.id()),
            Self::PeerDisconnected { .. } | Self::UpstreamConnectFailed { .. } => None,
        }
    }
}

pub(crate) type OpExecutionPayload = (Sender<WaiterReply>, NetMessage, Option<SocketAddr>);

pub(crate) struct EventLoopNotificationsReceiver {
    pub(crate) notifications_receiver: Receiver<Either<NetMessage, NodeEvent>>,
    pub(crate) op_execution_receiver: Receiver<OpExecutionPayload>,
}

#[derive(Clone)]
pub(crate) struct EventLoopNotificationsSender {
    pub(crate) notifications_sender: Sender<Either<NetMessage, NodeEvent>>,
    pub(crate) op_execution_sender: Sender<OpExecutionPayload>,
}

impl EventLoopNotificationsSender {
    pub(crate) fn notifications_sender(&self) -> &Sender<Either<NetMessage, NodeEvent>> {
        &self.notifications_sender
    }

    /// Returns the number of messages currently queued in the notification channel.
    pub(crate) fn notification_channel_pending(&self) -> usize {
        self.notifications_sender
            .max_capacity()
            .saturating_sub(self.notifications_sender.capacity())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::GlobalExecutor;
    use either::Either;
    use freenet_stdlib::prelude::*;
    use tokio::time::{Duration, timeout};

    /// Test that notification channel works correctly with biased select
    /// This test simulates the event loop scenario where we use biased select
    /// to poll the notification channel along with other futures
    #[tokio::test]
    async fn test_notification_channel_with_biased_select() {
        // Create notification channel
        let (notification_channel, notification_tx) = event_loop_notification_channel();
        let mut rx = notification_channel.notifications_receiver;

        // Create a simple NodeEvent to test the channel
        let test_event = crate::message::NodeEvent::Disconnect { cause: None };

        // Spawn a task to send notification after a delay
        let sender = notification_tx.clone();
        GlobalExecutor::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            tracing::info!("Sending notification");
            sender
                .notifications_sender()
                .send(Either::Right(test_event))
                .await
                .expect("Failed to send notification");
            tracing::info!("Notification sent successfully");
        });

        // Simulate event loop with biased select
        let (_dummy_tx, mut dummy_rx) = tokio::sync::mpsc::channel::<String>(10);
        let mut received = false;

        tracing::info!("Starting event loop simulation");
        for i in 0..50 {
            tracing::debug!("Loop iteration {}", i);

            let result = timeout(Duration::from_millis(100), async {
                tokio::select! {
                    biased;
                    msg = rx.recv() => {
                        tracing::info!("Received notification: {:?}", msg);
                        Some(msg)
                    }
                    _ = dummy_rx.recv() => {
                        tracing::debug!("Received dummy message");
                        None
                    }
                }
            })
            .await;

            match result {
                Ok(Some(Some(_msg))) => {
                    tracing::info!("Successfully received notification!");
                    received = true;
                    break;
                }
                Ok(Some(None)) => {
                    tracing::error!("Channel closed unexpectedly");
                    break;
                }
                Ok(None) => {
                    tracing::debug!("Dummy channel activity");
                }
                Err(_) => {
                    tracing::debug!("Timeout, continuing...");
                }
            }
        }

        assert!(received, "Notification was never received by event loop");
        tracing::info!("Test passed!");
    }

    /// Test that multiple notifications can be sent and received
    #[tokio::test]
    async fn test_multiple_notifications() {
        let (notification_channel, notification_tx) = event_loop_notification_channel();
        let mut rx = notification_channel.notifications_receiver;

        // Send 3 notifications
        for _i in 0..3 {
            let test_event = crate::message::NodeEvent::Disconnect { cause: None };

            notification_tx
                .notifications_sender()
                .send(Either::Right(test_event))
                .await
                .expect("Failed to send notification");
        }

        // Receive all 3
        let mut count = 0;
        while count < 3 {
            match timeout(Duration::from_secs(1), rx.recv()).await {
                Ok(Some(_)) => count += 1,
                Ok(None) => panic!("Channel closed unexpectedly"),
                Err(_) => panic!("Timeout waiting for notification {}", count + 1),
            }
        }

        assert_eq!(count, 3, "Should receive all 3 notifications");
    }

    /// Test channel behavior when receiver is dropped
    #[tokio::test]
    async fn test_send_fails_when_receiver_dropped() {
        let (notification_channel, notification_tx) = event_loop_notification_channel();

        // Drop the receiver
        drop(notification_channel);

        // Try to send - should fail
        let test_event = crate::message::NodeEvent::Disconnect { cause: None };

        let result = notification_tx
            .notifications_sender()
            .send(Either::Right(test_event))
            .await;

        assert!(result.is_err(), "Send should fail when receiver is dropped");
    }

    // Note: Tests that require NetMessage creation are omitted because
    // constructing valid NetMessage instances requires complex setup with
    // cryptographic keys, proper state management, and specific operation states.
    // The core channel functionality is already well-tested by the NodeEvent tests above.

    /// Test channel capacity doesn't block under normal load
    #[tokio::test]
    async fn test_channel_capacity() {
        let (notification_channel, notification_tx) = event_loop_notification_channel();
        let mut rx = notification_channel.notifications_receiver;

        // Send multiple messages without reading
        for _ in 0..50 {
            let test_event = crate::message::NodeEvent::Disconnect { cause: None };
            notification_tx
                .notifications_sender()
                .send(Either::Right(test_event))
                .await
                .expect("Should not block with capacity of 100");
        }

        // Now read them all
        let mut count = 0;
        while count < 50 {
            match timeout(Duration::from_millis(10), rx.recv()).await {
                Ok(Some(_)) => count += 1,
                _ => break,
            }
        }

        assert_eq!(count, 50, "Should receive all 50 messages");
    }

    /// Test EventLoopNotificationsSender clone works correctly
    #[tokio::test]
    async fn test_sender_clone() {
        let (notification_channel, notification_tx) = event_loop_notification_channel();
        let mut rx = notification_channel.notifications_receiver;

        // Clone the sender
        let cloned_tx = notification_tx.clone();

        // Send from original
        let test_event1 = crate::message::NodeEvent::Disconnect { cause: None };
        notification_tx
            .notifications_sender()
            .send(Either::Right(test_event1))
            .await
            .expect("Should send from original");

        // Send from clone
        let test_event2 = crate::message::NodeEvent::Disconnect {
            cause: Some("cloned".into()),
        };
        cloned_tx
            .notifications_sender()
            .send(Either::Right(test_event2))
            .await
            .expect("Should send from clone");

        // Both should be received
        let mut received = 0;
        for _ in 0..2 {
            if timeout(Duration::from_millis(100), rx.recv()).await.is_ok() {
                received += 1;
            }
        }
        assert_eq!(received, 2, "Should receive both messages");
    }

    /// Test that event_loop_notification_channel_with_capacity creates channels
    /// with the specified capacity and that the capacity is respected.
    #[tokio::test]
    async fn test_channel_with_custom_capacity() {
        let custom_capacity: usize = 5;
        let (notification_channel, notification_tx) =
            event_loop_notification_channel_with_capacity(custom_capacity);
        let mut rx = notification_channel.notifications_receiver;

        // Fill up to capacity without draining
        for i in 0..custom_capacity {
            let test_event = crate::message::NodeEvent::Disconnect {
                cause: Some(format!("msg-{i}").into()),
            };
            notification_tx
                .notifications_sender()
                .send(Either::Right(test_event))
                .await
                .expect("Should not block within channel capacity");
        }

        // Verify we can drain all messages
        let mut count = 0;
        while count < custom_capacity {
            match timeout(Duration::from_millis(50), rx.recv()).await {
                Ok(Some(_)) => count += 1,
                Ok(None) => panic!("Channel closed unexpectedly"),
                Err(_) => panic!(
                    "Timeout draining message {}/{} — channel may have over-accepted",
                    count + 1,
                    custom_capacity
                ),
            }
        }

        assert_eq!(
            count, custom_capacity,
            "Should receive exactly {} messages (channel capacity)",
            custom_capacity
        );
    }
}

// ConnectionError tests
#[cfg(test)]
mod connection_error_tests {
    use super::*;

    #[test]
    fn test_connection_error_clone() {
        let errors = vec![
            ConnectionError::LocationUnknown,
            ConnectionError::SendNotCompleted("127.0.0.1:8080".parse().unwrap()),
            ConnectionError::UnexpectedReq,
            ConnectionError::Serialization(None),
            ConnectionError::TransportError("test error".to_string()),
            ConnectionError::FailedConnectOp,
            ConnectionError::UnwantedConnection,
            ConnectionError::AddressBlocked("127.0.0.1:8080".parse().unwrap()),
            ConnectionError::IOError("io error".to_string()),
            ConnectionError::Timeout,
            ConnectionError::ConnectQueueFull("127.0.0.1:8080".parse().unwrap()),
        ];

        for error in errors {
            let cloned = error.clone();
            // Verify clone produces equivalent error
            assert_eq!(format!("{}", error), format!("{}", cloned));
        }
    }

    #[test]
    fn test_connection_error_from_io_error() {
        let io_error = std::io::Error::other("test io error");
        let conn_error: ConnectionError = io_error.into();

        match conn_error {
            ConnectionError::IOError(msg) => {
                assert!(msg.contains("test io error"));
            }
            ConnectionError::LocationUnknown
            | ConnectionError::SendNotCompleted(_)
            | ConnectionError::UnexpectedReq
            | ConnectionError::Serialization(_)
            | ConnectionError::TransportError(_)
            | ConnectionError::FailedConnectOp
            | ConnectionError::UnwantedConnection
            | ConnectionError::AddressBlocked(_)
            | ConnectionError::Timeout
            | ConnectionError::ConnectQueueFull(_) => panic!("Expected IOError variant"),
        }
    }

    #[test]
    fn test_connection_error_display() {
        let error = ConnectionError::LocationUnknown;
        let display = format!("{}", error);
        assert!(!display.is_empty());
        assert!(display.contains("location unknown"));

        let error = ConnectionError::SendNotCompleted("127.0.0.1:8080".parse().unwrap());
        let display = format!("{}", error);
        assert!(display.contains("127.0.0.1:8080"));

        let error = ConnectionError::AddressBlocked("192.168.1.1:9000".parse().unwrap());
        let display = format!("{}", error);
        assert!(display.contains("192.168.1.1:9000"));

        let error = ConnectionError::Timeout;
        let display = format!("{}", error);
        assert!(display.contains("timeout"));
    }

    #[test]
    fn test_serialization_error_clone_loses_inner() {
        // When cloning a Serialization error, the inner error is lost
        let inner = Box::new(bincode::ErrorKind::SizeLimit);
        let original = ConnectionError::Serialization(Some(inner));
        let cloned = original.clone();

        match cloned {
            ConnectionError::Serialization(None) => {} // Expected - inner is lost
            ConnectionError::LocationUnknown
            | ConnectionError::SendNotCompleted(_)
            | ConnectionError::UnexpectedReq
            | ConnectionError::Serialization(_)
            | ConnectionError::TransportError(_)
            | ConnectionError::FailedConnectOp
            | ConnectionError::UnwantedConnection
            | ConnectionError::AddressBlocked(_)
            | ConnectionError::IOError(_)
            | ConnectionError::Timeout
            | ConnectionError::ConnectQueueFull(_) => {
                panic!("Expected Serialization(None) after clone")
            }
        }
    }

    #[test]
    fn test_connection_error_debug() {
        let error = ConnectionError::FailedConnectOp;
        let debug = format!("{:?}", error);
        assert!(!debug.is_empty());
        assert!(debug.contains("FailedConnectOp"));
    }

    #[test]
    fn test_connection_error_from_transport_error() {
        use crate::transport::TransportError;
        let addr: SocketAddr = "192.0.2.50:31337".parse().unwrap();

        let queue_full: ConnectionError = TransportError::ConnectQueueFull(addr).into();
        assert!(
            matches!(queue_full, ConnectionError::ConnectQueueFull(got) if got == addr),
            "ConnectQueueFull must preserve its typed variant: {queue_full:?}"
        );
        assert!(queue_full.to_string().contains("queue full"));

        let closed: ConnectionError = TransportError::ChannelClosed.into();
        assert!(matches!(closed, ConnectionError::TransportError(_)));

        let send_full: ConnectionError = TransportError::SendQueueFull(addr).into();
        assert!(matches!(send_full, ConnectionError::TransportError(_)));
    }
}
