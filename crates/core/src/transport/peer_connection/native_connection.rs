//! A QUIC-native connection as the node sees a connection (#5940, A5a): a
//! [`PeerConnectionApi`] over a QUIC path with no UDP session under it.
//!
//! Built from a connection that finished its Hello exchange
//! (`quic::native::setup`). Its path carries data from birth and has no UDP
//! session to fall back to ([`QuicPathLimits::NATIVE`]):
//! - a send the path cannot deliver is given up (the operation layer retries,
//!   as after a UDP stream failure), and a short the full queue refuses fails
//!   its send with a transient error ([`TransportError::SendQueueFull`]), the
//!   connection surviving; nothing is ever sent elsewhere;
//! - its data is paced by the bandwidth limit, as an upgrade path's is, but a
//!   message the pacer refuses is dropped (there is no UDP to send it on); with
//!   `total-bandwidth-limit` it counts in the shared manager's connections, so
//!   every connection's share is computed over it too;
//! - any end of the path ends the connection, and `recv` then returns an error
//!   with a [`CloseReason`] for the end: [`CloseReason::IdleTimeout`] when quinn
//!   timed it out, else [`CloseReason::QuicPath`] with the cause;
//! - what `recv` hands the node goes through the same record as a UDP
//!   connection's ([`InboundDispatch`]), so a stream's metadata is not
//!   dispatched twice and a stream id is not reused;
//! - the receipt stamp is written by the path's acknowledgement watch, so the
//!   identity rules see a native peer as heard from while its path moves.
//!
//! Its peer's key was proven in the TLS handshake and its version in the
//! Hello. Liveness is quinn's: the 15 s keepalive and the idle timeout.

#[cfg(test)]
mod tests;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use futures::StreamExt;
use futures::stream::FuturesUnordered;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use super::inbound_budget::SharedInboundBudget;
use super::inbound_dispatch::{InboundDispatch, TakenStream};
use super::quic_send;
use super::streaming::{
    MAX_INBOUND_STREAM_BYTES_PER_CONNECTION, MAX_INBOUND_STREAMS_PER_CONNECTION,
};
use super::{
    COMPLETED_STREAM_MEMORY, DEDUP_CACHE_CAPACITY, OutboundStreamResult, StreamId, fits_one_packet,
};
use crate::config::GlobalExecutor;
use crate::simulation::TimeSource;
use crate::transport::boundary::{
    CloseReason, InboundStreamRegistry, ObservedSend, PeerConnectionApi, QuicPathEnd, ReceiptStamp,
    StreamProgressObserver, StreamSendOutcome,
};
use crate::transport::crypto::TransportPublicKey;
use crate::transport::metrics::QuicCloseCode;
use crate::transport::quic::QuicConnection;
use crate::transport::quic::config::QuicRateLimit;
use crate::transport::quic::path::pacer::LimitPacer;
use crate::transport::quic::path::{
    InboundShort, InboundStreamArrival, QuicPath, QuicPathLimits, QuicSendEvent,
    SharedInboundStreamSink, data_channels,
};
use crate::transport::quic::upgrade::data_route::{DataRoute, RouteNote, ShortRefused};
use crate::transport::quic::upgrade::driver::PathClock;
use crate::transport::{IncomingStream, TRANSPORT_METRICS, TransportError, normalize_mapped_addr};

/// A QUIC-native connection to one peer.
pub(crate) struct NativePeerConnection {
    remote_addr: SocketAddr,
    /// From the peer's Hello.
    remote_version: (u8, u8, u16),
    /// The key the peer proved in the TLS handshake.
    peer_key: TransportPublicKey,
    route: DataRoute,
    /// The path's inbox, each channel `None` once it has ended. The path's
    /// receive side lets go of both when the connection ends; whatever one
    /// still holds is delivered before the connection reads as ended.
    shorts: Option<mpsc::Receiver<InboundShort>>,
    streams: Option<mpsc::Receiver<InboundStreamArrival>>,
    refused_streams: SharedInboundStreamSink,
    /// Kept open, unread: a native path sends no control frames, and one that
    /// arrives is dropped and counted by the path when the channel is full.
    _controls: tokio::sync::mpsc::Receiver<bytes::Bytes>,
    dispatch: InboundDispatch,
    budget: SharedInboundBudget,
    /// When the path last moved (its acknowledgement watch), on the path's clock.
    receipt_nanos: Arc<AtomicU64>,
    clock: PathClock,
    outbound: FuturesUnordered<JoinHandle<OutboundStreamResult>>,
    close_reason: Option<CloseReason>,
    /// The node's shared bandwidth manager, which this connection is
    /// registered with while it lives, as a UDP connection is, so the
    /// per-connection share counts it.
    global_bandwidth: Option<Arc<crate::transport::global_bandwidth::GlobalBandwidthManager>>,
    /// A gateway's admitted native joiner (#5940, phase B): what it holds
    /// against the node's connection cap. `None` for any other connection.
    joiner: Option<JoinerHold>,
    /// Path permit held by an outbound or peer-to-peer native connection
    /// against `QuicPathPermits` (`quic-max-paths`), released on drop. Kept
    /// separate from `joiner`, which is exclusively for inbound
    /// gateway-admitted joiners so `native_joiner_key()` stays `None`.
    _path_permit: Option<crate::transport::quic::upgrade::policy::QuicPathPermit>,
}

/// What a native joiner at a gateway holds while its connection lives:
/// the joiner's charge until the node promotes the connection
/// ([`PeerConnectionApi::set_peer_identity`] with the proven key), then a
/// path's. Dropped with the connection, which releases it.
enum JoinerHold {
    Joiner(crate::transport::quic::JoinerCharge),
    Promoted(#[allow(dead_code)] crate::transport::quic::upgrade::policy::QuicPathPermit),
}

impl NativePeerConnection {
    /// Wrap `connection`, whose Hello exchange gave `remote_version`, in a path
    /// that carries data from birth. `windows` is the node's buffer budget,
    /// which sets the path's windows, as for an upgrade's data path, and
    /// `rate_limit` the node's bandwidth limit, which paces its data on the
    /// path's clock as an upgrade session's pacer does.
    pub(crate) fn new(
        connection: QuicConnection,
        remote_version: (u8, u8, u16),
        clock: PathClock,
        windows: Option<&Arc<crate::transport::quic::budget::QuicBudget>>,
        link_quality: Option<&Arc<crate::ring::link_quality::LinkQuality>>,
        rate_limit: QuicRateLimit,
        note: RouteNote,
    ) -> Self {
        let remote_addr = normalize_mapped_addr(connection.inner().remote_address());
        let peer_key = connection.peer_key().transport_key().clone();
        let budget = SharedInboundBudget::new(
            MAX_INBOUND_STREAMS_PER_CONNECTION,
            MAX_INBOUND_STREAM_BYTES_PER_CONNECTION,
        );
        let (senders, inbox) = data_channels();
        let (path, controls) = QuicPath::with_budget(
            connection,
            clock.clone(),
            QuicPathLimits::NATIVE,
            budget.clone(),
            senders,
            windows,
            link_quality,
        );
        path.enable_data();
        let global_bandwidth = rate_limit.global().cloned();
        if let Some(global) = &global_bandwidth {
            global.register_connection();
        }
        if let Some(pacer) = LimitPacer::new(rate_limit, clock.clone()) {
            path.pace_with(Arc::new(pacer));
        }
        let receipt_nanos = Arc::new(AtomicU64::new(clock.now_nanos()));
        let (stamp, stamp_clock) = (Arc::clone(&receipt_nanos), clock.clone());
        path.report_receipts_to(Box::new(move || {
            stamp.store(stamp_clock.now_nanos(), Ordering::Release);
        }));
        let (route, worker) = DataRoute::native(Arc::new(path), clock.clone(), note);
        route.path().count_as_data_path();
        // Bounded by the path: it ends when the connection does.
        drop(GlobalExecutor::spawn(count_panics(
            route.path().stats_handle(),
            worker,
        )));
        Self {
            remote_addr,
            remote_version,
            peer_key,
            route,
            shorts: Some(inbox.shorts),
            streams: Some(inbox.streams),
            refused_streams: inbox.refused_streams,
            _controls: controls,
            dispatch: InboundDispatch {
                inbound_stream_registry: None,
                conn_gen: None,
                dispatched_msg_hashes: lru::LruCache::sparse(DEDUP_CACHE_CAPACITY),
                completed_inbound_streams: lru::LruCache::sparse(COMPLETED_STREAM_MEMORY),
            },
            budget,
            receipt_nanos,
            clock,
            outbound: FuturesUnordered::new(),
            close_reason: None,
            global_bandwidth,
            joiner: None,
            _path_permit: None,
        }
    }

    /// This connection is a gateway's admitted native joiner, holding
    /// `charge` until the node promotes it (#5940, phase B).
    pub(crate) fn with_joiner_charge(
        mut self,
        charge: crate::transport::quic::JoinerCharge,
    ) -> Self {
        debug_assert!(
            self._path_permit.is_none(),
            "a native connection cannot hold both a joiner charge and a path permit"
        );
        self.joiner = Some(JoinerHold::Joiner(charge));
        self
    }

    /// Attach the `QuicPathPermit` acquired for a peer-to-peer or outbound
    /// native connection, held until the connection drops. Kept separate from
    /// [`Self::with_joiner_charge`] so [`PeerConnectionApi::native_joiner_key`]
    /// stays `None`.
    pub(crate) fn with_path_permit(
        mut self,
        permit: crate::transport::quic::upgrade::policy::QuicPathPermit,
    ) -> Self {
        debug_assert!(
            self.joiner.is_none(),
            "a native connection cannot hold both a joiner charge and a path permit"
        );
        self._path_permit = Some(permit);
        self
    }

    /// Whether this is a gateway's admitted native joiner that the node has
    /// not promoted yet.
    #[cfg(test)]
    pub(crate) fn holds_joiner_charge(&self) -> bool {
        matches!(self.joiner, Some(JoinerHold::Joiner(_)))
    }

    /// The path, for tests.
    #[cfg(test)]
    pub(crate) fn path(&self) -> &QuicPath {
        self.route.path()
    }

    /// Send one serialized message: queued for the path if it fits one packet
    /// (never waits; a full queue fails this send with
    /// [`TransportError::SendQueueFull`], and only an ended path with
    /// `ConnectionClosed`), otherwise as a large short in a task of its own.
    fn route_serialized(&mut self, data: Vec<u8>) -> Result<ObservedSend, TransportError> {
        if !fits_one_packet(data.len() as u64) {
            let stream_id = StreamId::next_transport_internal();
            self.spawn(quic_send::send_large_short_with(
                self.route.clone(),
                stream_id,
                data.into(),
                None,
                self.remote_addr,
                self.clock.clone(),
            ));
            return Ok(ObservedSend::Unobserved);
        }
        match self.route.queue_native_short(data) {
            Ok(()) => Ok(ObservedSend::Unobserved),
            Err(ShortRefused::Full) => Err(TransportError::SendQueueFull(self.remote_addr)),
            Err(ShortRefused::Closed) => Err(TransportError::ConnectionClosed(self.remote_addr)),
        }
    }

    fn spawn(
        &mut self,
        send: impl std::future::Future<Output = OutboundStreamResult> + Send + 'static,
    ) {
        self.outbound.push(GlobalExecutor::spawn(send));
    }

    /// Count a finished stream task, as `PeerConnection::recv` does.
    fn account(&self, result: Result<OutboundStreamResult, tokio::task::JoinError>) {
        match result {
            Ok(Ok(stats)) => TRANSPORT_METRICS.record_transfer_completed(&stats),
            Ok(Err(error)) => {
                TRANSPORT_METRICS.record_transfer_failed();
                tracing::debug!(
                    peer_addr = %self.remote_addr,
                    %error,
                    "A native stream send failed; the operation layer retries"
                );
            }
            Err(error) => {
                TRANSPORT_METRICS.record_transfer_failed();
                tracing::warn!(
                    peer_addr = %self.remote_addr,
                    %error,
                    "A native stream send task ended without a result"
                );
            }
        }
    }

    /// The next message for the node, or the connection's end.
    async fn recv_next(&mut self) -> Result<Vec<u8>, TransportError> {
        loop {
            if self.shorts.is_none() && self.streams.is_none() {
                return Err(self.ended());
            }
            // Cancel-safe: each arm's future loses nothing when dropped
            // (`next_or_end` over `mpsc::Receiver::recv`, `FuturesUnordered::next`),
            // and each body returns or loops without waiting.
            crate::deterministic_select! {
                short = next_or_end(&mut self.shorts) => {
                    let Some(short) = short else {
                        continue;
                    };
                    let bytes = self.dispatch.take_short(short, &self.budget);
                    TRANSPORT_METRICS.record_inbound_completed(bytes.len() as u64);
                    return Ok(bytes);
                },
                arrival = next_or_end(&mut self.streams) => {
                    let Some(arrival) = arrival else {
                        continue;
                    };
                    match self.dispatch.take_stream(arrival, &self.budget, self.remote_addr) {
                        TakenStream::IdInUse => TRANSPORT_METRICS.record_inbound_stream_outcome(
                            crate::transport::metrics::InboundStreamOutcome::StreamIdOnBothPaths,
                        ),
                        TakenStream::Dropped => {}
                        TakenStream::Registered { message, .. } => {
                            if let Some(message) = message {
                                return Ok(message);
                            }
                        }
                    }
                },
                finished = self.outbound.next(), if !self.outbound.is_empty() => {
                    if let Some(result) = finished {
                        self.account(result);
                    }
                },
            }
        }
    }

    /// The connection ended: the path's receive side let go of the inbox and
    /// everything in it was delivered.
    fn ended(&mut self) -> TransportError {
        self.close_reason = Some(end_reason(self.route.path()));
        TransportError::ConnectionClosed(self.remote_addr)
    }
}

/// Why `path`'s connection ended: quinn's idle timeout, a cause this node
/// closed for, the peer's close, or a loss.
fn end_reason(path: &QuicPath) -> CloseReason {
    reason_for(
        path.quinn_connection().close_reason().as_ref(),
        path.closed_for(),
    )
}

/// [`end_reason`] from quinn's reason and the cause this node recorded.
fn reason_for(error: Option<&quinn::ConnectionError>, cause: Option<QuicPathEnd>) -> CloseReason {
    use quinn::ConnectionError as E;
    match error {
        Some(E::TimedOut) => CloseReason::IdleTimeout,
        // The peer's close, by the application or by its QUIC stack.
        Some(E::ApplicationClosed(_) | E::ConnectionClosed(_)) => {
            CloseReason::QuicPath(QuicPathEnd::ClosedByPeer)
        }
        Some(E::LocallyClosed) => {
            CloseReason::QuicPath(cause.unwrap_or(QuicPathEnd::ClosedLocally))
        }
        Some(E::VersionMismatch | E::TransportError(_) | E::Reset | E::CidsExhausted) | None => {
            CloseReason::QuicPath(QuicPathEnd::Lost)
        }
    }
}

/// Its streams that nobody claimed are cancelled after, as a UDP connection's
/// are, so they do not wait out the orphan timeout with nothing accounting
/// for them.
impl Drop for NativePeerConnection {
    fn drop(&mut self) {
        if let Some(global) = &self.global_bandwidth {
            global.unregister_connection();
        }
        // Closing the path also ends the tasks in `outbound`, which have no
        // other transport to go on.
        self.route.path().end_as_data_path();
        self.route.path().close(QuicCloseCode::NodeDroppedPeer);
        *self.refused_streams.write() = None;
        if let Some(registry) = &self.dispatch.inbound_stream_registry {
            // Collected first, so the budget is not locked while the registry
            // runs.
            let live: Vec<_> = self.budget.lock().live_buffer_streams().collect();
            registry.cancel_unclaimed_streams(
                self.remote_addr,
                &mut live.into_iter().map(|(id, buffer)| {
                    (id, crate::transport::StreamIdentity::from_buffer(buffer))
                }),
            );
            registry.cancel_peer_waiters(self.remote_addr, self.dispatch.conn_gen.unwrap_or(0));
        }
    }
}

/// Run a native route's worker. If it panics, count that on its path
/// (`QuicSendEvent::NativeWorkerPanicked`, also node-wide as
/// `quic_data_event_native_worker_panicked`) and raise the same panic again, so
/// the runtime sees what it saw before. An upgrade's worker counts as
/// `quic_upgrade_task_panicked` instead.
async fn count_panics(
    stats: Arc<crate::transport::quic::path::QuicPathStats>,
    worker: impl std::future::Future<Output = ()>,
) {
    use futures::FutureExt;
    if let Err(payload) = std::panic::AssertUnwindSafe(worker).catch_unwind().await {
        stats.record_send_event(QuicSendEvent::NativeWorkerPanicked);
        std::panic::resume_unwind(payload);
    }
}

/// The next message of `channel`, or `None` once when it ends, after which
/// `channel` is `None` and this waits forever.
async fn next_or_end<M>(channel: &mut Option<mpsc::Receiver<M>>) -> Option<M> {
    if let Some(receiver) = channel {
        let message = receiver.recv().await;
        if message.is_none() {
            *channel = None;
        }
        return message;
    }
    std::future::pending().await
}

impl PeerConnectionApi for NativePeerConnection {
    fn remote_addr(&self) -> SocketAddr {
        self.remote_addr
    }

    fn native_joiner_key(&self) -> Option<TransportPublicKey> {
        self.joiner.as_ref().map(|_| self.peer_key.clone())
    }

    fn remote_version(&self) -> Option<(u8, u8, u16)> {
        Some(self.remote_version)
    }

    fn receipt_stamp(&self) -> Option<ReceiptStamp> {
        let clock = self.clock.clone();
        // No UDP side: its time is 0, so the stamp reads the path's alone.
        Some(ReceiptStamp::new(
            Arc::new(AtomicU64::new(0)),
            Arc::clone(&self.receipt_nanos),
            Arc::new(move || clock.now_nanos()),
        ))
    }

    fn close_reason(&self) -> Option<CloseReason> {
        self.close_reason
    }

    fn send_bytes(
        &mut self,
        data: Vec<u8>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), TransportError>> + Send + '_>>
    {
        let sent = self.route_serialized(data).map(|_| ());
        Box::pin(async move { sent })
    }

    /// Always [`ObservedSend::Unobserved`], with `completion_tx` dropped: a
    /// message goes on the path as a short (one packet) or a large short
    /// (more), neither of which is a stream the caller can observe. On a UDP
    /// connection a large message is a stream, and its completion is reported.
    fn send_bytes_observed(
        &mut self,
        data: Vec<u8>,
        completion_tx: tokio::sync::oneshot::Sender<StreamSendOutcome>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<ObservedSend, TransportError>> + Send + '_>,
    > {
        drop(completion_tx);
        let sent = self.route_serialized(data);
        Box::pin(async move { sent })
    }

    fn recv(
        &mut self,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Vec<u8>, TransportError>> + Send + '_>,
    > {
        Box::pin(self.recv_next())
    }

    fn set_inbound_stream_registry(&mut self, registry: Arc<dyn InboundStreamRegistry>) {
        *self.refused_streams.write() = Some((self.remote_addr, Arc::clone(&registry)));
        self.dispatch.set_registry(self.remote_addr, registry);
    }

    /// The key was proven in the handshake; a promotion under another key is
    /// refused and counted, as on a UDP connection that holds a key.
    fn set_peer_identity(&mut self, key: TransportPublicKey) {
        let kind = if key == self.peer_key {
            // A joiner promoted under the key it proved is charged as a
            // connection from now on. With no room in the cap for the full
            // charge it keeps the joiner's.
            // Only a joiner's charge is taken: a repeat call (a promotion,
            // then a swap that tells the key again) leaves a promoted
            // permit in place.
            if let Some(JoinerHold::Joiner(charge)) = self
                .joiner
                .take_if(|hold| matches!(hold, JoinerHold::Joiner(_)))
            {
                self.joiner = Some(match charge.promote() {
                    Ok(path) => {
                        #[cfg(any(test, feature = "testing"))]
                        crate::operations::connect::native_wire_trace::record_at(
                            self.remote_addr,
                            crate::operations::connect::native_wire_trace::NativeWireEvent::NativeJoinerPromoted,
                        );
                        JoinerHold::Promoted(path)
                    }
                    Err(charge) => {
                        tracing::debug!(
                            peer_addr = %self.remote_addr,
                            "No room in the connection cap to promote a native joiner's charge"
                        );
                        JoinerHold::Joiner(charge)
                    }
                });
            }
            crate::transport::metrics::ConnIdentity::TransportKeySame
        } else {
            tracing::warn!(
                peer_addr = %self.remote_addr,
                held = %self.peer_key,
                promoted = %key,
                "Native connection promoted under a key other than the one it proved; \
                 keeping the proven key"
            );
            crate::transport::metrics::ConnIdentity::TransportKeyRefused
        };
        TRANSPORT_METRICS.record_conn_identity(self.remote_addr, kind);
    }

    fn send_stream_data(
        &mut self,
        stream_id: StreamId,
        data: bytes::Bytes,
        metadata: Option<bytes::Bytes>,
        completion_tx: Option<tokio::sync::oneshot::Sender<StreamSendOutcome>>,
        progress: Option<Arc<dyn StreamProgressObserver>>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), TransportError>> + Send + '_>>
    {
        self.send_stream_data_with_delivery(
            stream_id,
            data,
            metadata,
            completion_tx,
            progress,
            None,
        )
    }

    fn send_stream_data_with_delivery(
        &mut self,
        stream_id: StreamId,
        data: bytes::Bytes,
        metadata: Option<bytes::Bytes>,
        completion_tx: Option<tokio::sync::oneshot::Sender<StreamSendOutcome>>,
        progress: Option<Arc<dyn StreamProgressObserver>>,
        on_delivered: Option<crate::transport::StreamDeliveryCallback>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), TransportError>> + Send + '_>>
    {
        let allow_zstd = crate::transport::wire_compression::version_supports_wire_zstd(Some(
            self.remote_version,
        ));
        let route = self.route.clone();
        let remote_addr = self.remote_addr;
        let clock = self.clock.clone();
        self.spawn(quic_send::send_stream_with(
            route,
            stream_id,
            data,
            metadata,
            completion_tx,
            progress,
            None,
            remote_addr,
            clock,
            allow_zstd,
            on_delivered,
        ));
        Box::pin(async { Ok(()) })
    }

    fn pipe_stream_data(
        &mut self,
        outbound_stream_id: StreamId,
        inbound_handle: IncomingStream,
        metadata: Option<bytes::Bytes>,
        progress: Option<Arc<dyn StreamProgressObserver>>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), TransportError>> + Send + '_>>
    {
        self.pipe_stream_data_with_delivery(
            outbound_stream_id,
            inbound_handle,
            metadata,
            progress,
            None,
        )
    }

    fn pipe_stream_data_with_delivery(
        &mut self,
        outbound_stream_id: StreamId,
        inbound_handle: IncomingStream,
        metadata: Option<bytes::Bytes>,
        progress: Option<Arc<dyn StreamProgressObserver>>,
        on_delivered: Option<crate::transport::StreamDeliveryCallback>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), TransportError>> + Send + '_>>
    {
        let route = self.route.clone();
        let remote_addr = self.remote_addr;
        let clock = self.clock.clone();
        self.spawn(quic_send::pipe_stream_with(
            route,
            outbound_stream_id,
            inbound_handle,
            metadata,
            progress,
            None,
            remote_addr,
            clock,
            on_delivered,
        ));
        Box::pin(async { Ok(()) })
    }
}
