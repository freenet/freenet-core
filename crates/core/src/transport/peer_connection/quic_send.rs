//! Streams and messages past one packet on a QUIC path (#5940, e5b-6).
//!
//! Each runs as a task in `PeerConnection::outbound_stream_futures`, as a UDP
//! stream does, so the transfer's result is accounted for in one place and nothing
//! waits in the connection's task. A send ends by the table in
//! `quic::path::route`: done, gone, or handed to the UDP code with the same id.
//!
//! No UDP state moves for a send that stays on the path, so flight size is only
//! touched by `send_stream` and `pipe_stream`, which release what they charged by
//! the rules of #4345.
//!
//! A send that goes on UDP is reported as started twice under one id, since the
//! UDP code reports its own start.

use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use aes_gcm::Aes128Gcm;
use bytes::Bytes;
use futures::Stream;
use tokio::sync::oneshot;

use super::outbound_stream;
use super::streaming::StreamError;
use super::{OutboundStreamResult, StreamId};
use crate::simulation::TimeSource;
use crate::tracing::{TransferDirection, TransferTransport};
use crate::transport::congestion_control::CongestionController;
use crate::transport::metrics::{PipeDropCause, emit_transfer_started};
use crate::transport::quic::path::transfer::{self, EndObservations, FiguresSource, TransferWatch};
use crate::transport::quic::path::{
    BoundedSend, NextStep, NotOpened, PathFigures, QuicSendError, SendDeadlines, SendFailure,
    SendKind,
};
use crate::transport::quic::upgrade::data_route::DataRoute;
use crate::transport::sent_packet_tracker::SentPacketTracker;
use crate::transport::token_bucket::TokenBucket;
use crate::transport::{
    IncomingStream, Socket, StreamDeliveryCallback, StreamProgressObserver, StreamSendOutcome,
    TransferStats, TransportError,
};

/// What `send_stream` and `pipe_stream` take of a connection, to start one on the
/// UDP session from a task.
pub(super) struct UdpStreamSender<S, T: TimeSource> {
    pub(super) last_packet_id: Arc<AtomicU32>,
    pub(super) socket: Arc<S>,
    pub(super) remote_addr: SocketAddr,
    pub(super) outbound_symmetric_key: Aes128Gcm,
    pub(super) sent_tracker: Arc<parking_lot::Mutex<SentPacketTracker<T>>>,
    pub(super) token_bucket: Arc<TokenBucket<T>>,
    pub(super) congestion_controller: Arc<CongestionController<T>>,
    pub(super) time_source: T,
}

impl<S: Socket, T: TimeSource> UdpStreamSender<S, T> {
    pub(super) async fn send_stream(
        self,
        stream_id: StreamId,
        data: Bytes,
        metadata: Option<Bytes>,
        completion_tx: Option<oneshot::Sender<StreamSendOutcome>>,
        progress: Option<Arc<dyn StreamProgressObserver>>,
    ) -> OutboundStreamResult {
        outbound_stream::send_stream(
            stream_id,
            self.last_packet_id,
            self.socket,
            self.remote_addr,
            data,
            self.outbound_symmetric_key,
            self.sent_tracker,
            self.token_bucket,
            self.congestion_controller,
            self.time_source,
            metadata,
            completion_tx,
            progress,
        )
        .await
    }

    pub(super) async fn pipe_stream(
        self,
        stream_id: StreamId,
        inbound_handle: IncomingStream,
        metadata: Option<Bytes>,
        progress: Option<Arc<dyn StreamProgressObserver>>,
    ) -> OutboundStreamResult {
        outbound_stream::pipe_stream(
            inbound_handle,
            stream_id,
            self.last_packet_id,
            self.socket,
            self.remote_addr,
            self.outbound_symmetric_key,
            self.sent_tracker,
            self.token_bucket,
            self.congestion_controller,
            self.time_source,
            metadata,
            progress,
        )
        .await
    }
}

/// Where a stream the path cannot deliver goes: the UDP session, as a boxed
/// [`UdpStreamSender`] so the path's send code is not generic over the socket.
/// A native connection has none (`None` in the `*_with` functions), and its path
/// gives such a send up (`QuicPath::settle`).
pub(super) trait UdpStreams: Send {
    fn send_stream(
        self: Box<Self>,
        stream_id: StreamId,
        data: Bytes,
        metadata: Option<Bytes>,
        completion_tx: Option<oneshot::Sender<StreamSendOutcome>>,
        progress: Option<Arc<dyn StreamProgressObserver>>,
    ) -> Pin<Box<dyn std::future::Future<Output = OutboundStreamResult> + Send>>;

    fn pipe_stream(
        self: Box<Self>,
        stream_id: StreamId,
        inbound_handle: IncomingStream,
        metadata: Option<Bytes>,
        progress: Option<Arc<dyn StreamProgressObserver>>,
    ) -> Pin<Box<dyn std::future::Future<Output = OutboundStreamResult> + Send>>;
}

impl<S: Socket, T: TimeSource> UdpStreams for UdpStreamSender<S, T> {
    fn send_stream(
        self: Box<Self>,
        stream_id: StreamId,
        data: Bytes,
        metadata: Option<Bytes>,
        completion_tx: Option<oneshot::Sender<StreamSendOutcome>>,
        progress: Option<Arc<dyn StreamProgressObserver>>,
    ) -> Pin<Box<dyn std::future::Future<Output = OutboundStreamResult> + Send>> {
        Box::pin(UdpStreamSender::send_stream(
            *self,
            stream_id,
            data,
            metadata,
            completion_tx,
            progress,
        ))
    }

    fn pipe_stream(
        self: Box<Self>,
        stream_id: StreamId,
        inbound_handle: IncomingStream,
        metadata: Option<Bytes>,
        progress: Option<Arc<dyn StreamProgressObserver>>,
    ) -> Pin<Box<dyn std::future::Future<Output = OutboundStreamResult> + Send>> {
        Box::pin(UdpStreamSender::pipe_stream(
            *self,
            stream_id,
            inbound_handle,
            metadata,
            progress,
        ))
    }
}

/// A transfer on a path, for the same telemetry as a UDP one. The figures that
/// come from the UDP congestion controller and sent tracker do not exist here,
/// so they are left out (`None`) of the event and 0 in the stats.
struct PathTransfer<T> {
    stream_id: StreamId,
    remote_addr: SocketAddr,
    bytes: u64,
    time_source: T,
    started: Duration,
    /// The path's figures when the transfer started, for its loss.
    at_start: Option<PathFigures>,
    /// A large transfer's watch, for its detail ([`TransferWatch`]).
    watch: Option<TransferWatch>,
}

impl<T: TimeSource> PathTransfer<T> {
    fn start(
        stream_id: StreamId,
        remote_addr: SocketAddr,
        bytes: u64,
        time_source: T,
        figures: &FiguresSource,
        metadata: Option<&[u8]>,
    ) -> Self {
        emit_transfer_started(
            stream_id.0 as u64,
            remote_addr,
            bytes,
            TransferDirection::Send,
            TransferTransport::Quic,
        );
        let started = time_source.now();
        let at_start = figures.figures();
        let watch =
            TransferWatch::start(figures, at_start, bytes, metadata, TransferDirection::Send);
        Self {
            stream_id,
            remote_addr,
            bytes,
            time_source,
            started,
            at_start,
            watch,
        }
    }

    fn elapsed(&self) -> Duration {
        self.time_source.now().saturating_sub(self.started)
    }

    /// The transfer ended sent, with the path's figures `at_end`; a pipe gives
    /// the time it waited on its inbound stream as `source_wait`
    /// ([`transfer::emit_completed`]).
    fn completed(
        self,
        at_end: Option<PathFigures>,
        source_wait: Option<Duration>,
    ) -> OutboundStreamResult {
        let elapsed = self.elapsed();
        let stream_id = self.stream_id.0 as u64;
        let detail = self
            .watch
            .and_then(|watch| watch.finish(at_end, EndObservations::Send { source_wait }));
        transfer::emit_completed(
            stream_id,
            self.remote_addr,
            self.bytes,
            elapsed,
            self.at_start,
            at_end,
            detail,
            TransferDirection::Send,
        );
        Ok(TransferStats {
            stream_id,
            remote_addr: self.remote_addr,
            bytes_transferred: self.bytes,
            elapsed,
            peak_cwnd_bytes: None,
            final_cwnd_bytes: None,
            slowdowns_triggered: 0,
            base_delay: Duration::ZERO,
            final_ssthresh_bytes: 0,
            min_ssthresh_floor_bytes: 0,
            total_timeouts: 0,
            final_flightsize: 0,
            configured_rate: 0,
        })
    }

    /// The transfer is gone: stream-scoped, like a UDP stream that failed. The
    /// connection stays up, and the operation layer retries with a fresh id.
    /// A large transfer's event carries its detail up to the failure, from
    /// the path's figures `at_end` (and a pipe's `source_wait`).
    fn failed(
        self,
        outcome: &BoundedSend,
        at_end: Option<PathFigures>,
        source_wait: Option<Duration>,
    ) -> OutboundStreamResult {
        let remote_addr = self.remote_addr;
        self.report_failed(outcome, at_end, source_wait, false);
        Err(TransportError::OutboundStreamFailed(remote_addr))
    }

    /// The path gave up and the message goes on UDP: report a large
    /// transfer's QUIC attempt as failed first, with its detail, so a hop
    /// that spent its time failing on QUIC and then went through on UDP
    /// shows why. The UDP send reports itself, under the same stream id. A
    /// small one reports nothing here, as before: it has no detail, and
    /// `transfer_failed` is not sampled, so every small fallback would add
    /// an event. `at_end` is read only for a large one.
    fn fell_back(
        self,
        outcome: &BoundedSend,
        at_end: impl FnOnce() -> Option<PathFigures>,
        source_wait: Option<Duration>,
    ) {
        if self.watch.is_some() {
            self.report_failed(outcome, at_end(), source_wait, true);
        }
    }

    fn report_failed(
        self,
        outcome: &BoundedSend,
        at_end: Option<PathFigures>,
        source_wait: Option<Duration>,
        fell_back_to_udp: bool,
    ) {
        let elapsed = self.elapsed();
        let detail = self
            .watch
            .and_then(|watch| watch.finish(at_end, EndObservations::Send { source_wait }));
        transfer::emit_failed(
            self.stream_id.0 as u64,
            self.remote_addr,
            bytes_written(outcome, self.bytes),
            format!("QUIC send: {outcome:?}"),
            elapsed,
            self.at_start,
            at_end,
            fell_back_to_udp,
            detail,
            TransferDirection::Send,
        );
    }
}

/// The bytes a failed send is known to have written: all of them when the
/// whole message was written ([`BoundedSend::MaybeDelivered`]), none when no
/// stream was opened. Otherwise the send stopped part way and the path does
/// not count how far, so it reports 0 (the reason says which case).
fn bytes_written(outcome: &BoundedSend, bytes: u64) -> u64 {
    match outcome {
        BoundedSend::Sent | BoundedSend::MaybeDelivered(_) => bytes,
        BoundedSend::Failed(_) => 0,
    }
}

/// What the broadcast queue hears of a stream that is not sent again. Only `Sent`
/// is `Delivered`. A `MaybeDelivered` is not resent (the peer may hold it), and it
/// is `Dropped`: on `Delivered` the queue records the peer as holding this state,
/// and quinn may still have held part of the stream unsent when the deadline
/// passed or the connection closed. Nothing would correct that belief but
/// anti-entropy, since the UDP session stays up. `Dropped` costs at most one
/// full-state send that was not needed.
fn stream_send_outcome(outcome: &BoundedSend) -> StreamSendOutcome {
    match outcome {
        BoundedSend::Sent => StreamSendOutcome::Delivered,
        BoundedSend::MaybeDelivered(_) | BoundedSend::Failed(_) => StreamSendOutcome::Dropped,
    }
}

/// Tell the broadcast queue how a stream ended. Neither outcome is an end-to-end
/// acknowledgement.
fn complete(completion_tx: Option<oneshot::Sender<StreamSendOutcome>>, outcome: StreamSendOutcome) {
    if let Some(tx) = completion_tx {
        // The receiver may be gone if the queue timed out.
        let _ignored = tx.send(outcome);
    }
}

/// A message past one packet, as a Short on the path. On UDP it is a stream of
/// its own, under `stream_id`, and a Short that did not go through leaves nothing
/// at the receiver.
pub(super) async fn send_large_short_on_path<S: Socket, T: TimeSource>(
    route: DataRoute,
    stream_id: StreamId,
    data: Bytes,
    udp: UdpStreamSender<S, T>,
) -> OutboundStreamResult {
    let (remote_addr, time_source) = (udp.remote_addr, udp.time_source.clone());
    send_large_short_with(
        route,
        stream_id,
        data,
        Some(Box::new(udp)),
        remote_addr,
        time_source,
    )
    .await
}

/// [`send_large_short_on_path`] with an optional fallback.
pub(super) async fn send_large_short_with<T: TimeSource>(
    route: DataRoute,
    stream_id: StreamId,
    data: Bytes,
    udp: Option<Box<dyn UdpStreams>>,
    remote_addr: SocketAddr,
    time_source: T,
) -> OutboundStreamResult {
    let bytes = data.len() as u64;
    let transfer = PathTransfer::start(
        stream_id,
        remote_addr,
        bytes,
        time_source,
        route.path().figures_source(),
        None,
    );
    let mut attempt = 0;
    let outcome = loop {
        let outcome = route
            .path()
            .send_short_bounded(route.clock(), SendDeadlines::short(bytes), &data)
            .await;
        route.note(|| format!("sent a large short on the path: {outcome:?}"));
        if !route.path().retry_not_opened(&outcome, attempt) {
            break outcome;
        }
        attempt += 1;
    };
    route.path().note_retry_outcome(&outcome, attempt);
    match route.path().settle(
        SendKind::LargeShort,
        &outcome,
        false,
        route.clock().now_nanos(),
    ) {
        NextStep::Done => transfer.completed(route.path().figures(), None),
        NextStep::SendOnUdp => match udp {
            Some(udp) => {
                transfer.fell_back(&outcome, || route.path().figures(), None);
                let sent = udp.send_stream(stream_id, data, None, None, None).await;
                charge_fallback_if_sent(&route, &outcome, bytes, &sent);
                sent
            }
            None => transfer.failed(&outcome, route.path().figures(), None),
        },
        NextStep::GiveUp => transfer.failed(&outcome, route.path().figures(), None),
    }
}

/// A Stream on the path, in the shape of `send_stream`. `completion_tx` is told
/// how it ended, or goes with the message to UDP.
#[allow(clippy::too_many_arguments)]
pub(super) async fn send_stream_on_path<S: Socket, T: TimeSource>(
    route: DataRoute,
    stream_id: StreamId,
    data: Bytes,
    metadata: Option<Bytes>,
    completion_tx: Option<oneshot::Sender<StreamSendOutcome>>,
    progress: Option<Arc<dyn StreamProgressObserver>>,
    udp: UdpStreamSender<S, T>,
    allow_zstd: bool,
    on_delivered: Option<StreamDeliveryCallback>,
) -> OutboundStreamResult {
    let (remote_addr, time_source) = (udp.remote_addr, udp.time_source.clone());
    send_stream_with(
        route,
        stream_id,
        data,
        metadata,
        completion_tx,
        progress,
        Some(Box::new(udp)),
        remote_addr,
        time_source,
        allow_zstd,
        on_delivered,
    )
    .await
}

/// [`send_stream_on_path`] with an optional fallback.
#[allow(clippy::too_many_arguments)]
pub(super) async fn send_stream_with<T: TimeSource>(
    route: DataRoute,
    stream_id: StreamId,
    data: Bytes,
    metadata: Option<Bytes>,
    completion_tx: Option<oneshot::Sender<StreamSendOutcome>>,
    progress: Option<Arc<dyn StreamProgressObserver>>,
    udp: Option<Box<dyn UdpStreams>>,
    remote_addr: SocketAddr,
    time_source: T,
    allow_zstd: bool,
    on_delivered: Option<StreamDeliveryCallback>,
) -> OutboundStreamResult {
    let bytes = data.len() as u64;
    let compressed_wire = if allow_zstd {
        crate::transport::wire_compression::try_compress_stream_payload_async(data.clone()).await
    } else {
        None
    };
    let wire_bytes = compressed_wire
        .as_ref()
        .map_or(bytes, |buf| buf.len() as u64);
    let transfer = PathTransfer::start(
        stream_id,
        remote_addr,
        wire_bytes,
        time_source,
        route.path().figures_source(),
        metadata.as_deref(),
    );
    let mut attempt = 0;
    let outcome = loop {
        let outcome = if let Some(ref zstd_payload) = compressed_wire {
            route
                .path()
                .send_stream_zstd_bounded(
                    route.clock(),
                    route.path().stream_deadlines(wire_bytes),
                    stream_id,
                    metadata.as_deref(),
                    zstd_payload.clone(),
                    progress.as_deref(),
                )
                .await
        } else {
            route
                .path()
                .send_stream_bounded(
                    route.clock(),
                    route.path().stream_deadlines(bytes),
                    stream_id,
                    metadata.as_deref(),
                    data.clone(),
                    progress.as_deref(),
                )
                .await
        };
        route.note(|| format!("sent a stream on the path: {outcome:?}"));
        if !route.path().retry_not_opened(&outcome, attempt) {
            break outcome;
        }
        attempt += 1;
    };
    route.path().note_retry_outcome(&outcome, attempt);
    match route
        .path()
        .settle(SendKind::Stream, &outcome, false, route.clock().now_nanos())
    {
        NextStep::Done => {
            complete(completion_tx, stream_send_outcome(&outcome));
            let result = transfer.completed(route.path().figures(), None);
            // Only invoke the delivery callback when the peer acknowledged the
            // full stream (`BoundedSend::Sent`), matching `StreamSendOutcome::Delivered`
            // and excluding `MaybeDelivered` where quinn may still have held bytes unsent.
            if matches!(outcome, BoundedSend::Sent) {
                if let (Ok(stats), Some(cb)) = (&result, on_delivered) {
                    cb(stats.bytes_transferred);
                }
            }
            result
        }
        NextStep::SendOnUdp => match udp {
            Some(udp) => {
                transfer.fell_back(&outcome, || route.path().figures(), None);
                let sent = udp
                    .send_stream(stream_id, data, metadata, completion_tx, progress)
                    .await;
                charge_fallback_if_sent(&route, &outcome, bytes, &sent);
                if let (Ok(stats), Some(cb)) = (&sent, on_delivered) {
                    cb(stats.bytes_transferred);
                }
                sent
            }
            None => {
                complete(completion_tx, StreamSendOutcome::Dropped);
                transfer.failed(&outcome, route.path().figures(), None)
            }
        },
        NextStep::GiveUp => {
            complete(completion_tx, StreamSendOutcome::Dropped);
            transfer.failed(&outcome, route.path().figures(), None)
        }
    }
}

/// An inbound stream forwarded as a Stream on the path, in the shape of
/// `pipe_stream`. A fallback to UDP reads the stream from its start: a chunk the
/// path took is gone from its reader but not from `inbound_handle`, and no stream
/// was opened, so the receiver has none of it.
pub(super) async fn pipe_stream_on_path<S: Socket, T: TimeSource>(
    route: DataRoute,
    stream_id: StreamId,
    inbound_handle: IncomingStream,
    metadata: Option<Bytes>,
    progress: Option<Arc<dyn StreamProgressObserver>>,
    udp: UdpStreamSender<S, T>,
    on_delivered: Option<StreamDeliveryCallback>,
) -> OutboundStreamResult {
    let (remote_addr, time_source) = (udp.remote_addr, udp.time_source.clone());
    pipe_stream_with(
        route,
        stream_id,
        inbound_handle,
        metadata,
        progress,
        Some(Box::new(udp)),
        remote_addr,
        time_source,
        on_delivered,
    )
    .await
}

/// [`pipe_stream_on_path`] with an optional fallback.
#[allow(clippy::too_many_arguments)]
pub(super) async fn pipe_stream_with<T: TimeSource>(
    route: DataRoute,
    stream_id: StreamId,
    inbound_handle: IncomingStream,
    metadata: Option<Bytes>,
    progress: Option<Arc<dyn StreamProgressObserver>>,
    udp: Option<Box<dyn UdpStreams>>,
    remote_addr: SocketAddr,
    time_source: T,
    on_delivered: Option<StreamDeliveryCallback>,
) -> OutboundStreamResult {
    let bytes = inbound_handle.total_bytes();
    let quic_fed = inbound_handle.is_quic_fed();
    let transfer = PathTransfer::start(
        stream_id,
        remote_addr,
        bytes,
        time_source.clone(),
        route.path().figures_source(),
        metadata.as_deref(),
    );
    // Before chunk #1 opens the outbound QUIC stream, the downstream receiver
    // is not running its inter-fragment gap timer, so wait up to the source's
    // own `fragment_gap_limit` (`first_chunk_gap`). Once opened, clamp the
    // inter-chunk wait (`source_gap`) to `QuicPath::receiver_gap`: past that
    // gap the downstream receiver has given up on the open stream, and piping
    // on would write into a stream nobody assembles and could report it sent.
    // Both are taken once when the pipe starts. A fallback to UDP pipes with
    // UDP's 5 s.
    let first_chunk_gap = inbound_handle.fragment_gap_limit();
    let source_gap = first_chunk_gap.min(route.path().receiver_gap());
    let mut attempt = 0;
    // Time the pipe waited for its inbound stream, over every attempt.
    let mut source_wait = Duration::ZERO;
    let (outcome, stalled) = loop {
        // Fresh reader per attempt: `send_stream_chunks_bounded` consumes
        // chunk #1 before `open()`, so reusing `source` after
        // `NotOpened(NoCredit)` would drop chunk #1 and truncate the stream.
        // `inbound_handle.chunks()` always starts fresh from fragment #1
        // without reclaiming fragments.
        let mut source = WatchedSource::new(inbound_handle.chunks(), time_source.clone());
        let deadlines = route
            .path()
            .stream_deadlines(bytes)
            .with_source_gap(source_gap)
            .with_first_chunk_gap(first_chunk_gap);
        let outcome = route
            .path()
            .send_stream_chunks_bounded(
                route.clock(),
                deadlines,
                stream_id,
                bytes,
                metadata.as_deref(),
                &mut source,
                progress.as_deref(),
            )
            .await;
        route.note(|| format!("sent a pipe on the path: {outcome:?}"));
        source_wait += source.waited();
        if !route.path().retry_not_opened(&outcome, attempt) {
            break (outcome, source.stalled());
        }
        attempt += 1;
    };
    route.path().note_retry_outcome(&outcome, attempt);
    let step = route
        .path()
        .settle(SendKind::Pipe, &outcome, stalled, route.clock().now_nanos());
    record_pipe_end(&route, quic_fed, &outcome, stalled, step);
    match step {
        NextStep::Done => {
            let result = transfer.completed(route.path().figures(), Some(source_wait));
            // Only invoke the delivery callback when the peer acknowledged the
            // piped stream (`BoundedSend::Sent`), matching `PipeEnd::Sent` and
            // excluding `MaybeDelivered`.
            if matches!(outcome, BoundedSend::Sent) {
                if let (Ok(stats), Some(cb)) = (&result, on_delivered) {
                    cb(stats.bytes_transferred);
                }
            }
            result
        }
        NextStep::SendOnUdp => match udp {
            Some(udp) => {
                transfer.fell_back(&outcome, || route.path().figures(), Some(source_wait));
                let sent = udp
                    .pipe_stream(stream_id, inbound_handle, metadata, progress)
                    .await;
                charge_fallback_if_sent(&route, &outcome, bytes, &sent);
                if let (Ok(stats), Some(cb)) = (&sent, on_delivered) {
                    cb(stats.bytes_transferred);
                }
                sent
            }
            None => transfer.failed(&outcome, route.path().figures(), Some(source_wait)),
        },
        NextStep::GiveUp => transfer.failed(&outcome, route.path().figures(), Some(source_wait)),
    }
}

/// Count a pipe that ended `sent` or `dropped` (as `QuicPath::settle` counted it
/// in `quic_data_send_pipe_*`) by what fed its inbound stream, and a dropped one
/// by cause (`quic_pipe_source_*`, `quic_pipe_dropped_*`). A pipe that went on
/// UDP, or ended `MaybeDelivered`, is in neither.
fn record_pipe_end(
    route: &DataRoute,
    quic_fed: bool,
    outcome: &BoundedSend,
    stalled: bool,
    step: NextStep,
) {
    let node = route.path().stats().node();
    match pipe_end(step, outcome, stalled) {
        Some(PipeEnd::Sent) => node.record_pipe_sent(quic_fed),
        Some(PipeEnd::Dropped(cause)) => node.record_pipe_dropped(quic_fed, cause),
        None => {}
    }
}

/// How a pipe's end is counted in `quic_pipe_source_*`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PipeEnd {
    Sent,
    Dropped(PipeDropCause),
}

/// The count a pipe that settled to `step` takes: `sent` for a `Sent` outcome
/// that is done, `dropped` (with its cause) for one given up, and none for one
/// that went on UDP or ended `MaybeDelivered`, as `quic_data_send_pipe_sent`
/// and `quic_data_send_pipe_dropped` count them.
fn pipe_end(step: NextStep, outcome: &BoundedSend, stalled: bool) -> Option<PipeEnd> {
    match step {
        NextStep::Done if matches!(outcome, BoundedSend::Sent) => Some(PipeEnd::Sent),
        NextStep::GiveUp => Some(PipeEnd::Dropped(pipe_drop_cause(outcome, stalled))),
        NextStep::Done | NextStep::SendOnUdp => None,
    }
}

/// Why a pipe was dropped: its source failed, a deadline ran out while it
/// waited for its source (`stalled`, as the stall count reads it), or anything
/// else, which is this path's.
fn pipe_drop_cause(outcome: &BoundedSend, stalled: bool) -> PipeDropCause {
    // Every variant named, so a new one does not compile until it has a cause.
    match outcome {
        BoundedSend::Failed(SendFailure::Error(
            QuicSendError::Source(_) | QuicSendError::LengthMismatch { .. },
        )) => PipeDropCause::SourceError,
        BoundedSend::Failed(
            SendFailure::TimedOut | SendFailure::NotOpened(NotOpened::TimedOut),
        ) if stalled => PipeDropCause::SourceStallTimeout,
        BoundedSend::Failed(
            SendFailure::TimedOut
            | SendFailure::NotOpened(_)
            | SendFailure::Paced
            | SendFailure::Error(
                QuicSendError::InvalidFrame(_)
                | QuicSendError::Stopped(_)
                | QuicSendError::ConnectionLost(_)
                | QuicSendError::Closed,
            ),
        )
        | BoundedSend::Sent
        | BoundedSend::MaybeDelivered(_) => PipeDropCause::OwnPath,
    }
}

/// After a message the pacer refused went on UDP: charge the path's pacer for
/// it if UDP sent it (`QuicPath::charge_fallback`). A UDP send that failed is
/// charged nothing, so a fallback that sent nothing leaves no debt; one that
/// failed partway is charged nothing either, which errs below the limit.
fn charge_fallback_if_sent(
    route: &DataRoute,
    outcome: &BoundedSend,
    bytes: u64,
    sent: &OutboundStreamResult,
) {
    if sent.is_ok() {
        route.path().charge_fallback(outcome, bytes);
    }
}

/// A chunk source that remembers whether its reader is waiting for it. A pipe
/// whose upstream stalls reaches a send deadline with a healthy path, and the path
/// must not count that against itself.
struct WatchedSource<St> {
    inner: St,
    waiting: AtomicBool,
    /// The send's clock, for the time spent waiting.
    now: Box<dyn Fn() -> Duration + Send>,
    /// When the current wait for the source began, if it is waiting.
    wait_began: Option<Duration>,
    /// Waits for the source that have ended.
    waited: Duration,
}

impl<St> WatchedSource<St> {
    fn new<T: TimeSource>(inner: St, time_source: T) -> Self {
        Self {
            inner,
            waiting: AtomicBool::new(false),
            now: Box::new(move || time_source.now()),
            wait_began: None,
            waited: Duration::ZERO,
        }
    }

    /// Whether the last read of the source found nothing yet.
    fn stalled(&self) -> bool {
        self.waiting.load(Ordering::Relaxed)
    }

    /// Time spent waiting for the source so far, a wait in progress included.
    fn waited(&self) -> Duration {
        let current = self
            .wait_began
            .map_or(Duration::ZERO, |began| (self.now)().saturating_sub(began));
        self.waited + current
    }
}

impl<St> Stream for WatchedSource<St>
where
    St: Stream<Item = Result<Bytes, StreamError>> + Unpin,
{
    type Item = St::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let polled = Pin::new(&mut this.inner).poll_next(cx);
        let pending = polled.is_pending();
        this.waiting.store(pending, Ordering::Relaxed);
        match (pending, this.wait_began) {
            (true, None) => this.wait_began = Some((this.now)()),
            (false, Some(began)) => {
                this.waited += (this.now)().saturating_sub(began);
                this.wait_began = None;
            }
            (true, Some(_)) | (false, None) => {}
        }
        polled
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::quic::path::MaybeDelivered;

    /// A pipe's `source_wait_ms` is the time its reads of the inbound stream
    /// found nothing: each wait from the first `Pending` to the next `Ready`,
    /// summed, plus a wait still in progress. Time the source was ready
    /// (here, while the clock moved with an item waiting) is not counted.
    #[test]
    fn a_watched_source_counts_only_the_time_it_waited() {
        let time = crate::simulation::VirtualTime::new();
        let (feed, inbound) = futures::channel::mpsc::unbounded::<Result<Bytes, StreamError>>();
        let mut source = WatchedSource::new(inbound, time.clone());
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        let mut poll = |source: &mut WatchedSource<_>| Pin::new(source).poll_next(&mut cx);

        assert!(poll(&mut source).is_pending());
        time.advance(Duration::from_millis(300));
        assert!(poll(&mut source).is_pending(), "still waiting");
        time.advance(Duration::from_millis(200));
        feed.unbounded_send(Ok(Bytes::from_static(b"x"))).unwrap();
        assert!(poll(&mut source).is_ready());
        assert_eq!(source.waited(), Duration::from_millis(500));
        assert!(!source.stalled());

        feed.unbounded_send(Ok(Bytes::from_static(b"y"))).unwrap();
        time.advance(Duration::from_millis(700));
        assert!(poll(&mut source).is_ready(), "ready at once: no wait");
        assert_eq!(source.waited(), Duration::from_millis(500));

        assert!(poll(&mut source).is_pending());
        time.advance(Duration::from_millis(40));
        assert!(source.stalled());
        assert_eq!(
            source.waited(),
            Duration::from_millis(540),
            "a wait in progress counts"
        );
    }

    /// A pipe is counted in `quic_pipe_source_*` exactly when
    /// `QuicPath::settle` counts it `sent` or `dropped`: one that went on UDP
    /// (`SendOnUdp`, counted `not_opened_udp` or `failed_udp`) or ended
    /// `MaybeDelivered` is in neither family, so each pair sums to its
    /// `quic_data_send_pipe_<result>`.
    #[test]
    fn a_pipe_is_counted_only_when_it_ends_sent_or_dropped() {
        let timed_out = BoundedSend::Failed(SendFailure::TimedOut);
        let cases = [
            (NextStep::Done, BoundedSend::Sent, Some(PipeEnd::Sent)),
            (
                NextStep::Done,
                BoundedSend::MaybeDelivered(MaybeDelivered::TimedOut),
                None,
            ),
            (
                NextStep::Done,
                BoundedSend::MaybeDelivered(MaybeDelivered::ConnectionLost),
                None,
            ),
            (
                NextStep::SendOnUdp,
                BoundedSend::Failed(SendFailure::NotOpened(NotOpened::TimedOut)),
                None,
            ),
            (
                NextStep::SendOnUdp,
                BoundedSend::Failed(SendFailure::Error(QuicSendError::Stopped(u64::from(
                    crate::transport::quic::path::stop_code::NOT_ACCEPTING_DATA,
                )))),
                None,
            ),
            (
                NextStep::GiveUp,
                timed_out,
                Some(PipeEnd::Dropped(PipeDropCause::OwnPath)),
            ),
        ];
        for (step, outcome, want) in cases {
            assert_eq!(
                pipe_end(step, &outcome, false),
                want,
                "{step:?} {outcome:?}"
            );
        }
        assert_eq!(
            pipe_end(
                NextStep::GiveUp,
                &BoundedSend::Failed(SendFailure::TimedOut),
                true
            ),
            Some(PipeEnd::Dropped(PipeDropCause::SourceStallTimeout))
        );
        assert_eq!(
            pipe_end(
                NextStep::GiveUp,
                &BoundedSend::Failed(SendFailure::NotOpened(NotOpened::TimedOut)),
                true
            ),
            Some(PipeEnd::Dropped(PipeDropCause::SourceStallTimeout))
        );
        assert_eq!(
            pipe_end(
                NextStep::GiveUp,
                &BoundedSend::Failed(SendFailure::NotOpened(NotOpened::TimedOut)),
                false
            ),
            Some(PipeEnd::Dropped(PipeDropCause::OwnPath))
        );
    }
}
