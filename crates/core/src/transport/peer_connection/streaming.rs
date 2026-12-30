//! Streaming infrastructure for incremental fragment consumption.
//!
//! This module provides the `StreamingInboundStream` type which implements
//! `futures::Stream` for incremental access to incoming data. Unlike the
//! existing `InboundStream` which waits for complete reassembly, this
//! allows consumers to process data as it arrives.
//!
//! # Components
//!
//! - [`StreamingInboundStream`]: A `futures::Stream` over incoming fragment data
//! - [`StreamHandle`]: A cloneable handle for accessing an inbound stream
//! - [`StreamRegistry`]: Global registry for transport-to-operations handoff
//!
//! # Usage
//!
//! ```ignore
//! // Get a handle from the registry
//! let handle = registry.get_stream(stream_id).await?;
//!
//! // Create a streaming view
//! let stream = handle.stream();
//!
//! // Process fragments incrementally
//! while let Some(result) = stream.next().await {
//!     match result {
//!         Ok(bytes) => process_chunk(bytes),
//!         Err(e) => handle_error(e),
//!     }
//! }
//! ```

use bytes::Bytes;
use dashmap::DashMap;
use event_listener::EventListener;
use futures::Stream;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use super::StreamId;
use super::streaming_buffer::LockFreeStreamBuffer;

/// No new fragments arrived within this duration -> assume the stream is dead.
///
/// This covers cases where the sending peer's connection died but the local
/// PeerConnection hasn't been torn down yet (e.g., one-directional path failure,
/// slow liveness detection).
///
/// Production data (2026-04): p90 successful large transfer completes in 673ms,
/// p95 in 1.8s. Even the slowest legitimate transfers deliver fragments sub-second.
/// A 5-second gap between fragments is conclusive evidence the stream is dead.
/// The previous 30s value caused users to wait 30s+ before retry on stalled streams
/// (0.9% of all transfers), turning a sub-second retry into a 30-40s experience.
///
/// It applies to streams the UDP transport fills, and is the floor for a
/// stream a QUIC path fills ([`StreamHandle::new_quic`]), whose gap follows
/// the path's round trip ([`quic_fragment_gap`]): quinn retransmits on its
/// own backoff, and at a high RTT with loss that can leave more than 5 s
/// between two completed fragments of a stream it will still deliver.
pub const STREAM_INACTIVITY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Why the reader of a QUIC-fed stream stopped before the stream completed
/// ([`StreamHandle::end_quic_source`]). More reasons may be added as the
/// reader gains rules; each maps to the [`StreamError`] consumers see.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum QuicSourceEnd {
    /// The stream received nothing for the reader's idle limit
    /// (`streaming_handle_idle_timeout`). Consumers see
    /// [`StreamError::InactivityTimeout`], as on the UDP transport.
    Idle,
    /// The stream passed its age limit (`inbound_stream_age_limit`).
    /// Consumers see [`StreamError::Cancelled`].
    Age,
    /// The stream fell below its minimum progress rate
    /// ([`stream_below_floor`]). Consumers see
    /// [`StreamError::BelowMinimumRate`].
    BelowMinimumRate,
    /// The same, after this node's own budget throttled the path during the
    /// stream's life. Consumers see [`StreamError::ThrottledBelowRate`],
    /// which is not blamed on the peer.
    ThrottledBelowRate,
    /// Any other end: truncated, overlong, reset or refused, the consumers
    /// gone, the reader's task ended or panicked, or the path or connection
    /// closed. Consumers see [`StreamError::Cancelled`].
    Ended,
}

impl QuicSourceEnd {
    fn error(self) -> StreamError {
        match self {
            QuicSourceEnd::Idle => StreamError::InactivityTimeout,
            QuicSourceEnd::BelowMinimumRate => StreamError::BelowMinimumRate,
            QuicSourceEnd::ThrottledBelowRate => StreamError::ThrottledBelowRate,
            QuicSourceEnd::Age | QuicSourceEnd::Ended => StreamError::Cancelled,
        }
    }
}

/// Round trips a consumer of a QUIC-fed stream waits between two pieces
/// before it gives up ([`quic_fragment_gap`]). quinn's probe timeout is at
/// least one smoothed round trip and doubles each time it fires in a row,
/// so a tail lost twice in a row waits about 1 + 2 + 4 = 7 probe timeouts
/// before it can arrive. 24 round trips covers that with the probe timeout up
/// to about three times the round trip (its variance term under loss). At
/// 800 ms and 15% loss, a sweep outside CI (stated in #6186) had 16 overrun
/// by 2 of 300 streams of 64 KiB and 24 by none of 1200;
/// `a_slow_lossy_path_stays_within_its_consumer_gap` runs 40 of them in CI.
/// The tail is the probe timeout doubling, which no multiple below the idle
/// limit bounds; an overrun fails the stream (a GET then retries the next
/// candidate; a PUT or UPDATE relay reports the failure upstream).
pub(crate) const QUIC_GAP_RTT_MULTIPLE: u32 = 24;

/// The gap a consumer of a QUIC-fed stream allows between two pieces:
/// [`QUIC_GAP_RTT_MULTIPLE`] round trips of its path, at least
/// [`STREAM_INACTIVITY_TIMEOUT`], so a fast path still fails as fast as UDP,
/// and at most the reader's idle limit `idle`, past which the reader ends the
/// stream anyway.
pub(crate) fn quic_fragment_gap(
    rtt: std::time::Duration,
    idle: std::time::Duration,
) -> std::time::Duration {
    rtt.saturating_mul(QUIC_GAP_RTT_MULTIPLE).clamp(
        STREAM_INACTIVITY_TIMEOUT,
        idle.max(STREAM_INACTIVITY_TIMEOUT),
    )
}

/// A QUIC path's smoothed round trip, kept current by the path (at each
/// stream it admits and at each tick of its acknowledgement watch) and read
/// by the consumers of the streams it fills.
#[derive(Debug)]
pub(crate) struct PathRtt(std::sync::atomic::AtomicU64);

impl PathRtt {
    pub(crate) fn new(rtt: std::time::Duration) -> Self {
        let this = Self(std::sync::atomic::AtomicU64::new(0));
        this.set(rtt);
        this
    }

    pub(crate) fn set(&self, rtt: std::time::Duration) {
        let nanos = u64::try_from(rtt.as_nanos()).unwrap_or(u64::MAX);
        self.0.store(nanos, std::sync::atomic::Ordering::Relaxed);
    }

    pub(crate) fn get(&self) -> std::time::Duration {
        std::time::Duration::from_nanos(self.0.load(std::sync::atomic::Ordering::Relaxed))
    }
}

/// What the reader of a QUIC-fed stream tells its consumers: its path's
/// round trip and its own idle limit, from which they take their gap, and
/// whether the node's buffer budget is throttling the path now.
#[derive(Debug)]
pub(crate) struct QuicSourcePath {
    pub(crate) rtt: Arc<PathRtt>,
    pub(crate) idle: std::time::Duration,
    pub(crate) throttle: Option<ThrottleProbe>,
}

/// Whether the node's buffer budget is holding a QUIC path below what it
/// needs now (`quic::budget::ConnMeter::throttled_since`). A consumer does
/// not give up on a gap while it does: the slowdown is this node's own, and
/// the reader, which ends the stream with a reason if the peer is the one
/// idle, decides instead.
#[derive(Clone)]
pub(crate) struct ThrottleProbe(pub(crate) Arc<dyn Fn() -> bool + Send + Sync>);

impl std::fmt::Debug for ThrottleProbe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ThrottleProbe")
    }
}

/// The source of a QUIC-fed stream, shared by every clone and fork of its
/// handle: its path, once the reader sets it, and why its reader stopped,
/// once it has.
#[derive(Debug, Default)]
pub(crate) struct QuicSource {
    end: std::sync::OnceLock<QuicSourceEnd>,
    path: std::sync::OnceLock<QuicSourcePath>,
}

impl QuicSource {
    /// Record why the reader stopped. The first reason stays.
    pub(crate) fn end(&self, reason: QuicSourceEnd) {
        self.end.get_or_init(|| reason);
    }

    fn ended(&self) -> Option<QuicSourceEnd> {
        self.end.get().copied()
    }

    /// Set the path the stream comes over. The first setting stays.
    pub(crate) fn set_path(&self, path: QuicSourcePath) {
        let _first = self.path.set(path);
    }

    /// The gap a consumer allows: [`quic_fragment_gap`] for the path, or
    /// [`STREAM_INACTIVITY_TIMEOUT`] before the reader has set one.
    fn gap(&self) -> std::time::Duration {
        self.path.get().map_or(STREAM_INACTIVITY_TIMEOUT, |path| {
            quic_fragment_gap(path.rtt.get(), path.idle)
        })
    }

    /// The buffer budget is throttling the stream's path now.
    fn throttled(&self) -> bool {
        self.path
            .get()
            .and_then(|path| path.throttle.as_ref())
            .is_some_and(|probe| (probe.0)())
    }
}

/// Allowance for the envelope around the largest payloads in
/// [`MAX_STREAM_TOTAL_BYTES`]: the serialized `NetMessage` / streaming-payload
/// framing (transaction id, contract key, bincode length prefixes, peer
/// locations, a state summary). Those are bytes to kilobytes; 8 MiB leaves
/// orders of magnitude of headroom without materially raising the cap.
const STREAM_ENVELOPE_MARGIN_BYTES: usize = 8 * 1024 * 1024;

/// Largest total length a single transport stream may declare, in either
/// direction (158 MiB).
///
/// A stream carries one serialized message. The two bounds that limit
/// message size are:
///
/// - **State**: [`MAX_STATE_SIZE`](crate::wasm_runtime::MAX_STATE_SIZE)
///   (50 MiB), enforced by the executor on every PUT/UPDATE.
/// - **Everything a client sends in one request** (contract code, parameters,
///   related contracts, an initial state or delta):
///   [`WEBSOCKET_MAX_MESSAGE_SIZE`](crate::client_events::WEBSOCKET_MAX_MESSAGE_SIZE)
///   (100 MiB). Contract code has no limit of its own beyond this.
///
/// The largest network messages combine one client request's content with
/// one state that may have grown since:
///
/// - GET response (`GetStreamingPayload`): stored code and parameters plus
///   the current state.
/// - Forwarded PUT (`PutStreamingPayload`): the client's code, parameters and
///   related contracts plus the merged state.
/// - UPDATE request (`UpdateStreamingPayload`): the client's related contracts
///   plus the state.
/// - UPDATE broadcast (`BroadcastStreamingPayload`): a state plus the sender's
///   summary; summaries are held to `MAX_STATE_SIZE` as well
///   (`ring::interest::contract_summary_cap`), so at most two states.
///
/// So the bound is `WEBSOCKET_MAX_MESSAGE_SIZE + MAX_STATE_SIZE` plus the
/// envelope margin. No message type batches several contracts' states.
///
/// Checked when an inbound stream is admitted and before an outbound one is
/// started. If either referenced limit is raised, this rises with it; a new
/// message type that carries more than the combination above needs this
/// derivation revisited.
pub(crate) const MAX_STREAM_TOTAL_BYTES: u64 = (crate::wasm_runtime::MAX_STATE_SIZE
    + crate::client_events::WEBSOCKET_MAX_MESSAGE_SIZE
    + STREAM_ENVELOPE_MARGIN_BYTES) as u64;

/// Most bytes of inbound streams one connection may hold reassembly state
/// for at once: one maximum-size stream, charged its declared length plus its
/// overhead (`inbound_budget::ChargeOverhead`), and 16 MiB for ordinary
/// streams alongside it.
///
/// Streams of independent operations share a connection, so a second large
/// stream arriving while one is held may be refused; its operation fails
/// and is retried like any other transfer failure.
///
/// Per peer: the UDP connection's budget, which a QUIC path to the same peer
/// shares (`inbound_budget::SharedInboundBudget`), so a node with many peers
/// can hold this much for each. Charges last as long as whoever holds the
/// shared handle (the connection, or a QUIC path built on it), and an
/// unclaimed buffer can be kept by the orphan stream registry for up to its
/// 60 s GC interval after the connection has gone.
///
/// A stream is charged when admitted and keeps the charge
/// until all of its reassembly state has been released (see
/// `inbound_budget`), including after completion while a consumer still holds
/// its buffer.
pub(crate) const MAX_INBOUND_STREAM_BYTES_PER_CONNECTION: u64 =
    super::inbound_budget::ChargeOverhead::DEFAULT.cost(MAX_STREAM_TOTAL_BYTES) + 16 * 1024 * 1024;

/// Most inbound streams one connection may hold reassembly state for at once.
///
/// Bounds the per-stream overhead (handle, registry rows, slot tables) that
/// the byte allowance does not, for many small streams. A stream counts from
/// admission until its reassembly state is released: for a legacy stream when
/// `recv()` takes its message; for an operations stream when its consumers
/// drop the buffer, since the connection retires its own references as soon
/// as the stream is complete.
pub(crate) const MAX_INBOUND_STREAMS_PER_CONNECTION: usize = 1024;

/// Rate an inbound stream's age limit is computed at: 32 KiB/s, below the
/// 70-160 KB/s seen from slow residential peers. A stream's age limit is its
/// length at this rate. Senders derive their lowest `bandwidth-limit` from it
/// (`peer_connection::MIN_BANDWIDTH_LIMIT`); raising it can strand peers whose
/// limit sits near that floor.
pub(crate) const MIN_INBOUND_STREAM_RATE_BYTES_PER_SEC: u64 = 32 * 1024;

/// Age limit for small streams, whatever their length.
pub(crate) const MIN_INBOUND_STREAM_AGE: std::time::Duration =
    std::time::Duration::from_secs(5 * 60);

/// Longest an inbound stream of `total_bytes` may hold reassembly state,
/// however much traffic it receives: the time it takes at
/// [`MIN_INBOUND_STREAM_RATE_BYTES_PER_SEC`], and at least
/// [`MIN_INBOUND_STREAM_AGE`]. About 84 minutes at `MAX_STREAM_TOTAL_BYTES`.
/// Progress refreshes the idle timeout but not this.
pub(crate) fn max_inbound_stream_age(total_bytes: u64) -> std::time::Duration {
    std::time::Duration::from_secs(total_bytes / MIN_INBOUND_STREAM_RATE_BYTES_PER_SEC)
        .max(MIN_INBOUND_STREAM_AGE)
}

/// Time from a stream's admission during which no minimum progress rate
/// applies ([`stream_below_floor`]): start-up (path round trips, congestion
/// window growth) is not limited by the sender.
pub(crate) const STREAM_PROGRESS_GRACE: std::time::Duration = std::time::Duration::from_secs(30);

/// The time the progress floor ([`stream_below_floor`]) paces a stream's
/// declared length over: the QUIC age ceiling (`quic::path::inbound::
/// STREAM_AGE_LIMIT`), the longest any inbound stream is kept. Pacing every
/// stream over it, rather than over its own first age limit, leaves honest
/// streams a wide margin however a connection shares its rate between them
/// or this node throttles it, and still makes a stream that holds its
/// charge deliver its bytes.
pub(crate) const STREAM_PROGRESS_HORIZON: std::time::Duration =
    std::time::Duration::from_secs(2 * 60 * 60);

/// After [`STREAM_PROGRESS_GRACE`], a stream must keep at least
/// `1 / STREAM_PROGRESS_AGE_MULTIPLE` of the pace that would deliver it over
/// [`STREAM_PROGRESS_HORIZON`]: `total / 8 h`, about 5.75 KB/s for a
/// `MAX_STREAM_TOTAL_BYTES` stream. In production telemetry (2026-12-07,
/// 39,800 completed QUIC receives from 965 peers) every one finished at
/// least 54 times faster than this floor requires.
pub(crate) const STREAM_PROGRESS_AGE_MULTIPLE: u32 = 4;

/// How long after its admission a stream of `total_bytes` that has received
/// `received_bytes` may go before it is below its minimum progress rate:
/// [`STREAM_PROGRESS_GRACE`] plus the time `received_bytes` covers at the
/// floor pace ([`STREAM_PROGRESS_AGE_MULTIPLE`] times slower than delivering
/// `total_bytes` over [`STREAM_PROGRESS_HORIZON`]). `Duration::MAX` for an
/// empty stream.
pub(crate) fn stream_progress_deadline(
    total_bytes: u64,
    received_bytes: u64,
) -> std::time::Duration {
    if total_bytes == 0 {
        return std::time::Duration::MAX;
    }
    let covered = STREAM_PROGRESS_HORIZON
        .as_nanos()
        .saturating_mul(u128::from(STREAM_PROGRESS_AGE_MULTIPLE))
        .saturating_mul(u128::from(received_bytes))
        / u128::from(total_bytes);
    // Under the simulation idle-timeout accommodation, at least its (long)
    // idle threshold, as the age limit is: virtual time can jump past the
    // grace period while a task waits on blocking work.
    STREAM_PROGRESS_GRACE
        .max(super::streaming_handle_idle_timeout())
        .saturating_add(std::time::Duration::from_nanos(
            u64::try_from(covered).unwrap_or(u64::MAX),
        ))
}

/// Whether a stream is below its minimum progress rate: `elapsed` since its
/// admission has reached [`stream_progress_deadline`] for the bytes it has
/// received. Both transports enforce it on every inbound stream, so
/// assembling consumers, relays piping a stream on, and streams nobody has
/// claimed yet are all covered: the UDP sweep
/// (`inbound_budget::InboundStreamBudget::take_expired`) and the QUIC reader
/// (`quic::path::inbound::BodyReader`).
pub(crate) fn stream_below_floor(
    total_bytes: u64,
    received_bytes: u64,
    elapsed: std::time::Duration,
) -> bool {
    elapsed >= stream_progress_deadline(total_bytes, received_bytes)
}

/// Why a declared stream length was refused. See [`check_declared_stream_length`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamLengthRejection {
    /// A stream must carry at least one byte; no sender produces an empty one.
    Empty,
    /// Above [`MAX_STREAM_TOTAL_BYTES`].
    TooLarge,
}

/// Validate a stream's declared total length against [`MAX_STREAM_TOTAL_BYTES`].
pub(crate) fn check_declared_stream_length(total_bytes: u64) -> Result<(), StreamLengthRejection> {
    if total_bytes == 0 {
        Err(StreamLengthRejection::Empty)
    } else if total_bytes > MAX_STREAM_TOTAL_BYTES {
        Err(StreamLengthRejection::TooLarge)
    } else {
        Ok(())
    }
}

/// Error type for streaming operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamError {
    /// Stream was cancelled or connection closed.
    Cancelled,
    /// Stream not found in registry.
    NotFound,
    /// Invalid fragment received.
    InvalidFragment { message: String },
    /// No fragments arrived within the inactivity timeout.
    InactivityTimeout,
    /// The stream's bytes arrived more slowly than its minimum progress
    /// rate ([`stream_progress_deadline`]).
    BelowMinimumRate,
    /// Below its minimum progress rate, ended by a QUIC path that this
    /// node's own budget throttled during the stream's life, so the
    /// shortfall may be this node's rather than the sender's.
    ThrottledBelowRate,
}

impl std::fmt::Display for StreamError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StreamError::Cancelled => write!(f, "stream was cancelled"),
            StreamError::NotFound => write!(f, "stream not found in registry"),
            StreamError::InvalidFragment { message } => {
                write!(f, "invalid fragment: {}", message)
            }
            StreamError::InactivityTimeout => {
                write!(f, "no fragments received within inactivity timeout")
            }
            StreamError::BelowMinimumRate => {
                write!(f, "stream fell below its minimum progress rate")
            }
            StreamError::ThrottledBelowRate => write!(
                f,
                "stream fell below its minimum progress rate while this node throttled its path"
            ),
        }
    }
}

impl std::error::Error for StreamError {}

/// Synchronization state for stream handles.
///
/// The lock-free buffer is stored separately (as Arc<LockFreeStreamBuffer>)
/// so that fragment insertion doesn't require holding this lock.
/// This struct only holds state that requires synchronization.
struct SyncState {
    /// True if the stream has been cancelled.
    cancelled: bool,
    /// Wakers for poll_next calls waiting on data.
    wakers: Vec<Waker>,
}

impl SyncState {
    fn new() -> Self {
        Self {
            cancelled: false,
            wakers: Vec::new(),
        }
    }

    fn wake_all(&mut self) {
        for waker in self.wakers.drain(..) {
            waker.wake();
        }
    }
}

/// A handle to an inbound stream that can be cloned for multiple consumers.
///
/// Each clone maintains its own read position, allowing independent consumers
/// to read the stream at different rates.
///
/// The design separates the lock-free buffer from synchronization state:
/// - `buffer`: Lock-free fragment storage (`AtomicPtr<Bytes>` slots, allocated in chunks)
/// - `sync`: Cancelled flag and wakers (requires lock)
///
/// Fragment insertion goes directly to the buffer without acquiring any lock,
/// and the buffer's built-in `Notify` handles async notification.
#[derive(Clone)]
pub struct StreamHandle {
    /// Lock-free buffer for fragment storage.
    /// Accessed without holding any lock - all operations are atomic.
    buffer: Arc<LockFreeStreamBuffer>,
    /// Synchronization state (cancelled, wakers) - requires lock.
    sync: Arc<parking_lot::RwLock<SyncState>>,
    /// Stream ID for debugging.
    stream_id: StreamId,
    /// Total expected bytes.
    total_bytes: u64,
    /// Set when a QUIC path's reader fills the stream
    /// ([`StreamHandle::new_quic`]); `None` for the UDP transport. Shared by
    /// forks, which do not share `sync`, so a fork learns from it that no
    /// more fragments will come.
    quic: Option<Arc<QuicSource>>,
}

/// Keeps a consumed stream charged against its peer's inbound allowance
/// until dropped. See [`StreamHandle::into_charge`].
#[must_use = "dropping this releases the stream's charge"]
pub(crate) struct StreamCharge(#[allow(dead_code)] Arc<LockFreeStreamBuffer>);

impl StreamHandle {
    /// Creates a new stream handle.
    ///
    /// This is public for use by `OrphanStreamRegistry` which needs to create
    /// handles and for transport layer stream registration.
    pub fn new(stream_id: StreamId, total_bytes: u64) -> Self {
        Self::from_buffer(stream_id, LockFreeStreamBuffer::new(total_bytes))
    }

    /// A handle for a stream a QUIC path's reader fills. [`Self::assemble`]
    /// waits until the stream completes, the handle is cancelled, the reader
    /// records why it stopped ([`Self::end_quic_source`]), or no piece arrives
    /// for [`Self::fragment_gap_limit`], which follows the path's round trip
    /// once the reader has set it ([`QuicSource::set_path`]).
    pub(crate) fn new_quic(stream_id: StreamId, total_bytes: u64) -> Self {
        Self {
            quic: Some(Arc::new(QuicSource::default())),
            ..Self::new(stream_id, total_bytes)
        }
    }

    /// The source of a QUIC-fed stream, for its reader to record why it
    /// stopped; `None` for the UDP transport.
    pub(crate) fn quic_source(&self) -> Option<&Arc<QuicSource>> {
        self.quic.as_ref()
    }

    /// Whether the node's buffer budget throttles this stream's QUIC path
    /// now, as a consumer reads it. Tests only.
    #[cfg(test)]
    pub(crate) fn quic_path_throttled(&self) -> bool {
        self.quic.as_ref().is_some_and(|quic| quic.throttled())
    }

    /// Record that the reader of a QUIC-fed stream stopped before the stream
    /// completed, and wake every waiter, forks included. The first reason
    /// stays. No-op on a UDP-fed stream.
    pub(crate) fn end_quic_source(&self, reason: QuicSourceEnd) {
        if let Some(quic) = &self.quic {
            quic.end(reason);
            self.buffer.notifier().notify(usize::MAX);
        }
    }

    /// The longest gap between two fragments a consumer of this stream
    /// should expect before it fails: [`STREAM_INACTIVITY_TIMEOUT`] for the
    /// UDP transport, and [`quic_fragment_gap`] of its path for a QUIC-fed
    /// stream (5 s until the reader has set the path). It follows the path's
    /// round trip as it changes: [`Self::assemble`] reads it at each wait,
    /// while a QUIC pipe and the GET drain window take it once, when they
    /// start.
    pub(crate) fn fragment_gap_limit(&self) -> std::time::Duration {
        self.quic
            .as_ref()
            .map_or(STREAM_INACTIVITY_TIMEOUT, |quic| quic.gap())
    }

    /// Whether a QUIC path fills this stream (one made by `new_quic`), not
    /// the UDP transport.
    pub(crate) fn is_quic_fed(&self) -> bool {
        self.quic.is_some()
    }

    fn from_buffer(stream_id: StreamId, buffer: LockFreeStreamBuffer) -> Self {
        let total_bytes = buffer.total_bytes();
        Self {
            buffer: Arc::new(buffer),
            sync: Arc::new(parking_lot::RwLock::new(SyncState::new())),
            stream_id,
            total_bytes,
            quic: None,
        }
    }

    /// Returns the stream ID.
    #[allow(dead_code)]
    pub(crate) fn stream_id(&self) -> StreamId {
        self.stream_id
    }

    /// Returns the total expected bytes.
    pub fn total_bytes(&self) -> u64 {
        self.total_bytes
    }

    /// How long the stream took to arrive, first fragment to last, once it
    /// has fully arrived (see [`LockFreeStreamBuffer::arrival_span`]).
    pub fn arrival_span(&self) -> Option<std::time::Duration> {
        self.buffer.arrival_span()
    }

    /// Returns true if all fragments have been received.
    pub fn is_complete(&self) -> bool {
        self.buffer.is_complete()
    }

    /// Returns the number of fragments received so far.
    pub fn received_fragments(&self) -> usize {
        self.buffer.inserted_count()
    }

    /// A `Weak` to the fragment buffer: alive while any handle clone is.
    pub(crate) fn buffer_weak(&self) -> std::sync::Weak<LockFreeStreamBuffer> {
        Arc::downgrade(&self.buffer)
    }

    /// Whether this handle's buffer is `buffer`.
    pub(crate) fn shares_buffer(&self, buffer: &std::sync::Weak<LockFreeStreamBuffer>) -> bool {
        std::ptr::eq(Arc::as_ptr(&self.buffer), buffer.as_ptr())
    }

    /// Payload bytes received so far.
    pub fn received_bytes(&self) -> u64 {
        self.buffer.received_bytes()
    }

    /// Test-only accessor for the underlying buffer's `Arc::strong_count`.
    ///
    /// Used by issue #4079's regression test to assert that sweeping
    /// `streaming_handles` actually releases the `Arc<LockFreeStreamBuffer>`
    /// pre-allocation (and isn't just leaving an extra clone alive
    /// somewhere upstream).
    #[cfg(test)]
    pub(crate) fn buffer_strong_count(&self) -> usize {
        Arc::strong_count(&self.buffer)
    }

    /// Returns the total expected number of fragments.
    pub fn total_fragments(&self) -> usize {
        self.buffer.total_fragments()
    }

    /// Creates a new streaming view starting from fragment 1.
    ///
    /// Each call creates an independent stream with its own read position.
    /// Fragments are cloned but remain in the buffer, allowing multiple
    /// consumers to read the same data via `fork()`.
    ///
    /// # Memory Behavior
    ///
    /// All fragments remain in the buffer until the stream is dropped or
    /// explicitly cleared. This means:
    /// - **Pro**: Multiple consumers can read the same data independently
    /// - **Pro**: Safe to use with `fork()` for parallel processing
    /// - **Con**: Memory usage equals full stream size until completion
    ///
    /// # When to Use
    ///
    /// Use `stream()` when:
    /// - Multiple consumers need to read the same data
    /// - You need to fork the stream for parallel processing
    /// - Memory is not a concern for the stream size
    /// - You might need to re-read fragments
    ///
    /// For single-consumer scenarios with large streams, prefer
    /// [`stream_with_reclaim()`](Self::stream_with_reclaim) for better memory efficiency.
    pub fn stream(&self) -> StreamingInboundStream {
        StreamingInboundStream {
            handle: self.clone(),
            next_fragment: 1,
            bytes_read: 0,
            auto_reclaim: false,
            listener: None,
            #[cfg(test)]
            before_rearmed_listener_poll: None,
            #[cfg(test)]
            before_rearm_listen: None,
            #[cfg(test)]
            before_listen: None,
        }
    }

    /// Creates a streaming view with automatic memory reclamation.
    ///
    /// Unlike [`stream()`](Self::stream), this version takes ownership of
    /// fragments as they are read, freeing memory progressively.
    ///
    /// # Memory Behavior
    ///
    /// Each fragment is removed from the buffer immediately after being read:
    /// - **Pro**: Memory usage stays constant regardless of stream size
    /// - **Pro**: Ideal for processing large streams (10MB+) without OOM
    /// - **Con**: Fragments cannot be read again once consumed
    /// - **Con**: Incompatible with `fork()` or multiple consumers
    ///
    /// # When to Use
    ///
    /// Use `stream_with_reclaim()` when:
    /// - Only one consumer will read the stream
    /// - The stream is large and memory is a concern
    /// - Data is processed once and discarded (e.g., forwarding, hashing)
    /// - You don't need `fork()` or parallel consumers
    ///
    /// # Warning
    ///
    /// **Do not use with `fork()` or multiple consumers.** Once a fragment is
    /// read by this stream, it is permanently removed from the buffer. Other
    /// consumers (including forked handles) will wait forever for fragments
    /// that have already been consumed.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Single consumer processing a large file
    /// let mut stream = handle.stream_with_reclaim();
    /// let mut hasher = Sha256::new();
    /// while let Some(chunk) = stream.next().await {
    ///     hasher.update(&chunk?);
    ///     // Memory for this chunk is freed immediately
    /// }
    /// ```
    pub fn stream_with_reclaim(&self) -> StreamingInboundStream {
        StreamingInboundStream {
            handle: self.clone(),
            next_fragment: 1,
            bytes_read: 0,
            auto_reclaim: true,
            listener: None,
            #[cfg(test)]
            before_rearmed_listener_poll: None,
            #[cfg(test)]
            before_rearm_listen: None,
            #[cfg(test)]
            before_listen: None,
        }
    }

    /// Forks this handle, creating an independent consumer.
    ///
    /// The forked handle shares the same underlying buffer but has its own
    /// independent `SyncState` (cancelled flag and wakers). This means:
    /// - Cancelling the original handle does NOT cancel the fork
    /// - Each consumer has its own waker list
    /// - Fragment notifications reach the fork via the buffer's `Event` notifier
    ///
    /// This independence is critical for piped stream forwarding: when the
    /// upstream `PeerConnection` drops and cancels its handles, the pipe task
    /// (which reads from a forked handle) must continue forwarding data that's
    /// already in the shared buffer.
    pub fn fork(&self) -> Self {
        // Preserve the current cancelled state so forking an already-dead
        // stream doesn't resurrect it. Future cancellations on the original
        // won't propagate to the fork (independent SyncState).
        let already_cancelled = self.sync.read().cancelled;
        let mut sync = SyncState::new();
        sync.cancelled = already_cancelled;
        Self {
            buffer: self.buffer.clone(),
            sync: Arc::new(parking_lot::RwLock::new(sync)),
            stream_id: self.stream_id,
            total_bytes: self.total_bytes,
            quic: self.quic.clone(),
        }
    }

    /// Inserts a fragment into the stream buffer.
    ///
    /// This is called by the transport layer when a fragment arrives.
    /// The insert operation is lock-free - only the cancelled check and
    /// waker notification require synchronization.
    ///
    /// # Returns
    ///
    /// * `Ok(true)` - Fragment was inserted successfully
    /// * `Ok(false)` - Fragment was a duplicate (no-op)
    /// * `Err(StreamError)` - Invalid fragment number or stream cancelled
    pub(crate) fn push_fragment(
        &self,
        fragment_number: u32,
        data: Bytes,
    ) -> Result<bool, StreamError> {
        // Quick check if cancelled (read lock only)
        if self.sync.read().cancelled {
            return Err(StreamError::Cancelled);
        }

        // Lock-free insert into buffer
        // The buffer's internal Notify handles async notification
        match self.buffer.insert(fragment_number, data) {
            Ok(inserted) => {
                if inserted {
                    // Wake synchronous waiters (poll_next wakers)
                    self.sync.write().wake_all();
                }
                Ok(inserted)
            }
            Err(e) => Err(StreamError::InvalidFragment {
                message: e.to_string(),
            }),
        }
    }

    /// Whether the stream has been cancelled.
    pub(crate) fn is_cancelled(&self) -> bool {
        self.sync.read().cancelled
    }

    /// Cancels the stream, waking all waiters.
    pub(crate) fn cancel(&self) {
        let mut sync = self.sync.write();
        sync.cancelled = true;
        sync.wake_all();
        drop(sync); // Release lock before notifying

        // Wake async waiters blocked on buffer.notifier().listen()
        self.buffer.notifier().notify(usize::MAX);
    }

    /// Assembles the complete data if all fragments are present.
    ///
    /// This is a convenience method for waiting until the stream is complete
    /// and then getting all data at once.
    pub fn try_assemble(&self) -> Option<Vec<u8>> {
        self.buffer.assemble()
    }

    /// Frees every fragment and returns the stream's charge.
    ///
    /// The connection's `InboundStreamBudget` releases a stream's charge when
    /// its buffer is gone. A consumer that has assembled the stream still
    /// holds that many bytes, so it keeps the emptied buffer, through the
    /// returned [`StreamCharge`], until it is done with them.
    ///
    /// Fragments are shared with clones and forks, which can no longer read
    /// the stream after this.
    pub(crate) fn into_charge(self) -> StreamCharge {
        self.buffer
            .mark_consumed(self.buffer.total_fragments() as u32);
        StreamCharge(self.buffer)
    }

    /// Waits for the stream to complete and returns the assembled data.
    ///
    /// This is useful when you don't need incremental processing.
    /// Uses the buffer's built-in Notify for efficient async waiting.
    ///
    /// It includes an inactivity timeout of [`Self::fragment_gap_limit`]
    /// ([`STREAM_INACTIVITY_TIMEOUT`] on a UDP-fed stream): if no new fragment
    /// arrives within it, returns [`StreamError::InactivityTimeout`]. This
    /// prevents operations from hanging forever when the sending peer's
    /// connection dies mid-transfer. A QUIC-fed stream ([`Self::new_quic`])
    /// also ends as soon as its reader records why it stopped
    /// (`InactivityTimeout` for idle, `BelowMinimumRate` or
    /// `ThrottledBelowRate` below its progress floor, `Cancelled` otherwise).
    ///
    /// A UDP-fed stream the sweep ended below its minimum progress rate
    /// ([`stream_below_floor`]) returns [`StreamError::BelowMinimumRate`].
    /// Each consumer that fails so counts once in `recv_below_min_rate`
    /// (`network_status`); the transport's `EvictedBelowRate` counts the
    /// decision, once per stream.
    pub async fn assemble(&self) -> Result<Vec<u8>, StreamError> {
        self.assemble_inner(|| {}).await
    }

    /// [`Self::assemble`], with `before_wait` run after each check and before
    /// the wait: the window a test injects an arrival into (#5785).
    async fn assemble_inner(&self, mut before_wait: impl FnMut()) -> Result<Vec<u8>, StreamError> {
        loop {
            // Listener FIRST, then the checks (the event_listener pattern, as
            // `poll_next` does): a fragment or a cancel() that lands after a
            // check notifies this listener instead of going unseen until the
            // inactivity timeout (#5785).
            let listener = self.buffer.notifier().listen();

            // A QUIC-fed stream whose reader stopped short gets no more
            // fragments. Checked before `cancelled`, which the reader also
            // sets on its own clones, so the reason (idle or not) reaches
            // clones and forks alike. The reader records an end only when
            // the stream did not complete.
            if let Some(reason) = self.quic.as_ref().and_then(|quic| quic.ended()) {
                if let Some(data) = self.buffer.assemble() {
                    return Ok(data);
                }
                return Err(self.quic_source_ended(reason));
            }

            // The transport ended the stream below its minimum progress rate
            // (`end_below_floor`), which sets the flag before `cancelled`:
            // reading `cancelled` first means a cancel from that end always
            // finds the flag, so the reason reaches clones and forks alike.
            let cancelled = self.sync.read().cancelled;
            if self.buffer.is_below_floor() {
                if let Some(data) = self.buffer.assemble() {
                    return Ok(data);
                }
                return Err(self.below_floor_ended());
            }

            // Check cancelled state
            if cancelled {
                // Aggregate receiver-abort counter (Group B telemetry). Recorded
                // here so BOTH the GET originator and relay receive paths are
                // covered; the GET originator classifies the per-op cause from
                // the returned `StreamError` without re-recording this counter.
                crate::node::network_status::record_stream_recv_abort_cancelled(
                    Some(self.buffer.inserted_count() as u32),
                    Some(self.buffer.total_fragments() as u32),
                );
                return Err(StreamError::Cancelled);
            }

            // Try to assemble from buffer
            if self.buffer.is_complete() {
                if let Some(data) = self.buffer.assemble() {
                    return Ok(data);
                }
                // `is_complete()` (all bytes received, contiguous) and a failed
                // assembly should not coincide; if they do (fragments consumed
                // by a reclaiming reader), keep waiting rather than fail here.
                tracing::debug!(
                    stream_id = %self.stream_id.0,
                    total_bytes = self.total_bytes,
                    received_fragments = self.buffer.inserted_count(),
                    total_fragments = self.buffer.total_fragments(),
                    "Stream marked complete but assembly insufficient, waiting for overflow fragment"
                );
            }

            before_wait();

            // Wait for notification with inactivity timeout: 5 s on UDP, the
            // path's own gap on QUIC, read again each time. Each arriving
            // fragment triggers a notification, so the timeout resets on
            // every fragment. Only fires when the stream is truly stalled. A
            // QUIC reader that stops records why (checked above) and wakes
            // this listener first.
            let gap = self.fragment_gap_limit();
            match tokio::time::timeout(gap, listener).await {
                Ok(()) => { /* fragment arrived or stream cancelled — loop to check */ }
                Err(_) => {
                    // Re-check before declaring timeout. The listener is created
                    // before the checks above, so this is a last check rather than
                    // the fix for a missed notification (#5785).
                    if self.buffer.is_below_floor() && self.buffer.assemble().is_none() {
                        return Err(self.below_floor_ended());
                    }
                    if self.sync.read().cancelled {
                        crate::node::network_status::record_stream_recv_abort_cancelled(
                            Some(self.buffer.inserted_count() as u32),
                            Some(self.buffer.total_fragments() as u32),
                        );
                        return Err(StreamError::Cancelled);
                    }
                    if let Some(data) = self.buffer.assemble() {
                        return Ok(data);
                    }
                    // A QUIC-fed stream whose path the node's own budget is
                    // throttling waits another gap: its reader pauses its
                    // idle timer for the same throttle, and records an end
                    // (waking this listener) if the peer is idle or the
                    // stream reaches its age limit.
                    if self.quic.as_ref().is_some_and(|quic| quic.throttled()) {
                        continue;
                    }
                    tracing::warn!(
                        stream_id = %self.stream_id.0,
                        total_bytes = self.total_bytes,
                        received_fragments = self.buffer.inserted_count(),
                        total_fragments = self.buffer.total_fragments(),
                        timeout_ms = gap.as_millis() as u64,
                        "Stream assembly timed out — no fragments received within inactivity window"
                    );
                    crate::node::network_status::record_stream_recv_abort_inactivity(
                        Some(self.buffer.inserted_count() as u32),
                        Some(self.buffer.total_fragments() as u32),
                    );
                    return Err(StreamError::InactivityTimeout);
                }
            }
        }
    }
}

impl StreamHandle {
    /// Count and report the end of a QUIC-fed stream whose reader stopped
    /// before it completed, as the UDP path's timeout and cancel are counted.
    fn quic_source_ended(&self, reason: QuicSourceEnd) -> StreamError {
        let received = Some(self.buffer.inserted_count() as u32);
        let total = Some(self.buffer.total_fragments() as u32);
        let error = reason.error();
        match error {
            StreamError::InactivityTimeout => {
                tracing::warn!(
                    stream_id = %self.stream_id.0,
                    total_bytes = self.total_bytes,
                    received_fragments = self.buffer.inserted_count(),
                    total_fragments = self.buffer.total_fragments(),
                    "Stream assembly ended: the QUIC path received nothing for its idle limit"
                );
                crate::node::network_status::record_stream_recv_abort_inactivity(received, total);
            }
            StreamError::BelowMinimumRate | StreamError::ThrottledBelowRate => {
                tracing::warn!(
                    stream_id = %self.stream_id.0,
                    total_bytes = self.total_bytes,
                    received_bytes = self.buffer.received_bytes(),
                    "Stream assembly ended: the transport ended it below its minimum progress rate"
                );
                crate::node::network_status::record_stream_recv_abort_below_min_rate(
                    received, total,
                );
            }
            StreamError::Cancelled
            | StreamError::NotFound
            | StreamError::InvalidFragment { .. } => {
                crate::node::network_status::record_stream_recv_abort_cancelled(received, total)
            }
        }
        error
    }
}

impl StreamHandle {
    /// End the stream because it fell below its minimum progress rate
    /// ([`stream_below_floor`]): every clone and fork then reports
    /// [`StreamError::BelowMinimumRate`] once the fragments already here are
    /// read, and no fragment is accepted after it. Called by the UDP
    /// transport's sweep; a QUIC-fed stream's reader records
    /// [`QuicSourceEnd::BelowMinimumRate`] instead.
    pub(crate) fn end_below_floor(&self) {
        self.buffer.mark_below_floor();
        self.cancel();
    }

    /// Count and report the end of a stream the transport ended below its
    /// minimum progress rate.
    fn below_floor_ended(&self) -> StreamError {
        let received = Some(self.buffer.inserted_count() as u32);
        let total = Some(self.buffer.total_fragments() as u32);
        tracing::warn!(
            stream_id = %self.stream_id.0,
            total_bytes = self.total_bytes,
            received_bytes = self.buffer.received_bytes(),
            "Stream assembly ended: the stream fell below its minimum progress rate"
        );
        crate::node::network_status::record_stream_recv_abort_below_min_rate(received, total);
        StreamError::BelowMinimumRate
    }
}

impl std::fmt::Debug for StreamHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamHandle")
            .field("stream_id", &self.stream_id)
            .field("total_bytes", &self.total_bytes)
            .field("received", &self.buffer.inserted_count())
            .field("total_fragments", &self.buffer.total_fragments())
            .field("complete", &self.buffer.is_complete())
            .field("cancelled", &self.sync.read().cancelled)
            .finish()
    }
}

/// A `futures::Stream` that yields contiguous fragments as they become available.
///
/// This stream yields `Bytes` chunks in order, waiting for out-of-order
/// fragments to arrive before yielding subsequent chunks.
///
/// # Memory Behavior
///
/// By default (`auto_reclaim = false`), fragments are cloned but remain in the buffer,
/// allowing multiple consumers to read the same data via `fork()`.
///
/// With `auto_reclaim = true`, fragments are taken from the buffer after reading,
/// freeing memory progressively. This is ideal for single-consumer scenarios with
/// large streams.
pub struct StreamingInboundStream {
    /// Handle to the shared stream state.
    handle: StreamHandle,
    /// Next fragment index to yield (1-indexed).
    next_fragment: u32,
    /// Total bytes read so far.
    bytes_read: u64,
    /// If true, fragments are taken (removed) from the buffer after reading.
    /// This enables progressive memory reclamation for single-consumer scenarios.
    auto_reclaim: bool,
    /// Listener for buffer data_available notifications.
    /// Created when poll_next returns Pending, consumed when notified.
    /// Uses the buffer's `event_listener::Event` which is fired by every
    /// `buffer.insert()` — independent of which handle called `push_fragment`.
    listener: Option<Pin<Box<EventListener>>>,
    /// Inject an arrival after the re-armed listener's buffer check, before its poll.
    #[cfg(test)]
    before_rearmed_listener_poll: Option<Box<dyn FnOnce() + Send + Sync>>,
    /// Inject an event after the re-arm loop's cancellation check, before its
    /// fresh listener is created (#5785).
    #[cfg(test)]
    before_rearm_listen: Option<Box<dyn FnOnce() + Send + Sync>>,
    /// Inject an event after the first-poll checks, before the listener is
    /// created (#5785).
    #[cfg(test)]
    before_listen: Option<Box<dyn FnOnce() + Send + Sync>>,
}

impl StreamingInboundStream {
    /// Returns the next fragment number that will be yielded.
    #[allow(dead_code)]
    pub fn next_fragment_number(&self) -> u32 {
        self.next_fragment
    }

    /// Returns the total bytes read so far.
    #[allow(dead_code)]
    pub fn bytes_read(&self) -> u64 {
        self.bytes_read
    }

    /// Returns the stream ID.
    #[allow(dead_code)]
    pub(crate) fn stream_id(&self) -> StreamId {
        self.handle.stream_id
    }

    /// Returns whether auto-reclaim is enabled.
    #[allow(dead_code)]
    pub fn is_auto_reclaim(&self) -> bool {
        self.auto_reclaim
    }

    /// Whether the stream has ended: every advertised byte has been yielded
    /// and slot `next_idx` is empty. See the comment where `poll_next` first
    /// checks it.
    ///
    /// Since `is_complete()` is measured in bytes, the `bytes_read` check is
    /// defence in depth: it keeps this exit tied to what THIS reader yielded,
    /// not only to what the buffer received.
    fn reached_end(&self, next_idx: u32) -> bool {
        self.bytes_read >= self.handle.buffer.total_bytes()
            && self.handle.buffer.is_complete()
            && !self.handle.buffer.has_fragment(next_idx)
    }

    /// The checks that must follow every `listen()` (the event_listener
    /// pattern): cancellation, the next fragment, and the end of the stream.
    /// Any of the three can become true between a check made before
    /// `listen()` and the `listen()` itself, and that change notifies no
    /// listener, so skipping one leaves the poll `Pending` with no wake
    /// (#5785). The end of the stream is the easy one to miss: `insert()`
    /// makes the slot readable before it advances the contiguous frontier
    /// that `is_complete()` reads, so a consumer can yield the last fragment
    /// and then see `is_complete()` still false.
    ///
    /// Returns the poll result when one applies, with the listener cleared.
    #[allow(clippy::type_complexity)]
    fn recheck(&mut self, next_idx: u32) -> Option<Poll<Option<Result<Bytes, StreamError>>>> {
        // Ended below its minimum progress rate: as for a QUIC source end
        // below, the fragments already here are still read first.
        if self.handle.buffer.is_below_floor() {
            if let Some(data) = self.try_get_fragment(next_idx) {
                self.listener = None;
                self.next_fragment = next_idx + 1;
                self.bytes_read += data.len() as u64;
                return Some(Poll::Ready(Some(Ok(data))));
            }
            if self.reached_end(next_idx) {
                self.listener = None;
                return Some(Poll::Ready(None));
            }
            self.listener = None;
            return Some(Poll::Ready(Some(Err(StreamError::BelowMinimumRate))));
        }
        if self.handle.sync.read().cancelled {
            self.listener = None;
            return Some(Poll::Ready(Some(Err(StreamError::Cancelled))));
        }
        if let Some(data) = self.try_get_fragment(next_idx) {
            self.listener = None;
            self.next_fragment = next_idx + 1;
            self.bytes_read += data.len() as u64;
            return Some(Poll::Ready(Some(Ok(data))));
        }
        if self.reached_end(next_idx) {
            self.listener = None;
            return Some(Poll::Ready(None));
        }
        // A QUIC-fed stream whose reader stopped short gets no more
        // fragments: end with the reason once the ones already here are read
        // (forks included, which do not see the reader's cancel).
        if let Some(reason) = self.handle.quic.as_ref().and_then(|quic| quic.ended()) {
            self.listener = None;
            return Some(Poll::Ready(Some(Err(reason.error()))));
        }
        None
    }

    /// Tries to get the next fragment, either taking or cloning based on auto_reclaim.
    fn try_get_fragment(&self, idx: u32) -> Option<Bytes> {
        if self.auto_reclaim {
            // Take ownership and clear the slot
            self.handle.buffer.take(idx)
        } else {
            // Clone, leaving the fragment in place for other consumers
            self.handle.buffer.get(idx)
        }
    }
}

impl Stream for StreamingInboundStream {
    type Item = Result<Bytes, StreamError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let next_idx = self.next_fragment;

        // Check cancelled state (per-handle, independent for forks). A
        // stream the transport ended below its minimum progress rate is also
        // cancelled; `recheck` reports that reason, after the fragments
        // already here. The flag is set before the cancel, so it is read
        // second.
        if self.handle.sync.read().cancelled && !self.handle.buffer.is_below_floor() {
            return Poll::Ready(Some(Err(StreamError::Cancelled)));
        }

        // Lock-free access to buffer
        let total_fragments = self.handle.buffer.total_fragments() as u32;

        // Every fragment slot has been read. That is the end only if every
        // declared byte was read too: a sender that filled the slots with
        // short payloads leaves the stream short, and ending cleanly here
        // would report a truncated stream as complete (#5445). Fail the
        // stream instead. (`assemble()` never completes such a stream
        // either: it waits for the missing bytes and ends in
        // `InactivityTimeout`.)
        if next_idx > total_fragments {
            let declared = self.handle.buffer.total_bytes();
            if self.bytes_read < declared {
                return Poll::Ready(Some(Err(StreamError::InvalidFragment {
                    message: format!(
                        "stream ended after {} of its {declared} declared bytes",
                        self.bytes_read
                    ),
                })));
            }
            return Poll::Ready(None); // Stream complete
        }

        // If every advertised byte has been yielded and this fragment slot is
        // empty, we're done. The overflow slot (allocated for potential metadata
        // overhead in fragment #1) may not be used when fragment #1 has full
        // payload capacity, so it can stay empty forever.
        //
        // The stream ends on the byte count, never on a fragment count: when
        // the sender embeds metadata in fragment #1 (fix #2757) it emits
        // `base + 1` fragments, so a count of `base` fires one fragment EARLY.
        // Ending on a fragment count truncates the stream: `pipe_stream` (the relay forwarding path, see
        // `outbound_stream.rs`) stops forwarding short of the
        // `total_length_bytes` it advertised, and the downstream peer waits in
        // `assemble()` for a fragment that will never be sent until its
        // inactivity timeout fires.
        //
        // The byte count is the discriminator, exactly as in `assemble()` (which
        // keeps waiting when `is_complete()` is true but the assembled length is
        // short). They consume the same buffer and must reach the same
        // conclusion about when a stream has ended.
        //
        // Both exits end on the byte count: the `next_idx > total_fragments`
        // exit above returns an error when the slots ran out before the
        // bytes did (#5445), so neither can report a truncated stream as
        // complete.
        if self.reached_end(next_idx) {
            return Poll::Ready(None);
        }

        // Try to get the next fragment (fast path)
        if let Some(data) = self.try_get_fragment(next_idx) {
            self.listener = None;
            self.next_fragment = next_idx + 1;
            self.bytes_read += data.len() as u64;
            return Poll::Ready(Some(Ok(data)));
        }

        // Fragment not yet available.
        //
        // Following the event_listener pattern: create the listener BEFORE
        // re-checking the condition. This prevents a TOCTOU race where a
        // notification fires between the check and listener creation.
        //
        // We use the buffer's `data_available` Event (fired by every
        // buffer.insert()) as the primary notification mechanism. This works
        // for both original and forked handles since buffer.insert() fires
        // regardless of which handle called push_fragment().
        //
        // cancel() also fires buffer.notifier().notify(), so the listener
        // covers both data arrival and cancellation.
        if self.listener.is_none() {
            #[cfg(test)]
            if let Some(hook) = self.before_listen.take() {
                hook();
            }
            self.listener = Some(Box::pin(self.handle.buffer.notifier().listen()));
        }

        // Re-check after listener creation (the event_listener pattern):
        // a cancel, a fragment, or the end of the stream that landed between
        // the checks above and listen() is caught here instead of being
        // missed.
        if let Some(ready) = self.recheck(next_idx) {
            return ready;
        }

        // Poll the listener. The listener is guaranteed to be Some here
        // (set above), but we use if-let to satisfy the no-unwrap rule.
        if let Some(listener) = self.listener.as_mut() {
            match listener.as_mut().poll(cx) {
                Poll::Ready(()) => loop {
                    // Notified — clear listener and re-check buffer inline
                    // (avoids wake_by_ref spin-loop).
                    self.listener = None;
                    // Not required for correctness: every condition only goes
                    // from false to true, so the recheck after the fresh
                    // listen() below catches anything this one would. It saves
                    // arming a listener. The one below is the one that must
                    // stay.
                    if let Some(ready) = self.recheck(next_idx) {
                        return ready;
                    }
                    // Spurious notification. Create a fresh listener,
                    // re-check, and register waker.
                    #[cfg(test)]
                    if let Some(hook) = self.before_rearm_listen.take() {
                        hook();
                    }
                    self.listener = Some(Box::pin(self.handle.buffer.notifier().listen()));
                    // Listener first, then every condition (#5785): a change
                    // between the checks at the top of this loop and listen()
                    // notified no one, so the fresh listener never fires for
                    // it. Checked here, it is seen.
                    if let Some(ready) = self.recheck(next_idx) {
                        return ready;
                    }
                    #[cfg(test)]
                    if let Some(hook) = self.before_rearmed_listener_poll.take() {
                        hook();
                    }
                    if let Some(new_listener) = self.listener.as_mut() {
                        match new_listener.as_mut().poll(cx) {
                            // Notification can arrive after the re-check but
                            // before this first poll, without waking our task.
                            // Consume it by looping to re-check, never by
                            // returning Pending with no registered listener.
                            Poll::Ready(()) => {}
                            Poll::Pending => return Poll::Pending,
                        }
                    }
                },
                Poll::Pending => Poll::Pending,
            }
        } else {
            Poll::Pending
        }
    }
}

/// Global registry for managing active inbound streams.
///
/// The registry provides the handoff point between the transport layer
/// (which receives fragments) and the operations layer (which consumes them).
///
/// Uses `DashMap` for lock-free concurrent access, avoiding the global
/// bottleneck of `tokio::sync::RwLock<HashMap>`.
pub struct StreamRegistry {
    /// Active streams indexed by stream ID.
    /// Uses DashMap for lock-free concurrent access.
    streams: DashMap<StreamId, StreamHandle>,
}

impl StreamRegistry {
    /// Creates a new stream registry.
    pub fn new() -> Self {
        Self {
            streams: crate::util::compact_dashmap_with_shards(crate::util::PER_CONN_DASHMAP_SHARDS),
        }
    }

    /// Registers a new stream with the given ID and expected size.
    ///
    /// Returns a handle for pushing fragments to the stream.
    ///
    /// If a stream with this ID already exists, returns the existing handle.
    pub(crate) fn register(&self, stream_id: StreamId, total_bytes: u64) -> StreamHandle {
        // Use entry API to avoid race conditions
        self.streams
            .entry(stream_id)
            .or_insert_with(|| StreamHandle::new(stream_id, total_bytes))
            .clone()
    }

    /// Gets a handle to an existing stream.
    ///
    /// Returns `None` if the stream doesn't exist.
    #[allow(dead_code)]
    pub(crate) fn get(&self, stream_id: StreamId) -> Option<StreamHandle> {
        self.streams.get(&stream_id).map(|r| r.clone())
    }

    /// Removes a stream from the registry.
    ///
    /// This should be called when a stream is complete or cancelled
    /// to prevent memory leaks.
    #[allow(dead_code)]
    pub(crate) fn remove(&self, stream_id: StreamId) -> Option<StreamHandle> {
        self.streams.remove(&stream_id).map(|(_, h)| h)
    }

    /// Returns the number of active streams.
    pub fn stream_count(&self) -> usize {
        self.streams.len()
    }

    /// Cancels all streams and clears the registry.
    ///
    /// This prevents memory leaks by removing all entries after cancellation.
    pub fn cancel_all(&self) {
        // Cancel all streams first
        for entry in self.streams.iter() {
            entry.value().cancel();
        }
        // Clear the registry to prevent memory leaks
        self.streams.clear();
    }
}

impl Default for StreamRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::GlobalExecutor;
    use futures::StreamExt;

    fn make_stream_id() -> StreamId {
        StreamId::next_transport_internal()
    }

    #[test]
    fn declared_stream_length_bounds() {
        assert_eq!(
            check_declared_stream_length(0),
            Err(StreamLengthRejection::Empty)
        );
        assert_eq!(check_declared_stream_length(1), Ok(()));
        assert_eq!(check_declared_stream_length(MAX_STREAM_TOTAL_BYTES), Ok(()));
        assert_eq!(
            check_declared_stream_length(MAX_STREAM_TOTAL_BYTES + 1),
            Err(StreamLengthRejection::TooLarge)
        );
        assert_eq!(
            check_declared_stream_length(u64::MAX),
            Err(StreamLengthRejection::TooLarge)
        );
    }

    /// The cap must admit the largest legitimate message: a GET response
    /// carrying a contract's code (bounded only by the client API message
    /// limit) together with a state at the state maximum. If either limit is
    /// raised without this following, legitimate transfers start failing.
    #[test]
    fn stream_cap_admits_code_plus_state() {
        let largest_legitimate = (crate::wasm_runtime::MAX_STATE_SIZE
            + crate::client_events::WEBSOCKET_MAX_MESSAGE_SIZE)
            as u64;
        assert!(MAX_STREAM_TOTAL_BYTES > largest_legitimate);
        // And it is a real bound: well short of what a u32 length, let alone a
        // u64 one, could ask for.
        assert!(MAX_STREAM_TOTAL_BYTES < u64::from(u32::MAX));
        const { assert!(MAX_INBOUND_STREAM_BYTES_PER_CONNECTION > MAX_STREAM_TOTAL_BYTES) };
    }

    #[derive(Default)]
    struct CountingWaker(std::sync::atomic::AtomicUsize);

    impl std::task::Wake for CountingWaker {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    /// Drive the second-listener race without threads, timers, or an executor.
    fn check_rearmed_listener_arrival(final_fragment: bool, auto_reclaim: bool) {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;
        use std::sync::atomic::Ordering;

        let fragment_count = if final_fragment { 2 } else { 3 };
        let handle = StreamHandle::new(
            make_stream_id(),
            (FRAGMENT_PAYLOAD_SIZE * fragment_count) as u64,
        );
        let fork = handle.fork();
        let mut stream = if auto_reclaim {
            fork.stream_with_reclaim()
        } else {
            fork.stream()
        };
        let counter = Arc::new(CountingWaker::default());
        let waker = Waker::from(counter.clone());
        let mut cx = Context::from_waker(&waker);
        let first = Bytes::from(vec![1; FRAGMENT_PAYLOAD_SIZE]);
        handle.push_fragment(1, first.clone()).unwrap();
        assert_eq!(
            Pin::new(&mut stream).poll_next(&mut cx),
            Poll::Ready(Some(Ok(first)))
        );
        assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), Poll::Pending);

        // Wake the old listener without supplying the missing fragment #2.
        if final_fragment {
            // Cancellation of a different fork shares the buffer notification,
            // but must not cancel this consumer (nor its producer).
            handle.fork().cancel();
        } else {
            handle
                .push_fragment(3, Bytes::from(vec![3; FRAGMENT_PAYLOAD_SIZE]))
                .unwrap();
        }
        assert!(counter.0.swap(0, Ordering::SeqCst) > 0);

        let expected = Bytes::from(vec![2; FRAGMENT_PAYLOAD_SIZE]);
        let arriving = expected.clone();
        let producer = handle.clone();
        stream.before_rearmed_listener_poll = Some(Box::new(move || {
            assert!(producer.push_fragment(2, arriving).unwrap());
        }));

        let result = Pin::new(&mut stream).poll_next(&mut cx);
        assert!(
            stream.before_rearmed_listener_poll.is_none(),
            "race hook did not run"
        );
        assert!(
            result.is_ready() || counter.0.load(Ordering::SeqCst) > 0,
            "fragment #2 is buffered, but poll_next returned Pending without a wake; listener present: {}",
            stream.listener.is_some()
        );
        let result = if result.is_pending() {
            Pin::new(&mut stream).poll_next(&mut cx)
        } else {
            result
        };
        assert_eq!(result, Poll::Ready(Some(Ok(expected))));
        assert_eq!(stream.bytes_read(), (2 * FRAGMENT_PAYLOAD_SIZE) as u64);
        if !final_fragment {
            assert_eq!(
                Pin::new(&mut stream).poll_next(&mut cx),
                Poll::Ready(Some(Ok(Bytes::from(vec![3; FRAGMENT_PAYLOAD_SIZE]))))
            );
        }
        assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), Poll::Ready(None));
    }

    #[test]
    fn test_rearmed_listener_next_fragment_arrival() {
        for auto_reclaim in [false, true] {
            check_rearmed_listener_arrival(false, auto_reclaim);
        }
    }

    #[test]
    fn test_rearmed_listener_final_fragment_arrival() {
        for auto_reclaim in [false, true] {
            check_rearmed_listener_arrival(true, auto_reclaim);
        }
    }

    /// A sender that fills every fragment slot with short payloads leaves
    /// the stream short of its declared total. Reading it must end in an
    /// error, not a clean end that looks like a complete stream (#5445).
    #[tokio::test]
    async fn stream_filled_short_ends_in_an_error_not_a_clean_end() {
        use futures::StreamExt;
        let total = 2 * super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;
        let handle = StreamHandle::new(make_stream_id(), total as u64);
        let slots = handle.total_fragments();
        for n in 1..=slots {
            handle
                .push_fragment(n as u32, Bytes::from(vec![n as u8; 100]))
                .unwrap();
        }
        let items: Vec<_> = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            handle.stream().take(slots + 2).collect::<Vec<_>>(),
        )
        .await
        .expect("the stream ends");
        let read: usize = items
            .iter()
            .filter_map(|i| i.as_ref().ok())
            .map(|b| b.len())
            .sum();
        assert!(read < total, "premise: the stream is short");
        assert!(
            items.iter().any(|i| i.is_err()),
            "a short stream must end in an error, got {} chunks and a clean end",
            items.len()
        );
    }

    #[test]
    fn test_rearmed_listener_spurious_notification_registers_waker() {
        use std::sync::atomic::Ordering;

        let handle = StreamHandle::new(make_stream_id(), 1);
        let mut stream = handle.stream();
        let counter = Arc::new(CountingWaker::default());
        let waker = Waker::from(counter.clone());
        let mut cx = Context::from_waker(&waker);
        assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), Poll::Pending);
        handle.fork().cancel();
        assert!(counter.0.swap(0, Ordering::SeqCst) > 0);

        let unrelated = handle.fork();
        stream.before_rearmed_listener_poll = Some(Box::new(move || unrelated.cancel()));
        assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), Poll::Pending);
        assert!(stream.before_rearmed_listener_poll.is_none());
        assert_eq!(counter.0.load(Ordering::SeqCst), 0);
        assert!(stream.listener.is_some());

        // After two unrelated notifications, Pending must retain a live waker.
        let data = Bytes::from_static(b"x");
        handle.push_fragment(1, data.clone()).unwrap();
        assert!(counter.0.load(Ordering::SeqCst) > 0);
        assert_eq!(
            Pin::new(&mut stream).poll_next(&mut cx),
            Poll::Ready(Some(Ok(data)))
        );
    }

    #[test]
    fn test_rearmed_listener_cancellation_is_observed() {
        let handle = StreamHandle::new(make_stream_id(), 1);
        let mut stream = handle.stream();
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), Poll::Pending);
        handle.fork().cancel();

        stream.before_rearmed_listener_poll = Some(Box::new(move || handle.cancel()));
        assert_eq!(
            Pin::new(&mut stream).poll_next(&mut cx),
            Poll::Ready(Some(Err(StreamError::Cancelled)))
        );
        assert!(stream.before_rearmed_listener_poll.is_none());
    }

    /// #5785: a cancel() between the re-arm loop's cancellation check and its
    /// fresh listener must still be observed, not left Pending with no wake.
    #[test]
    fn test_rearm_cancellation_before_listen_is_observed() {
        let handle = StreamHandle::new(make_stream_id(), 1);
        let mut stream = handle.stream();
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), Poll::Pending);
        // Wake the listener without data or cancelling this consumer.
        handle.fork().cancel();

        stream.before_rearm_listen = Some(Box::new(move || handle.cancel()));
        assert_eq!(
            Pin::new(&mut stream).poll_next(&mut cx),
            Poll::Ready(Some(Err(StreamError::Cancelled)))
        );
        assert!(
            stream.before_rearm_listen.is_none(),
            "race hook did not run"
        );
    }

    /// #5785: the final fragment arriving after `assemble()`'s checks and
    /// before its wait is picked up at once, not after the inactivity timeout.
    #[tokio::test(start_paused = true)]
    async fn test_assemble_final_fragment_in_check_window() {
        let handle = StreamHandle::new(make_stream_id(), 1);
        let producer = handle.clone();
        let mut pending = Some(Bytes::from_static(b"x"));
        let started = tokio::time::Instant::now();
        let data = handle
            .assemble_inner(|| {
                if let Some(last) = pending.take() {
                    producer.push_fragment(1, last).unwrap();
                }
            })
            .await
            .expect("assembles");
        assert_eq!(data, b"x".to_vec());
        assert!(
            started.elapsed() < STREAM_INACTIVITY_TIMEOUT,
            "the fragment waited out the inactivity timeout ({:?})",
            started.elapsed()
        );
    }

    /// #5785: a cancel() in the same window ends `assemble()` at once.
    #[tokio::test(start_paused = true)]
    async fn test_assemble_cancel_in_check_window() {
        let handle = StreamHandle::new(make_stream_id(), 2);
        let canceller = handle.clone();
        let mut once = true;
        let started = tokio::time::Instant::now();
        let out = handle
            .assemble_inner(|| {
                if std::mem::take(&mut once) {
                    canceller.cancel();
                }
            })
            .await;
        assert!(matches!(out, Err(StreamError::Cancelled)), "{out:?}");
        assert!(
            started.elapsed() < STREAM_INACTIVITY_TIMEOUT,
            "the cancel waited out the inactivity timeout ({:?})",
            started.elapsed()
        );
    }

    /// #5785, end of stream: `insert()` makes the last fragment readable
    /// before it advances the frontier `is_complete()` reads, then notifies.
    /// A consumer that yields the fragment in that gap sees the stream as not
    /// yet ended and waits. Returns a stream that has yielded fragment 1 of a
    /// 1-fragment stream whose frontier has not advanced.
    fn stream_past_last_fragment_before_frontier() -> (StreamHandle, StreamingInboundStream) {
        let handle = StreamHandle::new(make_stream_id(), 1);
        let mut stream = handle.stream();
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        handle
            .buffer
            .store_slot_for_test(1, Bytes::from_static(b"x"));
        assert_eq!(
            Pin::new(&mut stream).poll_next(&mut cx),
            Poll::Ready(Some(Ok(Bytes::from_static(b"x"))))
        );
        assert!(!handle.buffer.is_complete(), "frontier must lag the slot");
        (handle, stream)
    }

    /// The frontier advances and notifies after the re-arm loop's checks and
    /// before its fresh listener is polled: that poll is Ready, and the loop's
    /// next pass must end the stream instead of arming another listener that
    /// nothing will ever notify.
    #[test]
    fn test_end_of_stream_notified_before_listener_poll_is_observed() {
        let (handle, mut stream) = stream_past_last_fragment_before_frontier();
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), Poll::Pending);
        // Wake the listener without data or cancelling this consumer: a fork
        // has its own cancellation state but shares the buffer's notifier.
        handle.fork().cancel();
        let finisher = handle.clone();
        stream.before_rearmed_listener_poll =
            Some(Box::new(move || finisher.buffer.finish_insert_for_test()));
        assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), Poll::Ready(None));
        assert!(
            stream.before_rearmed_listener_poll.is_none(),
            "race hook did not run"
        );
    }

    /// The frontier advances and notifies between the first-poll checks and
    /// listen(): the check after listen() must end the stream.
    #[test]
    fn test_end_of_stream_before_listen_is_observed() {
        let (handle, mut stream) = stream_past_last_fragment_before_frontier();
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        let finisher = handle.clone();
        stream.before_listen = Some(Box::new(move || finisher.buffer.finish_insert_for_test()));
        assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), Poll::Ready(None));
        assert!(stream.before_listen.is_none(), "race hook did not run");
    }

    /// The same, between the re-arm loop's checks and its fresh listen().
    #[test]
    fn test_end_of_stream_before_rearm_listen_is_observed() {
        let (handle, mut stream) = stream_past_last_fragment_before_frontier();
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), Poll::Pending);
        // Wake the listener without data or cancelling this consumer: a fork
        // has its own cancellation state but shares the buffer's notifier.
        handle.fork().cancel();
        let finisher = handle.clone();
        stream.before_rearm_listen =
            Some(Box::new(move || finisher.buffer.finish_insert_for_test()));
        assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), Poll::Ready(None));
        assert!(
            stream.before_rearm_listen.is_none(),
            "race hook did not run"
        );
    }

    /// #5785: a cancel() between the first-poll checks and listen() is seen
    /// by the check after listen().
    #[test]
    fn test_cancellation_before_listen_is_observed() {
        let handle = StreamHandle::new(make_stream_id(), 1);
        let mut stream = handle.stream();
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        let canceller = handle.clone();
        stream.before_listen = Some(Box::new(move || canceller.cancel()));
        assert_eq!(
            Pin::new(&mut stream).poll_next(&mut cx),
            Poll::Ready(Some(Err(StreamError::Cancelled)))
        );
        assert!(stream.before_listen.is_none(), "race hook did not run");
    }

    /// #5785: a fragment inserted between the re-arm loop's checks and its
    /// fresh listen() is yielded by the check after listen().
    #[test]
    fn test_rearm_fragment_before_listen_is_observed() {
        let handle = StreamHandle::new(make_stream_id(), 1);
        let mut stream = handle.stream();
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), Poll::Pending);
        // Wake the listener without data or cancelling this consumer.
        handle.fork().cancel();
        let producer = handle.clone();
        stream.before_rearm_listen = Some(Box::new(move || {
            producer.push_fragment(1, Bytes::from_static(b"x")).unwrap();
        }));
        assert_eq!(
            Pin::new(&mut stream).poll_next(&mut cx),
            Poll::Ready(Some(Ok(Bytes::from_static(b"x"))))
        );
        assert!(
            stream.before_rearm_listen.is_none(),
            "race hook did not run"
        );
    }

    #[test]
    fn test_stream_handle_creation() {
        let id = make_stream_id();
        let handle = StreamHandle::new(id, 1000);

        assert_eq!(handle.stream_id(), id);
        assert_eq!(handle.total_bytes(), 1000);
        assert!(!handle.is_complete());
    }

    #[test]
    fn test_stream_handle_push_fragment() {
        let handle = StreamHandle::new(make_stream_id(), 100);

        let result = handle.push_fragment(1, Bytes::from_static(b"hello"));
        assert!(result.is_ok());
        assert!(result.unwrap()); // First insert succeeds

        // Duplicate is no-op
        let result = handle.push_fragment(1, Bytes::from_static(b"world"));
        assert!(result.is_ok());
        assert!(!result.unwrap()); // Duplicate returns false
    }

    #[test]
    fn test_stream_handle_invalid_fragment() {
        let handle = StreamHandle::new(make_stream_id(), 100);

        // Index 0 is invalid
        let result = handle.push_fragment(0, Bytes::from_static(b"hello"));
        assert!(matches!(result, Err(StreamError::InvalidFragment { .. })));

        // Index 3 is out of bounds (total_fragments=2: 1 base + 1 overflow)
        let result = handle.push_fragment(3, Bytes::from_static(b"hello"));
        assert!(matches!(result, Err(StreamError::InvalidFragment { .. })));
    }

    #[test]
    fn test_stream_handle_cancel() {
        let handle = StreamHandle::new(make_stream_id(), 100);

        handle.cancel();

        // Pushing after cancel should fail
        let result = handle.push_fragment(1, Bytes::from_static(b"hello"));
        assert!(matches!(result, Err(StreamError::Cancelled)));
    }

    #[test]
    fn test_stream_handle_fork() {
        let handle = StreamHandle::new(make_stream_id(), 5);
        handle
            .push_fragment(1, Bytes::from_static(b"hello"))
            .unwrap();

        let forked = handle.fork();

        // Both handles see the same data
        assert!(handle.is_complete());
        assert!(forked.is_complete());
        assert_eq!(handle.try_assemble(), forked.try_assemble());
    }

    #[test]
    fn test_fork_independent_cancellation() {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;

        // Use exact fragment size so one fragment completes the stream
        let total = FRAGMENT_PAYLOAD_SIZE as u64;
        let data = vec![42u8; FRAGMENT_PAYLOAD_SIZE];
        let handle = StreamHandle::new(make_stream_id(), total);
        handle.push_fragment(1, Bytes::from(data.clone())).unwrap();

        let forked = handle.fork();

        // Cancel the original — simulates PeerConnection::Drop
        handle.cancel();

        // Original is cancelled
        assert!(handle.sync.read().cancelled);
        assert!(matches!(
            handle.push_fragment(1, Bytes::from(vec![0u8; 10])),
            Err(StreamError::Cancelled)
        ));

        // Fork is NOT cancelled — pipe task can continue reading
        assert!(!forked.sync.read().cancelled);

        // Fork can still read data from the shared buffer
        assert!(forked.is_complete());
        assert_eq!(forked.try_assemble(), Some(data));
    }

    #[tokio::test]
    async fn test_fork_stream_reads_after_original_cancel() {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;

        let total = (FRAGMENT_PAYLOAD_SIZE * 2) as u64;
        let handle = StreamHandle::new(make_stream_id(), total);

        // Push both fragments via the original handle
        handle
            .push_fragment(1, Bytes::from(vec![1u8; FRAGMENT_PAYLOAD_SIZE]))
            .unwrap();
        handle
            .push_fragment(2, Bytes::from(vec![2u8; FRAGMENT_PAYLOAD_SIZE]))
            .unwrap();

        // Fork and create a stream from it
        let forked = handle.fork();
        let mut stream = forked.stream();

        // Cancel the original (simulates PeerConnection drop)
        handle.cancel();

        // The forked stream should still be able to read all fragments
        let chunk1 = stream.next().await;
        assert!(chunk1.is_some());
        assert_eq!(chunk1.unwrap().unwrap().len(), FRAGMENT_PAYLOAD_SIZE);

        let chunk2 = stream.next().await;
        assert!(chunk2.is_some());
        assert_eq!(chunk2.unwrap().unwrap().len(), FRAGMENT_PAYLOAD_SIZE);

        // Stream complete
        let chunk3 = stream.next().await;
        assert!(chunk3.is_none());
    }

    #[tokio::test]
    async fn test_fork_incremental_wakeup() {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;

        let total = (FRAGMENT_PAYLOAD_SIZE * 3) as u64;
        let handle = StreamHandle::new(make_stream_id(), total);

        // Push only fragment #1
        handle
            .push_fragment(1, Bytes::from(vec![1u8; FRAGMENT_PAYLOAD_SIZE]))
            .unwrap();

        // Fork and start reading
        let forked = handle.fork();
        let mut stream = forked.stream();

        // Read fragment #1 (available immediately)
        let chunk1 = stream.next().await;
        assert!(chunk1.is_some());
        assert_eq!(chunk1.unwrap().unwrap(), vec![1u8; FRAGMENT_PAYLOAD_SIZE]);

        // Fragment #2 arrives later via the ORIGINAL handle's push_fragment.
        // The forked stream must wake up via the buffer's EventListener
        // (not via SyncState wakers, which are on the fork's independent sync).
        let handle_clone = handle.clone();
        tokio::spawn(async move {
            tokio::task::yield_now().await;
            handle_clone
                .push_fragment(2, Bytes::from(vec![2u8; FRAGMENT_PAYLOAD_SIZE]))
                .unwrap();
        });

        // The forked stream should receive fragment #2 via EventListener
        let chunk2 = tokio::time::timeout(std::time::Duration::from_secs(5), stream.next()).await;
        assert!(
            chunk2.is_ok(),
            "fork should wake up when fragment arrives via original handle"
        );
        let chunk2 = chunk2.unwrap();
        assert!(chunk2.is_some());
        assert_eq!(chunk2.unwrap().unwrap(), vec![2u8; FRAGMENT_PAYLOAD_SIZE]);

        // Push fragment #3 and verify
        handle
            .push_fragment(3, Bytes::from(vec![3u8; FRAGMENT_PAYLOAD_SIZE]))
            .unwrap();
        let chunk3 = stream.next().await;
        assert!(chunk3.is_some());
        assert_eq!(chunk3.unwrap().unwrap(), vec![3u8; FRAGMENT_PAYLOAD_SIZE]);

        // Stream complete
        let end = stream.next().await;
        assert!(end.is_none());
    }

    #[tokio::test]
    async fn test_streaming_inbound_stream_basic() {
        // The advertised total must equal the bytes actually pushed. This said
        // 15 while pushing 5, which no sender ever does -- `send_stream` sets
        // `total_length_bytes` from `stream_to_send.len()` and `pipe_stream`
        // forwards `inbound_handle.total_bytes()`, so both are exact. The
        // inconsistency was invisible while `poll_next` ended a stream on
        // `is_complete()` alone, and it is worth noting that `assemble()`
        // already rejected this same buffer (its length check fails at 5 of
        // 15 bytes): the two paths disagreed, which is the defect the
        // `bytes_read >= total_bytes()` conjunct fixes.
        let payload = Bytes::from_static(b"hello");
        let handle = StreamHandle::new(make_stream_id(), payload.len() as u64);

        handle.push_fragment(1, payload.clone()).unwrap();

        let mut stream = handle.stream();
        let chunk = stream.next().await;
        assert!(chunk.is_some());
        assert_eq!(chunk.unwrap().unwrap(), payload);

        // Stream should be exhausted. Bounded so a regression that stops the
        // stream ending reports THAT, rather than hanging until nextest's
        // 240 s slow-timeout kills the process with no diagnosis.
        let chunk = tokio::time::timeout(std::time::Duration::from_secs(5), stream.next())
            .await
            .expect(
                "stream never ended: every advertised byte was delivered, so `poll_next` must \
                 return Ready(None) rather than waiting for the unused overflow slot",
            );
        assert!(chunk.is_none());
    }

    #[tokio::test]
    async fn test_streaming_inbound_stream_incremental() {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;

        let total = (FRAGMENT_PAYLOAD_SIZE * 3) as u64;
        let handle = StreamHandle::new(make_stream_id(), total);
        let mut stream = handle.stream();

        // Spawn a task to push fragments with delays
        let handle_clone = handle.clone();
        let producer = GlobalExecutor::spawn(async move {
            for i in 1..=3 {
                tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
                handle_clone
                    .push_fragment(i, Bytes::from(vec![i as u8; FRAGMENT_PAYLOAD_SIZE]))
                    .unwrap();
            }
        });

        // Consume incrementally
        let mut count = 0;
        while let Some(result) = stream.next().await {
            count += 1;
            let bytes = result.unwrap();
            assert_eq!(bytes.len(), FRAGMENT_PAYLOAD_SIZE);
        }

        producer.await.unwrap();
        assert_eq!(count, 3);
    }

    #[tokio::test]
    async fn test_streaming_cancelled() {
        let handle = StreamHandle::new(make_stream_id(), 100);
        let mut stream = handle.stream();

        // Cancel the stream
        handle.cancel();

        // Next poll should return Cancelled error
        let result = stream.next().await;
        assert!(matches!(result, Some(Err(StreamError::Cancelled))));
    }

    #[tokio::test]
    async fn test_stream_registry_register_and_get() {
        let registry = StreamRegistry::new();
        let id = make_stream_id();

        let handle = registry.register(id, 1000);
        assert_eq!(handle.stream_id(), id);

        let retrieved = registry.get(id);
        assert!(retrieved.is_some());
        assert_eq!(retrieved.unwrap().stream_id(), id);
    }

    #[tokio::test]
    async fn test_stream_registry_register_existing() {
        let registry = StreamRegistry::new();
        let id = make_stream_id();

        let handle1 = registry.register(id, 1000);
        let handle2 = registry.register(id, 2000); // Different size

        // Should return the same handle (first registration wins)
        assert_eq!(handle1.total_bytes(), handle2.total_bytes());
    }

    #[tokio::test]
    async fn test_stream_registry_remove() {
        let registry = StreamRegistry::new();
        let id = make_stream_id();

        registry.register(id, 1000);
        assert_eq!(registry.stream_count(), 1);

        let removed = registry.remove(id);
        assert!(removed.is_some());
        assert_eq!(registry.stream_count(), 0);

        // Get should return None after removal
        assert!(registry.get(id).is_none());
    }

    #[tokio::test]
    async fn test_stream_handle_assemble_async() {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;

        let total = (FRAGMENT_PAYLOAD_SIZE * 2) as u64;
        let handle = StreamHandle::new(make_stream_id(), total);

        // Spawn producer
        let handle_clone = handle.clone();
        let producer = GlobalExecutor::spawn(async move {
            tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
            handle_clone
                .push_fragment(1, Bytes::from(vec![1u8; FRAGMENT_PAYLOAD_SIZE]))
                .unwrap();
            tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
            handle_clone
                .push_fragment(2, Bytes::from(vec![2u8; FRAGMENT_PAYLOAD_SIZE]))
                .unwrap();
        });

        // Wait for complete assembly
        let result = handle.assemble().await;
        producer.await.unwrap();

        assert!(result.is_ok());
        let data = result.unwrap();
        assert_eq!(data.len(), total as usize);
    }

    #[tokio::test]
    async fn test_assemble_inactivity_timeout() {
        // Create a stream that will never receive all its fragments.
        // assemble() should return InactivityTimeout after STREAM_INACTIVITY_TIMEOUT.
        let handle = StreamHandle::new(make_stream_id(), 1000);

        // Push one fragment but not enough to complete (needs ~1000 bytes)
        handle
            .push_fragment(1, Bytes::from(vec![0u8; 100]))
            .unwrap();

        // Use tokio::time::pause to avoid actually waiting 30 seconds
        tokio::time::pause();

        let result = handle.assemble().await;
        assert!(
            matches!(result, Err(StreamError::InactivityTimeout)),
            "Expected InactivityTimeout, got: {:?}",
            result
        );
    }

    #[tokio::test]
    async fn test_assemble_timeout_resets_per_fragment() {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;

        // Verify the timeout is per-fragment (resets on each arrival), not absolute.
        // Send fragments with 3-second gaps (under the 5s timeout) -- should succeed.
        let total = (FRAGMENT_PAYLOAD_SIZE * 3) as u64;
        let handle = StreamHandle::new(make_stream_id(), total);

        tokio::time::pause();

        let handle_clone = handle.clone();
        let producer = GlobalExecutor::spawn(async move {
            for i in 1..=3u32 {
                // 3 seconds between fragments -- under the 5s inactivity timeout
                tokio::time::sleep(tokio::time::Duration::from_secs(3)).await;
                handle_clone
                    .push_fragment(i, Bytes::from(vec![i as u8; FRAGMENT_PAYLOAD_SIZE]))
                    .unwrap();
            }
        });

        // Total wall time: 9 seconds (3 x 3s), but no single gap exceeds 5s
        let result = handle.assemble().await;
        producer.await.unwrap();

        assert!(
            result.is_ok(),
            "Slow-but-active stream should succeed: {:?}",
            result
        );
        assert_eq!(result.unwrap().len(), total as usize);
    }

    /// Regression test: a stream that receives some fragments then goes silent for longer
    /// than STREAM_INACTIVITY_TIMEOUT (5s) must be killed with InactivityTimeout.
    /// Previously this timeout was 30s, causing users to wait 30-40s before retry on
    /// stalled streams. Production data showed p90 successful transfer completes in 673ms,
    /// making 30s of silence conclusive evidence of a dead stream.
    #[tokio::test]
    async fn test_stalled_stream_killed_within_inactivity_timeout() {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;

        let total = (FRAGMENT_PAYLOAD_SIZE * 5) as u64;
        let handle = StreamHandle::new(make_stream_id(), total);

        tokio::time::pause();

        // Deliver 2 of 5 fragments, then go silent (simulating a stalled sender).
        handle
            .push_fragment(1, Bytes::from(vec![1u8; FRAGMENT_PAYLOAD_SIZE]))
            .unwrap();
        handle
            .push_fragment(2, Bytes::from(vec![2u8; FRAGMENT_PAYLOAD_SIZE]))
            .unwrap();

        let start = tokio::time::Instant::now();
        let result = handle.assemble().await;

        // Must fail with InactivityTimeout, not hang for 30s.
        assert!(
            matches!(result, Err(StreamError::InactivityTimeout)),
            "Stalled stream should be killed by inactivity timeout, got: {:?}",
            result
        );

        // Verify the timeout fired at ~5s, not ~30s.
        let elapsed = start.elapsed();
        assert!(
            elapsed < std::time::Duration::from_secs(10),
            "Inactivity timeout should fire within ~5s, took {:?}",
            elapsed
        );
    }

    /// A QUIC-fed stream on a slow path (2 s round trip, so a gap of 30 s,
    /// the reader's idle limit) has no 5 s gap at the consumer: its handle
    /// and a fork wait through gaps of 6 s and 25 s and assemble, where a
    /// UDP-fed stream fails at 5 s (above). quinn's retransmit backoff at a
    /// high RTT with loss leaves such gaps in a stream it then delivers.
    #[tokio::test(start_paused = true)]
    async fn quic_fed_assemble_waits_past_the_udp_gap() {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;
        use std::time::Duration;

        let total = (FRAGMENT_PAYLOAD_SIZE * 3) as u64;
        let handle = quic_handle_on_path(total, Duration::from_secs(2));
        let fork = handle.fork();
        let (a, b) = (handle.clone(), fork.clone());
        let consumers = tokio::spawn(async move { tokio::join!(a.assemble(), b.assemble()) });
        for (number, gap) in [(1u32, 0u64), (2, 6), (3, 25)] {
            tokio::time::sleep(Duration::from_secs(gap)).await;
            handle
                .push_fragment(
                    number,
                    Bytes::from(vec![number as u8; FRAGMENT_PAYLOAD_SIZE]),
                )
                .unwrap();
        }
        let (a, b) = consumers.await.unwrap();
        assert_eq!(a.unwrap().len(), total as usize);
        assert_eq!(b.unwrap().len(), total as usize);
    }

    /// A consumer of a QUIC-fed stream does not give up on a gap while the
    /// node's buffer budget throttles the stream's path: with the throttle
    /// on through a 20 s gap (four times the 5 s gap) it assembles; with it
    /// off it times out at the gap.
    #[tokio::test(start_paused = true)]
    async fn a_quic_consumer_waits_out_a_gap_while_its_path_is_throttled() {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::Duration;

        for throttled in [true, false] {
            let total = (FRAGMENT_PAYLOAD_SIZE * 2) as u64;
            let on = Arc::new(AtomicBool::new(throttled));
            let probe = on.clone();
            let handle = StreamHandle::new_quic(make_stream_id(), total);
            handle
                .quic_source()
                .expect("QUIC-fed")
                .set_path(QuicSourcePath {
                    rtt: Arc::new(PathRtt::new(Duration::from_millis(10))),
                    idle: Duration::from_secs(30),
                    throttle: Some(ThrottleProbe(Arc::new(move || {
                        probe.load(Ordering::Relaxed)
                    }))),
                });
            assert_eq!(handle.fragment_gap_limit(), STREAM_INACTIVITY_TIMEOUT);
            let consumer = {
                let handle = handle.clone();
                tokio::spawn(async move { handle.assemble().await })
            };
            handle
                .push_fragment(1, Bytes::from(vec![1u8; FRAGMENT_PAYLOAD_SIZE]))
                .unwrap();
            tokio::time::sleep(Duration::from_secs(20)).await;
            on.store(false, Ordering::Relaxed);
            // Pushed only if the consumer is still waiting.
            if !consumer.is_finished() {
                handle
                    .push_fragment(2, Bytes::from(vec![2u8; FRAGMENT_PAYLOAD_SIZE]))
                    .unwrap();
            }
            let result = consumer.await.unwrap();
            if throttled {
                assert_eq!(result.expect("assembled").len(), total as usize);
            } else {
                assert!(
                    matches!(result, Err(StreamError::InactivityTimeout)),
                    "{result:?}"
                );
            }
        }
    }

    /// When the reader of a QUIC-fed stream records why it stopped, every
    /// waiting consumer ends at once with that reason's error: a fork too,
    /// which does not share the handle's cancel. The first reason stays.
    #[tokio::test(start_paused = true)]
    async fn quic_source_end_ends_clones_and_forks_with_its_reason() {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;

        for (reason, expected) in [
            (QuicSourceEnd::Idle, StreamError::InactivityTimeout),
            (QuicSourceEnd::Age, StreamError::Cancelled),
            (QuicSourceEnd::Ended, StreamError::Cancelled),
        ] {
            let total = (FRAGMENT_PAYLOAD_SIZE * 2) as u64;
            let handle = StreamHandle::new_quic(make_stream_id(), total);
            handle
                .push_fragment(1, Bytes::from(vec![1u8; FRAGMENT_PAYLOAD_SIZE]))
                .unwrap();
            let (a, b) = (handle.clone(), handle.fork());
            let consumers = tokio::spawn(async move { tokio::join!(a.assemble(), b.assemble()) });
            tokio::task::yield_now().await;
            let start = tokio::time::Instant::now();
            // As the reader does: record the reason, then cancel its clone.
            handle.end_quic_source(reason);
            handle.end_quic_source(QuicSourceEnd::Ended);
            handle.cancel();
            // Bounded, so a consumer that misses the end fails here instead
            // of parking the paused runtime forever.
            let bound = std::time::Duration::from_secs(60);
            let (a, b) = tokio::time::timeout(bound, consumers)
                .await
                .expect("a consumer did not end with its reader")
                .unwrap();
            assert_eq!(a, Err(expected.clone()), "{reason:?}");
            assert_eq!(b, Err(expected), "{reason:?}");
            assert_eq!(start.elapsed(), std::time::Duration::ZERO, "{reason:?}");
            // A fork taken after the end sees it too.
            let late = tokio::time::timeout(bound, handle.fork().assemble())
                .await
                .expect("a fork taken after the end did not see it");
            assert!(late.is_err(), "{reason:?}");
        }
    }

    /// `chunks()` of a fork of a QUIC-fed stream yields what arrived and then
    /// ends with the reader's reason when the reader stops short, rather than
    /// waiting forever (it has no timer, and a fork does not see the cancel).
    #[tokio::test(start_paused = true)]
    async fn quic_source_end_ends_a_forks_stream_after_what_arrived() {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;
        use futures::StreamExt;

        let total = (FRAGMENT_PAYLOAD_SIZE * 3) as u64;
        let handle = StreamHandle::new_quic(make_stream_id(), total);
        let mut stream = handle.fork().stream();
        handle
            .push_fragment(1, Bytes::from(vec![1u8; FRAGMENT_PAYLOAD_SIZE]))
            .unwrap();
        let reader = tokio::spawn(async move {
            let mut items = Vec::new();
            while let Some(item) = stream.next().await {
                let failed = item.is_err();
                items.push(item);
                if failed {
                    break;
                }
            }
            items
        });
        tokio::task::yield_now().await;
        handle.end_quic_source(QuicSourceEnd::Idle);
        handle.cancel();
        // Bounded, so a stream that misses the end fails here instead of
        // parking the paused runtime forever.
        let items = tokio::time::timeout(std::time::Duration::from_secs(60), reader)
            .await
            .expect("the fork's stream did not end with its reader")
            .unwrap();
        assert_eq!(items.len(), 2, "{items:?}");
        assert_eq!(items[0].as_ref().unwrap().len(), FRAGMENT_PAYLOAD_SIZE);
        assert_eq!(items[1], Err(StreamError::InactivityTimeout));
    }

    /// A stream that completed before its reader stopped still assembles.
    #[tokio::test(start_paused = true)]
    async fn quic_source_end_after_completion_still_assembles() {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;

        let total = FRAGMENT_PAYLOAD_SIZE as u64;
        let handle = StreamHandle::new_quic(make_stream_id(), total);
        handle
            .push_fragment(1, Bytes::from(vec![1u8; FRAGMENT_PAYLOAD_SIZE]))
            .unwrap();
        handle.end_quic_source(QuicSourceEnd::Ended);
        assert_eq!(
            handle.fork().assemble().await.unwrap().len(),
            total as usize
        );
    }

    /// The counters a stream end records, read in a private scope.
    fn abort_counts() -> crate::node::network_status::StreamAbortSnapshot {
        crate::node::network_status::stream_abort_counts().expect("scoped tracker")
    }

    /// A stream the transport ends below its minimum progress rate reports
    /// `BelowMinimumRate` to an assembling consumer, a clone and a fork,
    /// counted once per consumer as `recv_below_min_rate` and as nothing
    /// else; a consumer reading the stream piece by piece (a relay's pipe),
    /// from a fork or from the ended handle itself, gets the fragments
    /// already here first, then the same error. Both
    /// transports: the UDP sweep's `end_below_floor`, and a QUIC reader's
    /// source end.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_stream_ended_below_its_floor_reports_it_to_every_consumer() {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;
        for quic in [false, true] {
            let _scope = crate::node::network_status::ScopedStatus::new();
            crate::node::network_status::init(31341, Default::default(), "test".to_string());
            let total = (FRAGMENT_PAYLOAD_SIZE * 4) as u64;
            let handle = if quic {
                quic_handle_on_path(total, std::time::Duration::from_millis(50))
            } else {
                StreamHandle::new(make_stream_id(), total)
            };
            let fork = handle.fork();
            let mut piped = handle.fork().stream();
            // Read from the ended handle itself (cancelled, unlike a fork).
            let mut same = handle.stream();
            handle
                .push_fragment(1, Bytes::from(vec![1u8; FRAGMENT_PAYLOAD_SIZE]))
                .unwrap();
            let consumers = {
                let (a, b) = (handle.clone(), fork.clone());
                tokio::spawn(async move { tokio::join!(a.assemble(), b.assemble()) })
            };
            tokio::task::yield_now().await;
            if quic {
                handle.end_quic_source(QuicSourceEnd::BelowMinimumRate);
            } else {
                handle.end_below_floor();
            }
            let (a, b) = consumers.await.unwrap();
            assert_eq!(a, Err(StreamError::BelowMinimumRate), "quic={quic}");
            assert_eq!(b, Err(StreamError::BelowMinimumRate), "quic={quic}");
            let next = std::time::Duration::from_secs(60);
            assert_eq!(
                tokio::time::timeout(next, piped.next())
                    .await
                    .expect("not left waiting")
                    .map(|r| r.map(|b| b.len())),
                Some(Ok(FRAGMENT_PAYLOAD_SIZE)),
                "quic={quic}: what arrived is still read"
            );
            assert_eq!(
                tokio::time::timeout(next, piped.next())
                    .await
                    .expect("not left waiting"),
                Some(Err(StreamError::BelowMinimumRate)),
                "quic={quic}"
            );
            assert_eq!(
                tokio::time::timeout(next, same.next())
                    .await
                    .expect("not left waiting")
                    .map(|r| r.map(|b| b.len())),
                Some(Ok(FRAGMENT_PAYLOAD_SIZE)),
                "quic={quic}: the ended handle's own reader"
            );
            assert_eq!(
                tokio::time::timeout(next, same.next())
                    .await
                    .expect("not left waiting"),
                Some(Err(StreamError::BelowMinimumRate)),
                "quic={quic}: the ended handle's own reader"
            );
            let counts = abort_counts();
            assert_eq!(counts.recv_below_min_rate, 2, "quic={quic}");
            assert_eq!(counts.recv_inactivity, 0, "quic={quic}");
            assert_eq!(counts.recv_cancelled, 0, "quic={quic}");
        }
    }

    /// A stream that completed before the floor end still assembles.
    #[tokio::test(start_paused = true)]
    async fn a_complete_stream_assembles_after_a_floor_end() {
        let handle = StreamHandle::new(make_stream_id(), 10);
        handle.push_fragment(1, Bytes::from(vec![3u8; 10])).unwrap();
        handle.end_below_floor();
        assert_eq!(handle.assemble().await.map(|d| d.len()), Ok(10));
    }

    /// The floor's arithmetic, with its boundaries: nothing in the grace
    /// period (a stream with no progress since admission is below at exactly
    /// the grace period, not a second before); then the time the received
    /// bytes cover at a quarter of the pace that delivers the stream over
    /// [`STREAM_PROGRESS_HORIZON`], so a stream exactly at that pace sits on
    /// the boundary, one at 1.05 times it from admission is never below, and
    /// one at its age-limit pace is far inside it.
    #[test]
    fn stream_progress_floor_boundaries() {
        use std::time::Duration;
        let total = MAX_STREAM_TOTAL_BYTES;
        let horizon = STREAM_PROGRESS_HORIZON;
        let second = Duration::from_secs(1);
        assert_eq!(STREAM_PROGRESS_HORIZON, Duration::from_secs(2 * 60 * 60));
        assert_eq!(stream_progress_deadline(total, 0), STREAM_PROGRESS_GRACE);
        assert!(!stream_below_floor(
            total,
            0,
            STREAM_PROGRESS_GRACE - second
        ));
        assert!(stream_below_floor(total, 0, STREAM_PROGRESS_GRACE));
        assert_eq!(
            stream_progress_deadline(total, total),
            STREAM_PROGRESS_GRACE + horizon * STREAM_PROGRESS_AGE_MULTIPLE
        );
        // About 5.75 KB/s for a maximum-size stream.
        let per_minute = total / (4 * 120);
        let covers = stream_progress_deadline(total, per_minute) - STREAM_PROGRESS_GRACE;
        assert!(
            covers.abs_diff(Duration::from_secs(60)) < second,
            "{covers:?}"
        );
        let floor_bytes = |t: Duration| {
            (u128::from(total) * t.as_nanos()
                / (horizon.as_nanos() * u128::from(STREAM_PROGRESS_AGE_MULTIPLE)))
                as u64
        };
        // Exactly at the floor pace, `t` after the grace period: on the
        // boundary, below a second later.
        for t in [Duration::from_secs(60), Duration::from_secs(3000)] {
            let bytes = floor_bytes(t) + 1;
            let at = STREAM_PROGRESS_GRACE + t;
            assert!(!stream_below_floor(total, bytes, at - second), "{t:?}");
            assert!(stream_below_floor(total, bytes, at + second), "{t:?}");
        }
        // At 1.05 times the floor pace from admission, and at the stream's
        // age-limit pace, never below, to the age ceiling.
        let age = max_inbound_stream_age(total);
        for secs in [1u64, 31, 600, 3000, age.as_secs(), horizon.as_secs()] {
            let elapsed = Duration::from_secs(secs);
            let slow = floor_bytes(elapsed) * 105 / 100;
            assert!(!stream_below_floor(total, slow, elapsed), "{secs}");
            let paced = (u128::from(total) * elapsed.as_nanos() / age.as_nanos()) as u64;
            assert!(
                !stream_below_floor(total, paced.min(total), elapsed),
                "{secs}"
            );
        }
        assert_eq!(stream_progress_deadline(0, 0), Duration::MAX);
    }

    /// A QUIC-fed handle whose reader set its path: round trip `rtt`, idle
    /// limit 30 s (production's).
    fn quic_handle_on_path(total: u64, rtt: std::time::Duration) -> StreamHandle {
        let handle = StreamHandle::new_quic(make_stream_id(), total);
        handle
            .quic_source()
            .expect("QUIC-fed")
            .set_path(QuicSourcePath {
                rtt: Arc::new(PathRtt::new(rtt)),
                idle: std::time::Duration::from_secs(30),
                throttle: None,
            });
        handle
    }

    /// The gap a consumer should time out at: 5 s for a UDP-fed stream; for
    /// a QUIC-fed one, 24 round trips of its path, at least 5 s and at most
    /// the reader's idle limit, read at each call (the path's round trip
    /// moves), and 5 s before the reader has set the path. Forks keep it.
    #[test]
    fn fragment_gap_limit_follows_the_transport() {
        use std::time::Duration;
        let udp = StreamHandle::new(make_stream_id(), 10);
        assert_eq!(udp.fragment_gap_limit(), STREAM_INACTIVITY_TIMEOUT);
        assert_eq!(udp.fork().fragment_gap_limit(), STREAM_INACTIVITY_TIMEOUT);
        let unset = StreamHandle::new_quic(make_stream_id(), 10);
        assert_eq!(unset.fragment_gap_limit(), STREAM_INACTIVITY_TIMEOUT);
        for (rtt, gap) in [
            (Duration::from_millis(50), Duration::from_secs(5)),
            (Duration::from_millis(800), Duration::from_millis(19_200)),
            (Duration::from_secs(5), Duration::from_secs(30)),
        ] {
            let quic = quic_handle_on_path(10, rtt);
            assert_eq!(quic.fragment_gap_limit(), gap, "{rtt:?}");
            assert_eq!(quic.fork().fragment_gap_limit(), gap, "{rtt:?}");
        }
        let rtt = Arc::new(PathRtt::new(Duration::from_millis(50)));
        let moving = StreamHandle::new_quic(make_stream_id(), 10);
        moving
            .quic_source()
            .expect("QUIC-fed")
            .set_path(QuicSourcePath {
                rtt: rtt.clone(),
                idle: Duration::from_secs(30),
                throttle: None,
            });
        rtt.set(Duration::from_secs(1));
        assert_eq!(moving.fragment_gap_limit(), Duration::from_secs(24));
        // A UDP-fed stream has no source to end.
        udp.end_quic_source(QuicSourceEnd::Idle);
        assert!(udp.quic_source().is_none());
    }

    /// A QUIC-fed stream on a fast path fails as fast as a UDP-fed one: a
    /// consumer gets `InactivityTimeout` 5 s after the last fragment, with
    /// the reader still running.
    #[tokio::test(start_paused = true)]
    async fn a_quic_fed_stream_on_a_fast_path_times_out_at_five_seconds() {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;
        let handle = quic_handle_on_path(
            (FRAGMENT_PAYLOAD_SIZE * 2) as u64,
            std::time::Duration::from_millis(20),
        );
        handle
            .push_fragment(1, Bytes::from(vec![1u8; FRAGMENT_PAYLOAD_SIZE]))
            .unwrap();
        let start = tokio::time::Instant::now();
        let ended =
            tokio::time::timeout(std::time::Duration::from_secs(60), handle.fork().assemble())
                .await
                .expect("bounded by the gap");
        assert_eq!(ended, Err(StreamError::InactivityTimeout));
        assert_eq!(start.elapsed(), STREAM_INACTIVITY_TIMEOUT);
    }

    /// Recording the end wakes a waiting fork by itself, with no cancel: a
    /// fork does not share the handle's cancel, so the notify in
    /// `end_quic_source` is the only thing that wakes it before its gap.
    #[tokio::test(start_paused = true)]
    async fn a_recorded_end_alone_wakes_a_waiting_fork() {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;
        let handle = quic_handle_on_path(
            (FRAGMENT_PAYLOAD_SIZE * 2) as u64,
            std::time::Duration::from_secs(2),
        );
        handle
            .push_fragment(1, Bytes::from(vec![1u8; FRAGMENT_PAYLOAD_SIZE]))
            .unwrap();
        let fork = handle.fork();
        let waiting = tokio::spawn(async move { fork.assemble().await });
        tokio::task::yield_now().await;
        let start = tokio::time::Instant::now();
        handle.end_quic_source(QuicSourceEnd::Age);
        let ended = tokio::time::timeout(std::time::Duration::from_secs(60), waiting)
            .await
            .expect("bounded")
            .unwrap();
        assert_eq!(ended, Err(StreamError::Cancelled));
        assert_eq!(start.elapsed(), std::time::Duration::ZERO);
    }

    #[tokio::test]
    async fn test_multiple_independent_streams() {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;

        let total = (FRAGMENT_PAYLOAD_SIZE * 2) as u64;
        let handle = StreamHandle::new(make_stream_id(), total);

        // Push first fragment
        handle
            .push_fragment(1, Bytes::from(vec![1u8; FRAGMENT_PAYLOAD_SIZE]))
            .unwrap();

        // Create two independent streams
        let mut stream1 = handle.stream();
        let mut stream2 = handle.stream();

        // Both can read the first fragment independently
        let chunk1 = stream1.next().await.unwrap().unwrap();
        let chunk2 = stream2.next().await.unwrap().unwrap();
        assert_eq!(chunk1, chunk2);

        // Both are now waiting for fragment 2
        assert_eq!(stream1.next_fragment_number(), 2);
        assert_eq!(stream2.next_fragment_number(), 2);

        // Push second fragment
        handle
            .push_fragment(2, Bytes::from(vec![2u8; FRAGMENT_PAYLOAD_SIZE]))
            .unwrap();

        // Both can read independently
        let chunk1 = stream1.next().await.unwrap().unwrap();
        let chunk2 = stream2.next().await.unwrap().unwrap();
        assert_eq!(chunk1, chunk2);

        // Both streams are exhausted
        assert!(stream1.next().await.is_none());
        assert!(stream2.next().await.is_none());
    }

    #[test]
    fn test_zero_byte_stream() {
        let handle = StreamHandle::new(make_stream_id(), 0);

        assert_eq!(handle.total_bytes(), 0);
        assert_eq!(handle.total_fragments(), 0);
        assert!(handle.is_complete()); // Empty stream is complete
        assert_eq!(handle.try_assemble(), Some(vec![]));
    }

    #[tokio::test]
    async fn test_zero_byte_stream_streaming() {
        let handle = StreamHandle::new(make_stream_id(), 0);
        let mut stream = handle.stream();

        // Should immediately return None (no fragments)
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn test_assemble_cancelled_stream() {
        let handle = StreamHandle::new(make_stream_id(), 100);
        handle.cancel();

        let result = handle.assemble().await;
        assert!(matches!(result, Err(StreamError::Cancelled)));
    }

    #[tokio::test]
    async fn test_cancel_during_assemble() {
        let handle = StreamHandle::new(make_stream_id(), 100);
        let handle_clone = handle.clone();

        // Start assemble in background
        let assemble_task = GlobalExecutor::spawn(async move { handle_clone.assemble().await });

        // Give it time to start waiting
        tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;

        // Cancel the stream
        handle.cancel();

        // Assemble should return Cancelled
        let result = tokio::time::timeout(tokio::time::Duration::from_millis(100), assemble_task)
            .await
            .expect("timeout")
            .expect("join");
        assert!(matches!(result, Err(StreamError::Cancelled)));
    }

    #[tokio::test]
    async fn test_poll_after_stream_exhausted() {
        let handle = StreamHandle::new(make_stream_id(), 5);
        handle
            .push_fragment(1, Bytes::from_static(b"hello"))
            .unwrap();

        let mut stream = handle.stream();

        // Read the only fragment
        let chunk = stream.next().await;
        assert!(chunk.is_some());

        // Multiple polls after exhaustion should all return None
        assert!(stream.next().await.is_none());
        assert!(stream.next().await.is_none());
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn test_out_of_order_fragments_stream_waits() {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;

        let total = (FRAGMENT_PAYLOAD_SIZE * 3) as u64;
        let handle = StreamHandle::new(make_stream_id(), total);

        // Push fragment 3 first (out of order)
        handle
            .push_fragment(3, Bytes::from(vec![3u8; FRAGMENT_PAYLOAD_SIZE]))
            .unwrap();

        let mut stream = handle.stream();

        // Create a task that tries to read - should block waiting for fragment 1
        let handle_clone = handle.clone();
        let read_task = GlobalExecutor::spawn(async move {
            let mut s = handle_clone.stream();
            s.next().await
        });

        // Give it time to block
        tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;

        // Task should still be pending
        assert!(!read_task.is_finished());

        // Now push fragment 1
        handle
            .push_fragment(1, Bytes::from(vec![1u8; FRAGMENT_PAYLOAD_SIZE]))
            .unwrap();

        // Read task should complete
        let result = tokio::time::timeout(tokio::time::Duration::from_millis(100), read_task)
            .await
            .expect("timeout")
            .expect("join");
        assert!(result.is_some());
        assert!(result.unwrap().is_ok());

        // Now we should be able to read from our stream too
        let chunk = stream.next().await;
        assert!(chunk.is_some());
    }

    #[tokio::test]
    async fn test_cancel_while_streaming() {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;

        let total = (FRAGMENT_PAYLOAD_SIZE * 3) as u64;
        let handle = StreamHandle::new(make_stream_id(), total);

        // Push first fragment
        handle
            .push_fragment(1, Bytes::from(vec![1u8; FRAGMENT_PAYLOAD_SIZE]))
            .unwrap();

        let mut stream = handle.stream();

        // Read first fragment successfully
        let chunk = stream.next().await;
        assert!(chunk.is_some());
        assert!(chunk.unwrap().is_ok());

        // Cancel while waiting for second fragment
        let handle_clone = handle.clone();
        let cancel_task = GlobalExecutor::spawn(async move {
            tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
            handle_clone.cancel();
        });

        // Try to read - should eventually return Cancelled
        let result = stream.next().await;
        assert!(matches!(result, Some(Err(StreamError::Cancelled))));

        cancel_task.await.unwrap();
    }

    #[tokio::test]
    async fn test_bytes_read_tracking() {
        // Advertised total must equal the bytes pushed, as at
        // `test_streaming_inbound_stream_basic`. This said 15 while pushing 14.
        // It does not hang today only because it polls once and never reaches
        // the terminal poll -- so it is a landmine rather than a failure: the
        // next person to add an end-of-stream assertion here rediscovers the
        // hang instead of the bug they were chasing.
        let payload = Bytes::from_static(b"hello world!!!");
        let handle = StreamHandle::new(make_stream_id(), payload.len() as u64);
        handle.push_fragment(1, payload).unwrap();

        let mut stream = handle.stream();
        assert_eq!(stream.bytes_read(), 0);

        let chunk = stream.next().await.unwrap().unwrap();
        assert_eq!(stream.bytes_read(), chunk.len() as u64);
    }

    #[tokio::test]
    async fn test_registry_cancel_all() {
        let registry = StreamRegistry::new();

        let id1 = make_stream_id();
        let id2 = make_stream_id();

        let handle1 = registry.register(id1, 100);
        let handle2 = registry.register(id2, 200);

        // Cancel all (now clears the registry too)
        registry.cancel_all();

        // Both should be cancelled
        let result1 = handle1.push_fragment(1, Bytes::from_static(b"test"));
        let result2 = handle2.push_fragment(1, Bytes::from_static(b"test"));

        assert!(matches!(result1, Err(StreamError::Cancelled)));
        assert!(matches!(result2, Err(StreamError::Cancelled)));

        // Registry should be empty (memory leak fix)
        assert_eq!(registry.stream_count(), 0);
    }

    #[tokio::test]
    async fn test_registry_cleanup_on_normal_completion() {
        // This test verifies that streams can be properly removed from the registry
        // when they complete normally (simulating the cleanup done in peer_connection.rs)
        let registry = StreamRegistry::new();

        let id1 = make_stream_id();
        let id2 = make_stream_id();
        let id3 = make_stream_id();

        // Register multiple streams
        let handle1 = registry.register(id1, b"complete data here!".len() as u64);
        let _handle2 = registry.register(id2, 200);
        let _handle3 = registry.register(id3, 300);

        assert_eq!(registry.stream_count(), 3);

        // Complete stream 1's data
        handle1
            .push_fragment(1, Bytes::from_static(b"complete data here!"))
            .unwrap();
        assert!(handle1.is_complete());

        // Simulate normal completion cleanup (as done in peer_connection.rs)
        let removed = registry.remove(id1);
        assert!(removed.is_some());
        assert_eq!(registry.stream_count(), 2);

        // Remove another stream
        let removed = registry.remove(id2);
        assert!(removed.is_some());
        assert_eq!(registry.stream_count(), 1);

        // Remove last stream
        let removed = registry.remove(id3);
        assert!(removed.is_some());
        assert_eq!(registry.stream_count(), 0);

        // Registry should be completely empty - no memory leak
        assert!(registry.get(id1).is_none());
        assert!(registry.get(id2).is_none());
        assert!(registry.get(id3).is_none());
    }

    #[test]
    fn test_registry_get_nonexistent() {
        let registry = StreamRegistry::new();
        let id = make_stream_id();

        let result = registry.get(id);
        assert!(result.is_none());
    }

    #[test]
    fn test_registry_remove_nonexistent() {
        let registry = StreamRegistry::new();
        let id = make_stream_id();

        let result = registry.remove(id);
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_concurrent_push_and_stream() {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let total = (FRAGMENT_PAYLOAD_SIZE * 10) as u64;
        let handle = StreamHandle::new(make_stream_id(), total);
        let fragments_received = Arc::new(AtomicUsize::new(0));

        // Spawn producer
        let handle_producer = handle.clone();
        let producer = GlobalExecutor::spawn(async move {
            for i in 1..=10 {
                tokio::time::sleep(tokio::time::Duration::from_millis(5)).await;
                handle_producer
                    .push_fragment(i, Bytes::from(vec![i as u8; FRAGMENT_PAYLOAD_SIZE]))
                    .unwrap();
            }
        });

        // Spawn multiple consumers
        let mut consumers = Vec::new();
        for _ in 0..3 {
            let h = handle.clone();
            let counter = Arc::clone(&fragments_received);
            consumers.push(GlobalExecutor::spawn(async move {
                let mut stream = h.stream();
                let mut local_count = 0;
                while let Some(result) = stream.next().await {
                    result.unwrap();
                    local_count += 1;
                }
                counter.fetch_add(local_count, Ordering::SeqCst);
                local_count
            }));
        }

        producer.await.unwrap();

        // Each consumer should read all 10 fragments
        for consumer in consumers {
            let count = consumer.await.unwrap();
            assert_eq!(count, 10);
        }
    }

    #[test]
    fn test_stream_handle_debug() {
        let handle = StreamHandle::new(make_stream_id(), 100);
        handle
            .push_fragment(1, Bytes::from_static(b"test"))
            .unwrap();

        let debug_str = format!("{:?}", handle);
        assert!(debug_str.contains("StreamHandle"));
        assert!(debug_str.contains("total_bytes"));
        assert!(debug_str.contains("complete"));
    }

    #[tokio::test]
    async fn test_try_assemble_before_complete() {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;

        let total = (FRAGMENT_PAYLOAD_SIZE * 2) as u64;
        let handle = StreamHandle::new(make_stream_id(), total);

        // Push only first fragment
        handle
            .push_fragment(1, Bytes::from(vec![1u8; FRAGMENT_PAYLOAD_SIZE]))
            .unwrap();

        // try_assemble should return None (incomplete)
        assert!(handle.try_assemble().is_none());

        // Push second fragment
        handle
            .push_fragment(2, Bytes::from(vec![2u8; FRAGMENT_PAYLOAD_SIZE]))
            .unwrap();

        // Now try_assemble should work
        let assembled = handle.try_assemble();
        assert!(assembled.is_some());
        assert_eq!(assembled.unwrap().len(), total as usize);
    }

    #[test]
    fn test_stream_error_display() {
        let cancelled = StreamError::Cancelled;
        assert_eq!(format!("{}", cancelled), "stream was cancelled");

        let not_found = StreamError::NotFound;
        assert_eq!(format!("{}", not_found), "stream not found in registry");

        let invalid = StreamError::InvalidFragment {
            message: "test error".into(),
        };
        assert_eq!(format!("{}", invalid), "invalid fragment: test error");

        let timeout = StreamError::InactivityTimeout;
        assert_eq!(
            format!("{}", timeout),
            "no fragments received within inactivity timeout"
        );
    }

    // ==================== Auto-Reclaim Tests ====================

    #[tokio::test]
    async fn test_stream_with_reclaim_basic() {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;

        let total = (FRAGMENT_PAYLOAD_SIZE * 3) as u64;
        let handle = StreamHandle::new(make_stream_id(), total);

        // Push all fragments
        for i in 1..=3 {
            handle
                .push_fragment(i, Bytes::from(vec![i as u8; FRAGMENT_PAYLOAD_SIZE]))
                .unwrap();
        }

        assert_eq!(handle.buffer.inserted_count(), 3);

        // Use reclaiming stream
        let mut stream = handle.stream_with_reclaim();
        assert!(stream.is_auto_reclaim());

        // Read first fragment - should be removed from buffer
        let chunk = stream.next().await.unwrap().unwrap();
        assert_eq!(chunk[0], 1);
        assert_eq!(handle.buffer.inserted_count(), 2); // One removed

        // Read remaining fragments
        let _ = stream.next().await.unwrap().unwrap();
        let _ = stream.next().await.unwrap().unwrap();

        assert_eq!(handle.buffer.inserted_count(), 0); // All removed

        // Stream is exhausted
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn test_stream_without_reclaim_preserves_data() {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;

        let total = (FRAGMENT_PAYLOAD_SIZE * 2) as u64;
        let handle = StreamHandle::new(make_stream_id(), total);

        for i in 1..=2 {
            handle
                .push_fragment(i, Bytes::from(vec![i as u8; FRAGMENT_PAYLOAD_SIZE]))
                .unwrap();
        }

        // Use non-reclaiming stream (default)
        let mut stream = handle.stream();
        assert!(!stream.is_auto_reclaim());

        // Read all fragments
        let _ = stream.next().await.unwrap().unwrap();
        let _ = stream.next().await.unwrap().unwrap();

        // Fragments still present in buffer
        assert_eq!(handle.buffer.inserted_count(), 2);
    }

    #[tokio::test]
    async fn test_reclaim_incremental_with_delayed_fragments() {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;

        let total = (FRAGMENT_PAYLOAD_SIZE * 3) as u64;
        let handle = StreamHandle::new(make_stream_id(), total);
        let mut stream = handle.stream_with_reclaim();

        // Push and consume fragment 1
        handle
            .push_fragment(1, Bytes::from(vec![1u8; FRAGMENT_PAYLOAD_SIZE]))
            .unwrap();

        let chunk = stream.next().await.unwrap().unwrap();
        assert_eq!(chunk[0], 1);
        assert_eq!(handle.buffer.inserted_count(), 0);

        // Push fragments 2 and 3
        handle
            .push_fragment(2, Bytes::from(vec![2u8; FRAGMENT_PAYLOAD_SIZE]))
            .unwrap();
        handle
            .push_fragment(3, Bytes::from(vec![3u8; FRAGMENT_PAYLOAD_SIZE]))
            .unwrap();

        assert_eq!(handle.buffer.inserted_count(), 2);

        // Consume remaining
        let _ = stream.next().await.unwrap().unwrap();
        assert_eq!(handle.buffer.inserted_count(), 1);

        let _ = stream.next().await.unwrap().unwrap();
        assert_eq!(handle.buffer.inserted_count(), 0);
    }

    #[tokio::test]
    async fn test_reclaim_vs_fork_conflict() {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;

        let total = (FRAGMENT_PAYLOAD_SIZE * 2) as u64;
        let handle = StreamHandle::new(make_stream_id(), total);

        for i in 1..=2 {
            handle
                .push_fragment(i, Bytes::from(vec![i as u8; FRAGMENT_PAYLOAD_SIZE]))
                .unwrap();
        }

        // First consumer uses reclaim
        let mut reclaim_stream = handle.stream_with_reclaim();
        let _ = reclaim_stream.next().await.unwrap().unwrap(); // Takes fragment 1

        // Second consumer (forked) tries to read - fragment 1 is gone!
        let forked = handle.fork();
        let _forked_stream = forked.stream();

        // Fragment 1 was taken, so forked stream gets None (waits for it)
        // This demonstrates why auto_reclaim should only be used with single consumers
        // The forked stream would wait forever for fragment 1 which is gone

        // Fragment 2 is still there though
        assert!(handle.buffer.get(2).is_some());
    }

    #[tokio::test]
    async fn test_stream_memory_efficiency() {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;

        // Simulate a large stream
        let num_fragments = 20u32;
        let total = (FRAGMENT_PAYLOAD_SIZE * num_fragments as usize) as u64;
        let handle = StreamHandle::new(make_stream_id(), total);
        let handle_clone = handle.clone();

        // Producer pushes all fragments
        for i in 1..=num_fragments {
            handle
                .push_fragment(i, Bytes::from(vec![i as u8; FRAGMENT_PAYLOAD_SIZE]))
                .unwrap();
        }

        assert_eq!(handle_clone.buffer.inserted_count(), num_fragments as usize);

        // Consumer with reclaim
        let mut stream = handle_clone.stream_with_reclaim();

        // Read half the fragments
        for _ in 0..10 {
            let _ = stream.next().await.unwrap().unwrap();
        }

        // Memory for first half is freed
        assert_eq!(handle.buffer.inserted_count(), 10);

        // Read remaining
        for _ in 0..10 {
            let _ = stream.next().await.unwrap().unwrap();
        }

        // All memory freed
        assert_eq!(handle.buffer.inserted_count(), 0);
    }

    /// Regression test for the overflow fragment race condition.
    ///
    /// When fragment #1 has reduced payload (metadata embedded), the sender uses
    /// one extra "overflow" fragment. `is_complete()` once fired when the base
    /// fragment count was contiguous, before the overflow arrived (it is now
    /// measured in bytes). Previously, assemble() returned an error immediately instead
    /// of waiting for the overflow fragment, causing "assembly failed" errors
    /// in production (blank pages in River web app).
    #[tokio::test]
    async fn test_assemble_waits_for_overflow_fragment() {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;

        // Simulate a stream where fragment #1 has reduced payload (metadata embedded).
        // Total data = 3 full fragments worth, but fragment #1 carries less data,
        // so 4 fragments are needed (3 base + 1 overflow actually used).
        let total = (FRAGMENT_PAYLOAD_SIZE * 3) as u64;
        let handle = StreamHandle::new(make_stream_id(), total);

        // Simulate what happens when metadata is embedded in fragment #1:
        // Fragment #1 carries less than FRAGMENT_PAYLOAD_SIZE bytes
        let reduced_payload = FRAGMENT_PAYLOAD_SIZE / 2;
        let frag1_data = Bytes::from(vec![1u8; reduced_payload]);

        // Remaining data distributed across fragments 2, 3, and 4 (overflow)
        let remaining = total as usize - reduced_payload;
        let frag2_data = Bytes::from(vec![2u8; FRAGMENT_PAYLOAD_SIZE]);
        let frag3_data = Bytes::from(vec![3u8; FRAGMENT_PAYLOAD_SIZE]);
        let overflow_size = remaining - 2 * FRAGMENT_PAYLOAD_SIZE;
        let frag4_data = Bytes::from(vec![4u8; overflow_size]);

        // Push base fragments (1, 2, 3) - this triggers is_complete()
        // under the old fragment-count completion rule
        handle.push_fragment(1, frag1_data).unwrap();
        handle.push_fragment(2, frag2_data).unwrap();
        handle.push_fragment(3, frag3_data).unwrap();

        // Completion is measured in bytes, so the buffer is not complete:
        // only reduced_payload + 2*FPS < total bytes have arrived.
        assert!(!handle.is_complete());
        assert!(handle.try_assemble().is_none()); // Not enough data yet

        // Start assemble in background - it should NOT fail, it should wait
        let handle_clone = handle.clone();
        let assemble_task = GlobalExecutor::spawn(async move { handle_clone.assemble().await });

        // Give it time to discover is_complete() == true but assemble() == None
        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

        // Task should still be running (waiting for overflow), not failed
        assert!(!assemble_task.is_finished());

        // Now push the overflow fragment
        handle.push_fragment(4, frag4_data).unwrap();

        // Assemble should now complete successfully
        let result = tokio::time::timeout(tokio::time::Duration::from_millis(200), assemble_task)
            .await
            .expect("timeout waiting for assemble")
            .expect("join error");

        assert!(result.is_ok(), "assemble should succeed: {:?}", result);
        let data = result.unwrap();
        assert_eq!(data.len(), total as usize);
    }

    /// Regression test: the `Stream` impl must wait for the overflow fragment
    /// instead of silently ending the stream early.
    ///
    /// Counterpart to `test_assemble_waits_for_overflow_fragment` above. That
    /// test pins the `assemble()` path, which was fixed after it truncated
    /// River web-app payloads. `poll_next` had the same defect and was NOT
    /// fixed, and it is the path relays use: `pipe_stream` forwards a GET/PUT
    /// response hop-by-hop via `inbound_handle.stream()`.
    ///
    /// The mechanism: `is_complete()` was then `contiguous >= base fragment
    /// count` (it is now measured in bytes). When the sender embeds metadata in
    /// fragment #1 (fix #2757) that fragment carries a reduced payload, so the
    /// sender emits `base + 1` fragments. `is_complete()` therefore fires one
    /// fragment EARLY — while the final overflow fragment is still in flight.
    /// A consumer polling in that window saw `is_complete() && get(next) == None`
    /// and returned `Poll::Ready(None)`, ending the relayed stream short of its
    /// advertised `total_length_bytes`. The downstream peer then sits in
    /// `assemble()` waiting for a fragment that will never be sent and fails
    /// with `StreamError::InactivityTimeout` — "stream assembly: no fragments
    /// received within inactivity timeout".
    ///
    /// Polling is driven manually with a no-op waker so the assertion lands on
    /// the exact poll in that window; there is no sleep and no timing race.
    #[test]
    fn test_stream_waits_for_overflow_fragment() {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;
        use futures::StreamExt;

        // Same shape as the sender: fragment #1 carries a reduced payload
        // because metadata is embedded, so `base + 1` fragments are needed.
        let total = (FRAGMENT_PAYLOAD_SIZE * 3) as u64;
        let handle = StreamHandle::new(make_stream_id(), total);

        let reduced_payload = FRAGMENT_PAYLOAD_SIZE / 2;
        let remaining = total as usize - reduced_payload;
        let overflow_size = remaining - 2 * FRAGMENT_PAYLOAD_SIZE;

        handle
            .push_fragment(1, Bytes::from(vec![1u8; reduced_payload]))
            .unwrap();
        handle
            .push_fragment(2, Bytes::from(vec![2u8; FRAGMENT_PAYLOAD_SIZE]))
            .unwrap();
        handle
            .push_fragment(3, Bytes::from(vec![3u8; FRAGMENT_PAYLOAD_SIZE]))
            .unwrap();

        // The bytes present are short of `total`, so the buffer is not
        // complete (completion is measured in bytes).
        assert!(!handle.is_complete());
        assert!(handle.try_assemble().is_none());

        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        let mut stream = handle.stream();

        let mut yielded = 0usize;
        for expected in [
            reduced_payload,
            FRAGMENT_PAYLOAD_SIZE,
            FRAGMENT_PAYLOAD_SIZE,
        ] {
            match stream.poll_next_unpin(&mut cx) {
                Poll::Ready(Some(Ok(data))) => {
                    assert_eq!(data.len(), expected);
                    yielded += data.len();
                }
                other @ (Poll::Ready(_) | Poll::Pending) => {
                    panic!("expected fragment of {expected} bytes, got {other:?}")
                }
            }
        }

        // The defect: with the overflow fragment not yet arrived, this poll
        // returned `Ready(None)` and the relay ended the stream having
        // forwarded only `yielded` of `total` bytes.
        match stream.poll_next_unpin(&mut cx) {
            Poll::Pending => {}
            Poll::Ready(None) => panic!(
                "stream ended early: forwarded {yielded} of {total} bytes. \
                 `is_complete()` fires at the base fragment count, so the \
                 overflow fragment was still in flight; ending here truncates \
                 the relayed stream and strands the downstream peer in \
                 assemble() until its inactivity timeout."
            ),
            other => panic!("expected Pending while awaiting the overflow fragment, got {other:?}"),
        }

        // Overflow arrives: the stream must deliver it and only then end.
        handle
            .push_fragment(4, Bytes::from(vec![4u8; overflow_size]))
            .unwrap();

        match stream.poll_next_unpin(&mut cx) {
            Poll::Ready(Some(Ok(data))) => {
                assert_eq!(data.len(), overflow_size);
                yielded += data.len();
            }
            other @ (Poll::Ready(_) | Poll::Pending) => {
                panic!("expected the overflow fragment, got {other:?}")
            }
        }

        assert_eq!(
            yielded, total as usize,
            "the stream must forward every advertised byte"
        );
        assert!(matches!(stream.poll_next_unpin(&mut cx), Poll::Ready(None)));
    }

    /// The contract this fix establishes, stated where a future debugger will
    /// find it: **a stream short of its advertised total stalls; it does not
    /// end.**
    ///
    /// This case used to live in the tree by accident.
    /// `test_streaming_inbound_stream_basic` advertised 15 bytes while pushing
    /// 5, and correcting that data removed the only in-tree artefact of the
    /// behaviour. Without something naming it, the next person to hit a stall
    /// while debugging has every incentive to "fix" it by re-widening the
    /// condition — which is precisely the truncation #5270 removed, restored.
    ///
    /// The stall is deliberate. It is what makes `poll_next` agree with
    /// `assemble()`, which returns `None` for this same buffer rather than
    /// handing back a short result. Ending the stream instead would forward a
    /// truncated payload while reporting success, and strand the downstream
    /// peer in `assemble()` until its inactivity timeout. A caller that cannot
    /// wait forever bounds the wait — `pipe_stream` wraps this in a `select!`
    /// against `STREAM_INACTIVITY_TIMEOUT` and reports a diagnostic failure.
    /// No conforming sender produces this shape: `send_stream` sets
    /// `total_length_bytes` from `stream_to_send.len()`.
    #[test]
    fn a_stream_short_of_its_advertised_total_stalls_rather_than_ending_early() {
        use futures::StreamExt;

        let payload = Bytes::from_static(b"hello");
        // Advertise three times what we deliver.
        let total = (payload.len() * 3) as u64;
        let handle = StreamHandle::new(make_stream_id(), total);
        handle.push_fragment(1, payload.clone()).unwrap();

        // Completion is measured in bytes, so the buffer does not call itself
        // complete; the stream must still stall rather than end.
        assert!(!handle.is_complete());
        assert!(
            handle.try_assemble().is_none(),
            "assemble() must refuse a buffer short of its total — if this ever \
             returns Some, the two paths have diverged again"
        );

        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        let mut stream = handle.stream();

        match stream.poll_next_unpin(&mut cx) {
            Poll::Ready(Some(Ok(data))) => assert_eq!(data, payload),
            other @ (Poll::Ready(_) | Poll::Pending) => {
                panic!("the delivered fragment must come out first, got {other:?}")
            }
        }

        assert!(
            matches!(stream.poll_next_unpin(&mut cx), Poll::Pending),
            "a stream short of its advertised total must STALL, not end. Ending \
             here returns Ready(None) to `pipe_stream`, which forwards a \
             truncated payload and reports a successful transfer, and the \
             downstream peer then waits in assemble() for a fragment that will \
             never arrive. If you are here because something is stalling, the \
             bug is upstream — a sender advertising more than it sent — not \
             this condition."
        );
    }

    /// The early-end path must still fire when the overflow slot is genuinely
    /// unused, or every such stream would hang until its inactivity timeout.
    ///
    /// This is the case the `is_complete() && get(next).is_none()` check exists
    /// for: when fragment #1 carries a full payload the sender emits exactly
    /// `base` fragments and the extra allocated slot stays empty forever.
    #[test]
    fn test_stream_ends_when_overflow_slot_unused() {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;
        use futures::StreamExt;

        let total = (FRAGMENT_PAYLOAD_SIZE * 2) as u64;
        let handle = StreamHandle::new(make_stream_id(), total);

        handle
            .push_fragment(1, Bytes::from(vec![1u8; FRAGMENT_PAYLOAD_SIZE]))
            .unwrap();
        handle
            .push_fragment(2, Bytes::from(vec![2u8; FRAGMENT_PAYLOAD_SIZE]))
            .unwrap();

        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        let mut stream = handle.stream();

        let mut yielded = 0usize;
        for _ in 0..2 {
            match stream.poll_next_unpin(&mut cx) {
                Poll::Ready(Some(Ok(data))) => yielded += data.len(),
                other @ (Poll::Ready(_) | Poll::Pending) => {
                    panic!("expected a fragment, got {other:?}")
                }
            }
        }
        assert_eq!(yielded, total as usize);

        // All advertised bytes delivered and slot 3 will never be filled: the
        // stream must end rather than wait.
        assert!(
            matches!(stream.poll_next_unpin(&mut cx), Poll::Ready(None)),
            "stream must end once every advertised byte has been forwarded, \
             even though the allocated overflow slot is still empty"
        );
    }

    /// Intentionally mixes `stream_with_reclaim()` with `stream()` and
    /// `try_assemble()` on forks/clones of the same `StreamHandle`: while the
    /// single-consumer contract says callers should not rely on the non-reclaim
    /// reader receiving every fragment, safe Rust must never exhibit UB or data
    /// corruption when they race concurrently.
    #[test]
    fn concurrent_stream_assemble_and_stream_with_reclaim_are_sound() {
        use super::super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;
        use std::sync::Barrier;
        use std::thread;

        let frag_count = 300usize;
        let payload_len = FRAGMENT_PAYLOAD_SIZE;
        let total = (frag_count * payload_len) as u64;
        let expected_full: Vec<u8> = (1..=frag_count)
            .flat_map(|i| std::iter::repeat_n((i & 0xff) as u8, payload_len))
            .collect();

        for _ in 0..20 {
            let handle = StreamHandle::new(make_stream_id(), total);
            for i in 1..=frag_count {
                handle
                    .push_fragment(i as u32, Bytes::from(vec![(i & 0xff) as u8; payload_len]))
                    .unwrap();
            }

            let barrier = Arc::new(Barrier::new(3));

            let h_stream = handle.fork();
            let bar_stream = Arc::clone(&barrier);
            let t_stream = thread::spawn(move || {
                let mut s = h_stream.stream();
                let waker = futures::task::noop_waker();
                let mut cx = Context::from_waker(&waker);
                bar_stream.wait();
                let mut idx = 1usize;
                loop {
                    match s.poll_next_unpin(&mut cx) {
                        Poll::Ready(Some(Ok(chunk))) => {
                            assert_eq!(chunk.len(), payload_len);
                            assert!(chunk.iter().all(|&b| b == (idx & 0xff) as u8));
                            idx += 1;
                        }
                        Poll::Ready(Some(Err(e))) => {
                            panic!("unexpected stream error at fragment {idx}: {e:?}");
                        }
                        Poll::Ready(None) => {
                            assert_eq!(idx - 1, frag_count);
                            break;
                        }
                        Poll::Pending => {
                            // Allowed only when `t_reclaim` already reclaimed
                            // fragment `idx` before this reader reached it.
                            assert!(idx <= frag_count);
                            break;
                        }
                    }
                }
            });

            let h_asm = handle.clone();
            let bar_asm = Arc::clone(&barrier);
            let exp_asm = expected_full.clone();
            let t_asm = thread::spawn(move || {
                bar_asm.wait();
                if let Some(assembled) = h_asm.try_assemble() {
                    assert_eq!(assembled, exp_asm);
                }
            });

            let h_reclaim = handle.fork();
            let bar_reclaim = Arc::clone(&barrier);
            let t_reclaim = thread::spawn(move || {
                let mut s = h_reclaim.stream_with_reclaim();
                let waker = futures::task::noop_waker();
                let mut cx = Context::from_waker(&waker);
                bar_reclaim.wait();
                let mut idx = 1usize;
                loop {
                    match s.poll_next_unpin(&mut cx) {
                        Poll::Ready(Some(Ok(chunk))) => {
                            assert_eq!(chunk.len(), payload_len);
                            assert!(chunk.iter().all(|&b| b == (idx & 0xff) as u8));
                            idx += 1;
                        }
                        Poll::Ready(Some(Err(e))) => {
                            panic!("unexpected reclaim stream error at fragment {idx}: {e:?}");
                        }
                        Poll::Ready(None) => {
                            assert_eq!(idx - 1, frag_count);
                            break;
                        }
                        Poll::Pending => {
                            panic!(
                                "sole reclaiming consumer stalled at fragment {idx} of {frag_count}"
                            );
                        }
                    }
                }
            });

            t_stream.join().unwrap();
            t_asm.join().unwrap();
            t_reclaim.join().unwrap();
        }
    }
}
