//! The per-connection boundary between the transport and the node.
//!
//! Once a connection is established, everything above the transport (the
//! network bridge and, through it, the operations) talks to it only through
//! [`PeerConnectionApi`] and the types in this module. The UDP transport is
//! the only implementation. A second one could not yet implement this trait
//! alone, because the boundary still carries UDP assumptions.
//!
//! # Known UDP assumptions still in the boundary
//!
//! - The node opens a transport as a [`TransportHandle`], but only the UDP
//!   transport can be opened (`open_udp_transport`), and its tuning
//!   (`UdpTransportConfig`: bandwidth limits, LEDBAT slow-start threshold,
//!   congestion control) is UDP-specific.
//! - The node matches an accepted connection to its pending expectations by
//!   `SocketAddr` (`InboundMatcher` in `handshake.rs`).
//! - [`ListenerExit::Error`] carries a UDP-shaped [`TransportError`], and the
//!   event loop's log lines for a stopped listener still say "UDP listen
//!   task".
//! - [`OutboundConnector::connect`] carries UDP shape: it is split into
//!   enqueue and handshake stages
//!   because the UDP listener takes requests through a bounded queue (a
//!   QUIC transport would be a single `connect().await`), and it dials by
//!   the X25519 [`TransportPublicKey`] where QUIC identifies a peer by its
//!   certificate.
//! - [`TransportError`]: the UDP transport's own errors (socket send and
//!   I/O failures, handshake decryption, its wire encoding) sit inside the
//!   opaque [`TransportError::Udp`], which nothing above the transport can
//!   look into; the bridge classifies errors only through
//!   [`TransportError::scope`] and constructs only neutral variants. That
//!   last part is a convention nothing enforces: the public `From` impls for
//!   `io::Error`, `bincode::Error` and `DecryptionError` still turn a plain
//!   `?` anywhere into `Udp(..)`, and node code must not rely on them. The
//!   other variants are transport-neutral, including `ProtocolVersionMismatch`
//!   (version negotiation exists under any transport), whose Display text is
//!   parsed by `network_status::classify_transport_error`.
//! - Stream ids are chosen by the SENDER ([`StreamId::next`]), not by the
//!   transport: this is deliberate and stays (see [`StreamId`]).
//! - [`IncomingStream`] reports progress in fragments
//!   ([`IncomingStream::received_fragments`]), and its errors are
//!   `StreamError`.
//! - [`IncomingStream`] and [`IncomingChunks`] still wrap concrete UDP types
//!   (`StreamHandle`, `StreamingInboundStream`); a second transport turns
//!   them into an enum or a trait object.
//! - A pipe must forward fragments the receiver accepts: every fragment but
//!   #1 and the last exactly full, within `ceil(total / F) + 1` slots. The
//!   UDP pipe re-chunks its input to that (`Rechunk` in `outbound_stream.rs`).
//! - [`IncomingStream::total_bytes`] assumes a length declared up front. UDP
//!   carries it in every fragment; under QUIC the per-stream header that
//!   carries the [`StreamId`] would carry it too.
//! - [`IncomingStream::fork`] promises an independent reader that replays the
//!   stream from its start, so a QUIC transport would need a tee buffer.
//! - Why a connection closed is read out of band, through
//!   [`PeerConnectionApi::close_reason`] after `recv` fails, rather than
//!   carried by the error.
//! - [`CloseReason::InboundStreamRefusals`] is a concept of the UDP
//!   transport's fragment-based inbound stream registry.
//! - Peers are identified by `SocketAddr`.

use std::net::SocketAddr;
use std::sync::Arc;

use futures::Future;

use super::peer_connection::streaming::{StreamCharge, StreamHandle};
use super::peer_connection::streaming_buffer::LockFreeStreamBuffer;
use super::{TransportError, TransportPublicKey};

/// Names one stream sent with [`PeerConnectionApi::send_stream_data`] or
/// [`PeerConnectionApi::pipe_stream_data`].
///
/// The SENDER chooses it ([`StreamId::next`]) and announces it in an
/// operations message (e.g. `GetMsg::ResponseStreaming`); the receiver
/// claims the stream from its [`InboundStreamRegistry`] by (sender address,
/// `StreamId`). So **every transport must deliver the sender's `StreamId`
/// with the stream**: the UDP transport puts it in every fragment, and a QUIC
/// transport would write it in a per-stream header ahead of the payload,
/// since QUIC's own stream ids are assigned by the transport and cannot be
/// chosen by the sender.
///
/// On the wire it is a `u32`, serialized transparently, and its values are
/// part of the protocol with existing peers. Ids from [`StreamId::next`] have
/// the top bit set; ids without it belong to a transport's own streams
/// ([`StreamId::next_transport_internal`]). The UDP transport relies on that
/// split to route a stream (see [`StreamId::is_caller_named`]).
///
/// Both allocators share one counter (the thread's or the process's, see
/// below) that lives in the low 31 bits ([`COUNTER_MASK`]); the top bit is
/// set or cleared by the allocator, never by the counter. It used to be a
/// plain per-thread `u32` starting at `thread_index *
/// 100_000`, and `thread_index` grows by one for every thread that ever
/// allocates, so a node creating a few threads a minute (tokio's blocking pool
/// and `block_in_place` replacements) passed index 21,475 after a few days of
/// uptime. From then on every transport-internal id carried the top bit, the
/// receiver routed it as a caller-named operations stream that nothing claims,
/// and every oversized message the node sent was silently dropped (#6143).
///
/// Where the counter lives depends on the thread (#6270). A node's own
/// threads share ONE process-wide counter, so no two streams it sends carry
/// the same id until 2^31 have been allocated. A per-thread counter starting
/// at the thread's 100,000-id block let a long-lived worker run into a newer
/// thread's block, and two streams on one connection could then share an id:
/// the receiver drops the second as already completed. A simulation thread
/// (one with a [`GlobalRng`] seed) and a test that calls
/// [`StreamId::reset_counter`] keep a per-thread block instead. A thread
/// enters block mode at its first allocation while seeded, or at a reset, and
/// stays in it for its life (clearing the seed does not end it); an unseeded
/// thread that has not reset uses the process counter. A simulation's ids are
/// deterministic when its thread resets the counter after seeding, as
/// `setup_deterministic_state` does. The process counter starts at 2^30 or
/// above, past the block every seeded thread uses (seeding pins the thread
/// index to 0), so a seeded and an unseeded thread in one test process do not
/// hand out the same ids either. Its exact start is random
/// ([`process_counter_start`]).
///
/// [`GlobalRng`]: crate::config::GlobalRng
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[repr(transparent)]
#[serde(transparent)]
pub struct StreamId(pub(in crate::transport) u32);

/// A deterministic thread's counter starts at its thread index's block.
/// Seeding pins the thread index to 0, so every seeded thread starts at 0;
/// threads that reset the counter without a seed start apart and overlap
/// after `STREAM_ID_BLOCK` allocations on one thread.
const STREAM_ID_BLOCK: u32 = 100_000;

/// Top bit of ids from [`StreamId::next`].
const CALLER_NAMED_BIT: u32 = 0x8000_0000;

/// The bits the shared counter may occupy. Keeping the counter below the top
/// bit is what makes [`StreamId::is_caller_named`] reliable: the bit is only
/// ever set by [`StreamId::next`].
const COUNTER_MASK: u32 = !CALLER_NAMED_BIT;

/// Where a deterministic thread `idx`'s counter starts: its block, wrapped
/// into the 31-bit counter space. Identical to the old `idx * 100_000` for
/// every index below 21,475, so simulation ids are unchanged.
fn block_start(idx: u64) -> u32 {
    (idx.wrapping_mul(u64::from(STREAM_ID_BLOCK)) & u64::from(COUNTER_MASK)) as u32
}

thread_local! {
    /// `Some` when this thread allocates from its own deterministic block (a
    /// seeded simulation thread, or a test that reset the counter); `None`
    /// when it draws from [`PROCESS_STREAM_COUNTER`].
    static STREAM_ID_COUNTER: std::cell::Cell<Option<u32>> =
        const { std::cell::Cell::new(None) };
}

/// The counter every unseeded thread of this process draws from, read
/// through [`process_counter_id`]. Set to a [`process_counter_start`] at the
/// first draw.
static PROCESS_STREAM_COUNTER: std::sync::OnceLock<std::sync::atomic::AtomicU32> =
    std::sync::OnceLock::new();

/// A process counter at a random [`process_counter_start`].
fn new_process_counter() -> std::sync::atomic::AtomicU32 {
    process_counter_start(crate::config::GlobalRng::random_u32()).into()
}

/// The process counter's start for a random draw `r`: 2^30 plus the top 29
/// bits of `r`.
///
/// Random because a node that restarts on the same address would otherwise
/// repeat its previous run's ids, and a peer that remembers those can take the
/// new streams for duplicates. At least 2^30, above every block a simulation
/// uses (a seeded thread starts at 0 and would need 2^30 allocations to get
/// there), and at least 2^29 allocations short of wrapping to 0.
fn process_counter_start(r: u32) -> u32 {
    (1 << 30) + (r >> 3)
}

/// The id for a raw value of [`PROCESS_STREAM_COUNTER`]: its low 31 bits, so
/// the counter wraps after 2^31 allocations without reaching the
/// caller-named bit (the u32 wraps at 2^32, a multiple of 2^31, so the
/// sequence stays continuous).
fn process_counter_id(raw: u32) -> u32 {
    raw & COUNTER_MASK
}

fn next_stream_counter() -> u32 {
    STREAM_ID_COUNTER.with(|c| {
        let v = match c.get() {
            Some(v) => v,
            None if crate::config::GlobalRng::is_seeded() => {
                block_start(crate::config::GlobalRng::thread_index())
            }
            None => {
                let counter = PROCESS_STREAM_COUNTER.get_or_init(new_process_counter);
                return process_counter_id(
                    counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
                );
            }
        };
        c.set(Some(v.wrapping_add(1) & COUNTER_MASK));
        v
    })
}

impl StreamId {
    /// A fresh id for a stream this node sends with `send_stream_data` or
    /// `pipe_stream_data`.
    pub fn next() -> Self {
        Self(next_stream_counter() | CALLER_NAMED_BIT)
    }

    /// A fresh id for a stream a transport opens for its own purposes (the
    /// UDP transport's oversized messages). It never has the top bit, so it
    /// is always distinct from ids from [`Self::next`]. The counter is
    /// already kept below the bit; the mask here keeps that true at the one
    /// place receivers depend on it, whatever the counter does.
    pub(crate) fn next_transport_internal() -> Self {
        Self(next_stream_counter() & COUNTER_MASK)
    }

    /// Whether this id came from [`Self::next`]: a stream named by the
    /// sender's caller rather than by its transport.
    pub(crate) fn is_caller_named(&self) -> bool {
        self.0 & CALLER_NAMED_BIT != 0
    }

    /// Reset the stream ID counter to initial state for this thread.
    /// Thread-local, so safe for parallel test execution.
    ///
    /// The thread then allocates from its own deterministic block, starting
    /// at its thread index's block, instead of the process-wide counter, for
    /// the rest of its life. For simulations and tests only: on a node's own
    /// thread it would bring back the per-thread blocks whose overlap #6270
    /// fixed.
    pub fn reset_counter() {
        let idx = crate::config::GlobalRng::thread_index();
        STREAM_ID_COUNTER.with(|c| c.set(Some(block_start(idx))));
    }

    /// Put this thread's counter where thread `idx` would start, so a test can
    /// allocate as the thread of a node that has been up for days.
    #[cfg(test)]
    pub(crate) fn reset_counter_as_thread(idx: u64) {
        STREAM_ID_COUNTER.with(|c| c.set(Some(block_start(idx))));
    }
}

impl std::fmt::Display for StreamId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

#[cfg(test)]
impl<'a> arbitrary::Arbitrary<'a> for StreamId {
    fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
        Ok(Self(u.arbitrary()?))
    }
}

// =============================================================================
// Type-erased peer connection trait
// =============================================================================
//
// This trait abstracts over `PeerConnection<S>` so the event loop works with
// connections without being generic over the socket type: the same event loop
// code serves production (UdpTransportSocket) and testing (InMemorySocket).

/// Outcome carried by the stream-completion oneshot of
/// [`PeerConnectionApi::send_stream_data`].
///
/// The broadcast queue, its main user, holds a semaphore permit while a
/// streaming broadcast is in flight and releases it when the completion signal
/// fires. Historically the signal was a bare `()` and the queue treated *any*
/// signal as a successful delivery (issue #4235). That conflated two unrelated
/// facts:
///
/// 1. **Permit release** — the permit MUST be released in every terminal case
///    (delivered, dropped, timed out) so concurrency slots are never leaked.
/// 2. **Delivery success** — only an actual transfer completion should refresh
///    the peer's interest TTL and cache its summary.
///
/// Several drop paths (peer channel closed, congestion timeout per #4145,
/// no connection, transport send error) fire the signal purely to release the
/// permit. Carrying an explicit outcome lets the queue release the permit in
/// all cases while only treating `Delivered` as a real send.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamSendOutcome {
    /// All stream fragments were transmitted (the last fragment was handed to
    /// the packet sender). Signaled after the final fragment leaves the sender,
    /// NOT after a receiver ACK — this path has no end-to-end delivery
    /// acknowledgement. It is the strongest "the send actually happened" signal
    /// the broadcast queue can observe, as distinct from the message being
    /// dropped before/while transmitting. On a QUIC path this is a stream the
    /// peer acknowledged whole; one whose acknowledgement did not come back is
    /// `Dropped`, though it is not sent again.
    Delivered,
    /// The stream fragment was dropped before/while transferring (channel
    /// closed, congestion timeout, no connection, transport send error). The
    /// permit is released but the message was NOT delivered.
    Dropped,
    /// Not delivered: the stream was failed because its next fragment could
    /// not be sent within the node-wide egress deadline. A `Dropped` with a
    /// named cause, kept apart so the node can attribute these abandons to a
    /// contract (#6143); the transport logs them per stream at debug only.
    EgressAbandoned,
}

/// How the transport carried one message given to
/// [`PeerConnectionApi::send_bytes_observed`] (#6143).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ObservedSend {
    /// One packet on the UDP session. It is retransmitted until acknowledged
    /// or abandoned, but nothing reports which, so its fate is not observed.
    Short,
    /// A stream on the UDP session. The `completion_tx` handed in reports its
    /// fate: `Delivered` once the last fragment leaves the sender (NOT a
    /// receiver acknowledgement), otherwise a drop.
    Stream,
    /// A path that reports no per-message fate: the QUIC data path, or an
    /// implementation that does not observe. `completion_tx` is dropped.
    Unobserved,
}

/// Everything the node holds of an open transport.
pub(crate) struct TransportHandle {
    /// Opens outbound connections.
    pub(crate) connector: Arc<dyn OutboundConnector>,
    /// Yields inbound connections.
    pub(crate) acceptor: Box<dyn InboundAcceptor>,
    /// Resolves when the transport's listener stops. The node treats that as
    /// fatal.
    pub(crate) listener: ListenerLiveness,
    /// Whether the transport built a QUIC endpoint (`transport-quic` on and
    /// the endpoint bound). Only then does the node give a connection's
    /// transport its peer key, which only a QUIC upgrade reads.
    pub(crate) quic_endpoint: bool,
    /// This node's QUIC endpoint, as it goes up and down: what decides
    /// whether the node can set up a QUIC-native connection now.
    pub(crate) quic_availability: super::quic::QuicAvailabilityWatch,
    /// Shared live-reconfigurable egress cap attached to this transport's
    /// socket, if any.
    pub(crate) egress_cap: Option<Arc<super::EgressCap>>,
}

/// Resolves, once, when the transport's listener stops.
pub(crate) type ListenerLiveness = std::pin::Pin<Box<dyn Future<Output = ListenerExit> + Send>>;

/// How a transport's listener stopped.
#[derive(Debug)]
pub(crate) enum ListenerExit {
    /// It returned this error.
    Error(TransportError),
    /// It panicked; the message is the join error's text.
    Panicked(String),
    /// It was cancelled; the message is the join error's text.
    Cancelled(String),
    /// The listener is still running, but this gateway's QUIC endpoint died
    /// and the node is set to exit for its supervisor to restart it
    /// (`quic::liveness::gateway_quic_restarts`).
    QuicEndpointDown,
    /// The listener is still running, but this gateway started with QUIC
    /// kept off by the crash-loop breaker and the cooldown has ended: the
    /// node exits for its supervisor to restart it with QUIC on.
    QuicCooldownEnded,
}

/// The error that ends the event loop when a gateway exits on purpose for
/// its supervisor to restart it with a working QUIC endpoint
/// ([`ListenerExit::QuicEndpointDown`], [`ListenerExit::QuicCooldownEnded`]).
/// The node's fatal-listener path recognises it, so the exit is logged as
/// the planned restart it is.
#[derive(Debug)]
pub(crate) struct GatewayQuicRestart {
    pub reason: &'static str,
}

impl std::fmt::Display for GatewayQuicRestart {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "gateway restart for QUIC: {}", self.reason)
    }
}

impl std::error::Error for GatewayQuicRestart {}

impl ListenerExit {
    /// Classify a listener task's join result.
    pub(crate) fn from_join(result: Result<TransportError, tokio::task::JoinError>) -> Self {
        match result {
            Ok(error) => ListenerExit::Error(error),
            Err(join_err) if join_err.is_panic() => ListenerExit::Panicked(join_err.to_string()),
            Err(join_err) => ListenerExit::Cancelled(join_err.to_string()),
        }
    }
}

/// Yields connections that remote peers opened to this node. The node owns
/// one as `Box<dyn InboundAcceptor>`.
pub(crate) trait InboundAcceptor: Send {
    /// The next inbound connection, or `None` once the transport has stopped
    /// accepting. Cancel-safe: dropping the future before it completes loses
    /// no connection, so it may be polled inside `select!`.
    fn next_connection(&mut self) -> NextConnection<'_>;
}

/// What [`InboundAcceptor::next_connection`] returns.
pub(crate) type NextConnection<'a> =
    std::pin::Pin<Box<dyn Future<Output = Option<Box<dyn PeerConnectionApi>>> + Send + 'a>>;

/// The second stage of [`OutboundConnector::connect`]: resolves when the
/// handshake completes or fails.
pub(crate) type PendingConnection = std::pin::Pin<
    Box<dyn Future<Output = Result<Box<dyn PeerConnectionApi>, TransportError>> + Send>,
>;

/// Opens outbound connections. The node holds one as
/// `Arc<dyn OutboundConnector>`.
pub(crate) trait OutboundConnector: Send + Sync {
    /// Ask the transport to connect to `remote_addr`, whose transport key is
    /// `remote_public_key`. `origin` says why, for telemetry only.
    ///
    /// There are two stages. The returned future hands the attempt to the
    /// transport, waiting up to the transport's bounded enqueue timeout for
    /// room in the UDP listener's queue. The [`PendingConnection`] it yields
    /// resolves when the handshake completes or fails. Both stages are covered
    /// by the node's outbound connect timeout (#5947).
    fn connect(
        &self,
        remote_public_key: TransportPublicKey,
        remote_addr: SocketAddr,
        origin: super::NatAttemptOrigin,
    ) -> std::pin::Pin<Box<dyn Future<Output = PendingConnection> + Send + '_>>;

    /// Set up a QUIC-native connection to `dial`'s peer, with no UDP session
    /// under it (#5940). One stage: the future ends when the connection has
    /// finished its Hello exchange or the setup failed, within the setup's own
    /// window (`quic::native::setup`), so no outer timeout is needed. A
    /// transport with no QUIC upgrades hub answers
    /// `NativeSetupOutcome::Unavailable`. Every end is counted as
    /// `connect_native_setup_<label>`.
    fn connect_native(&self, dial: super::NativeDial) -> NativeConnectFuture<'_>;
}

/// What [`OutboundConnector::connect_native`] returns: the connection, or
/// how the setup ended without one.
pub(crate) type NativeConnectFuture<'a> = std::pin::Pin<
    Box<
        dyn Future<Output = Result<Box<dyn PeerConnectionApi>, super::NativeSetupOutcome>>
            + Send
            + 'a,
    >,
>;

/// Why a connection's `recv` ended it, as reported by
/// [`PeerConnectionApi::close_reason`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CloseReason {
    /// Nothing arrived for the idle timeout.
    IdleTimeout,
    /// The peer had more refused inbound streams outstanding than are
    /// remembered.
    InboundStreamRefusals,
    /// A QUIC-native connection's path ended, for the reason given.
    QuicPath(QuicPathEnd),
}

/// Why a QUIC-native connection's path ended, other than the idle timeout
/// ([`CloseReason::IdleTimeout`]). A cause this node closed for is recorded
/// where it closed (`QuicCloser::close_for`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum QuicPathEnd {
    /// This node's sends kept timing out with nothing acknowledged (the
    /// path's stall count).
    Stalled,
    /// The peer acknowledged none of this node's packets while it kept
    /// sending, or stopped acknowledging data (the acknowledgement watch).
    NotAcknowledging,
    /// This node reset more sends on the connection than it remembers
    /// (`recycle::SEND_ABORT_LIMIT`).
    SendAborts,
    /// The peer held more of this node's buffer budget than it allows.
    PeerOverBudget,
    /// The peer sent data on a path that refuses it.
    RefusedData,
    /// The peer refused this node's data (`NOT_ACCEPTING_DATA`) on a path that
    /// has no UDP session to send it on instead.
    PeerRefusedData,
    /// The path's receive task panicked.
    ReceiveTaskPanicked,
    /// The peer closed the connection.
    ClosedByPeer,
    /// This node closed it for another reason (its connection was dropped).
    ClosedLocally,
    /// The connection was lost: a reset, a transport error, or an end quinn
    /// reports in any other way.
    Lost,
}

impl QuicPathEnd {
    /// Every variant, so a disconnect label can be read back
    /// (`DisconnectReason::is_peer_silence`). A variant missing here reads
    /// as not silence: a GET then ends as it did before #6637.
    pub(crate) const ALL: [Self; 10] = [
        Self::Stalled,
        Self::NotAcknowledging,
        Self::SendAborts,
        Self::PeerOverBudget,
        Self::RefusedData,
        Self::PeerRefusedData,
        Self::ReceiveTaskPanicked,
        Self::ClosedByPeer,
        Self::ClosedLocally,
        Self::Lost,
    ];

    /// Whether the path ended because the peer went silent, so the peer may
    /// be back once it is reachable again (#6637): not a close the peer
    /// chose, a reset, or one this node decided on.
    pub(crate) fn is_peer_silence(self) -> bool {
        match self {
            Self::Stalled | Self::NotAcknowledging => true,
            Self::SendAborts
            | Self::PeerOverBudget
            | Self::RefusedData
            | Self::PeerRefusedData
            | Self::ReceiveTaskPanicked
            | Self::ClosedByPeer
            | Self::ClosedLocally
            | Self::Lost => false,
        }
    }

    /// The disconnect label. None contains "timeout", "limit", "pruned" or
    /// "unresponsive", which `DisconnectReason` parses as other reasons.
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Stalled => "quic_path_stalled",
            Self::NotAcknowledging => "quic_peer_not_acknowledging",
            Self::SendAborts => "quic_send_aborts",
            Self::PeerOverBudget => "quic_peer_over_budget",
            Self::RefusedData => "quic_refused_data",
            Self::PeerRefusedData => "quic_peer_refused_data",
            Self::ReceiveTaskPanicked => "quic_receive_task_panicked",
            Self::ClosedByPeer => "quic_closed_by_peer",
            Self::ClosedLocally => "quic_closed_locally",
            Self::Lost => "quic_connection_lost",
        }
    }
}

/// An inbound stream, as the layers above the transport see it: claimed from
/// the [`InboundStreamRegistry`], read whole with [`Self::assemble`], or handed
/// back to a transport to forward with [`PeerConnectionApi::pipe_stream_data`].
///
/// Cloning gives another handle on the same stream; [`Self::fork`] gives an
/// independent reader. The representation is private: today it is the UDP
/// transport's reassembly handle, and a second transport would turn it into
/// an enum or a trait object without changing this API.
#[derive(Clone, Debug)]
pub struct IncomingStream(StreamHandle);

impl IncomingStream {
    /// Total length the sender declared for the stream, in bytes.
    pub fn total_bytes(&self) -> u64 {
        self.0.total_bytes()
    }

    /// Wait for the whole stream and return its bytes.
    pub async fn assemble(&self) -> Result<Vec<u8>, super::StreamError> {
        self.0.assemble().await
    }

    /// How long the stream took to arrive, first piece to last, once it has
    /// fully arrived; `None` before that. Measured by the transport as the
    /// pieces land, so it does not depend on when a consumer attached.
    pub fn arrival_span(&self) -> Option<std::time::Duration> {
        self.0.arrival_span()
    }

    /// An independent reader of the same stream, e.g. to pipe it onward while
    /// also assembling it locally.
    pub fn fork(&self) -> Self {
        Self(self.0.fork())
    }

    /// Units of the stream received so far, as the transport counts them
    /// (UDP: fragments). For progress reporting only.
    pub fn received_fragments(&self) -> usize {
        self.0.received_fragments()
    }

    /// Units the whole stream takes, as the transport counts them (UDP:
    /// fragments). For progress reporting only.
    pub fn total_fragments(&self) -> usize {
        self.0.total_fragments()
    }

    /// The longest gap between two pieces of this stream a consumer should
    /// wait before it gives up: `STREAM_INACTIVITY_TIMEOUT` (5 s) when the
    /// UDP transport fills it, and `streaming::quic_fragment_gap` of the
    /// path when a QUIC path does (24 round trips, at least 5 s, at most the
    /// reader's idle limit). [`Self::assemble`] applies it already; a
    /// consumer of [`Self::chunks`] brings its own timer, and uses this only
    /// if what it forwards to allows the same (the UDP pipe keeps 5 s).
    pub(crate) fn fragment_gap_limit(&self) -> std::time::Duration {
        self.0.fragment_gap_limit()
    }

    /// Whether a QUIC path fills this stream, not the UDP transport.
    pub(crate) fn is_quic_fed(&self) -> bool {
        self.0.is_quic_fed()
    }

    /// Free the stream's received bytes but keep its charge against the
    /// peer's inbound allowance until the returned value is dropped. For a
    /// consumer that has assembled the stream and still holds the result.
    /// Other readers of the stream ([`Self::fork`]) lose the bytes too.
    pub(crate) fn into_charge(self) -> StreamCharge {
        self.0.into_charge()
    }

    /// Abandon the stream: anyone waiting on it gets `StreamError::Cancelled`.
    pub(crate) fn cancel(&self) {
        self.0.cancel()
    }

    /// Whether the stream has been abandoned.
    pub(crate) fn is_cancelled(&self) -> bool {
        self.0.is_cancelled()
    }

    /// Whether this is the stream `identity` names. The registry uses it to
    /// match an orphan to the connection that received it.
    pub(crate) fn is(&self, identity: &StreamIdentity) -> bool {
        self.0.shares_buffer(&identity.0)
    }

    /// A [`StreamIdentity`] naming this stream.
    #[cfg(test)]
    pub(crate) fn identity(&self) -> StreamIdentity {
        StreamIdentity(self.0.buffer_weak())
    }

    /// The stream's data, chunk by chunk, in order, as it arrives. Chunk
    /// sizes are the receiving transport's (UDP: one per fragment). Reading
    /// does not consume the stream: [`Self::assemble`] and other readers
    /// still see all of it. See [`IncomingChunks`] for what the consumer
    /// must check itself.
    pub fn chunks(&self) -> IncomingChunks {
        IncomingChunks {
            inner: self.0.stream(),
            done: false,
        }
    }
}

/// The data of an [`IncomingStream`], from [`IncomingStream::chunks`].
///
/// - It yields `Err` once, if the stream is cancelled or fails, and then ends.
/// - It has **no inactivity timer**: if the sender stalls, it waits forever.
///   A consumer must bring its own timeout. One that forwards to a QUIC path
///   uses [`IncomingStream::fragment_gap_limit`] (the source path's gap for a
///   stream a QUIC path fills, taken when the pipe starts) for the first chunk
///   before opening the outbound stream, and clamps subsequent inter-chunk waits
///   to an estimate of the gap that path's receiver allows
///   (`QuicPath::receiver_gap`); one that forwards over UDP (the UDP pipe) keeps
///   5 s, the gap its UDP receiver allows.
/// - Under UDP it ends cleanly only once every declared byte was yielded: a
///   sender that filled every fragment slot short gets an `Err` instead
///   (#5445). A consumer should still count bytes against
///   [`IncomingStream::total_bytes`] (the UDP pipe does), since that is the
///   contract a second transport must also meet.
/// - Polling it again after dropping a `next()` future loses nothing, so it
///   may be read inside `select!`.
pub struct IncomingChunks {
    inner: super::StreamingInboundStream,
    done: bool,
}

impl futures::Stream for IncomingChunks {
    type Item = Result<bytes::Bytes, super::StreamError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        if self.done {
            return std::task::Poll::Ready(None);
        }
        let item = std::pin::Pin::new(&mut self.inner).poll_next(cx);
        if matches!(item, std::task::Poll::Ready(Some(Err(_)) | None)) {
            self.done = true;
        }
        item
    }
}

/// Names one inbound stream without keeping it alive, so a transport can say
/// which streams a connection received after it has let go of them. Two
/// [`IncomingStream`]s that are the same stream (clones or forks) both match
/// its identity; any other stream does not.
///
/// The representation is private: today it is a weak reference to the
/// reassembly buffer, which both paths fill.
#[derive(Clone, Debug)]
pub struct StreamIdentity(std::sync::Weak<LockFreeStreamBuffer>);

impl StreamIdentity {
    /// The identity of the stream reassembled into `buffer`.
    pub(in crate::transport) fn from_buffer(buffer: std::sync::Weak<LockFreeStreamBuffer>) -> Self {
        Self(buffer)
    }
}

impl From<StreamHandle> for IncomingStream {
    fn from(handle: StreamHandle) -> Self {
        Self(handle)
    }
}

/// Callback invoked once when an operations-level stream transfer finishes with
/// acknowledged delivery at the transport layer, carrying the actual
/// `bytes_transferred` (post-zstd wire bytes on QUIC `send_stream`, actual
/// forwarded bytes on QUIC `pipe_stream` and UDP). Never called when the stream
/// fails, is dropped, stalls, or ends `MaybeDelivered` without peer
/// acknowledgement (#6171).
pub(crate) type StreamDeliveryCallback = Box<dyn FnOnce(u64) + Send>;

/// Observer of an outbound stream's progress, passed into
/// [`PeerConnectionApi::send_stream_data`] and
/// [`PeerConnectionApi::pipe_stream_data`].
///
/// The transport calls [`Self::on_fragment_sent`] each time it hands one
/// fragment of the stream to the packet sender; the caller treats that as a
/// liveness signal. The call carries no timestamp: an observer that measures
/// time reads its OWN clock, so the transport's clock (with its own epoch)
/// never mixes with the observer's (#4001 single-epoch invariant). It runs on
/// the send path once per fragment, so it must not block.
pub(crate) trait StreamProgressObserver: Send + Sync {
    /// One more fragment of the stream was handed to the packet sender.
    fn on_fragment_sent(&self);
}

/// Where a connection delivers inbound operations-level streams, set with
/// [`PeerConnectionApi::set_inbound_stream_registry`].
///
/// An operations stream's fragments can arrive before the message that
/// announces it (RequestStreaming/ResponseStreaming). The connection
/// therefore hands each new stream over as soon as its first fragment
/// arrives, and the layer above claims it by `(peer address, stream id)`
/// when it processes the announcing message.
pub(crate) trait InboundStreamRegistry: Send + Sync {
    /// A new operations stream `stream_id` from `peer_addr` has started
    /// arriving; `stream` reads it as its data lands.
    fn register_inbound_stream(
        &self,
        peer_addr: SocketAddr,
        stream_id: StreamId,
        stream: IncomingStream,
    );

    /// An inbound operations stream `stream_id` from `peer_addr` was refused or
    /// failed before registration; fail any parked or late waiter immediately
    /// instead of waiting out the claim timeout.
    fn fail_inbound_stream(&self, peer_addr: SocketAddr, stream_id: StreamId);

    /// Record a live connection attached to this registry for `peer_addr` and
    /// return its monotonic generation token. Pass that token to
    /// [`Self::cancel_peer_waiters`] when the connection drops so a dropped
    /// connection never cancels waiters registered after a fast reconnect.
    fn register_connection(&self, peer_addr: SocketAddr) -> u64;

    /// The connection from `peer_addr` is gone: cancel the streams among
    /// `streams` that nobody has claimed. Each stream is matched by its
    /// [`StreamIdentity`], so a stream with the same id from another
    /// connection, or one already claimed, is left alone.
    fn cancel_unclaimed_streams(
        &self,
        peer_addr: SocketAddr,
        streams: &mut dyn Iterator<Item = (StreamId, StreamIdentity)>,
    );

    /// The connection identified by `conn_gen` from `peer_addr` has dropped:
    /// wake parked waiters belonging to that connection with `Disconnected`
    /// while sparing waiters registered for any newer connection on the same
    /// address.
    fn cancel_peer_waiters(&self, peer_addr: SocketAddr, conn_gen: u64);
}

/// When a connection last received an authenticated packet, on its UDP session
/// or on its active QUIC path, readable from outside the task that owns the
/// connection. Cheap to clone; every clone reads the same stamp.
#[derive(Clone)]
pub(crate) struct ReceiptStamp {
    last_nanos: std::sync::Arc<std::sync::atomic::AtomicU64>,
    quic_last_nanos: std::sync::Arc<std::sync::atomic::AtomicU64>,
    now_nanos: std::sync::Arc<dyn Fn() -> u64 + Send + Sync>,
}

impl ReceiptStamp {
    /// `last_nanos` and `quic_last_nanos` are the times of the last
    /// authenticated receipt on each side, and `now_nanos` reads the clock
    /// both were stamped with. `quic_last_nanos` is 0 until a path has been active; it then keeps its last
    /// write when the path ends, and ages out against `now_nanos`.
    pub(crate) fn new(
        last_nanos: std::sync::Arc<std::sync::atomic::AtomicU64>,
        quic_last_nanos: std::sync::Arc<std::sync::atomic::AtomicU64>,
        now_nanos: std::sync::Arc<dyn Fn() -> u64 + Send + Sync>,
    ) -> Self {
        Self {
            last_nanos,
            quic_last_nanos,
            now_nanos,
        }
    }

    /// Time since the connection last received an authenticated packet, on
    /// either side.
    pub(crate) fn since_last_receipt(&self) -> std::time::Duration {
        let last = self
            .last_nanos
            .load(std::sync::atomic::Ordering::Acquire)
            .max(
                self.quic_last_nanos
                    .load(std::sync::atomic::Ordering::Acquire),
            );
        std::time::Duration::from_nanos((self.now_nanos)().saturating_sub(last))
    }
}

impl std::fmt::Debug for ReceiptStamp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReceiptStamp")
            .field("since_last_receipt", &self.since_last_receipt())
            .finish()
    }
}

/// Type-erased interface for peer connections.
///
/// This trait provides the minimal interface needed by `peer_connection_listener`
/// and related event loop code to communicate with a peer. By boxing connections
/// as `Box<dyn PeerConnectionApi>`, we avoid making the event loop generic over
/// the socket type.
pub(crate) trait PeerConnectionApi: Send {
    /// Returns the remote peer's socket address.
    fn remote_addr(&self) -> SocketAddr;

    /// Returns the remote peer's negotiated protocol version, if known.
    ///
    /// `None` when the version was not exchanged (e.g. the joiner->gateway
    /// path whose `AckConnection` carries no version). Callers must treat
    /// `None` as "unsupported" when gating version-dependent message types.
    fn remote_version(&self) -> Option<(u8, u8, u16)>;

    /// When this connection last received an authenticated packet (any
    /// packet that decrypted under the session key, keepalives included, or
    /// frames on its active QUIC path, within a tick of the path's watch).
    /// `None` when the connection does not track it, as for test doubles.
    fn receipt_stamp(&self) -> Option<ReceiptStamp> {
        None
    }

    /// Why `recv` ended this connection, when the transport knows. Read
    /// after `recv` returns an error, to label the disconnect in telemetry.
    /// `None` means an ordinary transport closure. Defaults to `None` for
    /// test doubles.
    fn close_reason(&self) -> Option<CloseReason> {
        None
    }

    /// Sends one serialized message to the remote peer.
    ///
    /// `data` is the complete message, already serialized by the caller. The
    /// transport moves the bytes without interpreting them: it is the
    /// counterpart of [`Self::recv`], which hands back the same bytes at the
    /// other end. The caller knows `data.len()`, so it can attribute outbound
    /// bytes by message kind without serializing twice.
    ///
    /// Not named `send`: `PeerConnection::send<D: Serialize>` serializes its
    /// argument, and on a concrete connection it would win method resolution
    /// and serialize these bytes a second time.
    fn send_bytes(
        &mut self,
        data: Vec<u8>,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<(), TransportError>> + Send + '_>>;

    /// [`Self::send_bytes`], also saying how the message was carried and, for
    /// a stream, reporting its fate on `completion_tx`. The bytes on the wire
    /// are the same as `send_bytes` would send. Used to attribute UPDATE
    /// broadcast losses below the bridge to their contract (#6143).
    ///
    /// The default sends with `send_bytes` and observes nothing.
    fn send_bytes_observed(
        &mut self,
        data: Vec<u8>,
        completion_tx: tokio::sync::oneshot::Sender<StreamSendOutcome>,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<ObservedSend, TransportError>> + Send + '_>>
    {
        drop(completion_tx);
        let send = self.send_bytes(data);
        Box::pin(async move { send.await.map(|()| ObservedSend::Unobserved) })
    }

    /// Receives raw bytes from the remote peer.
    ///
    /// Returns one message's bytes, exactly as the remote passed them to
    /// [`Self::send_bytes`]. The caller deserializes them.
    ///
    /// Must be cancel-safe: the node polls a fresh `recv()` in a `select!`
    /// on every loop pass and drops it whenever another branch wins, so an
    /// implementation must not dequeue a message before its first `.await`
    /// that can be lost when the future is dropped.
    fn recv(
        &mut self,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Vec<u8>, TransportError>> + Send + '_>>;

    /// Sets the registry that receives this connection's inbound
    /// operations streams (see [`InboundStreamRegistry`]).
    ///
    /// This should be called by the node layer after connection establishment,
    /// before any messages are processed.
    fn set_inbound_stream_registry(&mut self, registry: std::sync::Arc<dyn InboundStreamRegistry>);

    /// The key a gateway's admitted native joiner proved in its handshake
    /// (#5940, phase B), which the node binds the connection to. `None` for
    /// any other connection.
    fn native_joiner_key(&self) -> Option<TransportPublicKey> {
        None
    }

    /// Records the peer key the node promoted this connection into the ring
    /// under. The node calls it at promotion, when the transport has a QUIC
    /// endpoint, with the key the node bound to the connection
    /// (`identity::bind`), never a key from an upgrade message. A transport
    /// that already holds a different key (the one it dialled, or one given
    /// earlier) keeps it, refuses this one and counts the refusal. A QUIC
    /// upgrade of the connection authenticates the peer against the held key.
    fn set_peer_identity(&mut self, key: TransportPublicKey);

    /// Sends raw stream data to the remote peer as the stream `stream_id`
    /// (from [`StreamId::next`]), which the transport delivers with the
    /// stream so the receiver's [`InboundStreamRegistry`] gets it under that
    /// id. The UDP transport fragments the data, and its receiver routes the
    /// fragments to the registry because the id is caller-named.
    ///
    /// If `completion_tx` is provided, it will be signaled when the stream transfer
    /// completes, carrying a [`StreamSendOutcome`] that distinguishes an
    /// actual delivery from a drop (see #4235). Used by the broadcast queue to
    /// release its semaphore permit in all cases while only treating a real
    /// delivery as a successful send.
    fn send_stream_data(
        &mut self,
        stream_id: StreamId,
        data: bytes::Bytes,
        metadata: Option<bytes::Bytes>,
        completion_tx: Option<tokio::sync::oneshot::Sender<StreamSendOutcome>>,
        progress: Option<std::sync::Arc<dyn StreamProgressObserver>>,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<(), TransportError>> + Send + '_>>;

    /// Like [`Self::send_stream_data`], plus a delivery callback invoked once
    /// when the stream transfer finishes cleanly at the transport layer with
    /// `TransferStats::bytes_transferred` (#6171). The default delegates to
    /// [`Self::send_stream_data`] (dropping the callback) for test mocks.
    fn send_stream_data_with_delivery(
        &mut self,
        stream_id: StreamId,
        data: bytes::Bytes,
        metadata: Option<bytes::Bytes>,
        completion_tx: Option<tokio::sync::oneshot::Sender<StreamSendOutcome>>,
        progress: Option<std::sync::Arc<dyn StreamProgressObserver>>,
        _on_delivered: Option<StreamDeliveryCallback>,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<(), TransportError>> + Send + '_>> {
        self.send_stream_data(stream_id, data, metadata, completion_tx, progress)
    }

    /// Pipes an inbound stream to the remote peer, forwarding its data as it
    /// arrives.
    ///
    /// Unlike `send_stream_data`, which takes complete data, this reads from an
    /// [`IncomingStream`] and forwards it incrementally without waiting for full
    /// reassembly. This enables low-latency forwarding at intermediate nodes.
    ///
    /// The `outbound_stream_id` should be created via `StreamId::next()` for
    /// operations-level routing at the receiver.
    fn pipe_stream_data(
        &mut self,
        outbound_stream_id: StreamId,
        inbound_handle: IncomingStream,
        metadata: Option<bytes::Bytes>,
        progress: Option<std::sync::Arc<dyn StreamProgressObserver>>,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<(), TransportError>> + Send + '_>>;

    /// Like [`Self::pipe_stream_data`], plus a delivery callback invoked once
    /// when the piped stream transfer finishes cleanly at the transport layer
    /// with `TransferStats::bytes_transferred` (#6171). The default delegates
    /// to [`Self::pipe_stream_data`] (dropping the callback) for test mocks.
    fn pipe_stream_data_with_delivery(
        &mut self,
        outbound_stream_id: StreamId,
        inbound_handle: IncomingStream,
        metadata: Option<bytes::Bytes>,
        progress: Option<std::sync::Arc<dyn StreamProgressObserver>>,
        _on_delivered: Option<StreamDeliveryCallback>,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<(), TransportError>> + Send + '_>> {
        self.pipe_stream_data(outbound_stream_id, inbound_handle, metadata, progress)
    }
}

#[cfg(test)]
mod stream_id_tests {
    use super::StreamId;

    /// The values are part of the wire protocol with existing peers: after
    /// `reset_counter` the two allocators share the thread's counter starting
    /// at its block, ids from `next` carry the top bit, and transport-internal
    /// ids do not. These are exactly the values a simulation thread got
    /// before `StreamId` moved into the boundary.
    #[test]
    fn stream_id_values_are_unchanged() {
        StreamId::reset_counter();
        let base = super::block_start(crate::config::GlobalRng::thread_index());
        let internal = StreamId::next_transport_internal();
        let named = StreamId::next();
        let internal_again = StreamId::next_transport_internal();
        assert_eq!(internal.0, base);
        assert_eq!(named.0, (base + 1) | 0x8000_0000);
        assert_eq!(internal_again.0, base + 2);
        assert!(named.is_caller_named());
        assert!(!internal.is_caller_named());
        assert!(!internal_again.is_caller_named());
    }

    /// #6143: a node's thread indices keep growing for its whole uptime, and
    /// from index 21,475 on, `idx * 100_000` reaches the top bit. Every thread
    /// must still hand out transport-internal ids WITHOUT it, and caller-named
    /// ids WITH it, including across the counter wrapping. Index 24,160 is the
    /// one Ian's laptop was allocating from on 2026-11-13, read back from its
    /// logged stream ids.
    #[test]
    fn transport_internal_ids_never_carry_the_caller_named_bit() {
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                StreamId::reset_counter();
            }
        }
        let _reset = Reset;
        for idx in [
            0u64,
            21_474,
            21_475,
            24_160,
            42_949,
            42_950,
            64_425,
            1 << 40,
        ] {
            StreamId::reset_counter_as_thread(idx);
            for _ in 0..3 {
                let internal = StreamId::next_transport_internal();
                let named = StreamId::next();
                assert!(!internal.is_caller_named(), "idx {idx}: {internal:?}");
                assert!(named.is_caller_named(), "idx {idx}: {named:?}");
            }
        }
        // The counter wraps inside the 31-bit space instead of into the bit.
        super::STREAM_ID_COUNTER.with(|c| c.set(Some(super::COUNTER_MASK)));
        assert_eq!(StreamId::next_transport_internal().0, super::COUNTER_MASK);
        assert_eq!(
            super::STREAM_ID_COUNTER.with(|c| c.get()),
            Some(0),
            "wrapped to 0"
        );
        assert!(!StreamId::next_transport_internal().is_caller_named());
        // The allocator clears the bit itself, even from a counter that holds it.
        super::STREAM_ID_COUNTER.with(|c| c.set(Some(0x8000_0005)));
        assert_eq!(StreamId::next_transport_internal().0, 5);
    }

    /// Every thread index below 21,475 keeps the block start it always had,
    /// `idx * 100_000`, so simulation ids are unchanged.
    #[test]
    fn block_starts_below_the_old_overflow_are_unchanged() {
        for idx in 0u64..21_475 {
            assert_eq!(super::block_start(idx), idx as u32 * 100_000, "idx {idx}");
        }
    }

    /// A seeded (simulation) thread still allocates from its own block, so
    /// its ids are deterministic, and past index 21,475 that block stays
    /// below the caller-named bit (#6143).
    #[test]
    fn a_seeded_thread_with_a_high_index_allocates_from_its_block() {
        std::thread::spawn(|| {
            crate::config::GlobalRng::set_seed(7);
            crate::config::GlobalRng::pin_thread_index_for_test(24_160);
            let first = StreamId::next_transport_internal();
            let second = StreamId::next();
            crate::config::GlobalRng::clear_seed();
            assert!(!first.is_caller_named(), "{first:?}");
            assert_eq!(first.0, super::block_start(24_160));
            assert_eq!(second.0, (super::block_start(24_160) + 1) | 0x8000_0000);
        })
        .join()
        .unwrap();
    }

    /// #6270: a node's own threads share one counter, so two threads never
    /// hand out the same id. Per-thread blocks did: thread 21,475's block
    /// starts 16,352 ids into thread 0's, so once thread 0 had allocated that
    /// many, the next id from thread 21,475 was one thread 0 had already
    /// used, and two streams on one connection could share it.
    #[test]
    fn unseeded_threads_never_hand_out_the_same_id() {
        let first = std::thread::spawn(|| {
            crate::config::GlobalRng::pin_thread_index_for_test(0);
            (0..=16_353)
                .map(|_| StreamId::next_transport_internal().0)
                .collect::<std::collections::HashSet<_>>()
        })
        .join()
        .unwrap();
        let later = std::thread::spawn(|| {
            crate::config::GlobalRng::pin_thread_index_for_test(21_475);
            let internal = StreamId::next_transport_internal();
            let named = StreamId::next();
            (internal, named)
        })
        .join()
        .unwrap();
        assert_eq!(first.len(), 16_354, "thread 0 repeated an id");
        assert!(!later.0.is_caller_named() && later.1.is_caller_named());
        assert!(!first.contains(&later.0.0), "{:?} reused", later.0);
        assert!(
            !first.contains(&(later.1.0 & super::COUNTER_MASK)),
            "{:?} reused",
            later.1
        );
    }

    /// Two runs of a node start their ids at different points, so a peer that
    /// remembers the first run's ids does not mistake the second's for them.
    #[test]
    fn each_run_starts_its_process_counter_at_a_random_point() {
        let starts: std::collections::HashSet<u32> = std::thread::spawn(|| {
            (0..8)
                .map(|_| super::new_process_counter().into_inner())
                .collect()
        })
        .join()
        .unwrap();
        // Eight draws of 29 random bits: all equal once in 2^203 runs.
        assert!(starts.len() > 1, "{starts:?}");
    }

    /// The start stays at or above 2^30 and well short of the wrap at 2^31.
    #[test]
    fn the_process_counter_start_follows_the_random_draw() {
        assert_eq!(super::process_counter_start(0), 1 << 30);
        assert_eq!(
            super::process_counter_start(u32::MAX),
            (1 << 30) + (1 << 29) - 1
        );
        assert_ne!(
            super::process_counter_start(8),
            super::process_counter_start(16)
        );
    }

    /// An unseeded thread draws from the process counter, which starts at
    /// 2^30 or above, and a seeded one from block 0, so the two cannot meet in
    /// a test process (one never allocates 2^30 ids).
    #[test]
    fn unseeded_and_seeded_threads_allocate_from_separate_ranges() {
        let unseeded = std::thread::spawn(StreamId::next_transport_internal)
            .join()
            .unwrap();
        assert!(unseeded.0 >= 1 << 30, "{unseeded:?}");
        let seeded = std::thread::spawn(|| {
            crate::config::GlobalRng::set_seed(5);
            let id = StreamId::next_transport_internal();
            crate::config::GlobalRng::clear_seed();
            id
        })
        .join()
        .unwrap();
        assert_eq!(seeded.0, 0);
    }

    /// The process counter yields its low 31 bits, so it wraps from
    /// 2^31 - 1 back to 0 without ever reaching the caller-named bit.
    #[test]
    fn the_process_counter_wraps_below_the_caller_named_bit() {
        assert_eq!(super::process_counter_id(0), 0);
        assert_eq!(super::process_counter_id(1 << 30), 1 << 30);
        assert_eq!(super::process_counter_id(0x7FFF_FFFF), 0x7FFF_FFFF);
        assert_eq!(super::process_counter_id(0x8000_0000), 0);
        assert_eq!(super::process_counter_id(u32::MAX), 0x7FFF_FFFF);
    }

    /// A `StreamId` is serialized as its bare `u32`, as before.
    #[test]
    fn stream_id_serializes_as_a_bare_u32() {
        let id = StreamId(0x8000_0007);
        assert_eq!(
            bincode::serialize(&id).unwrap(),
            bincode::serialize(&0x8000_0007u32).unwrap()
        );
        assert_eq!(
            bincode::deserialize::<StreamId>(&bincode::serialize(&0x8000_0007u32).unwrap())
                .unwrap(),
            id
        );
    }
}

#[cfg(test)]
mod incoming_stream_tests {
    use super::{IncomingStream, StreamId};
    use crate::transport::StreamError;
    use crate::transport::peer_connection::streaming::StreamHandle;
    use crate::transport::peer_connection::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;

    fn handle_with(fragments: usize) -> (StreamHandle, Vec<u8>) {
        let total = fragments * FRAGMENT_PAYLOAD_SIZE;
        let payload: Vec<u8> = (0..total).map(|i| i as u8).collect();
        let handle = StreamHandle::new(StreamId::next(), total as u64);
        for (n, chunk) in payload.chunks(FRAGMENT_PAYLOAD_SIZE).enumerate() {
            handle
                .push_fragment(n as u32 + 1, bytes::Bytes::copy_from_slice(chunk))
                .unwrap();
        }
        (handle, payload)
    }

    /// Each `IncomingStream` method reports what the UDP handle it wraps
    /// reports.
    #[tokio::test]
    async fn incoming_stream_reads_the_udp_handle_it_wraps() {
        let (handle, payload) = handle_with(3);
        let stream = IncomingStream::from(handle.clone());

        assert_eq!(stream.total_bytes(), handle.total_bytes());
        assert_eq!(stream.received_fragments(), handle.received_fragments());
        assert_eq!(stream.total_fragments(), handle.total_fragments());
        assert!(stream.is(&IncomingStream::from(handle.clone()).identity()));
        assert_eq!(stream.assemble().await.unwrap(), payload);

        let forked = stream.fork();
        assert_eq!(
            forked.assemble().await.unwrap(),
            payload,
            "fork reads it too"
        );
    }

    /// `chunks` yields the whole stream in order, one chunk per UDP
    /// fragment, and reading it consumes nothing: `assemble` and a second
    /// `chunks` still see all of it.
    #[tokio::test]
    async fn incoming_stream_chunks_read_the_stream_without_consuming_it() {
        use futures::StreamExt;
        let (handle, payload) = handle_with(3);
        let stream = IncomingStream::from(handle.clone());

        let chunks: Vec<_> = stream.chunks().collect().await;
        assert_eq!(chunks.len(), handle.received_fragments());
        let read: Vec<u8> = chunks
            .into_iter()
            .flat_map(|c| c.expect("chunk").to_vec())
            .collect();
        assert_eq!(read, payload);

        assert_eq!(stream.assemble().await.unwrap(), payload);
        let again: Vec<u8> = stream
            .chunks()
            .map(|c| c.expect("chunk").to_vec())
            .collect::<Vec<_>>()
            .await
            .concat();
        assert_eq!(again, payload);
    }

    /// After a cancel, `chunks` yields the error once and then ends, so a
    /// consumer that skips errors cannot spin on it.
    #[tokio::test]
    async fn incoming_chunks_end_after_an_error() {
        use futures::StreamExt;
        let handle = StreamHandle::new(StreamId::next(), 10_000);
        let stream = IncomingStream::from(handle);
        stream.cancel();
        let mut chunks = stream.chunks();
        assert!(matches!(
            chunks.next().await,
            Some(Err(StreamError::Cancelled))
        ));
        assert!(chunks.next().await.is_none());
        assert!(chunks.next().await.is_none());
    }

    /// On a stream still arriving, the declared length, the units received
    /// and the units expected are three different numbers, so none of them
    /// can stand in for another.
    #[test]
    fn incoming_stream_reports_a_partial_stream_as_partial() {
        let total = 3 * FRAGMENT_PAYLOAD_SIZE;
        let handle = StreamHandle::new(StreamId::next(), total as u64);
        handle
            .push_fragment(1, bytes::Bytes::from(vec![7u8; FRAGMENT_PAYLOAD_SIZE]))
            .unwrap();
        let stream = IncomingStream::from(handle.clone());

        assert_eq!(stream.total_bytes(), total as u64, "declared, not received");
        assert_eq!(handle.received_bytes(), FRAGMENT_PAYLOAD_SIZE as u64);
        assert_eq!(stream.received_fragments(), 1);
        assert_eq!(stream.total_fragments(), handle.total_fragments());
        assert!(stream.total_fragments() >= 3, "premise: more than received");
    }

    /// A stream's identity matches every handle on that stream, clones and
    /// forks included, and holding it does not keep the stream alive.
    #[test]
    fn stream_identity_names_one_stream_without_holding_it() {
        let (handle, _) = handle_with(1);
        let stream = IncomingStream::from(handle);
        let strong_before = stream.0.buffer_strong_count();
        let identity = stream.identity();
        assert_eq!(
            stream.0.buffer_strong_count(),
            strong_before,
            "an identity is not a reference to the stream"
        );
        assert!(stream.is(&identity));
        assert!(stream.clone().is(&identity));
        assert!(stream.fork().is(&identity), "a fork reads the same stream");
        let (other, _) = handle_with(1);
        assert!(!IncomingStream::from(other).is(&identity));
    }

    /// A stream does not claim another stream's buffer.
    #[test]
    fn incoming_stream_does_not_share_an_unrelated_buffer() {
        let (handle, _) = handle_with(1);
        let (other, _) = handle_with(1);
        let stream = IncomingStream::from(handle);
        assert!(!stream.is(&IncomingStream::from(other).identity()));
    }

    /// Cancelling through the boundary type cancels the stream itself.
    #[tokio::test]
    async fn incoming_stream_cancel_reaches_the_stream() {
        let handle = StreamHandle::new(StreamId::next(), 10_000);
        let stream = IncomingStream::from(handle.clone());
        let forked = stream.fork();
        assert!(!stream.is_cancelled());
        stream.cancel();
        assert!(handle.is_cancelled());
        assert!(stream.is_cancelled());
        assert!(
            !forked.is_cancelled(),
            "a fork is an independent reader: cancelling the original leaves it"
        );
        assert!(matches!(
            stream.assemble().await,
            Err(StreamError::Cancelled)
        ));
    }
}
