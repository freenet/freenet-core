//! A QUIC connection used as a transport path to one peer (#5940, step e3).
//!
//! The upgrade driver ([`super::upgrade::driver`]) builds a [`QuicPath`] and sends
//! control frames on it. With both sides' data bit a peer's traffic moves onto
//! the path ([`super::upgrade::data_route`]), and the UDP session stays up as the
//! fallback ([`route`] says when a message goes back to it).
//!
//! Each message gets its own QUIC unidirectional stream in the format of
//! [`super::framing`]. quinn allows the peer [`MAX_UNI_STREAMS`] streams at a
//! time, so a sender with more messages in flight waits in `open_uni` until
//! the receiver has read one to its end: that limit is the path's
//! back-pressure.
//!
//! Sending: [`QuicPath::send_short_bounded`],
//! [`QuicPath::send_stream_bounded`] (from bytes),
//! [`QuicPath::send_stream_chunks_bounded`] (from a stream of chunks, such as
//! an inbound stream being piped onward) and
//! [`QuicPath::send_control_bounded`]. Each returns once the peer's QUIC stack
//! has acknowledged every byte, with the code the peer stopped the stream with
//! ([`QuicSendError::Stopped`]), or at its deadline ([`bounded`]).
//! A stop is seen only if it arrives before every byte is acknowledged: a
//! message that fits in the flow-control window can be acknowledged before
//! the receiver reads its header, and its refusal then reads as success at
//! the sender, as a refused stream does on the UDP transport (refusals do
//! not change its ACKs). The receiver counts every refusal either way.
//! The same holds for a message the receiver drops because its channel is
//! full: it was acknowledged, so the sender sees `Ok`. A successful send
//! means the bytes reached the peer's QUIC stack, never that the peer
//! delivered them (e5: sent is not delivered).
//!
//! Sends can wait without limit against a peer that does not cooperate:
//! `open_uni` waits for a stream credit, a write waits for flow-control
//! credit, and the final wait for acknowledgement has no deadline of its
//! own (only quinn's connection idle timeout ends it, and keepalives keep a
//! connection alive). Every send the node makes goes through a
//! `send_*_bounded` method ([`bounded`]), which also says whether a timed-out
//! message may have been delivered; the forms without a deadline exist only
//! in tests.
//!
//! Cancel safety: dropping a send future before it returns resets the
//! stream ([`reset_code::SENDER_ABORTED`]), so the receiver sees
//! `ResetByPeer` and cancels its handle; it never sees a stream that ends
//! early as if it were complete or truncated. A dropped short message or
//! control frame is lost. A send future dropped while it waits for
//! acknowledgement (after `finish` was issued) is not reset: every byte
//! was already written, so the message may still be delivered:
//! [`bounded_send`] reports a timeout there as `MaybeDelivered`, not
//! `Failed`. The exception is a one-packet send that holds no permit once
//! [`ACK_WAITS_WITHOUT_PERMIT`] such sends already wait on the path: its
//! stream is reset so quinn drops its data with its epoch, and the message
//! may then not arrive (`Outgoing`'s drop).
//!
//! Streamed messages, and short messages that do not fit a packet, take one
//! permit each, at most `config::STREAMED_SEND_LIMIT` at once, which keeps uni
//! stream slots for short messages and control frames on a steady path (see
//! that constant for what steady means and where a slot can be missing). The
//! stream holds its permit until it is acknowledged or stopped, also past a
//! deadline that reported `MaybeDelivered` (a task waits for the end), or
//! until it is reset. A send waiting for a permit ends when the connection
//! does, as `open_uni` does. A send from a source waits for the first chunk
//! before it takes a permit or opens a stream, so a source with nothing yet
//! holds neither.
//!
//! A message is written in pieces of at most `FRAGMENT_PAYLOAD_SIZE`, each
//! returning once quinn has buffered it, so the gap deadline
//! ([`SendDeadlines::gap`]) and a `StreamProgressObserver` follow flow control
//! as they follow the UDP sender's fragments.
//!
//! A path in shadow mode
//! ([`QuicPathLimits::SHADOW`]) refuses inbound data with
//! [`stop_code::NOT_ACCEPTING_DATA`] before charging anything.
//!
//! Known quinn cost (quinn 0.11.12; much reduced in the pinned freenet-quinn
//! 0.11.13): `SendStream::stopped()` registers an `Arc<Notify>` in the
//! connection's `stopped` map. quinn 0.11.12 removed it only when quinn
//! reported the stream Finished or Stopped, and a stream this side resets
//! gets neither event (`reset_acked` emits none), so each locally reset
//! stream left one entry until the connection closed. freenet-quinn also
//! removes a registration when its `stopped()` future is dropped (upstream
//! `bae3f1fa`, `send_stream.rs` `StoppedRegistration`), so a reset stream
//! whose waiter was cancelled (a write racing `stopped()`) leaves nothing;
//! measured 0 B per stream by
//! `memory_tests::polling_stopped_on_a_reset_stream_costs_at_most_its_entry`.
//! An entry still stays while a waiter is alive across the reset, such as an
//! ack-wait task. The bound is therefore unchanged and now an upper bound:
//! the entries are bounded by the sends this side reset on the connection
//! over its lifetime, `config::QUIC_STOPPED_ENTRY_BYTES` each in the fixed charge
//! (a source that failed, a cancelled send). A stop the peer sent is reported
//! as Stopped and removes its entry, so answering it with a reset adds none.
//! The path counts its resets and closes the connection past
//! [`recycle::SEND_ABORT_LIMIT`] (`close_code::SEND_ABORT_LIMIT`), so the
//! peer falls back to UDP and a new connection starts with an empty map. A
//! write that fails because the peer stopped the stream is not a reset of
//! this side's and is not counted.
//!
//! The receive task also runs the path's acknowledgement watch
//! ([`recycle::watch_acknowledgements`]): a peer that keeps sending but
//! acknowledges none of our packets is not a conforming QUIC peer (RFC 9000
//! 13.2.1 requires acknowledging ack-eliciting packets within
//! max_ack_delay), so the path is closed (`close_code::PEER_NOT_ACKNOWLEDGING`).
//!
//! Both recycle codes ask the peer to fall back to UDP for this connection
//! only, not for good. e5 constraint: after either, the pair may upgrade
//! again after its normal re-upgrade backoff; neither side may treat the
//! code as a permanent downgrade of the peer.
//!
//! Receiving: one task per connection accepts every uni stream and reads all
//! of them concurrently (no task per stream), parsing the header and then:
//! - `Short` → [`QuicDataInbox::shorts`], a bounded channel;
//! - `Stream` → the inbound adapter ([`inbound`]), which feeds the payload
//!   into an ordinary [`StreamHandle`] and announces it on
//!   [`QuicDataInbox::streams`];
//! - `Control` → the path's control channel, bounded.
//!
//! A Short or Stream whose channel is full waits for room in its own reader
//! future (`reserve`, raced with the stream's age limit), not in the task: the
//! other readers and the accept loop carry on. A waiting reader reads on (a
//! byte past the declared end is `Overlong` at once), so quinn holds nothing
//! for it, and reading the stream's end frees quinn's slot. A charged message
//! is bounded by its charge; a one-packet Short, uncharged, lowers the peer's
//! stream limit by one while it waits (`inbound::StreamLimit`), so at most
//! `MAX_UNI_STREAMS` of them wait on a path, and a slow consumer slows the
//! sender instead of losing messages the sender has seen acknowledged. Past
//! the age limit the stream is stopped
//! (`stop_code::EVICTED`). A sender still waiting for its acknowledgement sees
//! the stop; one whose bytes were all acknowledged has already reported `Sent`,
//! and the message is lost, as a message dropped from a full channel is on UDP.
//! A reader that is waiting when the path ends is dropped with the
//! receive task and counted (`ShortAbandonedWaiting`, `StreamAbandonedWaiting`). A Control frame still uses `try_send` and is
//! dropped and counted (`QuicInboundOutcome`) when its channel is full.
//!
//! Not done here, on purpose:
//! - Dedup. A message goes on UDP only when the outcome proves the receiver
//!   cannot deliver it ([`route`]), so a Short needs none. A stream id on both
//!   paths is refused where both transports meet (the shared budget and
//!   `completed_inbound_streams`).
//!
//! Counts: per path ([`QuicPath::stats`]), and node-wide in the same step, in
//! `metrics::quic_data` (exported as `quic_data_*`, `quic_inbound_*` and the
//! rest listed there). The refusals and evictions the UDP transport also has are
//! also counted under the shared `InboundStreamOutcome` labels.
//!
//! [`MAX_UNI_STREAMS`]: super::config::MAX_UNI_STREAMS
//! [`StreamHandle`]: crate::transport::peer_connection::streaming::StreamHandle

pub(crate) mod bounded;
pub(crate) mod inbound;
pub(in crate::transport) mod pacer;
pub(crate) mod transfer;

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures::{Stream, StreamExt};
use tokio::sync::mpsc;

use super::QuicConnection;
use super::config::{MAX_UNI_STREAMS, STREAMED_SEND_LIMIT};
use super::control::{ControlError, QuicControl};
use super::framing::{FrameHeader, HeaderError};
use super::identity::PeerKey;
use super::recycle::{self, SendAborts};
use crate::config::GlobalExecutor;
use crate::simulation::TimeSource;
use crate::transport::StreamId;
use crate::transport::boundary::StreamProgressObserver;
use crate::transport::metrics::{
    InboundStreamOutcome, QuicCloseCode, QuicDataCounters, SHORT_DROP_LABELS, ShortDropCause,
};
use crate::transport::peer_connection::inbound_budget::SharedInboundBudget;
use crate::transport::peer_connection::streaming::StreamError;
#[cfg(test)]
use crate::transport::peer_connection::streaming::{
    MAX_INBOUND_STREAM_BYTES_PER_CONNECTION, MAX_INBOUND_STREAMS_PER_CONNECTION,
};
use crate::transport::peer_connection::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;
use crate::transport::peer_connection::{embeds_metadata, fits_one_packet};

#[cfg_attr(not(test), allow(unused_imports))]
pub(crate) use bounded::{BoundedSend, MaybeDelivered, NotOpened, SendDeadlines, SendFailure};
use bounded::{ConnectionProgress, SendProgress, bounded_send};
pub(crate) use inbound::{InboundShort, InboundStreamArrival};
#[cfg(test)]
pub(crate) use route::STALLED_SENDS_LIMIT;
pub(crate) use route::{NextStep, QuicSendEvent, QuicSendResult, SendKind};
pub(crate) use transfer::PathFigures;

/// Application error codes a receiver stops a stream with (STOP_SENDING),
/// and the sender sees as [`QuicSendError::Stopped`]. Range `0x10..=0x1f`,
/// apart from the close and reset codes (see `super::error`).
pub(crate) mod stop_code {
    /// The header was refused (`HeaderError`).
    pub(crate) const HEADER_REFUSED: u32 = 0x11;
    /// The stream did not fit the connection's inbound budget.
    pub(crate) const BUDGET_REFUSED: u32 = 0x12;
    /// A stream with this id is already held on this path.
    pub(crate) const STREAM_ID_IN_USE: u32 = 0x13;
    /// The channel the message goes to was full.
    pub(crate) const CHANNEL_FULL: u32 = 0x14;
    /// More bytes arrived than the header declared.
    pub(crate) const OVERLONG: u32 = 0x15;
    /// Evicted: idle too long, or older than its age limit.
    pub(crate) const EVICTED: u32 = 0x16;
    /// The stream's handle was cancelled on the receiving side (its
    /// consumer is gone).
    pub(crate) const CANCELLED: u32 = 0x17;
    /// The receiver's stream buffer refused a fragment (a shape it cannot
    /// hold; not expected). The same message fails the same way again.
    pub(crate) const FRAGMENT_REFUSED: u32 = 0x18;
    /// The path carries control frames only (shadow mode): a Short or
    /// Stream frame is refused before anything is charged. Data may be sent
    /// on a path only after caps negotiation said the peer accepts it, so
    /// this is a counter of a sender that did not, and not a fallback signal
    /// a sender can rely on: a small message can be fully acknowledged before
    /// the stop arrives, and the sender then sees `Sent` for what was
    /// discarded. A sender that does see the stop has wrong gating: it logs
    /// it and sends on the UDP session, since a retry on the same path fails
    /// the same way.
    pub(crate) const NOT_ACCEPTING_DATA: u32 = 0x19;
    /// A code's name in telemetry (`quic_data_stop_<label>`); `unknown` for a
    /// code not in [`ALL`].
    pub(crate) fn label(code: u32) -> &'static str {
        match code {
            HEADER_REFUSED => "header_refused",
            BUDGET_REFUSED => "budget_refused",
            STREAM_ID_IN_USE => "stream_id_in_use",
            CHANNEL_FULL => "channel_full",
            OVERLONG => "overlong",
            EVICTED => "evicted",
            CANCELLED => "cancelled",
            FRAGMENT_REFUSED => "fragment_refused",
            NOT_ACCEPTING_DATA => "not_accepting_data",
            _ => "unknown",
        }
    }

    /// Every stop code, for the range and duplicate checks in
    /// `super::error`. A source-scrape test checks that each `const` in this
    /// module is listed.
    pub(crate) const ALL: [u32; 9] = [
        HEADER_REFUSED,
        BUDGET_REFUSED,
        STREAM_ID_IN_USE,
        CHANNEL_FULL,
        OVERLONG,
        EVICTED,
        CANCELLED,
        FRAGMENT_REFUSED,
        NOT_ACCEPTING_DATA,
    ];
}

/// Application error codes a sender resets a stream with (RESET_STREAM).
/// Range `0x20..=0x2f` (see `super::error`).
pub(crate) mod reset_code {
    /// The sender gave up: its chunk source failed, or the send was
    /// dropped.
    pub(crate) const SENDER_ABORTED: u32 = 0x21;
    /// The chunk source delivered a different number of bytes than the
    /// frame declared. The same message fails the same way again.
    pub(crate) const LENGTH_MISMATCH: u32 = 0x22;
    /// Every reset code (see `stop_code::ALL`).
    pub(crate) const ALL: [u32; 2] = [SENDER_ABORTED, LENGTH_MISMATCH];
}

/// Capacity of [`QuicDataInbox::shorts`]. A queued message of more than one
/// packet holds its inbound budget charge, so the budget bounds those bytes; a
/// one-packet message is uncharged and bounded by this capacity (about one
/// packet each) plus the readers waiting for room, at most `MAX_UNI_STREAMS`
/// (`inbound::StreamLimit`).
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) const SHORT_CHANNEL_CAPACITY: usize = 256;
/// Capacity of [`QuicDataInbox::streams`]. Each queued stream holds its charge.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) const STREAM_CHANNEL_CAPACITY: usize = 256;
/// Capacity of the path's control channel; control frames are at most
/// `MAX_CONTROL_BYTES` each.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) const CONTROL_CHANNEL_CAPACITY: usize = 16;

/// The receive-side limits of a path.
#[derive(Debug, Clone, Copy)]
pub(crate) struct QuicPathLimits {
    /// Inbound streams (Short and Stream) holding a budget charge at once,
    /// for the test-only [`QuicPath::with_limits`], which gives the path a
    /// budget of its own. A node path ([`QuicPath::with_budget`]) takes its
    /// limits from the budget, so this field does not exist outside tests.
    #[cfg(test)]
    pub(crate) max_streams: usize,
    /// Bytes of inbound budget charges at once; see `max_streams`.
    #[cfg(test)]
    pub(crate) max_bytes: u64,
    /// Capacity of a test path's own short channel. A node's data channels
    /// belong to its session ([`data_channels`]).
    #[cfg(test)]
    pub(crate) short_capacity: usize,
    /// Capacity of a test path's own stream channel; see `short_capacity`.
    #[cfg(test)]
    pub(crate) stream_capacity: usize,
    pub(crate) control_capacity: usize,
    /// Sends this side may reset before the path is closed
    /// ([`recycle::SEND_ABORT_LIMIT`]).
    pub(crate) max_send_aborts: u64,
    /// Whether the path accepts data (Short and Stream frames). A path in
    /// shadow mode ([`Self::SHADOW`]) carries control frames only and
    /// refuses data with [`stop_code::NOT_ACCEPTING_DATA`] right after the
    /// header, before anything is charged to the inbound budget.
    pub(crate) accept_data: bool,
    /// The uni streams a data path's peer may open at first, raised with
    /// load up to [`MAX_UNI_STREAMS`] (`inbound::StreamLimit`).
    pub(crate) start_streams: u32,
    /// Whether a data send this path cannot deliver may go on a UDP session.
    /// False for a native connection's path ([`Self::NATIVE`]), which has no
    /// UDP session: such a send is given up instead (`route::QuicPath::settle`),
    /// and the path never turns suspect, since there is nowhere to divert to.
    pub(crate) udp_fallback: bool,
    /// Whether the late-end rule closes a path with no UDP session
    /// ([`recycle::LATE_ENDS_CLOSE_NATIVE`], false in production; a test of
    /// the close sets it).
    pub(crate) late_ends_close_native: bool,
    /// Where the path's counts are also kept node-wide; `None` is
    /// `TRANSPORT_METRICS`. A test passes its own, since every test in a process
    /// writes the global one.
    pub(crate) counters: Option<&'static QuicDataCounters>,
    /// The receive task panics on its first short message (supervisor test).
    #[cfg(test)]
    pub(crate) panic_in_receive: bool,
    /// The acknowledgement watch panics once the path is in a loss-rate bucket
    /// (supervisor test).
    #[cfg(test)]
    pub(crate) panic_in_watch: bool,
    /// The acknowledgement watch closes the path when a liveness rule says
    /// so (`recycle::AckWatch`). Off in tests of the send deadlines and the
    /// stall count on a dark path, which the watch would otherwise close
    /// first.
    #[cfg(test)]
    pub(crate) watch_closes: bool,
    /// The receive side's gap cap (`inbound::MAX_GAPS_PER_CONNECTION`), lower
    /// in a test that trips it.
    #[cfg(test)]
    pub(crate) max_gaps: usize,
    /// The cap of the connection's staged bytes for a test path with no
    /// buffer budget (`inbound::ConnStaging`); `None` keeps the default
    /// ([`staging_cap_without_meter`]). A metered path's follows its credit.
    #[cfg(test)]
    pub(crate) staging_cap: Option<usize>,
    /// The bound on a one-packet Short's background ack wait, in place of
    /// [`SHORT_ACK_WAIT`], for a test that cannot wait 150 s.
    #[cfg(test)]
    pub(crate) short_ack_wait: Option<Duration>,
    /// While the flag is set, the receive side cancels the handle of the
    /// next Stream it admits, before its announce, and clears the flag: a
    /// test of how a stream cancelled that early ends.
    #[cfg(test)]
    pub(crate) cancel_next_admitted: Option<&'static std::sync::atomic::AtomicBool>,
}

/// The cap of a connection's staged bytes on a path with no buffer budget
/// meter: twice the credit its connection starts with. A shadow path keeps the
/// endpoint's initial window (`config::INITIAL_RECEIVE_WINDOW_BYTES`); a data
/// path without a meter (tests only: every node path has the budget) is taken
/// to run at the floor window.
fn staging_cap_without_meter(accept_data: bool) -> usize {
    let credit = if accept_data {
        super::budget::MIN_WINDOW_BYTES
    } else {
        super::config::INITIAL_RECEIVE_WINDOW_BYTES
    };
    super::budget::staging_cap(credit)
}

impl QuicPathLimits {
    /// The channel capacities above, and for a test path with a budget of
    /// its own, inbound limits equal to one peer's UDP allowance
    /// (`MAX_INBOUND_STREAMS_PER_CONNECTION`,
    /// `MAX_INBOUND_STREAM_BYTES_PER_CONNECTION`). A node path built with
    /// [`QuicPath::with_budget`] takes its inbound limits from the budget.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) const DEFAULT: Self = Self {
        #[cfg(test)]
        max_streams: MAX_INBOUND_STREAMS_PER_CONNECTION,
        #[cfg(test)]
        max_bytes: MAX_INBOUND_STREAM_BYTES_PER_CONNECTION,
        #[cfg(test)]
        short_capacity: SHORT_CHANNEL_CAPACITY,
        #[cfg(test)]
        stream_capacity: STREAM_CHANNEL_CAPACITY,
        control_capacity: CONTROL_CHANNEL_CAPACITY,
        max_send_aborts: recycle::SEND_ABORT_LIMIT,
        accept_data: true,
        // The production start in every build, tests and simulations
        // included; a test whose premise is the full limit sets it.
        start_streams: super::config::DATA_START_UNI_STREAMS,
        udp_fallback: true,
        late_ends_close_native: recycle::LATE_ENDS_CLOSE_NATIVE,
        counters: None,
        #[cfg(test)]
        panic_in_receive: false,
        #[cfg(test)]
        panic_in_watch: false,
        #[cfg(test)]
        watch_closes: true,
        #[cfg(test)]
        max_gaps: inbound::MAX_GAPS_PER_CONNECTION,
        #[cfg(test)]
        staging_cap: None,
        #[cfg(test)]
        cancel_next_admitted: None,
        #[cfg(test)]
        short_ack_wait: None,
    };

    /// Whether a path built on these limits has a UDP session to fall back
    /// to: the path's own flag ([`Self::udp_fallback`]) and the build constant
    /// ([`super::breaker::UDP_FALLBACK`]). The only place a path reads the
    /// constant, so the UDP-removal release flips every path with it (D-3).
    pub(crate) fn effective_udp_fallback(&self) -> bool {
        self.udp_fallback && super::breaker::udp_fallback()
    }

    /// [`Self::DEFAULT`] for a path in shadow mode: control frames only.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) const SHADOW: Self = Self {
        accept_data: false,
        ..Self::DEFAULT
    };

    /// [`Self::DEFAULT`] for a native connection's path, with no UDP session
    /// to fall back to: a send whose next step would be UDP is given up, and a
    /// quiet timeout never makes the path suspect. It accepts data as
    /// [`Self::DEFAULT`] does; sending data is enabled with
    /// [`QuicPath::enable_data`], which the native connection calls at once.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) const NATIVE: Self = Self {
        udp_fallback: false,
        ..Self::DEFAULT
    };

    /// [`Self::DEFAULT`] with the peer let open every stream from the
    /// start, for tests whose premise is the full limit. Tests only.
    #[cfg(test)]
    pub(crate) const FULL_STREAMS: Self = Self {
        start_streams: MAX_UNI_STREAMS,
        ..Self::DEFAULT
    };
}

/// Declares the path's outcome enum with `COUNT`, `ALL` and `label` from one
/// list, so the counter array cannot fall out of step with the variants.
macro_rules! quic_outcomes {
    ($(#[$emeta:meta])* enum $name:ident { $($(#[$meta:meta])* $variant:ident => $label:literal,)+ }) => {
        $(#[$emeta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub(crate) enum $name { $($(#[$meta])* $variant,)+ }

        #[allow(dead_code)]
        impl $name {
            pub(crate) const ALL: [Self; [$(Self::$variant),+].len()] = [$(Self::$variant),+];
            pub(crate) const COUNT: usize = Self::ALL.len();
            pub(crate) fn label(self) -> &'static str {
                match self { $(Self::$variant => $label,)+ }
            }
        }
    };
}

quic_outcomes! {
    /// What became of an inbound QUIC stream, beyond the refusals and
    /// evictions it shares with the UDP transport (`InboundStreamOutcome`).
    enum QuicInboundOutcome {
        /// A short message was queued on `shorts`.
        DeliveredShort => "delivered_short",
        /// A stream was announced on `streams` (it may still fail later).
        AnnouncedStream => "announced_stream",
        /// A stream received every declared byte and its end.
        CompletedStream => "completed_stream",
        /// A control frame was queued on `controls`.
        DeliveredControl => "delivered_control",
        /// The stream ended inside the header.
        HeaderTruncated => "header_truncated",
        /// Header refused: unknown version.
        HeaderUnknownVersion => "header_unknown_version",
        /// Header refused: unknown kind.
        HeaderUnknownKind => "header_unknown_kind",
        /// Header refused: declared length 0 or above `MAX_STREAM_TOTAL_BYTES`
        /// (also counted as `InboundStreamOutcome::RefusedInvalidLength`).
        HeaderInvalidLength => "header_invalid_length",
        /// Header refused: control frame length 0 or above the limit.
        HeaderInvalidControlLength => "header_invalid_control_length",
        /// Header refused: metadata above `MAX_METADATA_BYTES`.
        HeaderMetadataTooLong => "header_metadata_too_long",
        /// Header refused: metadata on a Short or Control frame.
        HeaderUnexpectedMetadata => "header_unexpected_metadata",
        /// Header refused: a stream id on a Short or Control frame.
        HeaderUnexpectedStreamId => "header_unexpected_stream_id",
        /// Header refused: a Stream id that is not caller-named.
        HeaderNotCallerNamed => "header_not_caller_named",
        /// A stream with no budget charge (still in its header, or a
        /// control frame) idle past the idle timeout.
        IdleUncharged => "idle_uncharged",
        /// A stream with no budget charge past `uncharged_age_limit`.
        AgedUncharged => "aged_uncharged",
        /// A Stream whose id is already held on this path.
        StreamIdInUse => "stream_id_in_use",
        /// `shorts` was full; the message was dropped.
        ShortDroppedFull => "short_dropped_full",
        /// `streams` was full; the stream was refused.
        StreamDroppedFull => "stream_dropped_full",
        /// The path ended while a Short waited for room in `shorts`; the
        /// message was dropped with the receive task.
        ShortAbandonedWaiting => "short_abandoned_waiting",
        /// The path ended while a Stream waited for room in `streams`; the
        /// announcement was dropped with the receive task.
        StreamAbandonedWaiting => "stream_abandoned_waiting",
        /// `controls` was full; the frame was dropped.
        ControlDroppedFull => "control_dropped_full",
        /// The stream ended before its declared length.
        Truncated => "truncated",
        /// The stream carried more than its declared length.
        Overlong => "overlong",
        /// The sender reset the stream.
        ResetByPeer => "reset_by_peer",
        /// The connection was lost with the stream unfinished.
        ConnectionLost => "connection_lost",
        /// Its handle was cancelled on this side while it was being received.
        CancelledLocally => "cancelled_locally",
        /// Any other read error.
        ReadFailed => "read_failed",
        /// The receive task panicked; the connection was closed.
        ReceiveTaskPanicked => "receive_task_panicked",
        /// A Short or Stream frame on a path that accepts no data (shadow
        /// mode); stopped before anything was charged.
        RefusedNotAcceptingData => "refused_not_accepting_data",
        /// The first refused data frame closed the path with DOWNGRADE (once
        /// per path).
        ClosedRefusingData => "closed_refusing_data",
        /// A control payload of a version this node does not read.
        ControlUnknownVersion => "control_unknown_version",
        /// A control payload of a type this node does not know.
        ControlUnknownType => "control_unknown_type",
        /// A control payload that is empty or of the wrong length.
        ControlMalformed => "control_malformed",
        /// A Short past one packet did not fit the inbound budget
        /// (`stop_code::BUDGET_REFUSED`; also counted under the shared refusal).
        ShortRefusedBudget => "short_refused_budget",
        /// A Stream did not fit the inbound budget (as above).
        StreamRefusedBudget => "stream_refused_budget",
        /// The connection's streams held more gaps (received ranges past the
        /// first, per stream) than the connection's cap (`budget::gap_cap`); the
        /// stream that went past it was stopped (`stop_code::EVICTED`).
        TooManyRanges => "too_many_ranges",
        /// The connection went past its gap cap a
        /// second time within `inbound::STAGED_TRIP_WINDOW`, so the path was
        /// closed with OVER_BUDGET (once per path). The gaps of streams it
        /// stopped stay counted (`inbound::ConnRanges::keep`).
        ClosedTooManyRanges => "closed_too_many_ranges",
        /// Staging what the stream had read before its header, metadata or
        /// control body was taken would have passed the connection's staging
        /// cap (`inbound::ConnStaging`), so the stream was stopped
        /// (`stop_code::EVICTED`).
        EvictedStaged => "evicted_staged",
        /// A second stream passed the staging cap within
        /// `inbound::STAGED_TRIP_WINDOW`, so the path was closed with
        /// OVER_BUDGET (once per path).
        ClosedStagedOverCap => "closed_staged_over_cap",
        /// A stream reached its age limit while its idle timer was paused
        /// because the buffer budget was throttling the connection
        /// (`budget::ConnMeter::throttled_since`); stopped
        /// (`stop_code::EVICTED`), and not counted as an idle or age eviction.
        ThrottledPastAge => "throttled_past_age",
        /// A stream fell below its minimum progress rate
        /// (`peer_connection::streaming::stream_below_floor`) after the
        /// buffer budget throttled the connection during its life; stopped
        /// (`stop_code::EVICTED`), and not counted as `EvictedBelowRate` nor
        /// blamed on the peer.
        ThrottledBelowRate => "throttled_below_rate",
        /// A stream received no byte for `inbound::THROTTLED_IDLE_PERIODS`
        /// idle periods while the buffer budget was throttling the
        /// connection; stopped (`stop_code::EVICTED`). A throttle slows a
        /// stream; it does not explain one that has stopped (#6607).
        ThrottledIdle => "throttled_idle",
        /// The peer's stream limit doubled with load (`inbound::StreamLimit`).
        StreamLimitRaised => "stream_limit_raised",
    }
}

mod route;

#[cfg(test)]
pub(in crate::transport) mod tests;

impl QuicInboundOutcome {
    fn of_header_error(error: &HeaderError) -> Self {
        match error {
            HeaderError::Truncated(_) => Self::HeaderTruncated,
            HeaderError::UnknownVersion(_) => Self::HeaderUnknownVersion,
            HeaderError::UnknownKind(_) => Self::HeaderUnknownKind,
            HeaderError::InvalidLength(_) => Self::HeaderInvalidLength,
            HeaderError::InvalidControlLength(_) => Self::HeaderInvalidControlLength,
            HeaderError::MetadataTooLong(_) => Self::HeaderMetadataTooLong,
            HeaderError::UnexpectedMetadata => Self::HeaderUnexpectedMetadata,
            HeaderError::UnexpectedStreamId => Self::HeaderUnexpectedStreamId,
            HeaderError::NotCallerNamed(_) => Self::HeaderNotCallerNamed,
        }
    }

    fn of_control_error(error: &ControlError) -> Self {
        match error {
            ControlError::UnknownVersion(_) => Self::ControlUnknownVersion,
            ControlError::UnknownType(_) => Self::ControlUnknownType,
            ControlError::Empty | ControlError::WrongLength(_) => Self::ControlMalformed,
        }
    }
}

/// Per-path counters. Tests read these, never the process-wide ones, which
/// every test in the process writes.
pub(crate) struct QuicPathStats {
    /// Where the counts are also kept node-wide: `TRANSPORT_METRICS`, or a
    /// test's own ([`QuicPathLimits::counters`]).
    node: &'static QuicDataCounters,
    quic: [AtomicU64; QuicInboundOutcome::COUNT],
    shared: [AtomicU64; InboundStreamOutcome::COUNT],
    /// Data sends by [`SendKind`] and [`QuicSendResult`].
    sends: [[AtomicU64; QuicSendResult::COUNT]; SendKind::ALL.len()],
    send_events: [AtomicU64; QuicSendEvent::COUNT],
    short_drops: [AtomicU64; SHORT_DROP_LABELS.len()],
    /// Stops the peer sent to data sends, in the order of [`stop_code::ALL`].
    stops: [AtomicU64; stop_code::ALL.len()],
}

impl QuicPathStats {
    fn new(node: &'static QuicDataCounters) -> Self {
        Self {
            node,
            quic: std::array::from_fn(|_| AtomicU64::new(0)),
            shared: std::array::from_fn(|_| AtomicU64::new(0)),
            sends: std::array::from_fn(|_| std::array::from_fn(|_| AtomicU64::new(0))),
            send_events: std::array::from_fn(|_| AtomicU64::new(0)),
            short_drops: std::array::from_fn(|_| AtomicU64::new(0)),
            stops: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }

    /// Count an outcome here and node-wide (`quic_inbound_<label>`).
    fn record(&self, outcome: QuicInboundOutcome) {
        self.node.record_inbound(outcome);
        self.quic[outcome as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Count an outcome the UDP transport also has: here and process-wide.
    fn record_shared(&self, outcome: InboundStreamOutcome) {
        crate::transport::TRANSPORT_METRICS.record_inbound_stream_outcome(outcome);
        self.shared[outcome as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Count a Short that was dropped, here and node-wide, with its `cause`.
    /// The only way a Short is counted as dropped (`record_send` refuses it),
    /// so the causes sum to `short_dropped`.
    pub(in crate::transport) fn record_short_dropped(&self, cause: ShortDropCause) {
        self.record_send_unchecked(SendKind::Short, QuicSendResult::Dropped);
        self.node.record_short_drop_cause(cause);
        self.short_drops[cause as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// The data-send counts are kept here and node-wide (`metrics::quic_data`).
    /// A dropped Short has a cause: it goes through `record_short_dropped`.
    fn record_send(&self, kind: SendKind, result: QuicSendResult) {
        debug_assert!(
            !(kind == SendKind::Short && result == QuicSendResult::Dropped),
            "a dropped Short is counted by record_short_dropped, with its cause"
        );
        self.record_send_unchecked(kind, result);
    }

    fn record_send_unchecked(&self, kind: SendKind, result: QuicSendResult) {
        self.node.record_send(kind, result);
        self.sends[kind as usize][result as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Count something else that happened to a data send.
    pub(crate) fn record_send_event(&self, event: QuicSendEvent) {
        self.node.record_event(event);
        self.send_events[event as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Count a stop from the peer. A code this node does not know is counted only
    /// as a dropped send.
    fn record_stop(&self, code: u64) {
        self.node.record_stop(code);
        if let Some(index) = stop_code::ALL.iter().position(|c| u64::from(*c) == code) {
            self.stops[index].fetch_add(1, Ordering::Relaxed);
        }
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn send_count(&self, kind: SendKind, result: QuicSendResult) -> u64 {
        self.sends[kind as usize][result as usize].load(Ordering::Relaxed)
    }

    /// Data sends of every kind that ended in `result`.
    #[cfg_attr(not(any(test, feature = "testing")), allow(dead_code))]
    pub(crate) fn send_total(&self, result: QuicSendResult) -> u64 {
        SendKind::ALL
            .iter()
            .map(|kind| self.send_count(*kind, result))
            .sum()
    }

    /// Shorts this path dropped for `cause`.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn short_drop_count(&self, cause: ShortDropCause) -> u64 {
        self.short_drops[cause as usize].load(Ordering::Relaxed)
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn send_event_count(&self, event: QuicSendEvent) -> u64 {
        self.send_events[event as usize].load(Ordering::Relaxed)
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn stop_count(&self, code: u32) -> u64 {
        stop_code::ALL
            .iter()
            .position(|c| *c == code)
            .map_or(0, |index| self.stops[index].load(Ordering::Relaxed))
    }

    /// The node-wide counts this path's are added to.
    pub(crate) fn node(&self) -> &'static QuicDataCounters {
        self.node
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn count(&self, outcome: QuicInboundOutcome) -> u64 {
        self.quic[outcome as usize].load(Ordering::Relaxed)
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn shared_count(&self, outcome: InboundStreamOutcome) -> u64 {
        self.shared[outcome as usize].load(Ordering::Relaxed)
    }
}

/// Shared handle through which a QUIC receive task notifies the node's
/// `InboundStreamRegistry` when an inbound stream is refused or fails before
/// registration. Populated when the owning connection attaches its registry.
pub(in crate::transport) type SharedInboundStreamSink = Arc<
    parking_lot::RwLock<
        Option<(
            std::net::SocketAddr,
            Arc<dyn crate::transport::InboundStreamRegistry>,
        )>,
    >,
>;

/// Where the paths of one UDP session deliver data. The session holds these for
/// its lifetime and each path it builds takes a clone, so a message that arrived
/// before its path ended is still delivered. A reader still waiting for room
/// in a full channel when the path ends is not: it is dropped and counted.
#[derive(Clone)]
pub(in crate::transport) struct QuicDataSenders {
    shorts: mpsc::Sender<InboundShort>,
    streams: mpsc::Sender<InboundStreamArrival>,
    refused_streams: SharedInboundStreamSink,
}

/// The receiving ends of [`QuicDataSenders`], held by the connection's `recv`.
/// Dropping one makes later messages count as dropped (`*DroppedFull`), as a
/// full channel does.
pub(in crate::transport) struct QuicDataInbox {
    pub(in crate::transport) shorts: mpsc::Receiver<InboundShort>,
    pub(in crate::transport) streams: mpsc::Receiver<InboundStreamArrival>,
    pub(in crate::transport) refused_streams: SharedInboundStreamSink,
}

/// The data channels of one UDP session.
pub(in crate::transport) fn data_channels() -> (QuicDataSenders, QuicDataInbox) {
    channels_of(SHORT_CHANNEL_CAPACITY, STREAM_CHANNEL_CAPACITY)
}

fn channels_of(short_capacity: usize, stream_capacity: usize) -> (QuicDataSenders, QuicDataInbox) {
    let (shorts_tx, shorts) = mpsc::channel(short_capacity);
    let (streams_tx, streams) = mpsc::channel(stream_capacity);
    let refused_streams: SharedInboundStreamSink = Arc::new(parking_lot::RwLock::new(None));
    (
        QuicDataSenders {
            shorts: shorts_tx,
            streams: streams_tx,
            refused_streams: refused_streams.clone(),
        },
        QuicDataInbox {
            shorts,
            streams,
            refused_streams,
        },
    )
}

/// The receiving ends of a test path, which has channels of its own. Dropping
/// one makes its messages count as dropped (`*DroppedFull`), as a full channel
/// does.
#[cfg(test)]
pub(crate) struct QuicInbound {
    pub(crate) shorts: mpsc::Receiver<InboundShort>,
    pub(crate) streams: mpsc::Receiver<InboundStreamArrival>,
    pub(crate) controls: mpsc::Receiver<Bytes>,
}

/// Why a send failed. All are scoped to the one message: the connection
/// may still carry others, except after `ConnectionLost`.
#[derive(Debug, thiserror::Error)]
pub(crate) enum QuicSendError {
    /// The header would be refused by the receiver (a length of 0 or above
    /// the limit, metadata too long, a stream id that is not caller-named).
    /// Not transient.
    #[error("invalid frame: {0}")]
    InvalidFrame(#[from] HeaderError),
    /// The chunk source delivered a different number of bytes than declared.
    /// The stream was reset.
    #[error("declared {declared} bytes, the source delivered {delivered}")]
    LengthMismatch { declared: u64, delivered: u64 },
    /// The chunk source failed. The stream was reset.
    #[error("the chunk source failed: {0}")]
    Source(StreamError),
    /// The receiver stopped the stream with this code ([`stop_code`]).
    #[error("the peer stopped the stream with code {0}")]
    Stopped(u64),
    #[error(transparent)]
    ConnectionLost(#[from] quinn::ConnectionError),
    /// The stream was closed locally (not expected).
    #[error("the stream was closed")]
    Closed,
}

impl From<quinn::WriteError> for QuicSendError {
    fn from(error: quinn::WriteError) -> Self {
        match error {
            quinn::WriteError::Stopped(code) => Self::Stopped(code.into_inner()),
            quinn::WriteError::ConnectionLost(error) => Self::ConnectionLost(error),
            quinn::WriteError::ClosedStream | quinn::WriteError::ZeroRttRejected => Self::Closed,
        }
    }
}

/// A QUIC connection to one peer, with the framing on top. Dropping it
/// closes the connection (through [`QuicConnection`]) and ends the receive
/// task; streams still being received are then cancelled.
pub(crate) struct QuicPath {
    connection: QuicConnection,
    /// Reads the connection's figures for transfer telemetry.
    figures: transfer::FiguresSource,
    stats: Arc<QuicPathStats>,
    receive: tokio::task::JoinHandle<()>,
    /// Sends this side reset; closes the connection past the limit.
    aborts: Arc<SendAborts>,
    /// Cancelled one-packet sends still waiting for their acknowledgement
    /// ([`AckWaits`]).
    ack_waits: Arc<AckWaits>,
    /// The path's share of the node's buffer budget, for a path that reads
    /// data (`budget::ConnMeter`); `None` for a shadow path.
    meter: Option<Arc<super::budget::ConnMeter>>,
    /// One permit per streamed message in flight
    /// ([`STREAMED_SEND_LIMIT`]), so the remaining uni stream slots stay
    /// for short messages and control frames. Never closed.
    stream_slots: Arc<tokio::sync::Semaphore>,
    /// Permits taken from `stream_slots` since the path was built, and the
    /// bytes of the sends that took them (each at most the send window): a
    /// stream's ack wait reads both again at its end, to count the streamed
    /// sends started after the stream's end was sent ([`Self::backlog_wait`]).
    stream_opens: Arc<StreamOpens>,
    /// Sends with data still to write, for the credit rule
    /// (`recycle::CreditWatch`).
    writers: Arc<recycle::Writers>,
    /// A sleep on the path's clock, for a stream's bounded background wait
    /// (`SHORT_ACK_WAIT`).
    sleeper: Sleeper,
    /// [`SHORT_ACK_WAIT`], or a test's.
    short_ack_wait: Duration,
    /// The path's clock, for judging expired ack waits ([`StrikeCheck`]).
    clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    /// Set once the path may send data: only then may the acknowledgement
    /// watch's dark-path rule close it, and only a path with no UDP session
    /// (`recycle::AckWatch::observing`, `recycle::DARK_CLOSES_WITH_UDP`).
    carries_data: Arc<std::sync::atomic::AtomicBool>,
    /// Control frames taking their stream ([`Self::control_first`]); a data
    /// send opens no stream while any is.
    controls_opening: Arc<ControlsOpening>,
    /// Whether this path may send data, one of the `SEND_DATA_*` values. Off for a
    /// path in shadow, where a fragment taken from an inbound handle cannot
    /// outlive its charge because nothing is ever forwarded.
    send_data: AtomicU8,
    /// Whether this path is counted in the node's `quic_live_data_paths` gauge:
    /// from [`Self::count_as_data_path`] until the peer refuses data or
    /// [`Self::end_as_data_path`], whichever is first, so it is lowered once.
    counted_as_data_path: Arc<std::sync::atomic::AtomicBool>,
    /// Set when the path's attempt ends while it is still counted
    /// ([`Self::end_as_data_path`]): the path carried data to its end, so the
    /// loss report's final reading, taken after the attempt is gone, is still
    /// counted as carrying. A refusal does not set it.
    ended_as_data_path: Arc<std::sync::atomic::AtomicBool>,
    /// Whether a send this path cannot deliver may go on UDP
    /// ([`QuicPathLimits::udp_fallback`]).
    udp_fallback: bool,
    /// Send timeouts while nothing is acknowledged ([`route::StallCount`]).
    stall: parking_lot::Mutex<route::StallCount>,
    /// When the path was built, on the path's clock: the stall close reports
    /// the path's age, which tells a path that never worked from one that
    /// stopped.
    built_at: u64,
    /// Set while the acknowledgement watch sees a dark episode
    /// (`recycle::WatchShared::dark`), read by the stall close.
    dark: Arc<std::sync::atomic::AtomicBool>,
    /// The last sample of a long dark episode, on the path's clock
    /// (`recycle::WatchShared::long_dark_at`): an ack-wait expiry whose wait
    /// overlapped one is not a strike ([`StrikeCheck`]).
    long_dark_at: Arc<AtomicU64>,
    /// The [`bounded::QuietProof`] sends that ran out of gap left, read (not
    /// taken) by every settle; a proof of the same counts is merged into it.
    quiet: Arc<parking_lot::Mutex<Option<bounded::QuietProof>>>,
    /// The connection's acknowledged count and when it was last seen to
    /// move, on the path's clock ([`bounded::AckRecord`]); the count at build
    /// and the build time to start, as for the stall count, so a path dark
    /// from its start has its first sends' cap holds credited for one
    /// `route::hold_credit` after it is built (seconds at a high cap, minutes
    /// at a low one).
    last_acked: Arc<bounded::AckRecord>,
    /// The connection's count of acknowledged packets, `None` if its controller
    /// does not keep one.
    ack_progress: Option<recycle::AckProgress>,
    /// A send timed out with nothing acknowledged for the window: the path may
    /// have gone dark, and new sends go on UDP until the connection's count of
    /// acknowledged packets moves from the one held here ([`Self::is_suspect`]).
    /// Under one lock, so entering and leaving cannot interleave.
    suspect_since_acked: parking_lot::Mutex<Option<u64>>,
    /// Whether `suspect_since_acked` is set, so a path that is not suspect is
    /// told so without the lock.
    suspect: std::sync::atomic::AtomicBool,
    /// Where the path's watch reports that the peer was heard from.
    heard: Arc<recycle::PeerHeard>,
    /// What paces the path's data sends at the connection's bandwidth limit,
    /// once set ([`Self::pace_with`]); unset, as with no limit, nothing is
    /// paced. Control frames are never paced.
    pacer: std::sync::OnceLock<Arc<dyn pacer::SendPacer>>,
    #[cfg(test)]
    budget: SharedInboundBudget,
    /// The receive side's count of received ranges. Tests only.
    #[cfg(test)]
    inbound_ranges: Arc<inbound::ConnRanges>,
    /// The receive side's staged bytes. Tests only.
    #[cfg(test)]
    inbound_staging: Arc<inbound::ConnStaging>,
    /// The most stream readers the receive side held at once. Tests only.
    #[cfg(test)]
    inbound_readers_peak: Arc<std::sync::atomic::AtomicUsize>,
}

/// The path never had both data bits: nothing may send data on it.
const SEND_DATA_NEVER: u8 = 0;
/// Both sides set the data bit ([`QuicPath::enable_data`]).
const SEND_DATA_ON: u8 = 1;
/// The peer refused data it had said it accepts ([`QuicPath::stop_sending_data`]).
/// New sends stay off the path; a send already started finds out for itself.
const SEND_DATA_REFUSED: u8 = 2;

impl std::fmt::Debug for QuicPath {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QuicPath")
            .field("connection", &self.connection)
            .finish_non_exhaustive()
    }
}

impl Drop for QuicPath {
    fn drop(&mut self) {
        self.receive.abort();
    }
}

impl QuicPath {
    /// A path over `connection` with the default limits and a budget of its
    /// own. Tests only; nodes must use [`Self::with_budget`]. `time` drives
    /// the idle and age limits of inbound streams; use the clock quinn runs
    /// on.
    #[cfg(test)]
    pub(crate) fn new<T: TimeSource>(connection: QuicConnection, time: T) -> (Self, QuicInbound) {
        Self::with_limits(connection, time, QuicPathLimits::DEFAULT)
    }

    /// [`Self::new`] with given limits.
    ///
    /// Tests only; nodes must use [`Self::with_budget`]. The path has its
    /// own inbound budget of `limits.max_streams` and `limits.max_bytes`, so
    /// a peer that also had a UDP session would hold two allowances.
    #[cfg(test)]
    pub(crate) fn with_limits<T: TimeSource>(
        connection: QuicConnection,
        time: T,
        limits: QuicPathLimits,
    ) -> (Self, QuicInbound) {
        let budget = SharedInboundBudget::new(limits.max_streams, limits.max_bytes);
        let (path, inbound) =
            Self::with_budget_and_own_channels(connection, time, limits, budget, None);
        // A test path has no negotiation: one that accepts data sends it too.
        if limits.accept_data {
            path.enable_data();
        }
        (path, inbound)
    }

    /// [`Self::with_budget`] with channels of the path's own, for tests.
    #[cfg(test)]
    pub(in crate::transport) fn with_budget_and_own_channels<T: TimeSource>(
        connection: QuicConnection,
        time: T,
        limits: QuicPathLimits,
        budget: SharedInboundBudget,
        windows: Option<&Arc<super::budget::QuicBudget>>,
    ) -> (Self, QuicInbound) {
        let (data, inbox) = channels_of(limits.short_capacity, limits.stream_capacity);
        let (path, controls) =
            Self::with_budget(connection, time, limits, budget, data, windows, None);
        let QuicDataInbox {
            shorts,
            streams,
            refused_streams: _,
        } = inbox;
        (
            path,
            QuicInbound {
                shorts,
                streams,
                controls,
            },
        )
    }

    /// A path over `connection`, charging inbound streams to `budget` and
    /// delivering data to `data`, the session's channels; returns the receiver of
    /// its control frames. For `budget`, pass the peer's UDP connection's
    /// (`PeerConnection::inbound_budget`), so the peer has one reassembly
    /// allowance across both paths (the QUIC memory gate). `budget` brings
    /// its own limits; `limits.max_streams` and `limits.max_bytes` are not
    /// used. The path's charges are keyed `InboundKey::Quic` and
    /// `InboundKey::QuicShort`, so they never replace or release a UDP charge
    /// (its admission releases gone QUIC charges only; see
    /// `inbound_budget::Releaser`). UDP admission refuses a stream whose id is
    /// held here as `InboundKey::Quic`.
    ///
    /// The effects of sharing across the two paths' lifetimes:
    /// - Two QUIC paths on one budget at once (a replacement built before
    ///   the old one is gone) share the `Quic` namespace: a stream id held
    ///   by one is refused on the other as `StreamIdInUse`.
    /// - A UDP stream refused because this path filled the budget is
    ///   remembered as refused (`RefusedStreams`), and
    ///   `MAX_REMEMBERED_REFUSALS` outstanding refusals close the UDP
    ///   connection. That is UDP's own overload behaviour, but now the other
    ///   path can cause it.
    /// - A QUIC charge whose consumer never lets go blocks UDP admissions
    ///   too: the UDP sweep evicts only UDP streams, and the QUIC path's own
    ///   eviction cannot end a charge a consumer still holds. It is counted
    ///   (`InboundStreamOutcome::CompleteChargePastAge`).
    /// - A gone UDP charge holds room against this path until the UDP
    ///   connection's next 5 s `timeout_check` sweep (or its own admission
    ///   under pressure), so this path can refuse with `BUDGET_REFUSED` for
    ///   up to about 5 s on room that is free.
    /// - The path may close itself (`recycle`: `close_code::SEND_ABORT_LIMIT`
    ///   or `close_code::PEER_NOT_ACKNOWLEDGING`). That is a request to fall
    ///   back to UDP for this connection, not a permanent downgrade.
    /// - The shared `Arc` outlives either owner: this path keeps the UDP
    ///   connection's charges (and their room) after the `PeerConnection`
    ///   drops, and gone UDP charges are then released by nobody, since a
    ///   QUIC path never releases a UDP charge. A session's path does not
    ///   outlive its connection: dropping the connection ends the session.
    pub(in crate::transport) fn with_budget<T: TimeSource>(
        connection: QuicConnection,
        time: T,
        limits: QuicPathLimits,
        budget: SharedInboundBudget,
        data: QuicDataSenders,
        windows: Option<&Arc<super::budget::QuicBudget>>,
        link_quality: Option<&Arc<crate::ring::link_quality::LinkQuality>>,
    ) -> (Self, mpsc::Receiver<Bytes>) {
        let sleeper: Sleeper = {
            let time = time.clone();
            Arc::new(move |duration| time.sleep_cancelable(duration))
        };
        let clock: Arc<dyn Fn() -> u64 + Send + Sync> = {
            let time = time.clone();
            Arc::new(move || time.now_nanos())
        };
        let stats = Arc::new(QuicPathStats::new(
            limits
                .counters
                .unwrap_or(&crate::transport::TRANSPORT_METRICS.quic_data),
        ));
        let (controls_tx, controls) = mpsc::channel(limits.control_capacity);
        #[cfg(test)]
        let staging_cap = limits
            .staging_cap
            .unwrap_or_else(|| staging_cap_without_meter(limits.accept_data));
        #[cfg(not(test))]
        let staging_cap = staging_cap_without_meter(limits.accept_data);
        let mut receiver = inbound::Receiver::new(
            time.clone(),
            budget.clone(),
            stats.clone(),
            data,
            controls_tx,
            limits.accept_data,
            connection.closer(),
            staging_cap,
        );
        #[cfg(test)]
        {
            receiver.panic_on_stream = limits.panic_in_receive;
            receiver.cancel_next_admitted = limits.cancel_next_admitted;
            receiver.set_gap_cap(limits.max_gaps);
        }
        // A path that reads data lets the peer open
        // `config::DATA_START_UNI_STREAMS` streams (the endpoint starts each
        // connection at `config::INITIAL_UNI_STREAMS`), raised with load up
        // to `MAX_UNI_STREAMS`, less one per one-packet Short waiting for room
        // (`inbound::StreamLimit`).
        // One figures source per connection, shared by the receiver and the
        // sends, so both count the same live transfers (`concurrent_peak`).
        let figures = transfer::FiguresSource::of(&connection);
        receiver.set_figures(figures.clone());
        if limits.accept_data {
            receiver.set_stream_limit(
                connection.inner().clone(),
                limits.start_streams,
                MAX_UNI_STREAMS,
            );
        }
        // A path that reads data takes a share of the node's buffer budget,
        // which sets its windows from here on; a shadow path keeps the
        // endpoint's floor windows.
        let meter = windows.filter(|_| limits.accept_data).map(|windows| {
            Arc::new(windows.register(
                Arc::new(connection.inner().clone()),
                receiver.ranges(),
                receiver.staging(),
                time.now_nanos(),
            ))
        });
        if let Some(meter) = &meter {
            receiver.set_meter(meter.clone());
        }
        #[cfg(test)]
        let inbound_ranges = receiver.ranges();
        #[cfg(test)]
        let inbound_staging = receiver.staging();
        #[cfg(test)]
        let inbound_readers_peak = receiver.readers_peak();
        let receiver_rtt = receiver.path_rtt();
        let aborts = Arc::new(SendAborts::new(
            limits.max_send_aborts,
            connection.closer(),
            stats.node(),
        ));
        // Read once: quinn keeps one controller per connection while migration is
        // off (`config`), so the record stays the connection's. The ack watch
        // compares records by pointer because it samples, and does not need to here.
        let ack_progress = recycle::AckProgress::of(connection.inner());
        if ack_progress.is_none() {
            tracing::warn!(
                remote = %connection.inner().remote_address(),
                "QUIC path: the congestion controller counts no acknowledgements; every \
                 send timeout counts toward the stall close"
            );
        }
        let built_at = time.now_nanos();
        let stall = route::StallCount::new(
            ack_progress.as_ref().map(recycle::AckProgress::acked),
            built_at,
        );
        let heard = Arc::new(recycle::PeerHeard::default());
        let writers = Arc::new(recycle::Writers::default());
        // Shared with the loss report, which counts the path's packets as
        // carrying data while it is in the gauge.
        let counted_as_data_path = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let ended_as_data_path = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let read_ranges = receiver.ranges();
        #[cfg_attr(not(test), allow(unused_mut))]
        let mut report = recycle::PathReport::new(
            connection.inner().clone(),
            stats.node(),
            built_at,
            meter.clone(),
            recycle::Carrying {
                now: counted_as_data_path.clone(),
                at_end: ended_as_data_path.clone(),
            },
        )
        .with_read(read_ranges)
        .with_link_quality(link_quality.cloned());
        #[cfg(test)]
        {
            report.panic_once_bucketed = limits.panic_in_watch;
            report.watch_closes = limits.watch_closes;
        }
        let ack_waits = Arc::new(AckWaits::new(stats.clone()));
        let carries_data = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let dark = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let long_dark_at = Arc::new(AtomicU64::new(0));
        let receive = GlobalExecutor::spawn(supervise_receive(
            connection.inner().clone(),
            connection.closer(),
            Arc::new(receiver),
            stats.clone(),
            time,
            recycle::AckWatchParts {
                shared: recycle::WatchShared {
                    cap_holds: connection.cap_holds(),
                    writers: writers.clone(),
                    rtt: receiver_rtt,
                    heard: heard.clone(),
                    carries_data: carries_data.clone(),
                    udp_fallback: limits.effective_udp_fallback(),
                    late_ends_close_native: limits.late_ends_close_native,
                    dark: dark.clone(),
                    long_dark_at: long_dark_at.clone(),
                },
                report,
            },
        ));
        (
            Self {
                figures,
                connection,
                stats,
                receive,
                aborts,
                ack_waits,
                meter,
                stream_slots: Arc::new(tokio::sync::Semaphore::new(STREAMED_SEND_LIMIT as usize)),
                stream_opens: Arc::default(),
                writers,
                sleeper,
                #[cfg(test)]
                short_ack_wait: limits.short_ack_wait.unwrap_or(SHORT_ACK_WAIT),
                #[cfg(not(test))]
                short_ack_wait: SHORT_ACK_WAIT,
                clock,
                carries_data,
                controls_opening: Arc::default(),
                send_data: AtomicU8::new(SEND_DATA_NEVER),
                counted_as_data_path,
                ended_as_data_path,
                udp_fallback: limits.effective_udp_fallback(),
                stall: parking_lot::Mutex::new(stall),
                built_at,
                dark,
                long_dark_at,
                quiet: Arc::default(),
                last_acked: Arc::new(bounded::AckRecord::new(
                    ack_progress.as_ref().map_or(0, recycle::AckProgress::acked),
                    built_at,
                )),
                ack_progress,
                suspect_since_acked: parking_lot::Mutex::new(None),
                suspect: std::sync::atomic::AtomicBool::new(false),
                heard,
                pacer: std::sync::OnceLock::new(),
                #[cfg(test)]
                budget,
                #[cfg(test)]
                inbound_ranges,
                #[cfg(test)]
                inbound_staging,
                #[cfg(test)]
                inbound_readers_peak,
            },
            controls,
        )
    }

    /// The code of the close this node sent on the path's connection, if it
    /// sent one.
    #[cfg_attr(not(any(test, feature = "testing")), allow(dead_code))]
    pub(in crate::transport) fn closed_with(&self) -> Option<QuicCloseCode> {
        self.connection.closer().closed_with()
    }

    /// Why this node closed the path's connection, if it said
    /// ([`QuicCloser::close_for`](crate::transport::quic::QuicCloser::close_for)).
    pub(in crate::transport) fn closed_for(
        &self,
    ) -> Option<crate::transport::boundary::QuicPathEnd> {
        self.connection.closer().closed_for()
    }

    /// A handle on [`Self::closed_for`] that outlives the path.
    pub(in crate::transport) fn close_record(&self) -> crate::transport::quic::CloseRecord {
        self.connection.closer().close_record()
    }

    /// Pace this path's data sends with `pacer` (`pacer` module): the
    /// connection's token bucket when a bandwidth limit is set. A second call
    /// changes nothing.
    pub(in crate::transport) fn pace_with(&self, pacer: Arc<dyn pacer::SendPacer>) {
        let _already = self.pacer.set(pacer);
    }

    /// A message of `bytes` that `outcome` sent on UDP instead, after the UDP
    /// send succeeded: if the pacer refused it, charge the whole message to the
    /// pacer as debt, since UDP put all of it on the wire, so the path's next
    /// sends wait for it. A Short refused after its stream opened also paid for
    /// the writes it made on QUIC; those bytes were sent too. The debt is
    /// bounded ([`pacer::FALLBACK_DEBT`]), which is what keeps the charge from
    /// failing streams already open. Returns what was charged.
    pub(in crate::transport) fn charge_fallback(&self, outcome: &BoundedSend, bytes: u64) -> u64 {
        let refused = matches!(
            outcome,
            BoundedSend::Failed(SendFailure::NotOpened(NotOpened::Paced) | SendFailure::Paced)
        );
        let (true, Some(pacer)) = (refused, self.pacer.get()) else {
            return 0;
        };
        pacer.charge(usize::try_from(bytes).unwrap_or(usize::MAX)) as u64
    }

    /// The pacing for a data send, if the path is paced.
    fn pacing(&self) -> Option<pacer::Pacing> {
        self.pacer.get().map(|pacer| pacer::Pacing {
            pacer: Arc::clone(pacer),
        })
    }

    /// The most gaps the receive side's streams held at once. Tests only.
    #[cfg(test)]
    pub(in crate::transport) fn inbound_gaps_peak(&self) -> usize {
        self.inbound_ranges.peak()
    }

    /// The most stream readers the receive side held at once. Tests only.
    #[cfg(test)]
    pub(in crate::transport) fn inbound_readers_peak(&self) -> usize {
        self.inbound_readers_peak
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Staged bytes the receive side holds now. Tests only.
    #[cfg(test)]
    pub(in crate::transport) fn inbound_staged(&self) -> usize {
        self.inbound_staging.held()
    }

    /// Charges the inbound budget holds now. Tests only.
    #[cfg(test)]
    pub(in crate::transport) fn inbound_budget_streams(&self) -> usize {
        self.budget.lock().stream_count()
    }

    /// The path's buffer-budget meter, if it reads data under a budget.
    #[cfg(test)]
    pub(in crate::transport) fn meter(&self) -> Option<&Arc<super::budget::ConnMeter>> {
        self.meter.as_ref()
    }

    /// The receive side's staging cap now. Tests only.
    #[cfg(test)]
    pub(in crate::transport) fn inbound_staging_cap(&self) -> usize {
        self.inbound_staging.cap()
    }

    /// The most the receive side staged at once, per mille of its cap.
    /// Tests only.
    #[cfg(test)]
    pub(in crate::transport) fn inbound_staged_peak_permille(&self) -> usize {
        self.inbound_staging.peak_permille()
    }

    /// Gaps the receive side counts now. Tests only.
    #[cfg(test)]
    pub(in crate::transport) fn inbound_gaps_held(&self) -> usize {
        self.inbound_ranges.held()
    }

    /// Gaps of stopped streams the receive side keeps counted. Tests only.
    #[cfg(test)]
    pub(in crate::transport) fn inbound_gaps_kept(&self) -> usize {
        self.inbound_ranges.kept()
    }

    /// Whether the path's data sends are paced.
    #[cfg(test)]
    pub(in crate::transport) fn is_paced(&self) -> bool {
        self.pacer.get().is_some()
    }

    /// The key the peer proved in the handshake.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn peer_key(&self) -> &PeerKey {
        self.connection.peer_key()
    }

    /// The path's congestion figures now, for a transfer's telemetry
    /// (`peer_connection::quic_send`): quinn's smoothed and minimum RTT,
    /// window, packet and frame counts, the cap's holds, and the
    /// controller's acknowledgement counts and gate verdicts
    /// ([`PathFigures`]). `None` once quinn may be poisoned (a panic in its
    /// driver), when nothing more may call it.
    pub(crate) fn figures(&self) -> Option<PathFigures> {
        self.figures.figures()
    }

    /// What reads the path's figures, for a send's [`transfer::TransferWatch`].
    pub(crate) fn figures_source(&self) -> &transfer::FiguresSource {
        &self.figures
    }

    /// The receive side's counters.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn stats(&self) -> &QuicPathStats {
        &self.stats
    }

    /// The counters, outliving the path: tests read them after dropping it,
    /// and a native connection's route worker counts its panic in them.
    pub(crate) fn stats_handle(&self) -> Arc<QuicPathStats> {
        self.stats.clone()
    }

    /// Cancelled sends without a permit waiting for their acknowledgement.
    #[cfg(test)]
    pub(crate) fn ack_waits(&self) -> &AckWaits {
        &self.ack_waits
    }

    /// Sends this side reset on this path so far.
    #[cfg(test)]
    pub(crate) fn send_aborts(&self) -> u64 {
        self.aborts.count()
    }

    /// The sends holding one of the path's send-window epochs, 0 without a
    /// budget meter.
    #[cfg(test)]
    pub(crate) fn send_epoch_holders(&self) -> usize {
        self.meter
            .as_ref()
            .map_or(0, |meter| meter.send_epoch_holders())
    }

    /// The path's sends still writing (`recycle::Writers`). Tests only.
    #[cfg(test)]
    pub(crate) fn writers(&self) -> &recycle::Writers {
        &self.writers
    }

    /// Streamed-message permits free right now.
    #[cfg(test)]
    pub(crate) fn free_stream_slots(&self) -> usize {
        self.stream_slots.available_permits()
    }

    /// Streams and bytes charged to the inbound budget (peer-wide when the
    /// budget is shared), after releasing the gone QUIC charges.
    #[cfg(test)]
    pub(crate) fn charged(&self) -> (usize, u64) {
        let mut budget = self.budget.lock();
        budget.release_gone(crate::transport::peer_connection::inbound_budget::Releaser::Quic);
        (budget.stream_count(), budget.charged_bytes())
    }

    /// Streams charged right now (peer-wide when the budget is shared),
    /// WITHOUT releasing gone charges first: what the receive side itself
    /// released.
    #[cfg(test)]
    pub(crate) fn charged_streams_now(&self) -> usize {
        self.budget.lock().stream_count()
    }

    /// An estimate, from below, of the gap the receiver of a stream sent on
    /// this path allows between two pieces before it gives up:
    /// [`quic_fragment_gap`] of the path's minimum round trip, under the idle
    /// limit every reader uses. Once opened, a pipe into this path waits on its
    /// source between chunks no longer than this (before chunk #1 opens the
    /// outbound stream, it waits up to the source's `fragment_gap_limit`). The
    /// receiver times its gap from its own smoothed
    /// round trip; this end's smoothed round trip also carries its own
    /// queueing, so it can sit above the receiver's, and the minimum is used
    /// instead. That errs short, which costs at most a pipe dropped early
    /// (floored at 5 s), and makes a pipe that writes into a stream its
    /// receiver has given up on unlikely, not impossible.
    ///
    /// [`quic_fragment_gap`]: crate::transport::peer_connection::streaming::quic_fragment_gap
    pub(crate) fn receiver_gap(&self) -> Duration {
        crate::transport::peer_connection::streaming::quic_fragment_gap(
            self.connection.inner().stats().path.min_rtt,
            crate::transport::peer_connection::streaming_handle_idle_timeout(),
        )
    }

    /// Deadlines for a node's streamed send of `len` bytes on this path:
    /// [`SendDeadlines::stream`] with the gap the path's receiver allows
    /// ([`Self::receiver_gap`], from the path's round trip, at least 5 s)
    /// rather than a flat 5 s, so a slow path's send is not failed at a gap
    /// its receiver still waits through. The gap applies only once the
    /// connection has also stopped making progress (`bounded::ConnectionWatch`).
    ///
    /// The ack wait follows the path's round trip too: a stream's length at
    /// the credit rule's floor (`recycle::credit_floor_rate`, at least
    /// 16 KiB/s), when that is longer than its first age, so an honest slow
    /// path's stream is not reset while its acknowledgement is on the way.
    ///
    /// The time the rest of the stream may take is added when the end is
    /// sent ([`Outgoing::finish`], [`Self::backlog_wait`]): the streams in
    /// flight then, times the rest of this one (at most `len`), at the
    /// floor.
    pub(crate) fn stream_deadlines(&self, len: u64) -> SendDeadlines {
        let deadlines = SendDeadlines::stream(len).with_gap(self.receiver_gap());
        let floor = recycle::credit_floor_rate(self.connection.inner().stats().path.rtt).max(1);
        let at_floor = Duration::from_secs(len.div_ceil(floor));
        SendDeadlines {
            ack_wait: deadlines
                .ack_wait
                .map(|wait| wait.max(at_floor).min(deadlines.total)),
            ack_wait_covers_backlog: true,
            ..deadlines
        }
    }

    /// How long the rest of a stream of `len` bytes may take to go out, read
    /// when its end is sent: at most `len` (and at most the send window,
    /// `budget::MAX_WINDOW_BYTES` at its largest) is left of it, and quinn
    /// shares the link round-robin among the streams with data, so it goes
    /// at a share of one in the streamed sends in flight (their permits).
    /// That is the sends in flight times the rest, at the credit floor at
    /// the path's round trip.
    ///
    /// Streamed sends started after the end share the link with the rest
    /// too, so the backlog is read again when the ack wait runs out
    /// ([`bounded::LaterBacklog`], [`later_backlog`]). Without it, a burst of
    /// sends just after an end could make an honest peer's acknowledgement of
    /// that end come after its wait (#6205).
    fn backlog_wait(&self, len: u64) -> Arc<dyn Fn() -> Backlog + Send + Sync> {
        let (slots, connection, opens) = (
            self.stream_slots.clone(),
            self.connection.inner().clone(),
            self.stream_opens.clone(),
        );
        let rest = len.min(super::budget::MAX_WINDOW_BYTES);
        Arc::new(move || {
            // The opens are read before the permits in use: an open between
            // the two reads is then counted twice (in flight now, and as
            // started since), which only lengthens the wait, never misses a
            // send that shares the link.
            let (opened, opened_bytes) = opens.read();
            let in_flight = (STREAMED_SEND_LIMIT as u64)
                .saturating_sub(slots.available_permits() as u64)
                .max(1);
            let seq_at_end = opens.last_seq();
            let cursor = parking_lot::Mutex::new((opens.completions_end(), 0u64));
            let window_at_end = connection.stats().path.cwnd.max(LATE_END_MARGIN_MIN);
            let floor_now = {
                let connection = connection.clone();
                move || recycle::credit_floor_rate(connection.stats().path.rtt).max(1)
            };
            let wait = Duration::from_secs(in_flight.saturating_mul(rest).div_ceil(floor_now()));
            let opens = opens.clone();
            let reading: Arc<dyn Fn() -> LaterReading + Send + Sync> = Arc::new(move || {
                let (now_opened, now_bytes) = opens.read();
                let acked = opens.acked_after(seq_at_end, &mut cursor.lock());
                LaterReading {
                    in_flight,
                    rest,
                    started: now_opened.saturating_sub(opened),
                    started_bytes: now_bytes.saturating_sub(opened_bytes),
                    acked_since_end: acked,
                    window_at_end,
                }
            });
            let for_later = reading.clone();
            Backlog {
                wait,
                later: Arc::new(move || later_backlog(for_later(), floor_now())),
                reading,
            }
        })
    }

    /// The connection, for tests that write raw streams.
    #[cfg(test)]
    pub(crate) fn connection(&self) -> &QuicConnection {
        &self.connection
    }

    /// Parse a control frame from the path's control channel. A payload this
    /// node refuses ([`ControlError`]) is counted on the path
    /// (`QuicInboundOutcome::Control*`) and returned, for the upgrade machine.
    /// This is the only place refusals are counted, so a consumer must decode
    /// through it and not through [`QuicControl::decode`].
    pub(crate) fn decode_control(&self, payload: &[u8]) -> Result<QuicControl, ControlError> {
        QuicControl::decode(payload).inspect_err(|error| {
            self.stats
                .record(QuicInboundOutcome::of_control_error(error));
            tracing::debug!(%error, "QUIC path: refusing a control frame");
        })
    }

    /// Close the connection with `code`, which the peer reads in its connection
    /// error.
    pub(in crate::transport) fn close(&self, code: QuicCloseCode) {
        self.connection.close(code);
    }

    /// [`Self::close`], recording `cause` as why this node closed. Whether this
    /// call closed the connection (not if it was closed or closing already).
    pub(in crate::transport) fn close_for(
        &self,
        code: QuicCloseCode,
        cause: crate::transport::boundary::QuicPathEnd,
    ) -> bool {
        self.connection.closer().close_for(code, cause)
    }

    /// Set the acknowledgement watch's dark flag (`recycle::WatchShared::dark`)
    /// by hand. Tests only.
    #[cfg(test)]
    pub(crate) fn set_dark_for_test(&self, dark: bool) {
        self.dark.store(dark, std::sync::atomic::Ordering::Release);
    }

    /// The quinn connection, to wait for its end.
    pub(in crate::transport) fn quinn_connection(&self) -> quinn::Connection {
        self.connection.inner().clone()
    }

    /// Both sides set the data bit: this path may send data. Accepting data is
    /// separate, set by [`QuicPathLimits::accept_data`] when the path is built.
    pub(in crate::transport) fn enable_data(&self) {
        self.send_data.store(SEND_DATA_ON, Ordering::Release);
        // From now on the dark-path rule closes the path if it has no UDP
        // session (`recycle::AckWatch::observing`, `DARK_CLOSES_WITH_UDP`).
        self.carries_data.store(true, Ordering::Release);
    }

    /// The peer said it accepts no data on this path, so this node's gating or
    /// the peer's is wrong. Logged once per path. On an upgrade path new sends
    /// go on UDP from now on, and this side does not close the path: the
    /// refusing receiver does, with DOWNGRADE, [`inbound::REFUSAL_CLOSE_DELAY`]
    /// after its first refusal, and this side falls back on that close. A
    /// native path has nothing to fall back to, so it closes at once
    /// ([`QuicPathEnd::PeerRefusedData`](crate::transport::boundary::QuicPathEnd::PeerRefusedData)).
    fn stop_sending_data(&self) {
        self.stats.record_send_event(QuicSendEvent::DataRefused);
        // No longer a path that carries data.
        let _ = self.uncount_as_data_path();
        let was_on = self
            .send_data
            .compare_exchange(
                SEND_DATA_ON,
                SEND_DATA_REFUSED,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok();
        if !self.udp_fallback {
            // A native path has no UDP session: left open, it would drop every
            // later send while the connection looked alive. Close it, so the
            // connection ends with a reason that says why.
            if was_on {
                tracing::warn!(
                    remote = %self.connection.inner().remote_address(),
                    "QUIC path: the peer refused data on a native connection; closing it"
                );
            }
            self.close_for(
                QuicCloseCode::Downgrade,
                crate::transport::boundary::QuicPathEnd::PeerRefusedData,
            );
        } else if was_on {
            tracing::warn!(
                remote = %self.connection.inner().remote_address(),
                "QUIC path: the peer refused data after both sides set the data bit; \
                 sending on UDP from now on"
            );
        }
    }

    /// Count this path in the node's `quic_live_data_paths` gauge, once: its
    /// route was installed. Undone by [`Self::end_as_data_path`] or a refusal.
    pub(in crate::transport) fn count_as_data_path(&self) {
        if !self.counted_as_data_path.swap(true, Ordering::AcqRel) {
            self.stats.node().data_path_started();
        }
    }

    /// Take this path out of the gauge if it is in it: the peer refused data.
    /// Lowered once whichever comes first, this or [`Self::end_as_data_path`].
    fn uncount_as_data_path(&self) -> bool {
        let was = self.counted_as_data_path.swap(false, Ordering::AcqRel);
        if was {
            self.stats.node().data_path_ended();
        }
        was
    }

    /// Take this path out of the gauge if it is in it: its attempt went. A path
    /// that was still carrying data is marked so, so the loss report's final
    /// reading, taken after this, is counted as carrying too
    /// (`recycle::Carrying::at_end`). A path the peer refused data on is out
    /// already, so nothing is lowered twice and it is not marked.
    ///
    /// The mark is set before the gauge flag is cleared: the final report
    /// reads the gauge flag first and the mark second, so a report running
    /// between the two steps sees the path as carrying either way. A refusal
    /// that takes the path out in between clears the mark again.
    pub(in crate::transport) fn end_as_data_path(&self) {
        if self.counted_as_data_path.load(Ordering::Acquire) {
            self.ended_as_data_path.store(true, Ordering::Release);
            if !self.uncount_as_data_path() {
                self.ended_as_data_path.store(false, Ordering::Release);
            }
        }
    }

    /// From now on, call `report` when the peer is heard from on this path
    /// ([`recycle::watch_acknowledgements`]).
    pub(in crate::transport) fn report_receipts_to(&self, report: Box<dyn Fn() + Send + Sync>) {
        self.heard.report_to(report);
    }

    /// A send timed out on this path with nothing acknowledged for the window
    /// (`route::StallCount`), when the count read `acked`. A path that went dark
    /// would otherwise take every new send until it is recycled: each short ends
    /// `MaybeDelivered(TimedOut)`, is never resent and is lost, and an operation's
    /// retry lands in the same place. Sends already on the path stay there, since
    /// resending them could deliver a message twice.
    pub(in crate::transport) fn become_suspect(&self, acked: u64) {
        let mut since = self.suspect_since_acked.lock();
        let entered = since.replace(acked).is_none();
        self.suspect.store(true, Ordering::Release);
        drop(since);
        if entered {
            self.stats.record_send_event(QuicSendEvent::SuspectEntered);
            tracing::debug!(
                remote = %self.connection.inner().remote_address(),
                "QUIC path: sends time out and nothing is acknowledged; new data \
                 goes on UDP until the peer acknowledges again"
            );
        }
    }

    /// Whether the path is suspect: new data goes on UDP. It stops being suspect
    /// the first time this is asked after the connection acknowledged something
    /// new, which quinn's keepalive brings within its interval on a live path.
    ///
    /// A path that stays dark is ended by quinn's idle timeout (a native path,
    /// which is never suspect, by the acknowledgement watch's dark rule,
    /// `recycle::dark_close_bound`), not by the stall close: once it is suspect no new send
    /// reaches it, so `route::STALLED_SENDS_LIMIT` timeouts in a row happen only
    /// if that many sends were already on it. Nothing is lost meanwhile, since
    /// new data goes on UDP.
    pub(in crate::transport) fn is_suspect(&self) -> bool {
        if !self.suspect.load(Ordering::Acquire) {
            return false;
        }
        let Some(progress) = &self.ack_progress else {
            return false;
        };
        let mut since = self.suspect_since_acked.lock();
        match *since {
            Some(acked) if progress.acked() == acked => true,
            Some(_) => {
                *since = None;
                self.suspect.store(false, Ordering::Release);
                drop(since);
                self.stats.record_send_event(QuicSendEvent::SuspectLeft);
                false
            }
            None => false,
        }
    }

    /// Whether a send this path cannot carry may go on a UDP session
    /// ([`QuicPathLimits::effective_udp_fallback`], fixed when the path is built).
    pub(in crate::transport) fn udp_fallback(&self) -> bool {
        self.udp_fallback
    }

    /// Whether a new data send may start on this path.
    pub(in crate::transport) fn sends_data(&self) -> bool {
        self.send_data.load(Ordering::Acquire) == SEND_DATA_ON
    }

    /// A data send must not happen on a shadow path. See `send_data`. One may
    /// race a refusal, so a refused path passes.
    fn debug_assert_carries_data(&self) {
        debug_assert_ne!(
            self.send_data.load(Ordering::Acquire),
            SEND_DATA_NEVER,
            "a shadow QUIC path sends control frames only"
        );
    }

    /// What a send's gap reads of this path's connection
    /// ([`bounded::ConnectionProgress`]); `None` when the controller counts no
    /// acknowledgements, and then only the send's own gap applies.
    fn connection_progress(&self) -> Option<ConnectionProgress> {
        self.ack_progress.clone().map(|acks| ConnectionProgress {
            acks,
            cap_holds: self.connection.cap_holds(),
            quiet: self.quiet.clone(),
            last_acked: self.last_acked.clone(),
        })
    }

    /// Send one serialized message. Tests only, with no deadline; nodes use
    /// [`Self::send_short_bounded`].
    #[cfg(test)]
    pub(super) async fn send_short(&self, payload: &[u8]) -> Result<(), QuicSendError> {
        self.send_short_with(payload, None, SendProgress::new())
            .await
    }

    /// Send one serialized message, within `deadlines` on `time` ([`bounded`];
    /// a node passes [`SendDeadlines::short`]). One that does not fit a packet
    /// takes a streamed-message permit, as [`Self::send_stream_bounded`] does.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) async fn send_short_bounded<T: TimeSource>(
        &self,
        time: &T,
        deadlines: impl Into<SendDeadlines>,
        payload: &[u8],
    ) -> BoundedSend {
        bounded_send(time, deadlines, self.connection_progress(), |progress| {
            self.send_short_with(payload, None, progress)
        })
        .await
    }

    async fn send_short_with(
        &self,
        payload: &[u8],
        observer: Option<&dyn StreamProgressObserver>,
        progress: SendProgress,
    ) -> Result<(), QuicSendError> {
        self.debug_assert_carries_data();
        let header = FrameHeader::short(payload.len() as u64)?;
        // A Short past one packet is a stream on UDP, and paced as one; a Short
        // of one packet is not, as on UDP.
        let (slot, pacing) = if fits_one_packet(payload.len() as u64) {
            (None, None)
        } else {
            (
                Some(self.stream_slot(payload.len() as u64).await?),
                self.pacing(),
            )
        };
        let mut send = self
            .open(&header, &[], slot, pacing, progress, Opener::Data)
            .await?;
        for piece in payload.chunks(FRAGMENT_PAYLOAD_SIZE) {
            send.take_turns().await;
            send.write_paced(piece).await?;
            if let Some(observer) = observer {
                observer.on_fragment_sent();
            }
        }
        send.finish().await
    }

    /// Send one control frame. Tests only, with no deadline; nodes use
    /// [`Self::send_control_bounded`].
    #[cfg(test)]
    pub(super) async fn send_control(&self, payload: &[u8]) -> Result<(), QuicSendError> {
        self.send_control_with(payload, SendProgress::new(), None)
            .await
    }

    async fn send_control_with(
        &self,
        payload: &[u8],
        progress: SendProgress,
        first: Option<ControlFirst>,
    ) -> Result<(), QuicSendError> {
        let header = FrameHeader::control(payload.len() as u64)?;
        // Never paced: a control frame must not wait behind data.
        let opened = self
            .open(&header, &[], None, None, progress, Opener::Control)
            .await;
        // The stream is ours (or the send failed): data may open again.
        drop(first);
        let mut send = opened?;
        send.write_all(payload).await?;
        send.finish().await
    }

    /// Send `control` as a control frame, within `timeout` on `time`
    /// ([`bounded`]).
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) async fn send_control_bounded<T: TimeSource>(
        &self,
        time: &T,
        timeout: Duration,
        control: QuicControl,
    ) -> BoundedSend {
        self.send_control_first(time, timeout, control, self.control_first())
            .await
    }

    /// Reserve the next stream for a control frame: until the frame sent
    /// with `first` ([`Self::send_control_first`]) has its stream, or its
    /// send ends, no data send on this path opens one. Taken before the
    /// send is spawned, so data enabled after it cannot take the peer's
    /// stream slots first: a client's `ReadyAck` goes out in the same step
    /// that enables its data, and with the peer's slots all taken by data
    /// it would wait out its deadline and fail the upgrade.
    pub(crate) fn control_first(&self) -> ControlFirst {
        self.controls_opening.pending.fetch_add(1, Ordering::SeqCst);
        ControlFirst(Arc::clone(&self.controls_opening))
    }

    /// Control frames holding a reservation now. Tests only.
    #[cfg(test)]
    pub(crate) fn controls_reserved(&self) -> usize {
        self.controls_opening.pending.load(Ordering::SeqCst)
    }

    /// [`Self::send_control_bounded`] with a reservation taken earlier
    /// ([`Self::control_first`]).
    pub(crate) async fn send_control_first<T: TimeSource>(
        &self,
        time: &T,
        timeout: Duration,
        control: QuicControl,
        first: ControlFirst,
    ) -> BoundedSend {
        let payload = control.encode();
        bounded_send(time, timeout, None, |progress| {
            self.send_control_with(&payload[..], progress, Some(first))
        })
        .await
    }

    /// [`Self::send_stream_bounded`] with no deadline. Tests only.
    #[cfg(test)]
    pub(super) async fn send_stream(
        &self,
        stream_id: StreamId,
        metadata: Option<&[u8]>,
        payload: Bytes,
    ) -> Result<(), QuicSendError> {
        self.send_stream_with(stream_id, metadata, payload, None, SendProgress::new())
            .await
    }

    /// Send stream `stream_id` (caller-named) with `payload`, announced by
    /// `metadata` ([`frame_metadata`] says what goes in the frame), within
    /// `deadlines` on `time` ([`bounded`]; a node passes
    /// [`SendDeadlines::stream`]). Takes one of the path's streamed-message
    /// permits ([`STREAMED_SEND_LIMIT`]), waiting for one if all are taken, and
    /// the stream holds it until it is acknowledged, stopped or reset.
    /// `observer` hears of each fragment-sized piece quinn has buffered.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) async fn send_stream_bounded<T: TimeSource>(
        &self,
        time: &T,
        deadlines: impl Into<SendDeadlines>,
        stream_id: StreamId,
        metadata: Option<&[u8]>,
        payload: Bytes,
        observer: Option<&dyn StreamProgressObserver>,
    ) -> BoundedSend {
        bounded_send(time, deadlines, self.connection_progress(), |progress| {
            self.send_stream_with_kind(stream_id, metadata, payload, observer, progress, false)
        })
        .await
    }

    /// Like [`Self::send_stream_bounded`], but emits a `FrameKind::StreamZstd`
    /// frame (`payload` must carry the 8-byte big-endian uncompressed length
    /// followed by a single zstd frame).
    pub(crate) async fn send_stream_zstd_bounded<T: TimeSource>(
        &self,
        time: &T,
        deadlines: impl Into<SendDeadlines>,
        stream_id: StreamId,
        metadata: Option<&[u8]>,
        payload: Bytes,
        observer: Option<&dyn StreamProgressObserver>,
    ) -> BoundedSend {
        bounded_send(time, deadlines, self.connection_progress(), |progress| {
            self.send_stream_with_kind(stream_id, metadata, payload, observer, progress, true)
        })
        .await
    }

    #[cfg(test)]
    async fn send_stream_with(
        &self,
        stream_id: StreamId,
        metadata: Option<&[u8]>,
        payload: Bytes,
        observer: Option<&dyn StreamProgressObserver>,
        progress: SendProgress,
    ) -> Result<(), QuicSendError> {
        self.send_stream_with_kind(stream_id, metadata, payload, observer, progress, false)
            .await
    }

    async fn send_stream_with_kind(
        &self,
        stream_id: StreamId,
        metadata: Option<&[u8]>,
        payload: Bytes,
        observer: Option<&dyn StreamProgressObserver>,
        progress: SendProgress,
        zstd_compressed: bool,
    ) -> Result<(), QuicSendError> {
        self.debug_assert_carries_data();
        let metadata = frame_metadata(metadata);
        let header = if zstd_compressed {
            FrameHeader::stream_zstd(stream_id, payload.len() as u64, metadata.len())?
        } else {
            FrameHeader::stream(stream_id, payload.len() as u64, metadata.len())?
        };
        let slot = self.stream_slot(header.total_len()).await?;
        let mut send = self
            .open(
                &header,
                metadata,
                Some(slot),
                self.pacing(),
                progress,
                Opener::Data,
            )
            .await?;
        send.write_fragments(payload, observer).await?;
        send.finish().await
    }

    /// [`Self::send_stream_chunks_bounded`] with no deadline. Tests only.
    #[cfg(test)]
    pub(super) async fn send_stream_chunks<S>(
        &self,
        stream_id: StreamId,
        total_len: u64,
        metadata: Option<&[u8]>,
        mut chunks: S,
    ) -> Result<(), QuicSendError>
    where
        S: Stream<Item = Result<Bytes, StreamError>> + Unpin,
    {
        let first = first_chunk(chunks.next().await, total_len)?;
        self.send_stream_chunks_with(
            stream_id,
            total_len,
            metadata,
            first,
            chunks,
            None,
            SendProgress::new(),
        )
        .await
    }

    /// Send stream `stream_id` (caller-named) of `total_len` bytes from
    /// `chunks`, announced by `metadata` ([`frame_metadata`] says what goes
    /// in the frame), within `deadlines` on `time` ([`bounded`]; a node passes
    /// [`SendDeadlines::stream`]). If the source fails, or delivers more or
    /// fewer than `total_len` bytes, the stream is reset
    /// ([`reset_code::SENDER_ABORTED`], or [`reset_code::LENGTH_MISMATCH`] for a
    /// wrong length) and the receiver cancels its handle. No byte past
    /// `total_len` is written. Takes a streamed-message permit as
    /// [`Self::send_stream_bounded`] does, and tells `observer` the same.
    ///
    /// Waits for the first chunk before anything else, for as long as
    /// [`SendDeadlines::first_chunk_gap`] (falling back to `source_gap` / `gap`)
    /// and `total` allow, so a source that has nothing
    /// yet holds no permit and no stream. `open` runs from when it arrives;
    /// `total` counts the wait. A wait that runs out or a connection lost
    /// during it is [`SendFailure::NotOpened`]. A source that ends or fails
    /// before its first chunk opens no stream and has nothing to reset, and is
    /// [`SendFailure::Error`], since the message cannot go another way either.
    /// A later stall past the gap resets the stream. A chunk taken before a
    /// [`SendFailure::NotOpened`] is lost, so a caller sending another way
    /// starts again from a fresh source.
    #[cfg_attr(not(test), allow(dead_code))]
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn send_stream_chunks_bounded<T, S>(
        &self,
        time: &T,
        deadlines: impl Into<SendDeadlines>,
        stream_id: StreamId,
        total_len: u64,
        metadata: Option<&[u8]>,
        mut chunks: S,
        observer: Option<&dyn StreamProgressObserver>,
    ) -> BoundedSend
    where
        T: TimeSource,
        S: Stream<Item = Result<Bytes, StreamError>> + Unpin,
    {
        let deadlines = deadlines.into();
        let started = time.now_nanos();
        let connection = self.connection.inner();
        let wait = deadlines
            .first_chunk_gap()
            .map_or(deadlines.total, |gap| gap.min(deadlines.total));
        // Biased: an unbiased select takes its first arm from tokio's runtime RNG, which a
        // simulation does not seed (see `every_quic_select_is_biased`). A single turn, so nothing
        // starves. On a tie: a lost connection is reported as such, and a chunk is taken over the
        // timer; when the wait was the whole deadline (`wait == total`) that chunk is still dropped
        // as `TimedOut` just below. Cancellation: nothing is held yet (no permit, no stream), and
        // `chunks` is the caller's.
        let first = tokio::select! {
            biased;
            error = connection.closed() => {
                return BoundedSend::Failed(SendFailure::NotOpened(NotOpened::ConnectionLost(error)));
            }
            first = chunks.next() => first,
            () = time.sleep_cancelable(wait) => {
                return BoundedSend::Failed(SendFailure::NotOpened(NotOpened::TimedOut));
            }
        };
        let first = match first_chunk(first, total_len) {
            Ok(first) => first,
            Err(error) => return BoundedSend::Failed(SendFailure::Error(error)),
        };
        let waited = Duration::from_nanos(time.now_nanos().saturating_sub(started));
        if waited >= deadlines.total {
            return BoundedSend::Failed(SendFailure::NotOpened(NotOpened::TimedOut));
        }
        let deadlines = SendDeadlines {
            total: deadlines.total - waited,
            ..deadlines
        };
        bounded_send(time, deadlines, self.connection_progress(), |progress| {
            self.send_stream_chunks_with(
                stream_id, total_len, metadata, first, chunks, observer, progress,
            )
        })
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn send_stream_chunks_with<S>(
        &self,
        stream_id: StreamId,
        total_len: u64,
        metadata: Option<&[u8]>,
        first: Bytes,
        mut chunks: S,
        observer: Option<&dyn StreamProgressObserver>,
        progress: SendProgress,
    ) -> Result<(), QuicSendError>
    where
        S: Stream<Item = Result<Bytes, StreamError>> + Unpin,
    {
        self.debug_assert_carries_data();
        let metadata = frame_metadata(metadata);
        let header = FrameHeader::stream(stream_id, total_len, metadata.len())?;
        let slot = self.stream_slot(header.total_len()).await?;
        let source_wait = progress.clone();
        let mut send = self
            .open(
                &header,
                metadata,
                Some(slot),
                self.pacing(),
                progress,
                Opener::Data,
            )
            .await?;
        let mut delivered: u64 = 0;
        let mut next = Some(first);
        let failure = loop {
            let item = match next.take() {
                Some(chunk) => Some(Ok(chunk)),
                None => {
                    source_wait.waiting_on_source(true);
                    let item = send.race(chunks.next()).await;
                    // Refresh `last_step` before clearing `on_source` when a
                    // non-empty chunk arrived from the source. Doing so before
                    // `waiting_on_source(false)` ensures `bounded_send` never
                    // wakes against a stale pre-wait timestamp when `source_gap`
                    // exceeds `gap`, and gives `SendProgress::time_left` a fresh
                    // gap for pacing the write (#5643). Empty chunks are
                    // excluded so an adversarial source cannot reset inactivity.
                    let got_non_empty_chunk =
                        matches!(&item, Ok(Some(Ok(chunk))) if !chunk.is_empty());
                    if got_non_empty_chunk {
                        source_wait.step();
                    }
                    source_wait.waiting_on_source(false);
                    item?
                }
            };
            match item {
                None if delivered == total_len => break None,
                None => {
                    break Some(QuicSendError::LengthMismatch {
                        declared: total_len,
                        delivered,
                    });
                }
                Some(Err(error)) => break Some(QuicSendError::Source(error)),
                Some(Ok(chunk)) => {
                    let len = chunk.len() as u64;
                    if delivered.saturating_add(len) > total_len {
                        break Some(QuicSendError::LengthMismatch {
                            declared: total_len,
                            delivered: delivered.saturating_add(len),
                        });
                    }
                    delivered += len;
                    send.write_fragments(chunk, observer).await?;
                }
            }
        };
        match failure {
            None => send.finish().await,
            Some(error) => {
                let code = match &error {
                    QuicSendError::LengthMismatch { .. } => reset_code::LENGTH_MISMATCH,
                    QuicSendError::InvalidFrame(_)
                    | QuicSendError::Source(_)
                    | QuicSendError::Stopped(_)
                    | QuicSendError::ConnectionLost(_)
                    | QuicSendError::Closed => reset_code::SENDER_ABORTED,
                };
                send.abort(code);
                Err(error)
            }
        }
    }

    /// One of the permits that cap streamed messages at
    /// [`STREAMED_SEND_LIMIT`]; waits while all are taken, or until the
    /// connection ends: the semaphore is never closed, so a waiter would
    /// otherwise sit out its deadline holding on to a path that has ended.
    async fn stream_slot(
        &self,
        len: u64,
    ) -> Result<tokio::sync::OwnedSemaphorePermit, QuicSendError> {
        if let Ok(permit) = Arc::clone(&self.stream_slots).try_acquire_owned() {
            self.stats.node.record_permit(false);
            self.stream_opens.record(len);
            return Ok(permit);
        }
        self.stats.node.record_permit(true);
        let connection = self.connection.inner();
        // Biased: an unbiased select takes its first arm from tokio's runtime RNG, which a
        // simulation does not seed (see `every_quic_select_is_biased`). A single turn, so nothing
        // starves; on a tie the lost connection is reported rather than a permit taken for a send
        // that cannot happen. Cancellation: a permit not yet granted is not taken.
        let permit = tokio::select! {
            biased;
            error = connection.closed() => Err(error.into()),
            permit = Arc::clone(&self.stream_slots).acquire_owned() => {
                permit.map_err(|_| QuicSendError::Closed)
            }
        };
        if permit.is_ok() {
            self.stream_opens.record(len);
        }
        permit
    }

    /// Open a uni stream and write the header and metadata. Waits for a
    /// stream credit when the peer's [`super::config::MAX_UNI_STREAMS`] are
    /// in use. The stream takes over `slot`. With `pacing`, the header and
    /// metadata are taken from the pacer before the stream opens, so a
    /// refusal opens nothing, and the stream's later writes are paced too.
    /// A data send first waits for control frames reserved ahead of it
    /// ([`Self::control_first`]), within its own open deadline.
    async fn open(
        &self,
        header: &FrameHeader,
        metadata: &[u8],
        slot: Option<tokio::sync::OwnedSemaphorePermit>,
        pacing: Option<pacer::Pacing>,
        progress: SendProgress,
        opener: Opener,
    ) -> Result<Outgoing, QuicSendError> {
        if opener == Opener::Data {
            self.controls_opening.wait().await;
        }
        let paid = match &pacing {
            Some(pacing) if pacing.is_active() => {
                let bytes = super::framing::HEADER_LEN + metadata.len();
                pace(pacing, bytes, &progress).await?
            }
            _ => None,
        };
        // Polled once by hand, to tell an open that had to wait for the peer's
        // stream credit from one that did not (`quic_open_uni_waited`).
        let mut open = std::pin::pin!(self.connection.inner().open_uni());
        let opened = match futures::poll!(open.as_mut()) {
            std::task::Poll::Ready(opened) => {
                self.stats.node.record_open(false);
                opened
            }
            std::task::Poll::Pending => {
                self.stats.node.record_open(true);
                // Counted if the send's deadline drops this wait: the peer's
                // stream limit was full for all of it.
                let waiting = CreditWait(Some((&self.stats, &progress)));
                let wanted = (opener == Opener::Data).then(|| self.writers.wait_for_stream());
                progress.set_credit_wait(true);
                let opened = open.await;
                progress.set_credit_wait(false);
                drop(wanted);
                waiting.disarm();
                opened
            }
        };
        let stream = opened?;
        progress.mark_opened();
        let epoch = self.meter.as_ref().and_then(|meter| meter.send_epoch());
        let mut send = Outgoing::new(stream, self.aborts.clone(), slot, pacing, progress, epoch);
        send.meter = self.meter.clone();
        send.closer = Some(self.connection.closer());
        send.writing = Some(self.writers.start());
        send.live = Some(self.writers.live());
        send.sleep = Some((self.sleeper.clone(), self.short_ack_wait));
        send.control = opener == Opener::Control;
        send.backlog = Some(self.backlog_wait(header.total_len()));
        // A data stream's completed acknowledgement is the progress the
        // backlog re-read and the late-end check judge by; a control frame's
        // is not counted.
        if opener != Opener::Control {
            let seq = self.stream_opens.next_seq();
            send.acked_into = Some((self.stream_opens.clone(), seq, header.total_len()));
        }
        debug_assert!(
            self.ack_progress.is_some(),
            "a data path's controller is CappedCubic; without its record no expiry can strike"
        );
        send.strike = self.ack_progress.clone().map(|acks| StrikeCheck {
            acks,
            cap: self.connection.cap_holds(),
            rtt: {
                let connection = self.connection.inner().clone();
                Arc::new(move || connection.stats().path.rtt)
            },
            now: self.clock.clone(),
            dark_at: self.long_dark_at.clone(),
        });
        send.node = Some(self.stats.node());
        send.ack_waits = Some(self.ack_waits.clone());
        send.write_all(&header.encode()).await?;
        if !metadata.is_empty() {
            send.write_all(metadata).await?;
        }
        if let Some(paid) = paid {
            paid.spent();
        }
        Ok(send)
    }
}

/// Who opens a stream ([`QuicPath::open`]).
#[derive(Clone, Copy, PartialEq, Eq)]
enum Opener {
    Data,
    Control,
}

/// Control frames reserved ahead of data ([`QuicPath::control_first`]).
#[derive(Default)]
struct ControlsOpening {
    pending: AtomicUsize,
    opened: tokio::sync::Notify,
}

impl ControlsOpening {
    /// Wait until no control frame holds a reservation.
    async fn wait(&self) {
        loop {
            let opened = self.opened.notified();
            tokio::pin!(opened);
            opened.as_mut().enable();
            if self.pending.load(Ordering::SeqCst) == 0 {
                return;
            }
            opened.await;
        }
    }
}

/// A control frame's reservation of the next stream on its path
/// ([`QuicPath::control_first`]); dropped once the frame has its stream or
/// its send ends.
pub(crate) struct ControlFirst(Arc<ControlsOpening>);

impl Drop for ControlFirst {
    fn drop(&mut self) {
        if self.0.pending.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.0.opened.notify_waiters();
        }
    }
}

/// A send waiting in `open_uni` for a stream credit; dropped armed at the
/// send's open deadline (the deadline ended the wait), it counts
/// [`QuicSendEvent::StreamLimitFull`]. A drop before it (the send cancelled
/// by a teardown or a shutdown) is not counted.
struct CreditWait<'a>(Option<(&'a QuicPathStats, &'a SendProgress)>);

impl CreditWait<'_> {
    fn disarm(mut self) {
        self.0 = None;
    }
}

impl Drop for CreditWait<'_> {
    fn drop(&mut self) {
        if let Some((stats, progress)) = self.0
            && progress.open_deadline_passed()
        {
            stats.record_send_event(QuicSendEvent::StreamLimitFull);
        }
    }
}

/// Take `bytes` from `pacing` and wait for them, with no more than the send's
/// current deadline leaves (`pacer` module). A refusal marks `progress`, and
/// the error it returns only ends the send, which then ends as at that
/// deadline. Dropping the returned bytes before [`pacer::PacedBytes::spent`]
/// gives them back, as does dropping this future during its wait.
async fn pace(
    pacing: &pacer::Pacing,
    bytes: usize,
    progress: &SendProgress,
) -> Result<Option<pacer::PacedBytes>, QuicSendError> {
    if !pacing.is_active() {
        return Ok(None);
    }
    match pacing.take(bytes, progress.time_left()) {
        pacer::Paced::Uncapped => Ok(None),
        pacer::Paced::Taken { bytes, wait } => {
            if !wait.is_zero() {
                pacing.pacer.sleep(wait).await;
            }
            Ok(Some(bytes))
        }
        pacer::Paced::Refused => {
            progress.refuse();
            Err(QuicSendError::Closed)
        }
    }
}

/// A frame that cannot be built, for `route`'s tests.
#[cfg(test)]
fn framing_error_for_tests() -> HeaderError {
    FrameHeader::short(0).expect_err("a Short needs a length")
}

/// The first item of a chunk source: a source that ends or fails before it
/// gives a chunk opens no stream, so there is nothing to reset.
fn first_chunk(
    first: Option<Result<Bytes, StreamError>>,
    total_len: u64,
) -> Result<Bytes, QuicSendError> {
    match first {
        Some(Ok(chunk)) => Ok(chunk),
        Some(Err(error)) => Err(QuicSendError::Source(error)),
        None => Err(QuicSendError::LengthMismatch {
            declared: total_len,
            delivered: 0,
        }),
    }
}

/// The metadata a `Stream` frame carries: `metadata` if the UDP transport
/// would embed it in fragment #1 ([`embeds_metadata`], at most
/// `MAX_METADATA_BYTES` = 1120 bytes), else none, as `send_stream` does on
/// UDP. As there, the caller sends the announcing message separately as a
/// short message too, and that copy carries any length.
///
/// Empty metadata is sent as none (`metadata_len` 0) and arrives as
/// `None`, deliberately: the header has no other way to mark "present but
/// empty", and an empty announcing message carries nothing to dispatch.
/// (UDP would deliver `Some` of zero bytes.)
fn frame_metadata(metadata: Option<&[u8]>) -> &[u8] {
    metadata
        .filter(|metadata| embeds_metadata(metadata.len()))
        .unwrap_or_default()
}

/// Run the receive task, and close the connection if it ends while the
/// connection is still open. It ends on its own only when the connection
/// has ended; any other end (a panic) leaves a connection on which nothing
/// would be read again, so it is counted and the connection is closed with
/// `close_code::DOWNGRADE`: the QUIC path is broken on this side, and the
/// peer should fall back to the UDP session. Dropping the path aborts this
/// task, which is not counted.
///
/// The path's acknowledgement watch ([`recycle::watch_acknowledgements`])
/// runs beside it in this task, with its own panic containment: a panic in
/// the watch is logged and the receive task goes on. When the watch closes
/// the connection, the receive task then ends as the connection does.
async fn supervise_receive<T: TimeSource>(
    connection: quinn::Connection,
    closer: super::QuicCloser,
    receiver: Arc<inbound::Receiver<T>>,
    stats: Arc<QuicPathStats>,
    time: T,
    watch: recycle::AckWatchParts,
) {
    use futures::FutureExt;
    let mut receive = std::pin::pin!(
        std::panic::AssertUnwindSafe(inbound::receive(connection.clone(), receiver)).catch_unwind()
    );
    // Outside the watch, so a panic the watch contains does not end the path's
    // report: it ends with this task ([`recycle::PathReport`]).
    let recycle::AckWatchParts { shared, mut report } = watch;
    let watch = std::panic::AssertUnwindSafe(recycle::watch_acknowledgements(
        connection.clone(),
        closer.clone(),
        time,
        shared,
        &mut report,
    ))
    .catch_unwind();
    // Biased: an unbiased select takes its first arm from tokio's runtime RNG, which a simulation
    // does not seed (see `every_quic_select_is_biased`). A single turn. The watch first: when both
    // end on the same poll, its panic is still logged, and the receive task's end is then taken
    // by the `receive.await` in that arm, which is ready at once. Cancellation: `receive` is
    // pinned and awaited in the watch's arm.
    let ended = tokio::select! {
        biased;
        watched = watch => {
            if watched.is_err() {
                // The path still works; only guard 2 is gone for it.
                tracing::error!(
                    remote = %connection.remote_address(),
                    "QUIC path: the acknowledgement watch panicked; the path stays \
                     up without it"
                );
            }
            receive.await
        }
        ended = &mut receive => ended,
    };
    if ended.is_err() {
        stats.record(QuicInboundOutcome::ReceiveTaskPanicked);
        tracing::error!(
            remote = %connection.remote_address(),
            "QUIC path: the receive task panicked; closing the connection"
        );
    }
    // Only if still open and not already being closed (QuicCloser).
    if ended.is_err() {
        closer.close_for(
            QuicCloseCode::Downgrade,
            crate::transport::boundary::QuicPathEnd::ReceiveTaskPanicked,
        );
    } else {
        closer.close(QuicCloseCode::Downgrade);
    }
}

/// A uni stream being written that sees the peer stop it even while a
/// write is blocked.
///
/// quinn (quinn-proto 0.11.19) reports STOP_SENDING to a blocked writer
/// only when the block is the stream's own flow control: a write blocked on
/// the CONNECTION's flow control returns `Blocked` before the stopped state
/// is checked, so it waits forever. The stream is then never reset, the
/// receiver never learns its final size, and the connection-level credit
/// its bytes hold is never returned, which blocks every other stream on the
/// connection. So every write races the stream's `stopped()` future and a
/// stop resets the stream at once.
struct Outgoing {
    /// The stream; taken only by the drop's task for a one-packet Short
    /// waiting for its acknowledgement, which resets it at its bound.
    send: Option<quinn::SendStream>,
    stopped: Pin<Box<dyn Future<Output = StoppedResult> + Send + Sync>>,
    /// Finished or reset: dropping it then sends nothing more.
    closed: bool,
    /// The path's count of sends reset on this side.
    aborts: Arc<SendAborts>,
    /// Told of each write, and of the end of the stream ([`bounded_send`]).
    progress: SendProgress,
    /// The streamed-message permit, if this send takes one. Returned when the
    /// stream is acknowledged, stopped or reset.
    slot: Option<tokio::sync::OwnedSemaphorePermit>,
    /// The end of the stream was sent and its outcome is not known yet.
    awaiting_ack: bool,
    /// A piece of the message has been written ([`Self::take_turns`]).
    wrote_a_piece: bool,
    /// The send's pacing, for a paced data send ([`Self::write_paced`]).
    pacing: Option<pacer::Pacing>,
    /// The send-window epoch the stream was opened in (`budget::ConnMeter`),
    /// held until its data is acknowledged, so a send window lowered since
    /// stays charged while quinn may still hold the stream's data.
    epoch: Option<Arc<()>>,
    /// The path's budget meter, woken by each write so a path that only sends
    /// still has its send window evaluated (`budget::ConnMeter::note_send`).
    meter: Option<Arc<super::budget::ConnMeter>>,
    /// Counted among the path's sends still writing until the end of the
    /// stream is sent (`recycle::Writers`).
    writing: Option<recycle::Writing>,
    /// The path's count of cancelled sends waiting for their acknowledgement
    /// without a permit ([`AckWaits`]).
    ack_waits: Option<Arc<AckWaits>>,
    /// The connection's closer, which tells whether a quinn panic may have
    /// poisoned its lock (#6184, [`super::QuicCloser::quinn_may_be_poisoned`]).
    closer: Option<super::QuicCloser>,
    /// The stream, counted live in its path's counts until this is dropped
    /// (`recycle::LiveStream`), which a stream waiting for its
    /// acknowledgement in a task after its send ended keeps.
    live: Option<recycle::LiveStream>,
    /// The path's clock and the bound for the drop's background wait
    /// ([`SHORT_ACK_WAIT`]); `None` in tests that build a stream alone.
    sleep: Option<(Sleeper, Duration)>,
    /// Where the path's counts are kept node-wide.
    node: Option<&'static QuicDataCounters>,
    /// What an expired ack wait is judged against ([`StrikeCheck`]), and the
    /// path's state when the end was sent.
    strike: Option<StrikeCheck>,
    finished_at: Option<StrikeMark>,
    /// Judges whether the end, once sent, is late ([`LateEndCheck`]).
    late: Option<LateEndCheck>,
    /// A control frame's stream (`Opener::Control`).
    control: bool,
    /// How long the backlog ahead of this stream's end may take, read when
    /// the end is sent ([`QuicPath::backlog_wait`]).
    backlog: Option<Arc<dyn Fn() -> Backlog + Send + Sync>>,
    /// Where this data stream is counted once the peer wholly acknowledges
    /// it ([`StreamOpens::acked`]), with its number and its bytes.
    acked_into: Option<(Arc<StreamOpens>, u64, u64)>,
}

/// Permits taken from a path's `stream_slots` and the bytes of the sends that
/// took them, each at most the send window ([`QuicPath::backlog_wait`]).
#[derive(Default)]
pub(crate) struct StreamOpens {
    count: AtomicU64,
    bytes: AtomicU64,
    /// Data streams opened so far, permit or not, control frames excluded:
    /// each takes the next number when it opens ([`Self::next_seq`]).
    seq: AtomicU64,
    /// Data streams the peer wholly acknowledged, as (number, bytes), in the
    /// order their acknowledgements completed, the latest
    /// [`COMPLETIONS_KEPT`] ([`Self::acked_after`]).
    completions: parking_lot::Mutex<Completions>,
}

/// Completed data streams a path remembers for [`StreamOpens::acked_after`].
/// A reader that falls further behind misses the oldest, which only
/// undercounts its progress.
const COMPLETIONS_KEPT: usize = 4096;

#[derive(Default)]
struct Completions {
    /// The index of the first entry kept.
    base: u64,
    entries: std::collections::VecDeque<(u64, u64)>,
}

impl StreamOpens {
    fn record(&self, len: u64) {
        self.bytes
            .fetch_add(len.min(super::budget::MAX_WINDOW_BYTES), Ordering::AcqRel);
        self.count.fetch_add(1, Ordering::AcqRel);
    }

    /// The count, then the bytes. Each is read once; the count first, since
    /// a send records its bytes first.
    fn read(&self) -> (u64, u64) {
        let count = self.count.load(Ordering::Acquire);
        (count, self.bytes.load(Ordering::Acquire))
    }

    /// The number of the data stream opening now.
    fn next_seq(&self) -> u64 {
        self.seq.fetch_add(1, Ordering::AcqRel) + 1
    }

    /// The number of the latest data stream opened.
    fn last_seq(&self) -> u64 {
        self.seq.load(Ordering::Acquire)
    }

    /// The data stream numbered `seq`, of `len` bytes, was wholly
    /// acknowledged.
    fn acked(&self, seq: u64, len: u64) {
        let mut completions = self.completions.lock();
        if completions.entries.len() >= COMPLETIONS_KEPT {
            completions.entries.pop_front();
            completions.base += 1;
        }
        completions.entries.push_back((seq, len));
    }

    /// Where the next completion will be ([`Self::acked_after`]).
    fn completions_end(&self) -> u64 {
        let completions = self.completions.lock();
        completions.base + completions.entries.len() as u64
    }

    /// Bytes of data streams numbered after `after` (opened after a stream's
    /// end was sent) wholly acknowledged since `cursor` (an index and a sum,
    /// moved on here). Every byte of such a stream went out after the end,
    /// so it is progress past it; a stream already open at the end may have
    /// had most of its bytes acknowledged before it, so it is not counted
    /// (#6205).
    fn acked_after(&self, after: u64, cursor: &mut (u64, u64)) -> u64 {
        let completions = self.completions.lock();
        let from = cursor.0.max(completions.base);
        let skip = usize::try_from(from - completions.base).unwrap_or(usize::MAX);
        for &(seq, len) in completions.entries.iter().skip(skip) {
            if seq > after {
                cursor.1 = cursor.1.saturating_add(len);
            }
        }
        cursor.0 = completions.base + completions.entries.len() as u64;
        cursor.1
    }
}

/// What a stream's ack wait reads again at its end ([`later_backlog`]).
#[derive(Debug, Clone, Copy)]
pub(crate) struct LaterReading {
    /// Streamed sends in flight when the end was sent, this one included.
    pub(crate) in_flight: u64,
    /// What was left of the stream then, at most its send window.
    pub(crate) rest: u64,
    /// Streamed sends started since, and their bytes (each at most a send
    /// window).
    pub(crate) started: u64,
    pub(crate) started_bytes: u64,
    /// Bytes of data streams opened after the end was sent that the peer has
    /// wholly acknowledged since ([`StreamOpens::acked_after`]: stream-only
    /// progress past the end, not control frames, not quinn's own packets,
    /// and not streams already open at the end).
    pub(crate) acked_since_end: u64,
    /// The congestion window when the end was sent, at least
    /// [`LATE_END_MARGIN_MIN`] ([`late_end_verdict`]).
    pub(crate) window_at_end: u64,
}

/// How long a stream's end may take from when it was sent, read again when
/// its ack wait runs out (`bounded::LaterBacklog`); the wait is extended to
/// it only if it is longer than what was read at the end.
///
/// quinn shares the link round-robin among the streams with data, so while
/// this stream has data each other stream sends at most as much as it does.
/// What can go before this stream's last byte is therefore at most `rest`
/// from each send in flight at the end (this one included), and from the
/// sends started since, their own bytes but at most `rest` each:
/// `min(started_bytes, started x rest)`. That is the bytes ahead, given at
/// the credit floor.
///
/// Progress is counted in data streams opened after the end that the peer
/// has wholly acknowledged ([`StreamOpens::acked_after`]), not the
/// connection's acknowledged bytes, which include control frames and quinn's
/// own packets; a stream already open at the end may have had most of its
/// bytes acknowledged before it, so it is not counted. Once at least the
/// bytes ahead are acknowledged that way, this stream's last byte has gone
/// out with them, and its end is late
/// whatever else is still in flight: nothing more is given (zero). So a busy
/// path that acknowledges quickly gains nothing from the re-read, and a peer
/// that withholds stream ends while this node keeps sending is judged at the
/// first wait, not at the 2 h total; a slow path, which acknowledges the
/// bytes ahead slowly, is given their time at the floor.
pub(crate) fn later_backlog(reading: LaterReading, floor: u64) -> Duration {
    let acked_since_end = reading.acked_since_end;
    let ahead = bytes_ahead(&reading);
    if acked_since_end >= ahead {
        return Duration::ZERO;
    }
    Duration::from_secs(ahead.div_ceil(floor.max(1)))
}

/// The bytes that can go before a stream's last byte under quinn's
/// round-robin ([`later_backlog`]): the rest from each send in flight at the
/// end, this one included, and from each send started since its own bytes
/// but at most the rest.
pub(crate) fn bytes_ahead(reading: &LaterReading) -> u64 {
    reading
        .in_flight
        .saturating_mul(reading.rest)
        .saturating_add(
            reading
                .started_bytes
                .min(reading.started.saturating_mul(reading.rest)),
        )
}

/// How long after the proof point an honest peer's acknowledgement of a
/// stream's end may still take ([`late_end_verdict`]): the first three
/// probe timeouts, at least [`LATE_END_GRACE_MIN`]. quinn's probe timeout is
/// `srtt + max(4 x rttvar, 1 ms) + max_ack_delay` and doubles with each
/// probe, so the third probe is SENT seven timeouts after the tail and its
/// acknowledgement comes about a round trip and an ack delay later. quinn's
/// connection stats give the smoothed round trip only, not the variance, so
/// the variance is taken to be at most the round trip (`rttvar <= srtt`, a
/// jittery Wi-Fi or cellular path; an unjittery one has far less): a timeout
/// is at most `5 x srtt + 25 ms`, and the grace is seven of them (35 round
/// trips and 175 ms). The bound is an assumption, not an invariant (a path
/// at 50 ms with one 1 s sample has `rttvar` 245 ms for a while, a timeout of
/// 1.17 s against the 0.87 s taken): the second grace
/// ([`LateEndCheck::late`]) absorbs a shortfall like that.
pub(crate) fn late_end_grace(rtt: Duration) -> Duration {
    ((rtt * 5 + Duration::from_millis(25)) * 7).max(LATE_END_GRACE_MIN)
}

/// The least [`late_end_grace`].
pub(crate) const LATE_END_GRACE_MIN: Duration = Duration::from_secs(2);

/// How recent the connection's latest growth must be for a candidate to count
/// ([`LateEndCheck::late`]): half the grace, at least this many
/// [`recycle::ACK_WATCH_TICK`]s (4 s), so at the grace's 2 s floor the current
/// or the previous poll.
pub(crate) const LATE_END_RECENT_MIN_TICKS: u64 = 2;

/// Ticks past the recency window that a stall must last before the liveness
/// baseline restarts ([`LateEndCheck::late`]), so a poll that slept a little
/// long is not read as a stall.
pub(crate) const LATE_END_RESTART_SLACK_TICKS: u64 = 1;

/// The least margin past [`bytes_ahead`] the connection must have
/// acknowledged since a stream's end before the end can be late
/// ([`LaterReading::window_at_end`]): what was already in flight when the end
/// was sent, retransmissions included, is not ordered by the round-robin, and
/// is at most the congestion window then.
pub(crate) const LATE_END_MARGIN_MIN: u64 = 64 * 1024;

/// Whether a stream's end, still unacknowledged at `now`, is late, given
/// `ahead` ([`bytes_ahead`] plus the congestion window when the end was sent,
/// [`LaterReading::window_at_end`]) and `acked` (bytes of data streams
/// opened after the end that the peer has wholly acknowledged), with `crossed` the time `acked` first reached
/// `ahead` (set here). quinn shares the link round-robin, so
/// by then the end's last packet had been sent; an honest peer's QUIC stack
/// acknowledges it like every other packet, within [`late_end_grace`] even
/// when a copy is lost. True once the grace has passed since `crossed`; that
/// makes the end a candidate only ([`LateEndCheck::late`] also needs the
/// peer shown alive and a second grace).
pub(crate) fn late_end_verdict(
    crossed: &mut Option<u64>,
    ahead: u64,
    acked: u64,
    now: u64,
    rtt: impl FnOnce() -> Duration,
) -> bool {
    if crossed.is_none() && acked >= ahead {
        *crossed = Some(now);
    }
    // The round trip (a read of quinn's connection state) only once the
    // proof point is passed.
    crossed.is_some_and(|at| now.saturating_sub(at) >= nanos(late_end_grace(rtt())))
}

/// Judges whether a sent stream's end is late (#6205): the peer has wholly
/// acknowledged enough data-stream bytes since the end to have carried its
/// last packet,
/// and the end is still unacknowledged past the grace ([`late_end_verdict`]):
/// then only a candidate, which is late once the connection has acknowledged
/// more data streams since (the peer is alive), is still acknowledging, and
/// the end is still unacknowledged a second grace after that first growth.
/// A late end is counted (`quic_late_end_<label>`) and the send waits on as
/// before: the stream is not reset. Nothing is judged while the egress cap
/// holds a transmit (the proof restarts), after a poll more than
/// [`LATE_WAKE_SLACK`] past its tick (this node was not running, so the proof
/// restarts), or once the path was dark for the watch's window since the end
/// (`recycle::AckWatch::publishing_long_dark`): the outage is the dark rule's.
/// A send's wait cancelled while it polls hands the check to the background
/// wait, which starts the proof and the grace again: an end can only be
/// judged later for it, never earlier.
#[derive(Clone)]
struct LateEndCheck {
    reading: Arc<dyn Fn() -> LaterReading + Send + Sync>,
    rtt: Arc<dyn Fn() -> Duration + Send + Sync>,
    now: Arc<dyn Fn() -> u64 + Send + Sync>,
    cap: Arc<super::socket::CapHolds>,
    dark_at: Arc<AtomicU64>,
    /// When the end was sent, on `now`.
    end_at: u64,
    /// The end was counted late: shared by the send's wait and the
    /// background wait that may take over from it, so one end counts once.
    counted: Arc<AtomicBool>,
    /// The end reached the proof point (`quic_late_end_judged_<label>`),
    /// counted once, shared like `counted`.
    judged: Arc<AtomicBool>,
    /// Counts an end that reached the proof point; `None` where nothing is
    /// counted (tests).
    on_judged: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl LateEndCheck {
    /// Poll at every [`recycle::ACK_WATCH_TICK`] until the end is late
    /// (returns) or the path was dark since the end (never returns); the
    /// caller drops it when the end is acknowledged.
    async fn late(self, sleeper: Sleeper) {
        let tick = recycle::ACK_WATCH_TICK;
        let mut crossed = None;
        // Past the grace the end is a candidate ([`Candidate`]); it counts
        // only once the peer is shown alive, still acknowledging, and the end
        // is still unacknowledged a grace after the liveness baseline.
        let mut candidate: Option<Candidate> = None;
        let mut last = (self.now)();
        let mut previous_cap = self.cap.read();
        let mut hold_unchanged_since = None;
        loop {
            sleeper(tick).await;
            let now = (self.now)();
            let woke_late = now.saturating_sub(last) > nanos(tick + LATE_WAKE_SLACK);
            last = now;
            if self.dark_at.load(Ordering::Acquire) >= self.end_at.max(1) {
                return std::future::pending().await;
            }
            // A hold now, or one that began and ended since the last poll (a
            // new hold event), as the acknowledgement watch reads them
            // (`recycle::cap_held`).
            let cap = self.cap.read();
            let held = recycle::cap_held(&mut hold_unchanged_since, now, &cap, &previous_cap);
            previous_cap = cap;
            if woke_late || held {
                crossed = None;
                candidate = None;
                continue;
            }
            let reading = (self.reading)();
            let proved = crossed.is_some();
            let verdict = late_end_verdict(
                &mut crossed,
                bytes_ahead(&reading).saturating_add(reading.window_at_end),
                reading.acked_since_end,
                now,
                || (self.rtt)(),
            );
            if !proved && crossed.is_some() && !self.judged.swap(true, Ordering::AcqRel) {
                if let Some(count) = &self.on_judged {
                    count();
                }
            }
            if !verdict {
                continue;
            }
            // A dark spell is excused only once the watch has seen it last
            // its window (`dark_at`), so one that began after the proof
            // point can pass the grace unseen. An outage acknowledges
            // nothing, a peer withholding only this end acknowledges the
            // rest: wait for the connection to acknowledge more data streams
            // than at the grace, then give the end another grace, so that a
            // path coming out of an outage has its probes' acknowledgement
            // first.
            let grace = nanos(late_end_grace((self.rtt)()));
            let c = candidate.get_or_insert(Candidate {
                acked: reading.acked_since_end,
                alive_at: None,
                grew_at: now,
                restarted: false,
            });
            let recent =
                (grace / 2).max(nanos(recycle::ACK_WATCH_TICK) * LATE_END_RECENT_MIN_TICKS);
            if reading.acked_since_end > c.acked {
                c.acked = reading.acked_since_end;
                // The first growth, or growth coming back after a stall
                // longer than `recent` (an outage that did not last the
                // dark window, so nothing excused it): the baseline of the
                // second grace restarts there, so the path coming out of the
                // outage has a whole grace for its probes' acknowledgement.
                // At most once per candidate, and only for a stall more than a
                // tick past `recent` (a poll that slept a little long is not
                // a stall): a path whose later streams are acknowledged at
                // long gaps must still be judged.
                if c.alive_at.is_none()
                    || (!c.restarted
                        && now.saturating_sub(c.grew_at)
                            > recent
                                + nanos(recycle::ACK_WATCH_TICK) * LATE_END_RESTART_SLACK_TICKS)
                {
                    c.restarted = c.alive_at.is_some();
                    c.alive_at = Some(now);
                }
                c.grew_at = now;
            }
            // Late only if a grace has passed since the liveness baseline,
            // the connection acknowledged more after it, and the latest
            // growth was seen within `recent`: the last half grace, at least
            // two ticks (4 s), that is at the current or the previous poll
            // when the grace is at its 2 s floor. Silence longer than that
            // is not counted here, whatever came before it.
            if c.alive_at.is_some_and(|alive| {
                now.saturating_sub(alive) >= grace
                    && c.grew_at > alive
                    && now.saturating_sub(c.grew_at) <= recent
            }) {
                return;
            }
        }
    }
}

/// Where a late-end check stands once an end is past its grace
/// ([`LateEndCheck::late`]).
struct Candidate {
    /// Acknowledged data-stream bytes since the end, at the latest growth.
    acked: u64,
    /// The liveness baseline: when the connection first acknowledged more
    /// than at the candidate, or when it did again after a stall longer than
    /// the recency window.
    alive_at: Option<u64>,
    /// When it last did.
    grew_at: u64,
    /// The baseline was restarted after a stall (once per candidate).
    restarted: bool,
}

/// The backlog ahead of a stream's end ([`QuicPath::backlog_wait`]): how long
/// it may take, read when the end is sent, and how to read it again at the
/// ack wait's end.
struct Backlog {
    wait: Duration,
    later: bounded::LaterBacklog,
    /// The bytes ahead of the end and those acknowledged since, read at any
    /// time after it ([`LateEndCheck`]).
    reading: Arc<dyn Fn() -> LaterReading + Send + Sync>,
}

/// A sleep on the path's clock.
type Sleeper = Arc<dyn Fn(Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

/// What a send's expired ack wait is judged against: whether the peer could
/// have acknowledged the send's end. An expiry counts toward
/// `recycle::ACK_WAIT_EXPIRY_LIMIT` (a strike) on either evidence that the end
/// was sent and the peer is alive:
/// - ack batches came after the end was sent and the latest came while quinn
///   was application-limited: it had nothing left to send (the congestion
///   window and pacing count as holding data back, so they are not
///   application-limited), so the end went out, whatever the rate. Flow
///   control cannot hold data back after the end is sent: every byte
///   written before it was within the peer's credit;
/// - or the connection acknowledged at least the credit floor at its round
///   trip (`recycle::credit_floor_rate`) over the wait, less the time this
///   node's egress cap held its transmits (`CapHolds::held_time`).
///
/// Neither counts while the cap holds a transmit now (the end may still be
/// in its queue), or when the expiry's timer woke more than
/// [`LATE_WAKE_SLACK`] past its deadline: this node's runtime stalled (or
/// its host slept), and acknowledgements already in the socket may not have
/// been read yet. Lateness is measured against the deadline only, so a
/// stall that began during the wait and ended within the slack of its
/// deadline (one of nearly the whole wait, about 148 s for a one-packet
/// Short) still has its stale evidence judged.
///
/// Nor does either count when the path was dark for at least the
/// acknowledgement watch's window at any sample since the end was sent
/// (`recycle::AckWatch::publishing_long_dark`): through an outage that ends,
/// a send can outlast its wait with an honest peer, since quinn resends only
/// at its next backed-off probe. A one-packet Short's 150 s bound is the
/// common case, on a path with a UDP session, which the dark rule leaves to
/// quinn's idle timeout (#6239). A peer that withholds acknowledgements while
/// it keeps sending is heard at every sample, so this never excuses it.
///
/// Strikes close a path with no UDP session at `recycle::ACK_WAIT_EXPIRY_LIMIT`
/// within its window, and only count toward telemetry on a path with one
/// (`recycle::ACK_WAITS_EXPIRED_CLOSES_WITH_UDP`). An ack wait reads its
/// backlog again before it runs out, so streams started after the end do not
/// make an honest peer's acknowledgement late (`bounded::LaterBacklog`).
#[derive(Clone)]
struct StrikeCheck {
    acks: recycle::AckProgress,
    cap: Arc<super::socket::CapHolds>,
    rtt: Arc<dyn Fn() -> Duration + Send + Sync>,
    now: Arc<dyn Fn() -> u64 + Send + Sync>,
    /// The last sample of a long dark episode on the path, 0 for none
    /// (`recycle::AckWatch::publishing_long_dark`).
    dark_at: Arc<AtomicU64>,
}

/// The path's state when a send's end was sent ([`StrikeCheck::mark`]).
#[derive(Clone, Copy)]
struct StrikeMark {
    at: u64,
    acked_bytes: u64,
    batches: u64,
    held: Duration,
}

/// How late past its deadline an expiry's timer may wake and still be
/// judged ([`StrikeCheck`]). Past it this node was not running.
pub(crate) const LATE_WAKE_SLACK: Duration = Duration::from_secs(2);

impl StrikeCheck {
    fn mark(&self) -> StrikeMark {
        StrikeMark {
            at: (self.now)(),
            acked_bytes: self.acks.acked_bytes(),
            batches: self.acks.batches_app_limited().0,
            held: self.cap.held_time(),
        }
    }

    /// Whether an ack wait due at `due` (ns on the path's clock) that ran
    /// out now, for a send whose end was sent at `mark`, counts as a strike
    /// against the peer.
    fn strikes(&self, mark: StrikeMark, due: u64) -> bool {
        let now = (self.now)();
        if now.saturating_sub(due) > nanos(LATE_WAKE_SLACK) || self.cap.read().held_now {
            return false;
        }
        // A long dark episode during the wait: the outage, not the peer,
        // may have kept the end from being acknowledged in time, and the
        // dark rule judges darkness.
        if self.dark_at.load(Ordering::Acquire) >= mark.at.max(1) {
            return false;
        }
        let (batches, app_limited) = self.acks.batches_app_limited();
        if batches > mark.batches && app_limited {
            return true;
        }
        let held = nanos(self.cap.held_time().saturating_sub(mark.held));
        let unheld = now.saturating_sub(mark.at).saturating_sub(held);
        if unheld == 0 {
            return false;
        }
        let floor = u128::from(recycle::credit_floor_rate((self.rtt)()));
        let acked = u128::from(self.acks.acked_bytes().saturating_sub(mark.acked_bytes));
        acked * 1_000_000_000 >= floor * u128::from(unheld)
    }
}

/// Nanoseconds in `duration`, saturating.
fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

/// The most a one-packet Short's acknowledgement is waited for after its
/// send ended (`Outgoing`'s drop): its send reports `MaybeDelivered` at its
/// 5 s total, and the wait goes on in the background, holding the Short's
/// send epoch. Far past any honest acknowledgement (the end is in the one
/// packet, which the peer's QUIC stack acknowledges on arrival), and past the
/// end of a path that stays dark (the dark rule's close of a native path,
/// quinn's idle timeout for one with a UDP session). At the bound the stream is reset,
/// freeing the epoch, and counted toward `recycle::ACK_WAIT_EXPIRY_LIMIT`.
///
/// Its margin: on a path with a UDP session the dark rule does not close
/// (`recycle::DARK_CLOSES_WITH_UDP`), so an outage lasts until quinn's idle
/// timeout at the most (`recycle::UDP_PATH_DARK_END_MAX`, 120 s). Through one
/// that ends sooner, an honest Short waits for the peer to be heard again,
/// which a live peer's keepalive (`config::KEEPALIVE_INTERVAL`, 15 s) brings
/// at the latest, and is then retransmitted and acknowledged within a couple
/// of round trips. Asserted below with 15 s to spare. Virtual time runs no
/// keepalive, so a simulation relies on quinn's probe backoff instead
/// (`one_packet_shorts_through_a_tolerated_outage_do_not_expire`).
pub(crate) const SHORT_ACK_WAIT: Duration = Duration::from_secs(150);

const _: () = assert!(
    SHORT_ACK_WAIT.as_secs()
        >= recycle::UDP_PATH_DARK_END_MAX.as_secs()
            + super::config::KEEPALIVE_INTERVAL.as_secs()
            + 15,
    "SHORT_ACK_WAIT must outlast an outage up to the idle timeout plus a keepalive"
);

const _: () = assert!(
    SHORT_ACK_WAIT.as_secs()
        >= recycle::DARK_CLOSE_MAX.as_secs() + super::config::KEEPALIVE_INTERVAL.as_secs() + 15,
    "SHORT_ACK_WAIT must outlast an outage the dark rule tolerates plus a keepalive"
);

type StoppedResult = Result<Option<quinn::VarInt>, quinn::StoppedError>;

impl Outgoing {
    fn new(
        send: quinn::SendStream,
        aborts: Arc<SendAborts>,
        slot: Option<tokio::sync::OwnedSemaphorePermit>,
        pacing: Option<pacer::Pacing>,
        progress: SendProgress,
        epoch: Option<Arc<()>>,
    ) -> Self {
        let stopped = Box::pin(send.stopped());
        Self {
            send: Some(send),
            stopped,
            closed: false,
            aborts,
            progress,
            slot,
            awaiting_ack: false,
            wrote_a_piece: false,
            pacing,
            epoch,
            meter: None,
            writing: None,
            ack_waits: None,
            closer: None,
            live: None,
            sleep: None,
            node: None,
            strike: None,
            finished_at: None,
            late: None,
            control: false,
            backlog: None,
            acked_into: None,
        }
    }

    /// Take `bytes` from the send's pacer, if it has one, and wait for them,
    /// racing a stop from the peer as every wait on an open stream does. A
    /// refusal ends the send as at its current deadline ([`pace`]).
    async fn pace(&mut self, bytes: usize) -> Result<Option<pacer::PacedBytes>, QuicSendError> {
        let Some(pacing) = self.pacing.as_ref().filter(|p| p.is_active()).cloned() else {
            return Ok(None);
        };
        match pacing.take(bytes, self.progress.time_left()) {
            pacer::Paced::Uncapped => Ok(None),
            pacer::Paced::Taken { bytes, wait } => {
                if !wait.is_zero() {
                    self.race(pacing.pacer.sleep(wait)).await?;
                }
                Ok(Some(bytes))
            }
            pacer::Paced::Refused => {
                self.progress.refuse();
                Err(QuicSendError::Closed)
            }
        }
    }

    /// [`Self::write_all`], paced.
    async fn write_paced(&mut self, buf: &[u8]) -> Result<(), QuicSendError> {
        let paid = self.pace(buf.len()).await?;
        self.write_all(buf).await?;
        if let Some(paid) = paid {
            paid.spent();
        }
        Ok(())
    }

    /// Let the path's other streamed sends run before this send's next piece.
    ///
    /// quinn gives a write that fits the shared send window all of it without
    /// yielding, so a stream with more to send would take every byte of credit
    /// in turn and the others would wait for it to finish: longer than the 5 s
    /// the receiver gives a stream to make progress, on a slow link. Yielding
    /// gives each stream a fragment in turn, as far as a step of credit reaches:
    /// quinn wakes blocked writers last in, first out, so with more writers than
    /// a step of credit has fragments, some can lag. The smallest window is
    /// about 14 fragments a step.
    ///
    /// Before a piece and not after it, and never before the first: a yield
    /// after the last piece lets the connection driver send the data before
    /// the end of the stream is queued, which puts the end in a datagram of
    /// its own, and a message of one piece has nothing to share. Only while
    /// another streamed send holds a permit: a lone stream would pay a
    /// scheduler pass per fragment for nothing. The check reads permits, so
    /// a stream waiting for its acknowledgement past a deadline counts too.
    async fn take_turns(&mut self) {
        if !std::mem::replace(&mut self.wrote_a_piece, true) {
            return;
        }
        let shared = self.slot.as_ref().is_some_and(|slot| {
            slot.semaphore().available_permits() + 1 < STREAMED_SEND_LIMIT as usize
        });
        if shared {
            tokio::task::yield_now().await;
        }
    }

    /// Run `fut` unless the peer stops the stream first. Everything that
    /// waits while the stream is open goes through here: the writes, and
    /// waiting for the next chunk of a source, so a stopped stream is reset
    /// at once instead of holding its uni-stream credit (and, for a blocked
    /// write, the connection's flow-control credit).
    async fn race<F: Future>(&mut self, fut: F) -> Result<F::Output, QuicSendError> {
        // Biased: an unbiased select takes its first arm from tokio's runtime RNG, which a
        // simulation does not seed (see `every_quic_select_is_biased`). The peer's stop first, as
        // the control arm: a stopped stream is reset at once rather than after one more write. One
        // turn per call, so the work cannot be starved by it (a stop ends the stream).
        // Cancellation: `fut` is dropped when the stop wins, as before.
        tokio::select! {
            biased;
            stopped = &mut self.stopped => Err(self.stopped_early(stopped)),
            out = fut => Ok(out),
        }
    }

    async fn write_all(&mut self, buf: &[u8]) -> Result<(), QuicSendError> {
        let Self { send, stopped, .. } = self;
        let send = send.as_mut().ok_or(QuicSendError::Closed)?;
        // Biased (an unbiased select takes its first arm from tokio's runtime RNG, which a
        // simulation does not seed): the stop first, as in [`Self::race`]. Cancellation: quinn's
        // `write_all` may have buffered part of `buf`; the stream is ended by the stop anyway.
        let written = tokio::select! {
            biased;
            result = stopped => return Err(self.stopped_early(result)),
            written = send.write_all(buf) => written,
        };
        self.written(written, buf.len())
    }

    /// Write `chunk` in pieces of at most `FRAGMENT_PAYLOAD_SIZE`, telling
    /// `observer` of each. Each returns once quinn has buffered it, so they
    /// follow flow control.
    async fn write_fragments(
        &mut self,
        mut chunk: Bytes,
        observer: Option<&dyn StreamProgressObserver>,
    ) -> Result<(), QuicSendError> {
        while !chunk.is_empty() {
            self.take_turns().await;
            let fragment = chunk.split_to(chunk.len().min(FRAGMENT_PAYLOAD_SIZE));
            let paid = self.pace(fragment.len()).await?;
            self.write_chunk(fragment).await?;
            if let Some(paid) = paid {
                paid.spent();
            }
            if let Some(observer) = observer {
                observer.on_fragment_sent();
            }
        }
        Ok(())
    }

    async fn write_chunk(&mut self, chunk: Bytes) -> Result<(), QuicSendError> {
        let len = chunk.len();
        let Self { send, stopped, .. } = self;
        let send = send.as_mut().ok_or(QuicSendError::Closed)?;
        // Biased, the stop first, as in [`Self::write_all`].
        let written = tokio::select! {
            biased;
            result = stopped => return Err(self.stopped_early(result)),
            written = send.write_chunk(chunk) => written,
        };
        self.written(written, len)
    }

    /// The outcome of a write of `len` bytes. A stop the peer sent is handled as in
    /// [`Self::stopped_early`]: on STOP_SENDING the write can fail before the
    /// `stopped` future is ready (the biased select takes the stop only when
    /// both are ready on the same poll), so the write's error lands here.
    /// Returned through `?` instead, the stream would be left open and
    /// `Drop` would reset it as an abort of this side's own
    /// ([`SendAborts`]), which it is not.
    fn written(
        &mut self,
        written: Result<(), quinn::WriteError>,
        len: usize,
    ) -> Result<(), QuicSendError> {
        match written {
            Ok(()) => {
                self.progress.step();
                if let Some(meter) = &self.meter {
                    meter.note_send(len as u64);
                }
                Ok(())
            }
            Err(quinn::WriteError::Stopped(code)) => Err(self.stopped_early(Ok(Some(code)))),
            Err(
                error @ (quinn::WriteError::ConnectionLost(_)
                | quinn::WriteError::ClosedStream
                | quinn::WriteError::ZeroRttRejected),
            ) => Err(error.into()),
        }
    }

    /// The peer stopped the stream (or the connection ended) mid-write:
    /// reset it so its connection-level credit comes back.
    fn stopped_early(&mut self, stopped: StoppedResult) -> QuicSendError {
        self.closed = true;
        match stopped {
            Ok(Some(code)) => {
                if let Some(send) = self.send.as_mut() {
                    send.reset(code).ok();
                }
                QuicSendError::Stopped(code.into_inner())
            }
            // Only after a finish, which has not happened.
            Ok(None) => QuicSendError::Closed,
            Err(quinn::StoppedError::ConnectionLost(error)) => QuicSendError::ConnectionLost(error),
            Err(quinn::StoppedError::ZeroRttRejected) => QuicSendError::Closed,
        }
    }

    /// Abandon the stream with `code` (a [`reset_code`]).
    fn abort(mut self, code: u32) {
        self.reset(code);
    }

    /// Reset the stream on this side, and count it ([`SendAborts`]) if the
    /// reset was sent. Not used for a stop the peer sent
    /// ([`Self::stopped_early`]): quinn reports that stream as Stopped, so
    /// it leaves nothing in quinn's `stopped` map.
    fn reset(&mut self, code: u32) {
        if !self.closed {
            self.closed = true;
            if self
                .send
                .as_mut()
                .is_some_and(|send| send.reset(code.into()).is_ok())
            {
                self.aborts.record();
            }
        }
    }

    /// Reset a stream whose end was already sent, so quinn discards what the
    /// peer has not acknowledged (quinn-proto 0.11.19 `SendState::reset` from
    /// `DataSent`). Counted as an abort ([`SendAborts`]): `stopped()` was
    /// polled while the stream waited for its acknowledgement, so the reset
    /// leaves an entry in quinn's `stopped` map, which is what the abort limit
    /// bounds. A stream already acknowledged in full is not reset.
    fn reset_finished(&mut self) -> bool {
        let reset = self
            .send
            .as_mut()
            .is_some_and(|send| send.reset(reset_code::SENDER_ABORTED.into()).is_ok());
        if reset {
            self.aborts.record();
        }
        reset
    }

    /// End the stream and wait until the peer has acknowledged every byte or
    /// stopped it.
    async fn finish(mut self) -> Result<(), QuicSendError> {
        self.closed = true;
        self.send
            .as_mut()
            .ok_or(QuicSendError::Closed)?
            .finish()
            .map_err(|_| QuicSendError::Closed)?;
        self.writing = None;
        self.finished_at = self.strike.as_ref().map(StrikeCheck::mark);
        match self.backlog.as_ref().map(|backlog| backlog()) {
            Some(Backlog {
                wait,
                later,
                reading,
            }) => {
                let kind = self.kind();
                let judged_counter: Option<Arc<dyn Fn() + Send + Sync>> = self.node.map(|node| {
                    Arc::new(move || node.record_late_end_judged(kind))
                        as Arc<dyn Fn() + Send + Sync>
                });
                self.late = self
                    .strike
                    .as_ref()
                    .zip(self.finished_at)
                    .map(|(check, mark)| LateEndCheck {
                        reading,
                        rtt: check.rtt.clone(),
                        now: check.now.clone(),
                        cap: check.cap.clone(),
                        dark_at: check.dark_at.clone(),
                        end_at: mark.at,
                        counted: Arc::default(),
                        judged: Arc::default(),
                        on_judged: judged_counter,
                    });
                self.progress.mark_finished_after(wait, Some(later));
            }
            None => self.progress.mark_finished_behind(Duration::ZERO),
        }
        self.awaiting_ack = true;
        let late = late_end_watch(
            self.late.clone(),
            self.sleep.as_ref().map(|(sleep, _)| sleep.clone()),
            self.live.as_ref().map(recycle::LiveStream::writers_arc),
            self.node,
            self.kind(),
        );
        // Biased: an unbiased select takes its first arm from tokio's runtime RNG, which a
        // simulation does not seed (see `every_quic_select_is_biased`). The watch never completes,
        // so the order only fixes what is polled first.
        let stopped = tokio::select! {
            biased;
            stopped = &mut self.stopped => stopped,
            () = late => unreachable!("the late-end watch never returns"),
        };
        self.awaiting_ack = false;
        match stopped {
            Ok(None) => {
                if let Some((opens, seq, len)) = &self.acked_into {
                    opens.acked(*seq, *len);
                }
                Ok(())
            }
            Ok(Some(code)) => Err(QuicSendError::Stopped(code.into_inner())),
            Err(quinn::StoppedError::ConnectionLost(error)) => {
                Err(QuicSendError::ConnectionLost(error))
            }
            Err(quinn::StoppedError::ZeroRttRejected) => Err(QuicSendError::Closed),
        }
    }
}

impl Outgoing {
    /// The kind of send this is, for `quic_ack_wait_expired_<label>` and
    /// `quic_late_end_<label>`: one with a permit, a control frame, or a
    /// one-packet Short.
    fn kind(&self) -> crate::transport::metrics::AckWaitKind {
        if self.slot.is_some() {
            crate::transport::metrics::AckWaitKind::Stream
        } else if self.control {
            crate::transport::metrics::AckWaitKind::Control
        } else {
            crate::transport::metrics::AckWaitKind::Short
        }
    }
}

/// Wait for a sent end to be late ([`LateEndCheck`]), count it once, then
/// wait forever: the caller selects it against the acknowledgement. Without
/// a check, a clock or the counts, it waits forever at once.
async fn late_end_watch(
    late: Option<LateEndCheck>,
    sleeper: Option<Sleeper>,
    writers: Option<Arc<recycle::Writers>>,
    node: Option<&'static QuicDataCounters>,
    kind: crate::transport::metrics::AckWaitKind,
) {
    if let (Some(late), Some(sleeper), Some(writers), Some(node)) = (late, sleeper, writers, node) {
        let counted = late.counted.clone();
        if !counted.load(Ordering::Acquire) {
            late.late(sleeper).await;
            // Once per end, though the send's wait may have been cancelled
            // and a background wait taken over (`Outgoing`'s drop).
            if !counted.swap(true, Ordering::AcqRel) {
                writers.late_end(node, kind);
            }
        }
    }
    std::future::pending().await
}

impl Drop for Outgoing {
    /// A stream dropped before it was finished (a send future cancelled
    /// mid-message, or an error return) is reset. quinn's own drop would
    /// FINISH it, and the receiver would take a cut-short message for one
    /// that simply ended early.
    ///
    /// A stream dropped because its ack wait ran out
    /// ([`bounded::SendDeadlines::ack_wait`]) is reset and counted as an
    /// abort. One dropped earlier while it waits for its acknowledgement
    /// (a cancelled send) goes on to the
    /// end, so its permit and its send epoch wait with it, in a small task
    /// that ends with the stream's acknowledgement or with the connection, or
    /// at a bound (for a one-packet Short [`SHORT_ACK_WAIT`], for a send
    /// with a permit the rest of its ack wait), where the stream is reset
    /// and the expiry judged ([`StrikeCheck`]).
    /// A send holding a permit is one of at most [`STREAMED_SEND_LIMIT`]. One
    /// without a permit (a one-packet Short) holds only its epoch, and a peer
    /// that acknowledges other traffic while withholding some acknowledgements
    /// could keep any number of those waiting, so at most
    /// [`ACK_WAITS_WITHOUT_PERMIT`] wait per path; past that the epoch is
    /// released at once and counted ([`QuicSendEvent::AckWaitReleased`]), and
    /// the stream is reset, which makes quinn discard its unacknowledged data
    /// ([`Self::reset_finished`]): releasing the epoch alone would let a send
    /// window lowered since the stream opened leave the charge while quinn
    /// still held the packet. The Short may then not arrive; it reported
    /// `MaybeDelivered` already, so its sender does not count on it.
    fn drop(&mut self) {
        // #6184: after a panic in a quinn driver the connection's state lock
        // may be poisoned, and the quinn calls below unwrap it. During an
        // unwind (a write that reached the poisoned lock) that second panic
        // aborts the process, so neither case calls quinn here. quinn's own
        // `SendStream` drop skips a poisoned lock; on a sound one it may
        // finish a stream this would have reset, which the receiver refuses
        // as shorter than its declared length.
        if std::thread::panicking()
            || self
                .closer
                .as_ref()
                .is_some_and(super::QuicCloser::quinn_may_be_poisoned)
        {
            return;
        }
        self.reset(reset_code::SENDER_ABORTED);
        if !self.awaiting_ack {
            return;
        }
        // The send's deadline ran out after its end was sent (its ack wait,
        // `SendDeadlines::ack_wait`, or its total): the peer had the whole
        // stream and never acknowledged its end. The stream is reset,
        // counted as an abort, and its permit and epoch go now with quinn's
        // copy of its data, and the expiry counts toward
        // `recycle::ACK_WAIT_EXPIRY_LIMIT`. A send cancelled before then (a
        // teardown) waits below.
        if self.progress.ack_wait_ended() {
            // Counted only if the reset happened: an acknowledgement that
            // raced the deadline left nothing to reset.
            if self.reset_finished()
                && let (Some(live), Some(node)) = (&self.live, self.node)
                && let (Some(check), Some(mark)) = (&self.strike, self.finished_at)
                && check.strikes(mark, self.progress.ack_wait_due())
            {
                live.writers()
                    .ack_wait_expired(node, crate::transport::metrics::AckWaitKind::Stream);
            }
            return;
        }
        // One label for the expiry and the late end of the same send, read
        // before the permit is taken out of the stream below.
        let kind = self.kind();
        let (slot, epoch) = (self.slot.take(), self.epoch.take());
        // Nothing held (a send with neither a permit nor an epoch, which a
        // node's sends practically never are): the stream counts as ended
        // here, for the stream-credit rule, though its end may still be
        // unacknowledged.
        if slot.is_none() && epoch.is_none() {
            return;
        }
        // With no runtime the node is stopping, and neither has users.
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let waiting = if slot.is_none() {
            match self.ack_waits.as_ref().map(AckWaits::enter) {
                Some(Some(waiting)) => Some(waiting),
                // Past the bound: the epoch goes now, and so does the
                // stream's data, so the release matches the memory freed.
                // Past the bound of waiting Shorts: reset at once, before any
                // ack wait could run out, so it is not an expiry and is not
                // counted as one (the overflow is, as `AckWaitReleased`).
                Some(None) => {
                    let _reset = self.reset_finished();
                    return;
                }
                None => None,
            }
        } else {
            None
        };
        let stopped = std::mem::replace(&mut self.stopped, Box::pin(std::future::pending()));
        let live = self.live.take();
        // A one-packet Short (no permit) waits at most `SHORT_ACK_WAIT`; then
        // its stream is reset, freeing the epoch, and counted as an expiry.
        // A send with a permit waiting here was cancelled before its own
        // deadline (a teardown), and ends with the acknowledgement or the
        // connection, as before.
        let bound_for = if slot.is_none() {
            self.sleep.as_ref().map(|(_, bound)| *bound)
        } else {
            // Not reached by a node's sends today: a permit holder's send
            // ends at its own deadline, which takes the branch above. Bounded
            // anyway, at the rest of its ack wait, so a cancelled one cannot
            // hold its permit for as long as the peer withholds the end; at
            // the 2 h total if its wait was not armed yet.
            Some(
                self.progress
                    .ack_wait_left()
                    .unwrap_or_else(inbound::stream_age_limit),
            )
        };
        let bound = bound_for.and_then(|bound| self.sleep.as_ref().map(|(sleep, _)| sleep(bound)));
        let due = bound_for
            .zip(self.strike.as_ref())
            .map(|(bound, check)| (check.now)().saturating_add(nanos(bound)));
        let bounded = bound.is_some();
        let send = if bounded { self.send.take() } else { None };
        let (aborts, node) = (self.aborts.clone(), self.node);
        let strike = self.strike.clone().zip(self.finished_at).zip(due);
        let acked_into = self.acked_into.clone();
        let late = late_end_watch(
            self.late.clone(),
            self.sleep.as_ref().map(|(sleep, _)| sleep.clone()),
            live.as_ref().map(recycle::LiveStream::writers_arc),
            self.node,
            kind,
        );
        // Bounded as above, and ending with the acknowledgement or the
        // connection, so the handle is not monitored.
        drop(GlobalExecutor::spawn(async move {
            let ended = |ended: StoppedResult| {
                if let (Ok(None), Some((opens, seq, len))) = (ended, &acked_into) {
                    opens.acked(*seq, *len);
                }
                false
            };
            let timed_out = match bound {
                // Biased: an unbiased select takes its first arm from tokio's runtime RNG, which a
                // simulation does not seed (see `every_quic_select_is_biased`). A single turn; on a
                // tie the acknowledgement counts and the wait is not treated as timed out. The
                // late-end watch never completes, but it records a late end when polled at its
                // own deadline, so it is polled before the bound: on a tick where both fall due
                // (common on a virtual clock) the late end is still counted.
                Some(bound) => tokio::select! {
                    biased;
                    stopped = stopped => ended(stopped),
                    () = late => unreachable!("the late-end watch never returns"),
                    () = bound => true,
                },
                None => tokio::select! {
                    biased;
                    stopped = stopped => ended(stopped),
                    () = late => unreachable!("the late-end watch never returns"),
                },
            };
            if timed_out
                && let Some(mut send) = send
                && send.reset(reset_code::SENDER_ABORTED.into()).is_ok()
            {
                aborts.record();
                if let (Some(live), Some(node)) = (&live, node)
                    && strike.is_some_and(|((check, mark), due)| check.strikes(mark, due))
                {
                    live.writers().ack_wait_expired(node, kind);
                }
            }
            drop(live);
            drop(slot);
            drop(epoch);
            drop(waiting);
        }));
    }
}

/// The most cancelled sends without a permit that wait for their
/// acknowledgement on one path, each holding its send epoch in a task
/// ([`Outgoing`]'s drop).
pub(crate) const ACK_WAITS_WITHOUT_PERMIT: usize = super::config::MAX_UNI_STREAMS as usize;

/// A path's count of cancelled sends without a permit waiting for their
/// acknowledgement.
pub(crate) struct AckWaits {
    waiting: std::sync::atomic::AtomicUsize,
    /// [`ACK_WAITS_WITHOUT_PERMIT`], lower in a test.
    limit: std::sync::atomic::AtomicUsize,
    stats: Arc<QuicPathStats>,
}

/// One cancelled send waiting for its acknowledgement; dropping it frees its
/// place.
pub(crate) struct AckWait(Arc<AckWaits>);

impl AckWaits {
    fn new(stats: Arc<QuicPathStats>) -> Self {
        Self {
            waiting: std::sync::atomic::AtomicUsize::new(0),
            limit: std::sync::atomic::AtomicUsize::new(ACK_WAITS_WITHOUT_PERMIT),
            stats,
        }
    }

    /// A place to wait, or `None` (counted) when [`ACK_WAITS_WITHOUT_PERMIT`]
    /// already wait.
    fn enter(this: &Arc<Self>) -> Option<AckWait> {
        let limit = this.limit.load(Ordering::Relaxed);
        let entered = this
            .waiting
            .try_update(Ordering::AcqRel, Ordering::Acquire, |waiting| {
                (waiting < limit).then_some(waiting + 1)
            })
            .is_ok();
        if entered {
            Some(AckWait(this.clone()))
        } else {
            this.stats.record_send_event(QuicSendEvent::AckWaitReleased);
            None
        }
    }

    #[cfg(test)]
    pub(crate) fn waiting(&self) -> usize {
        self.waiting.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn set_limit(&self, limit: usize) {
        self.limit.store(limit, Ordering::Relaxed);
    }
}

impl Drop for AckWait {
    fn drop(&mut self) {
        self.0.waiting.fetch_sub(1, Ordering::AcqRel);
    }
}
