use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::AtomicU32;
use std::time::Duration;

use parking_lot::RwLock;

use crate::config::GlobalExecutor;
use crate::simulation::{RealTime, TimeSource, TimeSourceInterval};
use crate::transport::connection_handler::NAT_TRAVERSAL_MAX_ATTEMPTS;
use crate::transport::crypto::TransportSecretKey;
use crate::transport::packet_data::UnknownEncryption;
use crate::transport::sent_packet_tracker::MESSAGE_CONFIRMATION_TIMEOUT;
use aes_gcm::Aes128Gcm;
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use serde::Serialize;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tracing::{Instrument, span};

pub(super) mod inbound_budget;
mod inbound_concurrency;
mod inbound_dispatch;
mod inbound_stream;
mod outbound_stream;
// Built only by its tests until the connect op uses it (#5940, A5b).
pub(in crate::transport) mod native_connection;
pub(super) use outbound_stream::embeds_metadata;
mod peer_identity;
pub(crate) mod piped_stream;
mod quic_send;
pub(crate) mod streaming;

#[cfg(test)]
mod ack_policy_tests;

/// Lock-free streaming buffer implementation.
/// Public when bench feature is enabled for benchmarking.
#[cfg(feature = "bench")]
pub mod streaming_buffer;
#[cfg(not(feature = "bench"))]
pub(crate) mod streaming_buffer;

use super::egress_cap::{RetxAdmit, RetxDeferral};
use super::{
    TransportError, TransportPublicKey,
    bbr::DeliveryRateToken,
    congestion_control::{CongestionControl, CongestionController},
    connection_handler::SerializedMessage,
    global_bandwidth::GlobalBandwidthManager,
    packet_data::{self, PacketData},
    received_packet_tracker::ReceivedPacketTracker,
    received_packet_tracker::ReportResult,
    sent_packet_tracker::{PacketStream, ResendAction, SentPacketTracker},
    symmetric_message::{self, SymmetricMessage, SymmetricMessagePayload, UpgradeControl},
    token_bucket::TokenBucket,
};
use crate::util::time_source::InstantTimeSrc;
use inbound_budget::InboundKey;

type Result<T = (), E = TransportError> = std::result::Result<T, E>;

/// Result type for outbound stream transfers, includes transfer statistics.
type OutboundStreamResult = std::result::Result<super::TransferStats, TransportError>;

/// The max payload we can send in a single fragment, this MUST be less than packet_data::MAX_DATA_SIZE
/// since we need to account for the space overhead of SymmetricMessage::StreamFragment metadata.
/// Measured overhead: 41 bytes (see symmetric_message::stream_fragment_overhead())
/// The extra byte vs. the original 40 comes from the Option discriminant of `metadata_bytes`.
const MAX_DATA_SIZE: usize = packet_data::MAX_DATA_SIZE - 41;

/// Whether a short message of `len` payload bytes fits one UDP packet, the
/// rule the sender uses to choose a short message over a stream. UDP charges
/// no inbound budget for such a message, and neither does the QUIC path.
pub(in crate::transport) fn fits_one_packet(len: u64) -> bool {
    len.saturating_add(SymmetricMessage::short_message_overhead() as u64) <= MAX_DATA_SIZE as u64
}

/// How often to check for pending ACKs and send them proactively.
/// This prevents ACKs from being delayed when there's no outgoing traffic to piggyback on.
///
/// Set to MAX_CONFIRMATION_DELAY (100ms), which is the documented expectation from
/// `ReceivedPacketTracker`. The sender's actual timeout is MESSAGE_CONFIRMATION_TIMEOUT
/// (600ms = 100ms + 500ms network allowance), so 100ms provides ample margin.
///
/// Note: 50ms was tried initially but caused issues in Docker NAT test environments
/// due to increased timer overhead. 100ms provides the right balance between
/// responsiveness and system load.
///
/// Without this timer, ACKs would only be sent when:
/// 1. The receipt buffer fills up (20 packets)
/// 2. MESSAGE_CONFIRMATION_TIMEOUT (600ms) expires on packet arrival
///
/// This caused ~600ms delays per hop for streams larger than 20 packets.
const ACK_CHECK_INTERVAL: Duration = Duration::from_millis(100);

/// Relaxed timer intervals for simulation mode (direct runner with `start_paused(true)`).
///
/// In the direct runner, the transport layer uses `RealTime` but time is virtual via
/// tokio's paused clock. With 500 nodes × ~30 connections = ~15K connections, the default
/// timer intervals create ~900K timer firings per second of virtual time, which dominates
/// wall-clock runtime. These relaxed intervals reduce that to ~180K/sec (5x improvement).
///
/// Safety: SimulationSocket uses in-memory delivery with no real packet loss, so slower
/// ACK/retransmit checking doesn't cause correctness issues — it only affects simulated
/// throughput slightly.
const SIMULATION_ACK_CHECK_INTERVAL: Duration = Duration::from_millis(500);
const SIMULATION_RESEND_CHECK_INTERVAL: Duration = Duration::from_millis(50);
const SIMULATION_RESEND_YIELD_DELAY: Duration = Duration::from_millis(10);

/// The most resends (and abandonments) the recv loop's resend arm handles in
/// one iteration, so it cannot monopolise the select loop; the rest wait
/// [`RESEND_YIELD_DELAY`] (see the top of the loop), so inbound branches can
/// interleave.
pub(in crate::transport) const MAX_RESENDS_PER_ITERATION: usize = 4;

/// How long the resend arm yields after [`MAX_RESENDS_PER_ITERATION`],
/// outside simulation.
pub(in crate::transport) const RESEND_YIELD_DELAY: Duration = Duration::from_millis(2);

/// An inbound packet as the listener hands it to an established connection,
/// with the time the listener queued it (nanoseconds from the listener's
/// `TimeSource`, the same clock the connection's `time_source` reads).
/// Telemetry uses `queued_nanos` as the packet's arrival time, so packets
/// that wait in the channel while the connection task is busy still count
/// as arriving together (see `inbound_concurrency`).
///
/// Stamped at two sites: `try_send_established` in the listener, and
/// `forward_handshake_buffered` for packets a gateway handshake buffered.
/// Stamps on one connection's channel never decrease (one producer at a
/// time, the forwarded packets first); `inbound_concurrency` keeps its
/// arrival times sorted on that basis and counts its window by binary
/// search.
pub(crate) struct InboundPacket {
    pub(crate) packet: PacketData<UnknownEncryption>,
    pub(crate) queued_nanos: u64,
}

#[cfg(test)]
impl InboundPacket {
    /// A packet stamped at time 0, for tests that do not look at the
    /// inbound concurrency estimate.
    pub(crate) fn unstamped(packet: PacketData<UnknownEncryption>) -> Self {
        Self {
            packet,
            queued_nanos: 0,
        }
    }
}

#[must_use]
pub(crate) struct RemoteConnection<S = super::UdpSocket, T: TimeSource = RealTime> {
    pub(super) outbound_symmetric_key: Aes128Gcm,
    pub(super) remote_addr: SocketAddr,
    pub(super) sent_tracker: Arc<parking_lot::Mutex<SentPacketTracker<T>>>,
    pub(super) last_packet_id: Arc<AtomicU32>,
    pub(super) inbound_packet_recv: mpsc::Receiver<InboundPacket>,
    pub(super) inbound_symmetric_key: Aes128Gcm,
    pub(super) inbound_symmetric_key_bytes: [u8; 16],
    #[allow(dead_code)]
    pub(super) my_address: Option<SocketAddr>,
    /// Remote peer's negotiated protocol version, captured during the handshake.
    ///
    /// Learned from the remote's intro packet where we parse one, and otherwise
    /// from the acceptor's `AckConnectionV2` (#5161). `None` means the remote is
    /// below `GATEWAY_ACK_VERSION_MIN_VERSION`, which is a fact about the peer —
    /// not a gap in what this path can observe. Before #5161 the joiner->gateway
    /// path was ALWAYS `None`, because the gateway's `AckConnection` carried no
    /// version and the joiner never parses an intro packet from it.
    pub(super) remote_protoc_version: Option<(u8, u8, u16)>,
    pub(super) transport_secret_key: TransportSecretKey,
    /// Congestion controller (FixedRate by default; BBR and LEDBAT++ are selectable)
    pub(super) congestion_controller: Arc<CongestionController<T>>,
    /// Token bucket rate limiter - smooths packet pacing based on congestion controller rate
    pub(super) token_bucket: Arc<TokenBucket<T>>,
    /// Socket for direct packet sending (bypasses centralized rate limiter)
    pub(super) socket: Arc<S>,
    /// Global bandwidth manager for fair sharing across connections.
    /// When Some, the token_bucket rate is periodically updated based on connection count.
    pub(super) global_bandwidth: Option<Arc<GlobalBandwidthManager>>,
    /// Configured per-connection `bandwidth-limit` (bytes/sec), applied by
    /// [`paced_rate`] on every rate update. Ignored while `global_bandwidth` is set.
    pub(super) bandwidth_limit: Option<usize>,
    /// Shadow per-peer rolling RTT stats (issue #4074, Phase 1).
    /// Auto-registers with the global shadow registry on construction
    /// and removes itself on drop. Written here on each non-retransmitted
    /// ACK; the cross-connection aggregator reads via the registry.
    /// Does not feed back into congestion control.
    pub(crate) rolling_rtt_stats: super::rolling_rtt_stats::RollingRttStatsHandle<T>,
    /// Keeps `TRANSPORT_METRICS.per_peer_stats` active for this connection's
    /// lifetime and removes + fences the peer on drop.
    pub(super) _peer_stats: super::metrics::PeerStatsGuard,
    /// Time source for deterministic simulation support
    pub(super) time_source: T,
}

/// The rate a rate update paces a connection's token bucket at: the
/// congestion controller's rate, capped by the node's fair share when
/// `total-bandwidth-limit` is set, and otherwise by the per-connection
/// `bandwidth-limit`. A cap only lowers the rate, never raises it.
///
/// Before #6047 the rate update ignored `bandwidth-limit`, which then only set
/// the initial rate. `bandwidth_limit` is the value after
/// [`effective_bandwidth_limit`].
pub(crate) fn paced_rate(
    cc_rate: usize,
    global_rate: Option<usize>,
    bandwidth_limit: Option<usize>,
) -> usize {
    // 0 is unset here too: `create_connection_handler` callers can pass a raw
    // value that never went through `effective_bandwidth_limit`.
    match global_rate.or(bandwidth_limit.filter(|&limit| limit > 0)) {
        Some(cap) => cc_rate.min(cap),
        None => cc_rate,
    }
}

/// A new connection's initial token-bucket rate, which also fixes the bucket's
/// capacity (`rate / 10`) for the connection's life: the node's fair share
/// when `total-bandwidth-limit` is set (unchanged by #6047), otherwise the
/// controller's rate, lowered to `bandwidth-limit` if set. So a per-connection
/// limit never gives a connection a larger burst than no limit would (#3702).
pub(super) fn initial_paced_rate(
    global_share: Option<usize>,
    bandwidth_limit: Option<usize>,
    cc_rate: usize,
) -> usize {
    match global_share {
        Some(share) => share,
        None => paced_rate(cc_rate, None, bandwidth_limit),
    }
}

/// The lowest per-connection `bandwidth-limit` the transport applies: twice
/// [`streaming::MIN_INBOUND_STREAM_RATE_BYTES_PER_SEC`], the slowest stream
/// rate a receiver allows a long stream (it evicts one that has not completed
/// within `length / that rate`, and at least 5 minutes). Pacing at exactly that
/// rate would leave a long stream no margin, and every stream on a connection
/// shares its bucket. The floor reduces that failure; it does not remove it for
/// two or more long streams at once on one connection (two at the floor each
/// get at most the receiver's rate), and it assumes receivers use the current
/// `MIN_INBOUND_STREAM_RATE_BYTES_PER_SEC`. Low limits still slow
/// large transfers past other deadlines (the 10-minute streaming PUT/GET
/// attempt ceiling). The broadcast completion wait stops a tenth short of the
/// receiver's age limit (`broadcast_queue::stream_completion_timeout`), so it
/// allows for a stream at about half this rate (about 55%).
pub(crate) const MIN_BANDWIDTH_LIMIT: usize =
    2 * streaming::MIN_INBOUND_STREAM_RATE_BYTES_PER_SEC as usize;

/// The per-connection `bandwidth-limit` the transport applies, given the
/// configured one. Call it once, where the config enters the transport: it
/// logs what it decided.
///
/// - Ignored (`None`) when `total-bandwidth-limit` is set, which overrides it.
/// - 0 means unset.
/// - A value below [`MIN_BANDWIDTH_LIMIT`] is raised to it, with a warning: a
///   value that low would make long streams fail, and the failure would show on
///   the receiver, not here.
pub(crate) fn effective_bandwidth_limit(
    configured: Option<usize>,
    total_limit_set: bool,
) -> Option<usize> {
    let floor = MIN_BANDWIDTH_LIMIT;
    match configured {
        None => None,
        Some(0) => {
            tracing::warn!(
                "bandwidth-limit = 0 is ignored (unset); use total-bandwidth-limit = 0 to \
                 disable the node-wide cap"
            );
            None
        }
        Some(limit) if total_limit_set => {
            tracing::warn!(
                bandwidth_limit = limit,
                "bandwidth-limit is ignored because total-bandwidth-limit is set"
            );
            None
        }
        Some(limit) if limit < floor => {
            tracing::warn!(
                configured = limit,
                applied = floor,
                "bandwidth-limit is too low for long transfers to complete; raised to \
                 the minimum. Use total-bandwidth-limit to limit what the node sends"
            );
            Some(floor)
        }
        Some(limit) => {
            tracing::info!(
                bandwidth_limit = limit,
                "each connection streams large transfers at no more than \
                 bandwidth-limit bytes/sec (binds only below the congestion \
                 controller's rate)"
            );
            Some(limit)
        }
    }
}

impl<S, T: TimeSource> Drop for RemoteConnection<S, T> {
    fn drop(&mut self) {
        // Unregister from global bandwidth manager so other connections can use the freed bandwidth
        if let Some(ref global) = self.global_bandwidth {
            global.unregister_connection();
            tracing::debug!(
                peer_addr = %self.remote_addr,
                remaining_connections = global.connection_count(),
                "Unregistered connection from global bandwidth pool"
            );
        }
    }
}

pub use super::boundary::StreamId;

type InboundStreamResult = Result<(StreamId, SerializedMessage), StreamId>;

/// Test-only per-connection tallies of telemetry events (see
/// `PeerConnection::telemetry_test_counts`).
#[cfg(test)]
#[derive(Debug, Default)]
struct TelemetryTestCounts {
    transfers_acked: u32,
    abandoned: u32,
    retransmissions: u32,
    retransmitted_bytes: u64,
    /// RTO resends the egress cap deferred.
    retransmits_deferred: u32,
    /// RTO resends sent uncapped after their deferral limit.
    retransmits_uncapped: u32,
    keepalive_rtt_samples: u32,
    standalone_ack_flushes: u32,
    outbound_streams_failed: u32,
    pongs_sent: u32,
    upgrade_controls_ignored: u32,
    /// Inbound concurrency estimates recorded, and the largest.
    inbound_concurrency_samples: u32,
    inbound_concurrency_max: u32,
}

/// See [`PeerConnection::congestion_probe`].
#[cfg(test)]
#[derive(Debug, Clone, Copy)]
pub(crate) struct CongestionProbe {
    pub flightsize: usize,
    pub cwnd: usize,
    /// Smallest RTT sample the sent-packet tracker has taken (every sample
    /// the controllers see passes through it); `None` before the first one.
    pub min_rtt_sample: Option<Duration>,
    /// Largest RTT sample the tracker has taken (zero before the first).
    pub max_rtt_sample: Duration,
    pub srtt: Option<Duration>,
    pub rto_expiries: u64,
    /// Packets given up on after `MAX_PACKET_RETRANSMITS`.
    pub abandoned_packets: u32,
    /// Outbound streams whose send task failed (e.g. the cwnd-wait timeout).
    pub outbound_streams_failed: u32,
    /// Timer retransmits (RTO resends and probes) sent.
    pub retransmissions: u32,
    /// RTO resends the node-wide egress cap deferred.
    pub retransmits_deferred: u32,
    /// RTO resends sent uncapped after their deferral limit.
    pub retransmits_uncapped: u32,
    /// Packets the sent-packet tracker still waits on a receipt for.
    pub pending_packets: usize,
    /// The tail-loss probe timeout; `None` before the first RTT sample.
    pub probe_timeout: Option<Duration>,
}

/// The `PeerConnection` struct is responsible for managing the connection with a remote peer.
/// It provides methods for sending and receiving messages to and from the remote peer.
///
/// The `PeerConnection` struct maintains the state of the connection, including the remote
/// connection details, trackers for received and sent packets, and futures for inbound and
/// outbound streams.
///
/// The `send` method is used to send serialized data to the remote peer. If the data size
/// exceeds the maximum allowed size, it is sent as a stream; otherwise, it is sent as a
/// short message.
///
/// The `recv` method is used to receive incoming packets from the remote peer. It listens for
/// incoming packets or receipts, and resends packets if necessary.
///
/// The `process_inbound` method is used to process incoming payloads based on their type.
///
/// The `noop`, `outbound_short_message`, and `outbound_stream` methods are used internally for
/// sending different types of messages.
///
/// The `packet_sending` function is a helper function used to send packets to the remote peer.
#[must_use = "call await on the `recv` function to start listening for incoming messages"]
pub struct PeerConnection<S = super::UdpSocket, T: TimeSource = RealTime> {
    remote_conn: RemoteConnection<S, T>,
    received_tracker: ReceivedPacketTracker<InstantTimeSrc>,
    inbound_streams: crate::util::DecisionHashMap<StreamId, mpsc::Sender<(u32, bytes::Bytes)>>,
    /// Legacy reassembly tasks. Each returns its accounting token with its
    /// result, so the stream's charge is held until `recv()` has taken the
    /// output (see `inbound_budget::Liveness::Task`).
    inbound_stream_futures:
        FuturesUnordered<JoinHandle<(InboundStreamResult, Arc<inbound_budget::LegacyStreamToken>)>>,
    outbound_stream_futures: FuturesUnordered<JoinHandle<OutboundStreamResult>>,
    failure_count: usize,
    /// Packets that decrypted but did not decode, over this connection's life.
    /// The first one is logged at WARN so it is visible in release builds.
    undecodable_count: u64,
    /// First failure time as nanoseconds since time_source epoch
    first_failure_time_nanos: Option<u64>,
    /// Last packet report time as nanoseconds since time_source epoch
    last_packet_report_time_nanos: u64,
    /// Last rate update time as nanoseconds since time_source epoch.
    /// Used to implement RTT-adaptive rate updates (update approximately once per RTT)
    last_rate_update_nanos: Option<u64>,
    /// Last node-wide per-connection bandwidth share and per-connection-limit
    /// cleared state applied by `maybe_update_pacing_rate`, used to skip
    /// redundant idle refreshes when no cap is active and the policy has not
    /// changed.
    last_applied_bandwidth_state: (Option<usize>, bool),
    /// Timestamp (nanoseconds from time_source epoch) of the last received inbound packet.
    ///
    /// Persisted across `recv()` calls to survive cancellation. When the outer
    /// `peer_connection_listener` select picks the outbound branch, `recv()` is
    /// cancelled and re-called. Without persisting this across calls, the idle
    /// timeout window resets on every cancellation, preventing dead-peer detection
    /// when there is outbound traffic (see #3369).
    last_received_nanos: u64,
    keep_alive_handle: Option<JoinHandle<()>>,
    /// Time of the last authenticated inbound packet, shared with the
    /// keepalive task (resets its backoff).
    last_inbound_nanos: Arc<std::sync::atomic::AtomicU64>,
    /// When the active QUIC path last heard from the peer, on the same clock. 0
    /// until a path has been active, as always with QUIC off; after a path ends it
    /// keeps its last write and ages out. Read only by
    /// [`Self::receipt_stamp_handle`]: the keepalive backoff and the idle
    /// timeout read the UDP clocks alone, so QUIC cannot stretch the NAT refresh
    /// or keep a dead UDP session alive.
    quic_receipt_nanos: Arc<std::sync::atomic::AtomicU64>,
    /// Whether the remote still tracks its ack-only NoOps, so we must ack them
    /// (true for a remote below [`UNTRACKED_ACK_NOOP_MIN_VERSION`] or of
    /// unknown version). Fixed at construction from the negotiated version.
    ack_remote_noops: bool,
    /// `recv()` timers, persisted across `recv()` cancellation.
    recv_timers: RecvTimers<T>,
    /// Raised by the sent tracker when a packet enters an empty flight or
    /// `drop_stream()` removes the oldest live packet, waking `recv()` to
    /// re-evaluate the resend schedule immediately.
    new_flight: Arc<super::sent_packet_tracker::NewFlightSignal>,
    /// Test-only stand-in for a pre-#5795 peer: tracked ack-only NoOps and a
    /// receipt for every packet, no duplicate re-ack.
    #[cfg(test)]
    legacy_wire_behaviour: bool,
    /// A legacy stream fragment accepted (and recorded for dedup) but not yet
    /// handed to its `recv_stream` task; see `deliver_stalled_fragment`.
    stalled_fragment: Option<(StreamId, u32, bytes::Bytes)>,
    /// Whether we already answered a connection ack on this established
    /// connection (see `process_inbound`).
    answered_connection_ack: bool,
    /// Receipts must be flushed at the next loop iteration (QueueFull or the
    /// receipt deadline); see the cancellation note in `recv`.
    receipts_flush_due: bool,
    /// Set before an `.await` inside the resend loop so a cancellation of
    /// `recv()` mid-send never strands an in-flight packet with `resend`
    /// disarmed. Cleared once `resend` is re-armed or the flight goes `Idle`.
    resend_needs_rearm: bool,
    /// Deadline (ns on `time_source`) of an active `RESEND_YIELD_DELAY`
    /// cooldown (after `MAX_RESENDS_PER_ITERATION`, a send error, or a
    /// cancelled resend) so partial ACKs never clobber the yield window.
    resend_yield_until: Option<u64>,
    /// Number of timeout-check ticks handled (observability for tests).
    timeout_checks_run: u64,
    /// Set when `recv` ends the connection because nothing was received for
    /// the idle timeout, so the node can report the disconnect as a timeout
    /// rather than a generic transport closure (telemetry only).
    closed_by_idle_timeout: bool,
    /// This connection's run of RTO resends the node-wide egress cap refused
    /// (`EgressCap::admit_retransmit`'s deferral limit).
    retx_deferral: RetxDeferral,
    /// Test-only per-connection tallies of the telemetry events this
    /// connection recorded, so tests need not read process-wide counters
    /// that concurrent tests also move.
    #[cfg(test)]
    telemetry_test_counts: TelemetryTestCounts,
    /// Tracks pending ping probes awaiting pong responses.
    /// Maps ping sequence number -> send timestamp (nanoseconds since time_source epoch).
    /// Used for bidirectional liveness detection.
    pending_pings: Arc<RwLock<BTreeMap<u64, u64>>>,
    /// Registry for streaming inbound streams.
    /// Maps stream IDs to streaming handles for incremental fragment access.
    streaming_registry: Arc<streaming::StreamRegistry>,
    /// Streaming handles for active streams (parallels inbound_streams).
    /// Used for pushing fragments to streaming consumers.
    ///
    /// Each entry pairs a `StreamHandle` with `last_activity_nanos` (in the
    /// `time_source` epoch) — the time of the most recent successful interaction
    /// with this stream (either initial registration or a subsequent fragment
    /// arrival). The periodic sweep on `timeout_check` ticks drops entries idle
    /// for longer than `streaming_handle_idle_timeout()`; without that bound, a
    /// stalled upstream sender (after the orphan registry GC has already
    /// cancelled the handle, or after the driver claimed-then-timed-out) leaks
    /// the underlying `Arc<LockFreeStreamBuffer>` until the entire connection
    /// drops. See issue #4079.
    streaming_handles: crate::util::DecisionHashMap<StreamId, (streaming::StreamHandle, u64)>,
    /// Time source for deterministic simulation support
    time_source: T,
    /// What this connection has handed to the node: the inbound stream
    /// registry, the hashes of dispatched messages and the completed stream
    /// ids (`inbound_dispatch`).
    dispatch: inbound_dispatch::InboundDispatch,
    /// Refused stream ids, so a refused stream's later fragments are dropped
    /// rather than admitted part-way through (see
    /// `inbound_budget::RefusedStreams`).
    rejected_inbound_streams: inbound_budget::RefusedStreams,
    /// `recv` ended this connection because a refused stream could not be
    /// remembered (see `inbound_budget::RefusedStreams`).
    closed_by_stream_refusals: bool,
    /// Rate limiter for the refused-stream warning.
    refusal_log: RefusalLog,
    /// Tokens of the legacy streams in `inbound_streams`, to cancel them.
    legacy_tokens: crate::util::DecisionHashMap<StreamId, Arc<inbound_budget::LegacyStreamToken>>,
    /// This connection's inbound stream outcomes, indexed by
    /// `InboundStreamOutcome` (also counted node-wide in `TRANSPORT_METRICS`).
    inbound_outcomes: [u64; super::metrics::InboundStreamOutcome::COUNT],
    /// This connection's QUIC upgrade, when the node has upgrades. Declared
    /// before `inbound_budget`, which its path charges, so the path goes first
    /// (`quic_path_state_is_declared_before_the_budget`). `None` with QUIC off.
    quic_path: Option<super::quic::upgrade::driver::QuicPathState>,
    /// What this connection's QUIC paths deliver, read by two arms of `recv`. Two
    /// fields because each arm borrows its own. `None` with QUIC off, and those
    /// arms are then never polled.
    quic_shorts: Option<mpsc::Receiver<super::quic::path::InboundShort>>,
    quic_streams: Option<mpsc::Receiver<super::quic::path::InboundStreamArrival>>,
    /// Shared sink wired into the QUIC receive task so pre-announcement stream
    /// refusals notify `inbound_stream_registry` immediately.
    quic_refused_streams: Option<super::quic::path::SharedInboundStreamSink>,
    /// A route a test built around a path of its own, used in place of the
    /// session's.
    #[cfg(test)]
    quic_route_for_test: Option<super::quic::upgrade::data_route::DataRoute>,
    /// With QUIC off, bounds the replies to upgrade offers. Fixed size.
    decline_gate: super::quic::upgrade::driver::DeclineGate,
    /// With QUIC off, the attempt of an Offer to decline, sent at the top of
    /// `recv`'s loop and cleared only once that send has finished, so a
    /// cancelled `recv` sends it on its next call.
    pending_decline: Option<u32>,
    /// Where a test records this connection's upgrade messages.
    #[cfg(any(test, feature = "testing"))]
    upgrade_trace: Option<super::quic::upgrade::sim_trace::NodeTrace>,
    /// Charges for every inbound stream holding reassembly state on this
    /// connection, released when that state is gone. Shareable with a QUIC
    /// path to the same peer (see [`Self::inbound_budget`]), so the peer has
    /// one allowance; this connection's charges are keyed `InboundKey::Udp`.
    inbound_budget: inbound_budget::SharedInboundBudget,
    /// Telemetry only: recent short-message arrivals for the inbound
    /// concurrency estimate, and this connection's peak estimate in the
    /// current snapshot period (see `sample_inbound_concurrency`).
    inbound_concurrency: inbound_concurrency::InboundConcurrency,
    inbound_concurrency_peak: super::metrics::InboundConcurrencyPeak,
    /// Where the inbound concurrency samples are recorded: always
    /// `TRANSPORT_METRICS`, except in tests that need a private instance
    /// (the global one is drained by whichever test snapshots it).
    inbound_concurrency_metrics: &'static super::metrics::TransportMetrics,
    /// The peer's key as the node recorded it: the key dialled, for an
    /// outbound connection, then the key the connection was promoted into
    /// the ring under (see `peer_identity`). A QUIC upgrade authenticates the
    /// peer against it.
    peer_identity: peer_identity::PeerIdentity,
}

impl<S, T: TimeSource> std::fmt::Debug for PeerConnection<S, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PeerConnection")
            .field("remote_conn", &self.remote_conn.remote_addr)
            .finish()
    }
}

impl<S, T: TimeSource> Drop for PeerConnection<S, T> {
    fn drop(&mut self) {
        // Report refusals the warning rate limit was still holding back.
        if self.refusal_log.suppressed > 0 {
            tracing::warn!(
                peer_addr = %self.remote_conn.remote_addr,
                refusals_since_last_warning = self.refusal_log.suppressed,
                "Refused further inbound streams before the connection closed"
            );
        }
        // End the session first: its connection closes, and whatever a helper holds
        // of the path ends with it, before the walk below looks at what is live.
        drop(self.quic_path.take());
        if let Some(sink) = &self.quic_refused_streams {
            *sink.write() = None;
        }
        // Unclaimed buffers this connection charged (complete ones it already
        // retired, too) would otherwise wait out the orphan timeout with
        // nothing accounting for them. Both paths' streams: a QUIC path's reader
        // cancels its own streams but not a complete one.
        if let Some(registry) = &self.dispatch.inbound_stream_registry {
            // Collected first, so the shared budget is not locked while the
            // registry runs.
            let live: Vec<_> = self.inbound_budget.lock().live_buffer_streams().collect();
            registry.cancel_unclaimed_streams(
                self.remote_conn.remote_addr,
                &mut live
                    .into_iter()
                    .map(|(id, buffer)| (id, super::StreamIdentity::from_buffer(buffer))),
            );
            registry.cancel_peer_waiters(
                self.remote_conn.remote_addr,
                self.dispatch.conn_gen.unwrap_or(0),
            );
        }
        // Cancel all active streaming handles so that any operation blocked on
        // stream_handle.assemble().await will receive StreamError::Cancelled
        // instead of waiting forever for fragments that will never arrive.
        let stream_count = self.streaming_handles.len();
        if stream_count > 0 {
            tracing::debug!(
                peer_addr = %self.remote_conn.remote_addr,
                stream_count,
                "Cancelling streaming handles on connection drop"
            );
            for (handle, _) in self.streaming_handles.values() {
                handle.cancel();
            }
        }

        if let Some(handle) = self.keep_alive_handle.take() {
            tracing::debug!(
                peer_addr = %self.remote_conn.remote_addr,
                "Cancelling keep-alive task"
            );
            handle.abort();
        }
    }
}

/// The next message of `channel`. Waits forever on a closed channel, or none: the
/// session holds the senders for as long as the connection holds it.
async fn next_on<M>(channel: &mut Option<mpsc::Receiver<M>>) -> M {
    if let Some(channel) = channel {
        if let Some(message) = channel.recv().await {
            return message;
        }
    }
    std::future::pending().await
}

/// Interval between keep-alive ping packets.
const KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(5);

/// Maximum keepalive interval after backoff (caps the exponential growth).
///
/// This is the NAT-keepalive guarantee: while a connection is established we
/// send a Ping at least this often even if every Pong is lost. 15 s keeps the
/// mapping refreshed comfortably under common UDP NAT idle timeouts (often
/// 30 s). It was 60 s until #5795; the ack-only NoOp chatter that #5795
/// removed used to mask that, so it must not be raised again.
pub(crate) const MAX_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);

/// Returns the keepalive interval for the given number of unanswered pings.
///
/// At or below `MAX_UNANSWERED_PINGS`: returns `KEEP_ALIVE_INTERVAL` (5s).
/// Above that threshold: doubles per additional unanswered ping, capped at
/// [`MAX_KEEPALIVE_INTERVAL`]. The caller counts only pings sent since the last
/// authenticated inbound packet, so any traffic from the peer resets it.
fn keepalive_interval_for_pending(pending_count: usize) -> Duration {
    if pending_count > MAX_UNANSWERED_PINGS {
        let extra = (pending_count - MAX_UNANSWERED_PINGS).min(4) as u32;
        KEEP_ALIVE_INTERVAL
            .saturating_mul(2u32.pow(extra))
            .min(MAX_KEEPALIVE_INTERVAL)
    } else {
        KEEP_ALIVE_INTERVAL
    }
}

/// First release whose peers send ack-only `NoOp`s fire-and-forget (untracked)
/// and re-ack duplicates, so their NoOps need no receipt (#5795).
///
/// # Why a floor
///
/// Releases before this one register every ack-only NoOp in their
/// `SentPacketTracker`. If we stopped acking such a peer's NoOps it would TLP
/// and RTO each one (12 retransmits with backoff, `on_timeout` on every RTO)
/// before abandoning it. So we keep acking NoOps from any peer below the floor
/// — byte-identical to the old behaviour — and only stop for peers known to be
/// at or above it.
///
/// # Failure mode if this is wrong
///
/// Bias HIGH. A floor at or below a release that does NOT carry the change
/// makes us ignore NoOps that peer still tracks: a bounded retransmit storm of
/// tiny packets per data ack, not a broken connection, but real waste. A floor
/// too high only delays the saving. Fail-closed on an unknown version.
///
/// # Release-time check
///
/// Per the wire-gated-floor rule in `docs/RELEASING.md`, this MUST equal the
/// release that first ships it, then be frozen. Guarded by
/// `untracked_noop_floor_tracks_the_shipping_release` via
/// [`UNTRACKED_ACK_NOOP_SHIPPED_IN`].
pub(super) const UNTRACKED_ACK_NOOP_MIN_VERSION: (u8, u8, u16) = (0, 2, 142);

/// Has the untracked ack-only NoOp change shipped, and in which release?
///
/// `Some(v)` — this code ships in `v`, which must EQUAL the floor. Set to
/// `Some((0, 2, 142))` ahead of the 0.2.142 release so the release bump PR
/// (which lifts `Cargo.toml` to 0.2.142) stays green. That is only correct if
/// this code is in the 0.2.142 tag: **if it misses 0.2.142, raise BOTH this
/// and the floor to the release that does carry it before merging.** No test
/// can detect that slip once the marker says `Some`.
///
/// `None` — not yet scheduled: the floor is a PREDICTION and must stay
/// strictly ABOVE the crate version, so a release bump reaching the floor
/// turns `untracked_noop_floor_tracks_the_shipping_release` red.
#[cfg_attr(not(test), allow(dead_code))]
pub(super) const UNTRACKED_ACK_NOOP_SHIPPED_IN: Option<(u8, u8, u16)> = Some((0, 2, 142));

/// Whether the #5795 receive-side gate is forced on for tests; see
/// [`crate::config::SimulationForceNoopGate`]. Always `false` in release builds.
#[cfg(any(test, feature = "testing"))]
fn force_untracked_noop_gate() -> bool {
    let forced = crate::config::SimulationForceNoopGate::is_enabled();
    if forced {
        crate::config::SimulationForceNoopGate::record_forced_connection();
    }
    forced
}

#[cfg(not(any(test, feature = "testing")))]
fn force_untracked_noop_gate() -> bool {
    false
}

/// Does a remote at `remote` still track (and so need receipts for) its
/// ack-only NoOps? Fail-closed: an unknown version is treated as old.
fn remote_tracks_ack_noops(remote: Option<(u8, u8, u16)>, floor: (u8, u8, u16)) -> bool {
    remote.is_none_or(|v| v < floor)
}

/// Whether an inbound packet earns a receipt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReceiptPolicy {
    /// The sender does not track this packet; a receipt would be wasted (and
    /// was the seed of the #5795 ack-of-ack ping-pong).
    Skip,
    /// Record it for dedup and ack it. `reack_duplicate`: a duplicate of it is
    /// a retransmission, i.e. our receipt was lost, so ack it again.
    Ack { reack_duplicate: bool },
    /// Ack it (every time it arrives) but do NOT record its id for dedup.
    /// For connection acks, whose id 0 an older remote also gives its first
    /// data packet.
    AckWithoutDedup,
}

/// Which inbound packets get a receipt (#5795).
///
/// - `Ping` / `Pong`: never. Every release sends them straight to the socket,
///   untracked (since #2404), so a receipt for one is pure overhead.
/// - `NoOp`: only when `ack_remote_noops` (a peer below
///   [`UNTRACKED_ACK_NOOP_MIN_VERSION`], which tracks its ack-only NoOps).
///   From a peer at or above the floor a NoOp is fire-and-forget and is NOT
///   acked — this is what ends the ack-of-ack ping-pong. Note a NoOp can also
///   be the trailing receipt carrier of a multi-packet message, sharing the
///   payload packet's id; the payload packet itself earns the receipt.
/// - `ShortMessage` / `StreamFragment`: always, and re-acked on duplicate.
/// - `Upgrade`: like `ShortMessage`. Its sender tracks it for retransmission,
///   so it is acked, recorded for dedup (a retransmitted offer is not
///   processed twice) and re-acked on duplicate.
/// - `AckConnection*`: acked WITHOUT dedup recording. A gateway on an
///   earlier release TRACKS its success ack at `FIRST_PACKET_ID` on the
///   connection and retransmits it until a receipt for id 0 arrives, so it
///   must be acked. Such a remote also gives its first data packet id 0, so
///   recording the ack for dedup would make that packet look like a duplicate
///   and drop it. (This release tracks no handshake ack on a connection and
///   starts data at `FIRST_DATA_PACKET_ID`, 1, so the receipts this sends for
///   id 0 cannot be credited to its own data.) Replying to a connection ack is
///   separately limited to once per connection (`answered_connection_ack`).
fn receipt_policy(payload: &SymmetricMessagePayload, ack_remote_noops: bool) -> ReceiptPolicy {
    match payload {
        SymmetricMessagePayload::Ping { .. } | SymmetricMessagePayload::Pong { .. } => {
            ReceiptPolicy::Skip
        }
        SymmetricMessagePayload::NoOp => {
            if ack_remote_noops {
                ReceiptPolicy::Ack {
                    reack_duplicate: true,
                }
            } else {
                ReceiptPolicy::Skip
            }
        }
        SymmetricMessagePayload::ShortMessage { .. }
        | SymmetricMessagePayload::StreamFragment { .. }
        | SymmetricMessagePayload::Upgrade(_) => ReceiptPolicy::Ack {
            reack_duplicate: true,
        },
        SymmetricMessagePayload::AckConnection { .. }
        | SymmetricMessagePayload::AckConnectionV2 { .. } => ReceiptPolicy::AckWithoutDedup,
    }
}

/// A one-shot sleep toward a deadline that survives `recv()` cancellation.
///
/// The underlying boxed sleep is created lazily in [`Self::poll_fire`] and
/// reused while the deadline is unchanged, so arming/re-arming/disarming
/// outside a poll (including in synchronous constructors or when receipts are
/// piggybacked before polling) allocates nothing and touches no runtime timer
/// wheel.
struct DeadlineSleep<T: TimeSource> {
    time_source: T,
    deadline_nanos: Option<u64>,
    sleep: Option<(u64, crate::simulation::BoxedSleep)>,
}

impl<T: TimeSource> DeadlineSleep<T> {
    fn new(time_source: T) -> Self {
        Self {
            time_source,
            deadline_nanos: None,
            sleep: None,
        }
    }

    #[cfg(test)]
    fn is_armed(&self) -> bool {
        self.deadline_nanos.is_some()
    }

    /// Disarm the timer so polling it returns `Pending` with zero wakeups.
    fn disarm(&mut self) {
        self.deadline_nanos = None;
        self.sleep = None;
    }

    /// Arm for `deadline_nanos`, replacing any other deadline.
    fn arm_at(&mut self, deadline_nanos: u64) {
        if self.deadline_nanos != Some(deadline_nanos) {
            self.deadline_nanos = Some(deadline_nanos);
            if !matches!(&self.sleep, Some((d, _)) if *d == deadline_nanos) {
                self.sleep = None;
            }
        }
    }

    /// Arm for `deadline_nanos` unless already armed for an earlier one.
    fn arm_no_later_than(&mut self, deadline_nanos: u64) {
        if self.deadline_nanos.is_none_or(|d| d > deadline_nanos) {
            self.arm_at(deadline_nanos);
        }
    }

    /// Ready once the armed deadline passes; disarms itself when it fires.
    /// Never ready while unarmed.
    fn poll_fire(&mut self, cx: &mut std::task::Context<'_>) -> std::task::Poll<()> {
        let Some(deadline) = self.deadline_nanos else {
            self.sleep = None;
            return std::task::Poll::Pending;
        };
        if self.time_source.now_nanos() >= deadline {
            self.deadline_nanos = None;
            self.sleep = None;
            return std::task::Poll::Ready(());
        }
        if !matches!(&self.sleep, Some((armed, _)) if *armed == deadline) {
            self.sleep = None;
        }
        let (_, sleep) = self
            .sleep
            .get_or_insert_with(|| (deadline, self.time_source.sleep_until_cancelable(deadline)));
        match sleep.as_mut().poll(cx) {
            std::task::Poll::Ready(()) => {
                self.deadline_nanos = None;
                self.sleep = None;
                std::task::Poll::Ready(())
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

/// Timers driving `recv()`, kept on the connection so they survive the
/// cancellation of `recv()` by `peer_connection_listener`'s outer select,
/// which happens on every outbound message and every returned inbound one
/// (#5795).
///
/// Only `timeout_check` (5 s) ticks periodically when idle. `ack_deadline`,
/// `rate_update`, and `resend` are strictly event-driven one-shot timers so an
/// idle (or QUIC-upgraded) connection does not wake up at 10-20 Hz.
struct RecvTimers<T: TimeSource> {
    /// Idle-timeout check, stale-ping cleanup, dedup-window cleanup, and
    /// streaming-handle sweep.
    timeout_check: TimeSourceInterval<T>,
    /// One-shot deadline to flush pending receipts; armed only while
    /// `received_tracker.has_pending_receipts()` is true.
    ack_deadline: DeadlineSleep<T>,
    /// Maximum delay before flushing queued receipts.
    ack_interval: Duration,
    /// One-shot deadline for pacing-rate updates: armed once at startup for
    /// initial token-bucket alignment, and thereafter only when an ACK/timeout
    /// update is deferred by the RTT-adaptive throttle.
    rate_update: DeadlineSleep<T>,
    /// Next resend / TLP check; disarmed whenever flight is empty and woken by
    /// `NewFlightSignal` when a packet enters an empty flight.
    resend: DeadlineSleep<T>,
    /// Short re-check delay after a capped burst of resends or send error.
    resend_yield: Duration,
}

/// Interval for the timeout check / sweep of [`RecvTimers`]: the idle timeout
/// is noticed up to this long after it passes.
pub(crate) const TIMEOUT_CHECK_INTERVAL: Duration = Duration::from_secs(5);

impl<T: TimeSource> RecvTimers<T> {
    /// Interval for the timeout check / sweep.
    const TIMEOUT_CHECK_INTERVAL: Duration = TIMEOUT_CHECK_INTERVAL;

    fn new(time_source: &T) -> Self {
        let in_simulation = crate::config::SimulationTransportOpt::is_enabled();
        let ack_interval = if in_simulation {
            SIMULATION_ACK_CHECK_INTERVAL
        } else {
            ACK_CHECK_INTERVAL
        };
        let now = time_source.now_nanos();
        let mut rate_update = DeadlineSleep::new(time_source.clone());
        // Run one initial rate sync after `ack_interval` so the token bucket
        // aligns with `paced_rate(cc_rate, global_limit, bandwidth_limit)` even
        // before the first ACK arrives (#6047).
        rate_update.arm_at(now.saturating_add(ack_interval.as_nanos() as u64));
        Self {
            // First check one period from now, not immediately.
            timeout_check: TimeSourceInterval::new_at(
                time_source.clone(),
                now.saturating_add(Self::TIMEOUT_CHECK_INTERVAL.as_nanos() as u64),
                Self::TIMEOUT_CHECK_INTERVAL,
            ),
            ack_deadline: DeadlineSleep::new(time_source.clone()),
            ack_interval,
            rate_update,
            resend: DeadlineSleep::new(time_source.clone()),
            resend_yield: if in_simulation {
                SIMULATION_RESEND_YIELD_DELAY
            } else {
                RESEND_YIELD_DELAY
            },
        }
    }
}

/// Maximum number of unanswered pings before considering the connection dead.
///
/// With 5-second ping interval, 5 unanswered pings means 25 seconds of no response.
/// This is intentionally shorter than KILL_CONNECTION_AFTER (120s) because:
/// 1. We're actively probing, so we can detect failures faster
/// 2. Operations have their own timeouts, but routing to a dead peer wastes time
/// 3. 25 seconds is long enough to tolerate network hiccups and CI load spikes
/// 4. Bandwidth is negligible (~20 bytes/sec per connection)
///
/// Note: Was previously 2 (10 seconds) but caused flaky test failures due to
/// pong responses being delayed under CI load (issue: premature connection closure).
const MAX_UNANSWERED_PINGS: usize = 5;

/// Maximum number of metadata hashes to track for dedup.
const DEDUP_CACHE_CAPACITY: NonZeroUsize = match NonZeroUsize::new(1000) {
    Some(v) => v,
    None => panic!("DEDUP_CACHE_CAPACITY must be non-zero"),
};

/// How many completed inbound stream ids to remember, so late
/// retransmissions of them are not taken for new streams. As many as a
/// connection may have open at once.
const COMPLETED_STREAM_MEMORY: NonZeroUsize =
    match NonZeroUsize::new(streaming::MAX_INBOUND_STREAMS_PER_CONNECTION) {
        Some(v) => v,
        None => panic!("COMPLETED_STREAM_MEMORY must be non-zero"),
    };

/// Least time between two `warn` lines about refused inbound streams on one
/// connection; refusals in between are counted and reported with the next.
const REFUSAL_WARN_INTERVAL: Duration = Duration::from_secs(10);

/// Why a fragment of a new inbound stream was not admitted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InboundStreamRejection {
    /// The declared total length is invalid on its own.
    Length(streaming::StreamLengthRejection),
    /// The connection's stream or byte allowance is used up.
    Budget(inbound_budget::BudgetRejection),
    /// An earlier fragment of this stream was refused.
    PreviouslyRefused,
    /// The stream already completed and its state was released.
    AlreadyCompleted,
}

/// Rate limiter for the refusal log line.
#[derive(Default)]
struct RefusalLog {
    last_warn_nanos: Option<u64>,
    suppressed: u64,
}

/// Longest an inbound stream of `total_bytes` may hold reassembly state
/// ([`streaming::max_inbound_stream_age`]). Under the simulation idle-timeout
/// accommodation it is at least the (long) simulation idle threshold, for the
/// same reason that threshold exists.
pub(super) fn inbound_stream_age_limit(total_bytes: u64) -> Duration {
    let limit = streaming::max_inbound_stream_age(total_bytes);
    if crate::config::SimulationIdleTimeout::is_enabled() {
        limit.max(STREAMING_HANDLE_IDLE_TIMEOUT_SIM)
    } else {
        limit
    }
}

/// Production idle threshold for sweeping `streaming_handles` entries.
///
/// A streaming handle that has not received a fragment in this long is treated
/// as a stalled stream: cancel the handle, drop the entry from the map, and
/// drop the matching `streaming_registry` entry. This releases the two clones
/// of `Arc<LockFreeStreamBuffer>` that `PeerConnection` owns; the buffer
/// itself is freed only when the LAST clone drops, which for the #4079 leak
/// scenarios is the same moment (no orphan-registry clone survives at sweep
/// time, see "Why no orphan-registry sweep here" below).
///
/// Sized at 6 × `streaming::STREAM_INACTIVITY_TIMEOUT` — comfortably past
/// the 5s point at which any in-flight `assemble()` would have already failed
/// with `InactivityTimeout`, but well under the 120s connection idle timeout
/// and the 60s orphan registry timeout. Production data (2026-04) puts p95
/// successful transfer at 1.8s, so a 30s gap is conclusive evidence the
/// stream is dead. Derived at compile time so a future change to
/// `STREAM_INACTIVITY_TIMEOUT` propagates.
///
/// Worst-case eviction latency (production) is `STREAMING_HANDLE_IDLE_TIMEOUT_PROD + the
/// timeout_check tick interval` (= 30s + 5s = 35s) because the sweep
/// piggybacks on the existing `timeout_check` tick in `recv()`. Even on a
/// connection with zero inbound traffic the tick still fires (it is
/// interval-based, not packet-driven), so the sweep runs.
///
/// ### Why no orphan-registry sweep here
///
/// This sweep does NOT reach into `OrphanStreamRegistry` to remove its
/// parallel clone of the handle. That's intentional: the orphan registry's
/// own 60s GC handles its residual clones, and we don't carry the
/// `(peer_addr, stream_id)` key path back into `OrphanStreamRegistry` from
/// here. For the two leak scenarios in #4079 — orphan-registry-already-GC'd,
/// or driver-claimed-then-dropped — no orphan-registry clone survives at
/// sweep time, so the buffer Arc drops immediately. For other paths a brief
/// (<60s) transient retention via the orphan registry is acceptable; the
/// permanent leak is closed.
///
/// See issue #4079.
const STREAMING_HANDLE_IDLE_TIMEOUT_PROD: Duration =
    Duration::from_secs(streaming::STREAM_INACTIVITY_TIMEOUT.as_secs() * 6);

/// Simulation idle threshold for sweeping `streaming_handles` entries.
///
/// Under the direct simulation runner with `start_paused(true)`, virtual time
/// can jump past 30s when tasks await `spawn_blocking` (WASM execution) —
/// this is the same constraint that pushed `connection_idle_timeout()` to
/// 24h in simulation mode (see `simulation/time.rs:215-226`). Reusing the
/// same horizon here prevents a single WASM-induced time jump from
/// falsely reaping an in-flight streaming relay's handle.
///
/// Activated when `SimulationIdleTimeout::is_enabled()` returns true — same
/// gate as the connection idle timeout's simulation accommodation.
const STREAMING_HANDLE_IDLE_TIMEOUT_SIM: Duration = Duration::from_secs(86_400);

/// Returns the active idle threshold for sweeping `streaming_handles` entries,
/// switching between the production and simulation values based on the same
/// `SimulationIdleTimeout` flag that gates `connection_idle_timeout()`.
pub(super) fn streaming_handle_idle_timeout() -> Duration {
    if crate::config::SimulationIdleTimeout::is_enabled() {
        STREAMING_HANDLE_IDLE_TIMEOUT_SIM
    } else {
        STREAMING_HANDLE_IDLE_TIMEOUT_PROD
    }
}

/// Drop entries from `streaming_handles` (and their companion
/// `streaming_registry` rows) that have been idle for longer than `threshold`.
///
/// The threshold is passed in (rather than read from
/// `streaming_handle_idle_timeout()`) so unit tests can pin the boundary
/// precisely without depending on the `SimulationIdleTimeout` global flag.
/// Production calls `sweep_idle_streaming_handles` which reads the active
/// threshold from `streaming_handle_idle_timeout()`.
///
/// Factored out of `PeerConnection::sweep_idle_streaming_handles` so the
/// logic can be unit-tested against a plain map without constructing a
/// full `PeerConnection`. See issue #4079 for the leak scenarios.
fn sweep_streaming_handles_inner(
    streaming_handles: &mut crate::util::DecisionHashMap<StreamId, (streaming::StreamHandle, u64)>,
    streaming_registry: &streaming::StreamRegistry,
    now_nanos: u64,
    threshold: Duration,
    peer_addr: SocketAddr,
) {
    let threshold_nanos = threshold.as_nanos() as u64;
    let mut swept_count: usize = 0;
    streaming_handles.retain(|&stream_id, (handle, last_activity_nanos)| {
        let idle_nanos = now_nanos.saturating_sub(*last_activity_nanos);
        if idle_nanos > threshold_nanos {
            tracing::debug!(
                %peer_addr,
                stream_id = %stream_id,
                idle_secs = Duration::from_nanos(idle_nanos).as_secs_f64(),
                "Sweeping idle streaming handle (issue #4079)"
            );
            handle.cancel();
            streaming_registry.remove(stream_id);
            swept_count += 1;
            false
        } else {
            true
        }
    });
    if swept_count > 0 {
        tracing::info!(
            %peer_addr,
            swept_count,
            remaining = streaming_handles.len(),
            "Swept idle streaming handles"
        );
    }
}

#[allow(private_bounds)]
impl<S: super::Socket, T: TimeSource> PeerConnection<S, T> {
    /// A [`super::ReceiptStamp`] for this connection: when it last received
    /// an authenticated packet, on this connection's clock.
    pub(crate) fn receipt_stamp_handle(&self) -> super::ReceiptStamp {
        let time_source = self.remote_conn.time_source.clone();
        super::ReceiptStamp::new(
            self.last_inbound_nanos.clone(),
            self.quic_receipt_nanos.clone(),
            std::sync::Arc::new(move || time_source.now_nanos()),
        )
    }

    /// This connection was dialled under `key`: the transport holds it as
    /// the peer's key from the start.
    pub(super) fn with_dialled_key(mut self, key: TransportPublicKey) -> Self {
        self.peer_identity = peer_identity::PeerIdentity::dialled(key);
        self
    }

    /// Join the node's QUIC upgrades, if it has any. The session uses this
    /// connection's `time_source`, the listener's clock clone.
    pub(super) fn with_upgrade_site(
        mut self,
        site: &super::quic::upgrade::driver::UpgradeSite,
    ) -> Self {
        #[cfg(any(test, feature = "testing"))]
        {
            self.upgrade_trace = site.trace();
            if let Some(trace) = &self.upgrade_trace {
                trace.connection_opened();
            }
        }
        if let Some(upgrades) = site.upgrades() {
            let (quic_path, inbox) = upgrades.open_session(
                self.remote_conn.remote_addr,
                self.remote_conn.remote_protoc_version,
                self.inbound_budget.clone(),
                self.quic_receipt_nanos.clone(),
                self.udp_sender(),
                self.path_rate_limit(),
                self.remote_conn.time_source.clone(),
            );
            self.quic_path = Some(quic_path);
            self.attach_quic_inbox(inbox);
        }
        self
    }

    fn attach_quic_inbox(&mut self, inbox: super::quic::path::QuicDataInbox) {
        if let Some(registry) = &self.dispatch.inbound_stream_registry {
            *inbox.refused_streams.write() =
                Some((self.remote_conn.remote_addr, Arc::clone(registry)));
        }
        self.quic_shorts = Some(inbox.shorts);
        self.quic_streams = Some(inbox.streams);
        self.quic_refused_streams = Some(inbox.refused_streams);
    }

    /// A Short from a QUIC path, as the UDP arm takes a `ShortMessage`, with its
    /// charge released at once. It moves neither of the UDP session's clocks.
    fn take_quic_short(&mut self, short: super::quic::path::InboundShort) -> Vec<u8> {
        let bytes = self.dispatch.take_short(short, &self.inbound_budget);
        self.note_quic_delivery(|| {
            let decoded = crate::transport::wire_compression::maybe_decompress_net_message(
                &bytes,
                streaming::MAX_STREAM_TOTAL_BYTES as usize,
            )
            .ok()
            .is_some_and(|plain| {
                bincode::deserialize::<crate::message::NetMessage>(&plain).is_ok()
            });
            format!(
                "received a short on the path, {} B, {}",
                bytes.len(),
                if decoded {
                    "a real message"
                } else {
                    "not decoded"
                }
            )
        });
        bytes
    }

    /// A Stream from a QUIC path: hand it to the registry, as the UDP path does at
    /// its first fragment, and return its embedded metadata if that is new. The
    /// reader task feeds the handle, so unlike a UDP stream it is not in
    /// `streaming_handles`, and it evicts its own stream on its own timer. Moves
    /// neither of the UDP session's clocks.
    fn take_quic_stream(
        &mut self,
        arrival: super::quic::path::InboundStreamArrival,
    ) -> Option<Vec<u8>> {
        match self
            .dispatch
            .take_stream(arrival, &self.inbound_budget, self.remote_conn.remote_addr)
        {
            inbound_dispatch::TakenStream::IdInUse => {
                self.record_inbound_outcome(
                    super::metrics::InboundStreamOutcome::StreamIdOnBothPaths,
                );
                None
            }
            inbound_dispatch::TakenStream::Dropped => None,
            inbound_dispatch::TakenStream::Registered { stream_id, message } => {
                self.note_quic_delivery(|| {
                    format!("received a stream on the path, id {stream_id}")
                });
                message
            }
        }
    }

    /// Tell a test's trace that data arrived on UDP on a connection with upgrades.
    /// At the receiver, so it counts every send whichever code made it.
    fn note_udp_data(&self, kind: &str) {
        if self.quic_path.is_some() {
            self.note_quic_delivery(|| format!("data arrived on UDP, {kind}"));
        }
    }

    /// Tell a test's trace what `recv` took from a path.
    #[cfg_attr(not(any(test, feature = "testing")), allow(unused_variables))]
    fn note_quic_delivery(&self, what: impl FnOnce() -> String) {
        #[cfg(any(test, feature = "testing"))]
        if let Some(trace) = &self.upgrade_trace {
            trace.record(self.remote_conn.remote_addr, 0, what());
        }
    }

    /// Refuse the Offer of `attempt`, with QUIC off. A failed send costs what a
    /// lost datagram costs, so it is not tried again. A cancelled one is: it
    /// charged nothing, and at worst the peer reads a second `Decline`.
    async fn send_pending_decline(&mut self, attempt: u32) {
        let decline = UpgradeControl::Decline {
            attempt,
            reason: symmetric_message::DeclineReason::Disabled.wire(),
        };
        if let Err(error) = self.udp_sender().send_upgrade(decline).await {
            tracing::debug!(
                peer_addr = %self.remote_conn.remote_addr,
                %error,
                "Could not decline a QUIC upgrade offer"
            );
        }
        self.pending_decline = None;
    }

    /// The bandwidth limit this connection's QUIC data is paced at
    /// (`bandwidth-limit`, or `total-bandwidth-limit` and its share), or `None`
    /// with no limit. The session builds the pacer from it, on the path's
    /// clock (`quic::path::pacer`): a bucket of the QUIC side's own, not the
    /// UDP stream bucket, whose rate the UDP congestion controller can hold
    /// below the limit.
    fn path_rate_limit(&self) -> Option<crate::transport::quic::config::QuicRateLimit> {
        let limit = crate::transport::quic::config::QuicRateLimit::new(
            self.remote_conn.bandwidth_limit,
            self.remote_conn.global_bandwidth.clone(),
        );
        limit.has_pacer_source().then_some(limit)
    }

    /// What sends one tracked packet on the UDP session from outside the
    /// connection's task.
    fn udp_sender(&self) -> UdpSender<S, T> {
        UdpSender {
            remote_addr: self.remote_conn.remote_addr,
            socket: self.remote_conn.socket.clone(),
            outbound_symmetric_key: self.remote_conn.outbound_symmetric_key.clone(),
            sent_tracker: self.remote_conn.sent_tracker.clone(),
            last_packet_id: self.remote_conn.last_packet_id.clone(),
            congestion_controller: self.remote_conn.congestion_controller.clone(),
        }
    }

    /// The peer's key as the node recorded it, if the transport holds one
    /// yet (see the `peer_identity` field).
    /// Holding a key does not mean the connection was promoted: an outbound
    /// connection holds the key it dialled from the start.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn peer_identity(&self) -> Option<&TransportPublicKey> {
        self.peer_identity.key()
    }

    /// Record `key`, the key the node promoted this connection into the ring
    /// under. A key other than the one held is refused, and counted
    /// (`transport_key_refused`); the held key is kept.
    fn set_peer_identity(&mut self, key: TransportPublicKey) {
        let remote = self.remote_conn.remote_addr;
        let kind = match self.peer_identity.update(key.clone()) {
            peer_identity::PeerIdentityUpdate::Set => {
                self.promote_quic_session(&key);
                super::metrics::ConnIdentity::TransportKeySet
            }
            peer_identity::PeerIdentityUpdate::Same => {
                self.promote_quic_session(&key);
                super::metrics::ConnIdentity::TransportKeySame
            }
            peer_identity::PeerIdentityUpdate::Refused => {
                tracing::warn!(
                    peer_addr = %remote,
                    held = ?self.peer_identity.key(),
                    promoted = %key,
                    "Connection promoted under a key other than the one its \
                     transport holds; keeping the held key"
                );
                super::metrics::ConnIdentity::TransportKeyRefused
            }
        };
        super::metrics::TRANSPORT_METRICS.record_conn_identity(remote, kind);
    }

    /// The transport took `key` at a promotion, so the QUIC upgrade may start.
    /// Only here: a key the connection merely dialled does not make it eligible.
    fn promote_quic_session(&self, key: &TransportPublicKey) {
        if let Some(quic_path) = &self.quic_path {
            quic_path.promote(key.clone());
        }
    }

    pub(super) fn new(remote_conn: RemoteConnection<S, T>) -> Self {
        // Start the keep-alive task before creating Self
        let remote_addr = remote_conn.remote_addr;
        let socket = remote_conn.socket.clone();
        let outbound_key = remote_conn.outbound_symmetric_key.clone();
        let last_packet_id = remote_conn.last_packet_id.clone();
        let time_source = remote_conn.time_source.clone();

        // Shared state for bidirectional liveness detection
        // Uses u64 nanoseconds for deterministic simulation support
        let pending_pings: Arc<RwLock<BTreeMap<u64, u64>>> = Arc::new(RwLock::new(BTreeMap::new()));
        let pending_pings_for_task = pending_pings.clone();
        // Time of the last authenticated inbound packet, shared with the
        // keepalive task so any traffic from the peer resets its backoff.
        let last_inbound_nanos =
            Arc::new(std::sync::atomic::AtomicU64::new(time_source.now_nanos()));
        let last_inbound_for_task = last_inbound_nanos.clone();

        let task_time_source = time_source.clone();
        let keepalive_enabled = time_source.supports_keepalive();
        let keep_alive_handle = GlobalExecutor::spawn(async move {
            // Exit immediately if keepalive is disabled for this time source.
            // VirtualTime disables keepalive because auto-advance + keepalive timing
            // causes spurious connection closures. See issue #2695.
            if !keepalive_enabled {
                tracing::debug!(
                    target: "freenet_core::transport::keepalive_lifecycle",
                    remote = ?remote_addr,
                    "Keep-alive task SKIPPED (time source does not support keepalive)"
                );
                return;
            }

            tracing::info!(
                target: "freenet_core::transport::keepalive_lifecycle",
                remote = ?remote_addr,
                "Keep-alive task STARTED for connection"
            );

            let mut tick_count = 0u64;
            let mut ping_seq = 0u64;
            let mut consecutive_send_errors = 0u32;
            let task_start_nanos = task_time_source.now_nanos();

            loop {
                // Back off keepalive interval when pings go unanswered (#3252).
                // Back off only on pings unanswered since the peer last sent
                // us ANYTHING: a lost Pong on a live link must not stretch the
                // interval (and so the NAT refresh) — #5795 review.
                let since = last_inbound_for_task.load(std::sync::atomic::Ordering::Acquire);
                let pending_count = pending_pings_for_task
                    .read()
                    .values()
                    .filter(|sent_at| **sent_at >= since)
                    .count();
                let wait_duration = keepalive_interval_for_pending(pending_count);
                task_time_source.sleep(wait_duration).await;
                tick_count += 1;

                let now_nanos = task_time_source.now_nanos();
                let elapsed_since_start_nanos = now_nanos.saturating_sub(task_start_nanos);

                // Use local ping sequence counter
                let current_ping_seq = ping_seq;
                ping_seq += 1;

                tracing::debug!(
                    target: "freenet_core::transport::keepalive_lifecycle",
                    remote = ?remote_addr,
                    tick_count,
                    ping_sequence = current_ping_seq,
                    elapsed_since_start_secs = Duration::from_nanos(elapsed_since_start_nanos).as_secs_f64(),
                    wait_interval_secs = wait_duration.as_secs_f64(),
                    unanswered_pings = pending_count,
                    "Keep-alive tick - sending Ping"
                );

                // Create a Ping packet for bidirectional liveness detection
                let packet_id = last_packet_id.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let ping_packet = match SymmetricMessage::serialize_msg_to_packet_data(
                    packet_id,
                    SymmetricMessagePayload::Ping {
                        sequence: current_ping_seq,
                    },
                    &outbound_key,
                    vec![], // No receipts for keep-alive
                ) {
                    Ok(packet) => packet.prepared_send(),
                    Err(e) => {
                        tracing::error!(?e, "Failed to create keep-alive Ping packet");
                        break;
                    }
                };

                // Record the pending ping before sending (using nanoseconds)
                {
                    let mut pending = pending_pings_for_task.write();
                    pending.insert(current_ping_seq, task_time_source.now_nanos());
                }

                // Send the keep-alive Ping packet directly to socket
                tracing::debug!(
                    target: "freenet_core::transport::keepalive_lifecycle",
                    remote = ?remote_addr,
                    packet_id,
                    ping_sequence = current_ping_seq,
                    "Sending keep-alive Ping packet"
                );

                match socket.send_to(&ping_packet, remote_addr).await {
                    Ok(_) => {
                        if consecutive_send_errors > 0 {
                            tracing::info!(
                                target: "freenet_core::transport::keepalive_lifecycle",
                                remote = ?remote_addr,
                                failed_pings = consecutive_send_errors,
                                "Keep-alive Ping send recovered"
                            );
                            consecutive_send_errors = 0;
                        }
                        // Phase 1.6 (#4074): keep-alive Ping bypasses
                        // `packet_sending`; count it as must-flow here.
                        // Observation only.
                        crate::transport::shadow_demand::record_outbound(
                            crate::transport::shadow_demand::OutboundClass::MustFlow,
                            ping_packet.len(),
                        );
                        tracing::debug!(
                            target: "freenet_core::transport::keepalive_lifecycle",
                            remote = ?remote_addr,
                            packet_id,
                            ping_sequence = current_ping_seq,
                            "Keep-alive Ping packet sent successfully"
                        );
                    }
                    Err(e) => {
                        // Keep going (#5795 review). A send error here is
                        // usually transient (network switch, ENETUNREACH,
                        // ENOBUFS). Exiting would leave the connection with no
                        // outbound keepalive at all, relying on our Pong
                        // replies to hold the NAT mapping. The failed ping
                        // stays in `pending_pings`, so the interval backs off
                        // to at most MAX_KEEPALIVE_INTERVAL (15 s). The task
                        // ends when the connection is dropped (aborted in
                        // `Drop`) or the idle timeout closes it.
                        consecutive_send_errors += 1;
                        if consecutive_send_errors == 1 {
                            tracing::warn!(
                                target: "freenet_core::transport::keepalive_lifecycle",
                                remote = ?remote_addr,
                                error = ?e,
                                total_ticks = tick_count,
                                "Keep-alive Ping send failed; will keep retrying"
                            );
                        } else {
                            tracing::debug!(
                                target: "freenet_core::transport::keepalive_lifecycle",
                                remote = ?remote_addr,
                                error = ?e,
                                consecutive_send_errors,
                                "Keep-alive Ping send failed again"
                            );
                        }
                    }
                }
            }

            let elapsed = Duration::from_nanos(
                task_time_source
                    .now_nanos()
                    .saturating_sub(task_start_nanos),
            );
            tracing::warn!(
                target: "freenet_core::transport::keepalive_lifecycle",
                remote = ?remote_addr,
                total_lifetime_secs = elapsed.as_secs_f64(),
                total_ticks = tick_count,
                "Keep-alive task EXITING"
            );
        });

        tracing::debug!(
            peer_addr = %remote_addr,
            "PeerConnection created with persistent keep-alive task"
        );

        let now_nanos = time_source.now_nanos();
        let ack_remote_noops = !force_untracked_noop_gate()
            && remote_tracks_ack_noops(
                remote_conn.remote_protoc_version,
                UNTRACKED_ACK_NOOP_MIN_VERSION,
            );
        let mut recv_timers = RecvTimers::new(&time_source);
        let (new_flight, has_pending_flight) = {
            let tracker = remote_conn.sent_tracker.lock();
            (tracker.new_flight_signal(), tracker.has_pending())
        };
        if has_pending_flight {
            let resend_initial = if crate::config::SimulationTransportOpt::is_enabled() {
                SIMULATION_RESEND_CHECK_INTERVAL
            } else {
                Duration::from_millis(10)
            };
            recv_timers
                .resend
                .arm_at(now_nanos.saturating_add(resend_initial.as_nanos() as u64));
        }
        Self {
            last_inbound_nanos,
            quic_receipt_nanos: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            new_flight,
            ack_remote_noops,
            recv_timers,
            timeout_checks_run: 0,
            closed_by_idle_timeout: false,
            retx_deferral: RetxDeferral::default(),
            #[cfg(test)]
            telemetry_test_counts: TelemetryTestCounts::default(),
            receipts_flush_due: false,
            resend_needs_rearm: false,
            resend_yield_until: None,
            answered_connection_ack: false,
            stalled_fragment: None,
            #[cfg(test)]
            legacy_wire_behaviour: false,
            peer_identity: peer_identity::PeerIdentity::default(),
            remote_conn,
            received_tracker: ReceivedPacketTracker::new(),
            inbound_streams: Default::default(),
            inbound_stream_futures: FuturesUnordered::new(),
            outbound_stream_futures: FuturesUnordered::new(),
            failure_count: 0,
            undecodable_count: 0,
            first_failure_time_nanos: None,
            last_packet_report_time_nanos: now_nanos,
            last_rate_update_nanos: None,
            last_applied_bandwidth_state: (None, false),
            last_received_nanos: now_nanos,
            keep_alive_handle: Some(keep_alive_handle),
            pending_pings,
            streaming_registry: Arc::new(streaming::StreamRegistry::new()),
            streaming_handles: Default::default(),
            time_source,
            dispatch: inbound_dispatch::InboundDispatch {
                inbound_stream_registry: None,
                conn_gen: None,
                dispatched_msg_hashes: lru::LruCache::sparse(DEDUP_CACHE_CAPACITY),
                completed_inbound_streams: lru::LruCache::sparse(COMPLETED_STREAM_MEMORY),
            },
            rejected_inbound_streams: inbound_budget::RefusedStreams::default(),
            closed_by_stream_refusals: false,
            refusal_log: RefusalLog::default(),
            legacy_tokens: Default::default(),
            inbound_outcomes: [0; super::metrics::InboundStreamOutcome::COUNT],
            quic_path: None,
            #[cfg(test)]
            quic_route_for_test: None,
            quic_shorts: None,
            quic_streams: None,
            quic_refused_streams: None,
            decline_gate: Default::default(),
            pending_decline: None,
            #[cfg(any(test, feature = "testing"))]
            upgrade_trace: None,
            inbound_budget: inbound_budget::SharedInboundBudget::new(
                streaming::MAX_INBOUND_STREAMS_PER_CONNECTION,
                streaming::MAX_INBOUND_STREAM_BYTES_PER_CONNECTION,
            ),
            inbound_concurrency: inbound_concurrency::InboundConcurrency::default(),
            inbound_concurrency_peak: super::metrics::InboundConcurrencyPeak::default(),
            inbound_concurrency_metrics: &super::TRANSPORT_METRICS,
        }
    }

    /// Sets the registry that receives this connection's inbound operations
    /// streams, handling the race between stream fragments and metadata
    /// messages.
    ///
    /// This should be called by the node layer after connection establishment,
    /// before any messages are processed.
    pub(crate) fn set_inbound_stream_registry(
        &mut self,
        registry: std::sync::Arc<dyn super::InboundStreamRegistry>,
    ) {
        if let Some(sink) = &self.quic_refused_streams {
            *sink.write() = Some((self.remote_conn.remote_addr, Arc::clone(&registry)));
        }
        self.dispatch
            .set_registry(self.remote_conn.remote_addr, registry);
    }

    /// Sweep `streaming_handles` of entries that have not seen activity for
    /// longer than `streaming_handle_idle_timeout()`.
    ///
    /// Each swept entry has its handle cancelled (so any consumer blocked on
    /// `assemble()` / `stream().next()` wakes with `StreamError::Cancelled`)
    /// and its companion `streaming_registry` entry removed, releasing the
    /// underlying `Arc<LockFreeStreamBuffer>` pre-allocation.
    ///
    /// Called from the existing `timeout_check` tick (5 s cadence) in `recv()`.
    /// See issue #4079 for the leak scenarios this closes.
    /// The periodic stream sweeps. Inbound streams first: that sweep evicts
    /// (and counts) a stream while its state is still alive to be seen.
    fn sweep_streams(&mut self) {
        self.sweep_inbound_streams();
        self.sweep_idle_streaming_handles();
    }

    fn sweep_idle_streaming_handles(&mut self) {
        let now_nanos = self.time_source.now_nanos();
        sweep_streaming_handles_inner(
            &mut self.streaming_handles,
            &self.streaming_registry,
            now_nanos,
            streaming_handle_idle_timeout(),
            self.remote_conn.remote_addr,
        );
    }

    /// Serialize `data` and hand it to the transport (see `send_serialized`).
    /// Returns the SERIALIZED byte length.
    pub async fn send<D>(&mut self, data: D) -> Result<usize>
    where
        D: Serialize + Send + std::fmt::Debug,
    {
        // Serialize directly on async runtime - bincode is fast enough (<1ms for typical messages)
        // that spawn_blocking overhead isn't worth it. Using spawn_blocking here caused chronic
        // blocking pool thread churn under load (see issue #2310).
        let data = bincode::serialize(&data)?;
        let len = data.len();
        self.send_serialized(data).await?;
        Ok(len)
    }

    /// Hand an already-serialized message to the transport: as one short
    /// message when it fits in a packet, otherwise as a stream.
    pub(crate) async fn send_serialized(&mut self, data: SerializedMessage) -> Result<()> {
        self.route_serialized(data, None).await.map(|_| ())
    }

    /// [`Self::send_serialized`], also reporting how the message was carried
    /// and, for a UDP stream, its fate on `completion_tx` (#6143). Both go
    /// through [`Self::route_serialized`], so the bytes and the path are the
    /// same; the only difference is that a UDP stream is given the completion
    /// sender instead of `None`.
    pub(crate) async fn send_serialized_observed(
        &mut self,
        data: SerializedMessage,
        completion_tx: tokio::sync::oneshot::Sender<super::StreamSendOutcome>,
    ) -> Result<super::ObservedSend> {
        self.route_serialized(data, Some(completion_tx)).await
    }

    /// The one routing decision for a serialized message, shared by
    /// [`Self::send_serialized`] and [`Self::send_serialized_observed`] so
    /// the observed path cannot drift from the real one. Returns the path
    /// taken. `completion_tx` reaches only a UDP stream; every other path
    /// drops it, which a waiter reads as "no fate reported".
    async fn route_serialized(
        &mut self,
        data: SerializedMessage,
        completion_tx: Option<tokio::sync::oneshot::Sender<super::StreamSendOutcome>>,
    ) -> Result<super::ObservedSend> {
        if !fits_one_packet(data.len() as u64) {
            tracing::trace!(
                peer_addr = %self.remote_conn.remote_addr,
                total_size_bytes = data.len(),
                "Sending as stream"
            );
            return Ok(self.outbound_stream(data, completion_tx).await);
        }
        tracing::trace!(
            peer_addr = %self.remote_conn.remote_addr,
            "Sending as short message"
        );
        // Never waits: this runs in the connection's task (`transport.md`).
        let data = match self.quic_data_route() {
            Some(route) => match route.queue_short(data) {
                Ok(()) => return Ok(super::ObservedSend::Unobserved),
                Err(data) => data,
            },
            None => data,
        };
        self.outbound_short_message(data).await?;
        Ok(super::ObservedSend::Short)
    }

    /// The path that carries this connection's data right now, if one does.
    fn quic_data_route(&self) -> Option<super::quic::upgrade::data_route::DataRoute> {
        #[cfg(test)]
        if let Some(route) = &self.quic_route_for_test {
            return Some(route.clone());
        }
        self.quic_path.as_ref()?.data_route()
    }

    /// Receive the next complete inbound message.
    ///
    /// Deliberately not `#[instrument]`ed, and neither is `send`: the span was
    /// entered and exited on every poll of these per-connection hot paths
    /// (~1.5% of node CPU on a production peer, #5795) while carrying no
    /// fields. Log lines here already carry `peer_addr`.
    pub async fn recv(&mut self) -> Result<Vec<u8>> {
        let resend_yield = self.recv_timers.resend_yield;

        let kill_connection_after = self.time_source.connection_idle_timeout();
        let kill_connection_after_nanos = kill_connection_after.as_nanos() as u64;

        const FAILURE_TIME_WINDOW: Duration = Duration::from_secs(30);
        const FAILURE_TIME_WINDOW_NANOS: u64 = FAILURE_TIME_WINDOW.as_nanos() as u64;
        loop {
            if self.stalled_fragment.is_some() {
                self.deliver_stalled_fragment().await?;
            }
            if self.receipts_flush_due {
                self.receipts_flush_due = false;
                self.flush_receipts_now().await?;
            }
            if self.received_tracker.has_pending_receipts() {
                self.recv_timers.ack_deadline.arm_no_later_than(
                    self.time_source
                        .now_nanos()
                        .saturating_add(self.recv_timers.ack_interval.as_nanos() as u64),
                );
            } else {
                self.recv_timers.ack_deadline.disarm();
            }
            if let Some(attempt) = self.pending_decline {
                self.send_pending_decline(attempt).await;
            }
            // If a prior `recv()` was cancelled mid-`send_to().await` inside the
            // resend loop, `resend` was already disarmed when the arm woke while
            // packets remained in flight. Re-arm with a short yield delay so
            // resends continue without starving inbound processing (#3215).
            if self.resend_needs_rearm {
                self.resend_needs_rearm = false;
                let yield_at = self
                    .time_source
                    .now_nanos()
                    .saturating_add(resend_yield.as_nanos() as u64);
                self.resend_yield_until = Some(yield_at);
                self.recv_timers.resend.arm_no_later_than(yield_at);
            }

            // tracing::trace!(remote = ?self.remote_conn.remote_addr, "waiting for inbound messages");
            // DST: Use deterministic_select! for fair but deterministic branch ordering
            crate::deterministic_select! {
                inbound = self.remote_conn.inbound_packet_recv.recv() => {
                    let InboundPacket { packet: packet_data, queued_nanos } =
                        inbound.ok_or_else(|| TransportError::ConnectionClosed(self.remote_addr()))?;
                    self.last_received_nanos = self.time_source.now_nanos();

                    // Debug logging for intro packets
                    if packet_data.is_intro_packet() {
                        tracing::debug!(
                            peer_addr = %self.remote_conn.remote_addr,
                            packet_bytes = ?&packet_data.data()[..std::cmp::min(32, packet_data.data().len())], // First 32 bytes
                            packet_len = packet_data.data().len(),
                            "Received intro packet"
                        );
                    }

                    let Ok(decrypted) = packet_data.try_decrypt_sym(&self.remote_conn.inbound_symmetric_key).inspect_err(|error| {
                        tracing::debug!(
                            error = %error,
                            peer_addr = %self.remote_conn.remote_addr,
                            inbound_key = ?self.remote_conn.inbound_symmetric_key_bytes,
                            packet_len = packet_data.data().len(),
                            packet_first_bytes = ?&packet_data.data()[..std::cmp::min(32, packet_data.data().len())],
                            "Failed to decrypt packet, might be an intro packet or a partial packet"
                        );
                    }) else {
                        // Check if this is an intro packet (X25519 encrypted) by examining packet type
                        if packet_data.is_intro_packet() {
                            tracing::debug!(
                                peer_addr = %self.remote_conn.remote_addr,
                                "Attempting to decrypt intro packet"
                            );

                            // Try to decrypt as intro packet
                            match self.remote_conn.transport_secret_key.decrypt(packet_data.data()) {
                                Ok(_decrypted_intro) => {
                                    // Authenticated by asymmetric decryption (peer
                                    // restart-detection path; success means the
                                    // sender encrypted to our public key, it does
                                    // not identify the sender). Meter as a normal
                                    // received packet — bytes still represent real
                                    // authenticated traffic on the wire (#3999).
                                    super::TRANSPORT_METRICS.record_packet_received(
                                        self.remote_conn.remote_addr,
                                        packet_data.data().len() as u64,
                                    );
                                    tracing::debug!(
                                        peer_addr = %self.remote_conn.remote_addr,
                                        "Successfully decrypted intro packet, sending ACK"
                                    );

                                    // Send ACK response for intro packet
                                    let ack_packet = SymmetricMessage::ack_ok(
                                        &self.remote_conn.outbound_symmetric_key,
                                        self.remote_conn.inbound_symmetric_key_bytes,
                                        self.remote_conn.remote_addr,
                                    );

                                    if let Ok(ack) = ack_packet {
                                        if let Err(send_err) = self.remote_conn
                                            .socket
                                            .send_to(ack.data(), self.remote_conn.remote_addr)
                                            .await
                                        {
                                            tracing::warn!(
                                                peer_addr = %self.remote_conn.remote_addr,
                                                error = ?send_err,
                                                "Failed to send ACK for intro packet"
                                            );
                                        } else {
                                            tracing::debug!(
                                                peer_addr = %self.remote_conn.remote_addr,
                                                "Successfully sent ACK for intro packet"
                                            );
                                        }
                                    } else {
                                        tracing::warn!(
                                            peer_addr = %self.remote_conn.remote_addr,
                                            "Failed to create ACK packet for intro"
                                        );
                                    }

                                    // Continue to next packet
                                    continue;
                                }
                                Err(decrypt_err) => {
                                    tracing::trace!(
                                        peer_addr = %self.remote_conn.remote_addr,
                                        error = ?decrypt_err,
                                        "Packet with intro type marker failed decryption"
                                    );
                                }
                            }
                        }
                        let now_nanos = self.time_source.now_nanos();
                        if let Some(first_failure_time_nanos) = self.first_failure_time_nanos {
                            if now_nanos.saturating_sub(first_failure_time_nanos) <= FAILURE_TIME_WINDOW_NANOS {
                                self.failure_count += 1;
                            } else {
                                // Reset the failure count and time window
                                self.failure_count = 1;
                                self.first_failure_time_nanos = Some(now_nanos);
                            }
                        } else {
                            // Initialize the failure count and time window
                            self.failure_count = 1;
                            self.first_failure_time_nanos = Some(now_nanos);
                        }

                        if self.failure_count > NAT_TRAVERSAL_MAX_ATTEMPTS {
                            tracing::warn!(
                                peer_addr = %self.remote_conn.remote_addr,
                                failure_count = self.failure_count,
                                max_attempts = NAT_TRAVERSAL_MAX_ATTEMPTS,
                                "Dropping connection due to repeated decryption failures"
                            );
                            // Drop the connection (implement the logic to drop the connection here)
                            return Err(TransportError::ConnectionClosed(self.remote_addr()));
                        }

                        tracing::trace!(
                            peer_addr = %self.remote_conn.remote_addr,
                            "Ignoring packet"
                        );
                        continue;
                    };
                    // Post-authentication wire-byte accounting for the local
                    // dashboard. Doing this before the symmetric-decrypt
                    // gate would let an attacker spoof UDP packets from many
                    // source IPs and inflate the cumulative + per-peer
                    // counters, see #3999.
                    super::TRANSPORT_METRICS.record_packet_received(
                        self.remote_conn.remote_addr,
                        packet_data.data().len() as u64,
                    );
                    self.last_inbound_nanos
                        .store(self.last_received_nanos, std::sync::atomic::Ordering::Release);
                    // The remote holds the session key, but it can still send
                    // bytes this node cannot decode: a payload variant from a
                    // newer release, or a faulty or hostile peer. Drop such a
                    // packet. It is not a decryption failure, so it does not
                    // count toward closing the connection.
                    let msg = match SymmetricMessage::deser(decrypted.data()) {
                        Ok(msg) => msg,
                        Err(error) => {
                            self.undecodable_count += 1;
                            if self.undecodable_count == 1 {
                                tracing::warn!(
                                    peer_addr = %self.remote_conn.remote_addr,
                                    remote_version = ?self.remote_conn.remote_protoc_version,
                                    error = %error,
                                    payload_len = decrypted.data().len(),
                                    "Dropping authenticated packet that does not decode; later ones on this connection log at debug"
                                );
                            } else {
                                tracing::debug!(
                                    peer_addr = %self.remote_conn.remote_addr,
                                    error = %error,
                                    payload_len = decrypted.data().len(),
                                    undecodable_count = self.undecodable_count,
                                    "Dropping authenticated packet that does not decode"
                                );
                            }
                            continue;
                        }
                    };
                    let SymmetricMessage {
                        packet_id,
                        confirm_receipt,
                        payload,
                    } = msg;

                    // Log and handle keep-alive packets specifically
                    match &payload {
                        SymmetricMessagePayload::NoOp => {
                            if confirm_receipt.is_empty() {
                                let elapsed_nanos = self.time_source.now_nanos().saturating_sub(self.last_received_nanos);
                                tracing::debug!(
                                    target: "freenet_core::transport::keepalive_received",
                                    remote = ?self.remote_conn.remote_addr,
                                    packet_id,
                                    time_since_last_received_ms = Duration::from_nanos(elapsed_nanos).as_millis(),
                                    "Received NoOp keep-alive packet (no receipts)"
                                );
                            } else {
                                tracing::debug!(
                                    target: "freenet_core::transport::keepalive_received",
                                    remote = ?self.remote_conn.remote_addr,
                                    packet_id,
                                    receipt_count = confirm_receipt.len(),
                                    "Received NoOp receipt packet"
                                );
                            }
                        }
                        SymmetricMessagePayload::Ping { sequence } => {
                            tracing::debug!(
                                target: "freenet_core::transport::keepalive_received",
                                remote = ?self.remote_conn.remote_addr,
                                packet_id,
                                ping_sequence = sequence,
                                "Received Ping, sending Pong response"
                            );
                            // Immediately respond with Pong
                            if let Err(e) = self.send_pong(*sequence).await {
                                tracing::warn!(
                                    target: "freenet_core::transport::keepalive_received",
                                    remote = ?self.remote_conn.remote_addr,
                                    ping_sequence = sequence,
                                    error = ?e,
                                    "Failed to send Pong response"
                                );
                            }
                        }
                        SymmetricMessagePayload::Pong { sequence } => {
                            tracing::debug!(
                                target: "freenet_core::transport::keepalive_received",
                                remote = ?self.remote_conn.remote_addr,
                                packet_id,
                                pong_sequence = sequence,
                                "Received Pong, confirming bidirectional liveness"
                            );
                            // Remove the corresponding ping from pending set and,
                            // if found, sample the round-trip time. The keep-alive
                            // cycle runs on every connection regardless of stream
                            // traffic, so this keeps RTT statistics populated for
                            // quiet, long-lived connections that rarely (or never)
                            // complete a stream transfer (#4000). Without it,
                            // RTT was only sampled at stream completion and quiet
                            // connections contributed zero samples.
                            let removed_send_nanos = {
                                let mut pending = self.pending_pings.write();
                                let removed = pending.remove(sequence);
                                if removed.is_some() {
                                    tracing::trace!(
                                        target: "freenet_core::transport::keepalive_received",
                                        remote = ?self.remote_conn.remote_addr,
                                        pong_sequence = sequence,
                                        remaining_pending = pending.len(),
                                        "Removed acknowledged ping from pending set"
                                    );
                                }
                                removed
                            };
                            if let Some(send_nanos) = removed_send_nanos {
                                // The ping timestamp was recorded with this same
                                // `time_source` (the keep-alive task clones it), so
                                // the subtraction is over one monotonic clock.
                                // `saturating_sub` is defensive against any skew
                                // yielding a 0 sample rather than underflowing.
                                let rtt_nanos = self
                                    .time_source
                                    .now_nanos()
                                    .saturating_sub(send_nanos);
                                let rtt_us = rtt_nanos / 1_000;
                                if rtt_us > 0 {
                                    super::TRANSPORT_METRICS.record_rtt_sample(rtt_us);
                                    #[cfg(test)]
                                    {
                                        self.telemetry_test_counts.keepalive_rtt_samples += 1;
                                    }
                                    // Per-connection RTT for the snapshot's
                                    // cross-connection distribution.
                                    self.remote_conn
                                        .rolling_rtt_stats
                                        .record_keepalive(Duration::from_nanos(rtt_nanos));
                                }
                            }
                        }
                        SymmetricMessagePayload::AckConnection { .. } | SymmetricMessagePayload::AckConnectionV2 { .. } | SymmetricMessagePayload::ShortMessage { .. } | SymmetricMessagePayload::StreamFragment { .. } | SymmetricMessagePayload::Upgrade(_) => {}
                    }

                    {
                        tracing::trace!(
                            peer_addr = %self.remote_conn.remote_addr,
                            packet_id,
                            confirm_receipts_count = confirm_receipt.len(),
                            "Received inbound packet with confirmations"
                        );
                    }

                    let current_time_nanos = self.time_source.now_nanos();
                    let message_confirmation_timeout_nanos = MESSAGE_CONFIRMATION_TIMEOUT.as_nanos() as u64;
                    let should_send_receipts = if current_time_nanos > self.last_packet_report_time_nanos + message_confirmation_timeout_nanos {
                        let elapsed_nanos = current_time_nanos.saturating_sub(self.last_packet_report_time_nanos);
                        tracing::trace!(
                            peer_addr = %self.remote_conn.remote_addr,
                            elapsed_ms = Duration::from_nanos(elapsed_nanos).as_millis(),
                            timeout_ms = MESSAGE_CONFIRMATION_TIMEOUT.as_millis(),
                            "Timeout reached, should send receipts"
                        );
                        self.last_packet_report_time_nanos = current_time_nanos;
                        true
                    } else {
                        false
                    };

                    // Process ACKs and update BBR congestion controller.
                    // The SRTT read, final-ACK drain, and resend-deadline
                    // transition check happen under the same lock acquisition:
                    // no extra lock.
                    let (
                        ack_info,
                        srtt,
                        completed_stream_acks,
                        next_resend_deadlines,
                        head_changed,
                        deadline_regime_changed,
                        effective_rto,
                    ) = if confirm_receipt.is_empty() {
                        (
                            Vec::new(),
                            None,
                            Vec::new(),
                            None,
                            false,
                            false,
                            Duration::ZERO,
                        )
                    } else {
                        let mut tracker = self.remote_conn.sent_tracker.lock();
                        let head_before = tracker.front_pending_id();
                        let backoff_before = tracker.rto_backoff();
                        let had_srtt = tracker.smoothed_rtt().is_some();
                        let (ack_info, _loss_rate) =
                            tracker.report_received_receipts(&confirm_receipt);
                        // Publish only when this batch gave the tracker a new
                        // sample: a retransmit-only or duplicate batch (Karn's
                        // rule: no sample) would otherwise republish a stale
                        // SRTT as the freshest value, outranking a newer
                        // keep-alive SRTT exactly during loss.
                        let fresh_srtt = ack_info
                            .iter()
                            .any(|(rtt, _, _)| rtt.is_some())
                            .then(|| tracker.smoothed_rtt())
                            .flatten();
                        let head_after = tracker.front_pending_id();
                        let head_changed = head_before != head_after;
                        let backoff_reset = tracker.rto_backoff() < backoff_before;
                        let first_srtt = !had_srtt && tracker.smoothed_rtt().is_some();
                        let need_deadline_check =
                            head_after.is_none() || backoff_reset || first_srtt || head_changed;
                        let next_resend_deadlines = if head_after.is_none() {
                            None
                        } else if need_deadline_check {
                            tracker.next_deadlines_nanos()
                        } else {
                            None
                        };
                        let effective_rto = tracker.effective_rto();
                        (
                            ack_info,
                            fresh_srtt,
                            tracker.take_completed_stream_acks(),
                            next_resend_deadlines,
                            head_changed,
                            backoff_reset || first_srtt,
                            effective_rto,
                        )
                    };
                    if !ack_info.is_empty() {
                        let cap = self
                            .remote_conn
                            .socket
                            .egress_cap()
                            .filter(|cap| cap.caps_retransmits());
                        match next_resend_deadlines {
                            None if head_changed => {
                                // All in-flight packets are acknowledged: end
                                // any egress-cap deferral run and disarm the
                                // resend timer immediately. Any concurrent send
                                // into the now-empty tracker raises `new_flight`,
                                // which wakes the resend branch on the next poll.
                                self.retx_deferral.end_run(cap);
                                self.recv_timers.resend.disarm();
                                self.resend_needs_rearm = false;
                                self.resend_yield_until = None;
                            }
                            None => {}
                            Some((earliest_deadline, rto_deadline)) => {
                                let now_nanos = self.time_source.now_nanos();
                                let yield_floor = self
                                    .resend_yield_until
                                    .filter(|&until| until > now_nanos)
                                    .unwrap_or(0);
                                if head_changed
                                    && rto_deadline > now_nanos
                                    && self.retx_deferral.is_active()
                                {
                                    // The deferred head packet itself was ACKed
                                    // and the new head's RTO is not due yet
                                    // (even if its TLP probe is due, TLP probes
                                    // are never deferred by `RetxDeferral`):
                                    // end the deferral run immediately so its
                                    // booked share slot is refunded and stale
                                    // `refused_since` cannot let the next
                                    // packet bypass the cap.
                                    self.retx_deferral.end_run(cap);
                                    self.recv_timers
                                        .resend
                                        .arm_at(earliest_deadline.max(yield_floor));
                                } else if deadline_regime_changed {
                                    // Backoff reset (e.g. 60 s -> 1x RTO) or
                                    // first SRTT sample (enabling TLP): pull
                                    // `resend` earlier while preserving any
                                    // active `EgressCap` deferral run and
                                    // `RESEND_YIELD_DELAY`.
                                    if let Some(uncapped_at) =
                                        self.retx_deferral.uncapped_deadline_nanos(effective_rto)
                                    {
                                        self.recv_timers
                                            .resend
                                            .arm_no_later_than(uncapped_at.max(yield_floor));
                                    } else {
                                        self.recv_timers
                                            .resend
                                            .arm_no_later_than(earliest_deadline.max(yield_floor));
                                    }
                                }
                            }
                        }
                    }
                    if let Some(srtt) = srtt {
                        self.remote_conn.rolling_rtt_stats.publish_srtt(srtt);
                    }
                    for elapsed_nanos in completed_stream_acks {
                        super::TRANSPORT_METRICS.record_transfer_acked(elapsed_nanos / 1_000_000);
                        #[cfg(test)]
                        {
                            self.telemetry_test_counts.transfers_acked += 1;
                        }
                    }

                    // Feed ACK info to congestion controller for window adjustment
                    // All ACKs decrement flightsize, but only non-retransmitted packets
                    // update RTT estimation (Karn's algorithm)
                    // For BBR: passing the delivery token enables accurate bandwidth estimation
                    let had_acks = !ack_info.is_empty();
                    for (rtt_sample_opt, packet_size, token) in ack_info {
                        match rtt_sample_opt {
                            Some(rtt_sample) => {
                                // Shadow telemetry (issue #4074): record the RTT sample
                                // into the rolling per-peer window before feeding the
                                // congestion controller. Recording is observation-only
                                // and does not affect congestion control behavior.
                                self.remote_conn.rolling_rtt_stats.record(rtt_sample);
                                // Normal packet: full RTT processing + flightsize decrement
                                // For BBR: token enables accurate delivery rate computation
                                self.remote_conn.congestion_controller.on_ack_with_token(
                                    rtt_sample,
                                    packet_size,
                                    token,
                                );
                            }
                            None => {
                                // Retransmitted packet: only decrement flightsize (no RTT update)
                                self.remote_conn.congestion_controller.on_ack_without_rtt(packet_size);
                            }
                        }
                    }
                    if had_acks {
                        self.maybe_update_pacing_rate();
                    }

                    // Decide whether this packet earns a receipt (#5795). A
                    // receipt is only useful for a packet the SENDER tracks
                    // for retransmission; acking anything else costs a
                    // packet and, before #5795, seeded an endless
                    // ack-of-ack ping-pong. See `receipt_policy`.
                    let policy = receipt_policy(&payload, self.ack_remote_noops);
                    #[cfg(test)]
                    let policy = if self.legacy_wire_behaviour {
                        ReceiptPolicy::Ack { reack_duplicate: false }
                    } else {
                        policy
                    };
                    let report_result = match policy {
                        ReceiptPolicy::Skip => ReportResult::Ok,
                        ReceiptPolicy::AckWithoutDedup => {
                            self.received_tracker.requeue_receipt(packet_id)
                        }
                        ReceiptPolicy::Ack { .. } => {
                            let r = self.received_tracker.report_received_packet(packet_id);
                            if self.received_tracker.take_first_cap_hit() {
                                tracing::info!(
                                    peer_addr = %self.remote_conn.remote_addr,
                                    "received packet tracker reached its cap (expected under sustained load); evicting oldest entries"
                                );
                            }
                            r
                        }
                    };
                    let flush_receipts = match report_result {
                        ReportResult::AlreadyReceived => {
                            tracing::trace!(
                                peer_addr = %self.remote_conn.remote_addr,
                                packet_id,
                                "Already received packet"
                            );
                            // The sender retransmitted a packet we already
                            // have, so our receipt for it never arrived.
                            // Re-ack it: our ack-only NoOps are
                            // fire-and-forget, so this is how a lost receipt
                            // is recovered, exactly as TCP re-acks a
                            // duplicate segment. Without it the sender would
                            // retransmit until MAX_PACKET_RETRANSMITS and
                            // then abandon a packet we actually delivered.
                            let queue_full = matches!(
                                policy,
                                ReceiptPolicy::Ack { reack_duplicate: true }
                            ) && self.received_tracker.requeue_receipt(packet_id)
                                == ReportResult::QueueFull;
                            if queue_full {
                                self.receipts_flush_due = true;
                            }
                            // A duplicate is never delivered again. (Before
                            // #5795 a duplicate arriving while the 600 ms
                            // receipt deadline had lapsed fell through to
                            // `process_inbound` and was delivered twice.)
                            continue;
                        }
                        ReportResult::QueueFull => true,
                        ReportResult::Ok => should_send_receipts,
                    };
                    // Deferred to the top of the loop rather than awaited here:
                    // this packet is already recorded in the dedup window, so if
                    // `recv()` were cancelled mid-flush before `process_inbound`
                    // the packet would be lost (its retransmission would be
                    // dropped as a duplicate). Cancelling the deferred flush
                    // loses only receipts, which the duplicate re-ack recovers.
                    if flush_receipts {
                        self.receipts_flush_due = true;
                    } else if self.received_tracker.has_pending_receipts() {
                        // Arm before `process_inbound()` so a returned short
                        // message still starts the ACK deadline from arrival.
                        self.recv_timers.ack_deadline.arm_no_later_than(
                            self.time_source
                                .now_nanos()
                                .saturating_add(self.recv_timers.ack_interval.as_nanos() as u64),
                        );
                    }
                    if let Some(msg) = self.process_inbound(payload, queued_nanos).await.map_err(|error| {
                        tracing::error!(
                            error = %error,
                            packet_id,
                            peer_addr = %self.remote_conn.remote_addr,
                            "Error processing inbound packet"
                        );
                        error
                    })? {
                        // Record inbound bytes for non-streamed (short) messages
                        super::TRANSPORT_METRICS.record_inbound_completed(msg.len() as u64);
                        tracing::trace!(
                            peer_addr = %self.remote_conn.remote_addr,
                            packet_id,
                            "Returning full stream message"
                        );
                        return Ok(msg);
                    }
                },
                inbound_stream = self.inbound_stream_futures.next(), if !self.inbound_stream_futures.is_empty() => {
                    let Some(res) = inbound_stream else {
                        tracing::error!(
                            peer_addr = %self.remote_conn.remote_addr,
                            "Unexpected no-stream from ongoing_inbound_streams"
                        );
                        continue
                    };
                    let (res, token) = res.map_err(|e| TransportError::Other(e.into()))?;
                    // The output has been taken; release the stream's charge.
                    drop(token);
                    let (stream_id, msg) = match res {
                        Ok(done) => done,
                        Err(stream_id) => {
                            // The task ended without a message: its sender was
                            // dropped (eviction). Its state is gone with it.
                            self.inbound_streams.remove(&stream_id);
                            self.legacy_tokens.remove(&stream_id);
                            self.inbound_budget
                                .lock()
                                .release_if_gone(InboundKey::Udp(stream_id));
                            tracing::debug!(
                                peer_addr = %self.remote_conn.remote_addr,
                                stream_id = %stream_id,
                                "Inbound stream ended before completing"
                            );
                            continue;
                        }
                    };
                    self.inbound_streams.remove(&stream_id);
                    self.legacy_tokens.remove(&stream_id);
                    self.inbound_budget
                        .lock()
                        .release_if_gone(InboundKey::Udp(stream_id));
                    self.dispatch.completed_inbound_streams.put(stream_id, ());
                    // Record inbound bytes for dashboard metrics
                    let bytes_received = msg.len() as u64;
                    super::TRANSPORT_METRICS.record_inbound_completed(bytes_received);
                    tracing::trace!(
                        peer_addr = %self.remote_conn.remote_addr,
                        stream_id = %stream_id,
                        bytes = bytes_received,
                        "Stream finished"
                    );
                    return Ok(msg);
                },
                outbound_stream = self.outbound_stream_futures.next(), if !self.outbound_stream_futures.is_empty() => {
                    let Some(res) = outbound_stream else {
                        tracing::error!(
                            peer_addr = %self.remote_conn.remote_addr,
                            "Unexpected no-stream from ongoing_outbound_streams"
                        );
                        continue
                    };
                    // Handle task join error
                    let transfer_result = res.map_err(|e| TransportError::Other(e.into()))?;
                    // Handle transfer error or get stats
                    match transfer_result {
                        Ok(stats) => {
                            tracing::trace!(
                                peer_addr = %self.remote_conn.remote_addr,
                                stream_id = stats.stream_id,
                                bytes = stats.bytes_transferred,
                                elapsed_ms = stats.elapsed.as_millis(),
                                throughput_kbps = stats.avg_throughput_bps() / 1024,
                                "Outbound stream completed with stats"
                            );
                            // Report to global metrics for periodic telemetry snapshots
                            super::TRANSPORT_METRICS.record_transfer_completed(&stats);
                        }
                        // Both Err arms count the transfer as failed (#4827).
                        //
                        // "Transient" here classifies CONNECTION liveness, not
                        // the transfer's fate: it means "don't tear down the
                        // connection", NOT "this transfer might still finish".
                        // The stream task has already returned — this stream is
                        // dead either way, so both arms are real transfer
                        // failures. Instrumenting only the terminal arm would
                        // leave the counter ~always 0 (every common failure —
                        // cwnd-wait timeout, pipe stall, inbound-feed error,
                        // socket send error — is transient), which is the bug
                        // this fixes.
                        //
                        // Never counted twice for one stream: one spawned task
                        // yields one result, `FuturesUnordered` yields that
                        // result exactly once, and nothing awaits between the
                        // yield and the increment. (Counted zero times in the
                        // orphan case below, so this is an upper bound, not an
                        // exact count.)
                        //
                        // Relation to the `emit_transfer_failed` event stream:
                        // that event is emitted INSIDE the stream task, whereas
                        // this counter increments only where the task's result
                        // is observed. The two therefore agree 1:1 for every
                        // stream whose result reaches this match — but not for:
                        //  - A task that PANICS: the `?` above turns it into
                        //    `TransportError::Other`, so it reaches neither arm
                        //    and is missing from BOTH the counter and the event
                        //    stream (symmetric).
                        //  - A task ORPHANED at teardown: `Drop` does not abort
                        //    or drain `outbound_stream_futures`, and dropping a
                        //    `JoinHandle` detaches the task — it runs on and
                        //    still emits its event, but no `recv()` remains to
                        //    observe its result (ASYMMETRIC: the event fires,
                        //    the counter does not). This concentrates at
                        //    teardown, and `record_transfer_completed` above has
                        //    the same gap.
                        Err(e) if e.is_transient() => {
                            super::TRANSPORT_METRICS.record_transfer_failed();
                            #[cfg(test)]
                            {
                                self.telemetry_test_counts.outbound_streams_failed += 1;
                            }
                            tracing::warn!(
                                peer_addr = %self.remote_conn.remote_addr,
                                error = %e,
                                "Outbound stream send failed, operation layer will timeout and retry"
                            );
                        }
                        // Stream-scoped and permanent: the message was never
                        // started (the sender already logged why). The
                        // connection is unaffected.
                        Err(TransportError::OutboundStreamInvalidLength(..)) => {
                            super::TRANSPORT_METRICS.record_transfer_failed();
                        }
                        Err(e) => {
                            super::TRANSPORT_METRICS.record_transfer_failed();
                            #[cfg(test)]
                            {
                                self.telemetry_test_counts.outbound_streams_failed += 1;
                            }
                            return Err(e);
                        }
                    }
                },
                _ = self.recv_timers.timeout_check.tick() => {
                    self.timeout_checks_run += 1;
                    let now_nanos = self.time_source.now_nanos();
                    let elapsed_nanos = now_nanos.saturating_sub(self.last_received_nanos);
                    let elapsed = Duration::from_nanos(elapsed_nanos);

                    // Check for traditional timeout (no packets received)
                    if elapsed_nanos > kill_connection_after_nanos {
                        tracing::warn!(
                            target: "freenet_core::transport::keepalive_timeout",
                            remote = ?self.remote_conn.remote_addr,
                            elapsed_seconds = elapsed.as_secs_f64(),
                            timeout_threshold_secs = kill_connection_after.as_secs(),
                            "CONNECTION TIMEOUT - no packets received for {:.8}s",
                            elapsed.as_secs_f64()
                        );

                        // Diagnostic: check keepalive task state at timeout.
                        // "still running" is the normal case — pings are being sent
                        // but the remote isn't responding (NAT mapping expired, peer
                        // crashed, etc.). "already finished" means the socket errored
                        // before the idle timeout fired (rare).
                        if let Some(ref handle) = self.keep_alive_handle {
                            let task_state = if handle.is_finished() { "finished" } else { "running" };
                            tracing::debug!(
                                target: "freenet_core::transport::keepalive_timeout",
                                remote = ?self.remote_conn.remote_addr,
                                keepalive_task = task_state,
                                "Connection timed out, keepalive task was {task_state}"
                            );
                        }

                        self.closed_by_idle_timeout = true;
                        return Err(TransportError::ConnectionClosed(self.remote_addr()));
                    }

                    // Clean up stale pings older than kill_connection_after to prevent unbounded growth.
                    // This handles edge cases where pong responses are lost but connection stays alive.
                    {
                        let mut pending = self.pending_pings.write();
                        let stale_threshold_nanos = now_nanos.saturating_sub(kill_connection_after_nanos);
                        pending.retain(|_, sent_at_nanos| *sent_at_nanos > stale_threshold_nanos);
                    }

                    // Re-read count after cleanup
                    let pending_ping_count = self.pending_pings.read().len();

                    // Log unanswered pings for diagnostics but do NOT kill the connection.
                    // The idle timeout (connection_idle_timeout, typically 120s) is the sole
                    // connection liveness check. A separate bidirectional liveness check was
                    // previously here but caused premature connection drops in Docker NAT
                    // environments where small ping/pong UDP packets are lost while larger
                    // data packets succeed, or where gateway connections become idle because
                    // data routes through the P2P mesh instead.
                    if pending_ping_count > MAX_UNANSWERED_PINGS {
                        tracing::debug!(
                            target: "freenet_core::transport::keepalive_health",
                            remote = ?self.remote_conn.remote_addr,
                            pending_pings = pending_ping_count,
                            max_unanswered = MAX_UNANSWERED_PINGS,
                            time_since_last_received_secs = elapsed.as_secs_f64(),
                            "Many unanswered pings ({} > {}), relying on idle timeout for liveness",
                            pending_ping_count,
                            MAX_UNANSWERED_PINGS
                        );
                    }

                    let remaining_nanos = kill_connection_after_nanos.saturating_sub(elapsed_nanos);
                    tracing::trace!(
                        target: "freenet_core::transport::keepalive_health",
                        remote = ?self.remote_conn.remote_addr,
                        elapsed_seconds = elapsed.as_secs_f64(),
                        remaining_seconds = Duration::from_nanos(remaining_nanos).as_secs_f64(),
                        pending_pings = pending_ping_count,
                        "Connection health check - still alive"
                    );

                    // Drop streaming handles idle past streaming_handle_idle_timeout().
                    // Without this sweep, a stalled upstream sender (#4079)
                    // pins the per-stream Arc<LockFreeStreamBuffer> for the
                    // life of the connection. Reactive eviction at the
                    // fragment-arrival sites cannot fire when no more
                    // fragments are coming.
                    self.sweep_streams();

                    // Expire dedup entries past RETAIN_TIME during idle spells
                    // now that `get_receipts()` is no longer polled every 100 ms.
                    self.received_tracker.cleanup();

                    // If a node-wide bandwidth cap changed (peer count or live
                    // limit toggle, including clearing a startup bandwidth_limit),
                    // refresh this connection's share even while idle without a
                    // 100 ms polling timer.
                    if self.current_bandwidth_state() != self.last_applied_bandwidth_state {
                        self.maybe_update_pacing_rate();
                    }
                },
                // Fires when `new_flight` signals a tracker transition (packet
                // entered an empty flight, or head dropped by `drop_stream`),
                // or when the armed resend deadline passes. Not consumed when
                // another branch wins, so it cannot fall back to "always ready"
                // (#3215).
                woke_by_new_flight = std::future::poll_fn(|cx| {
                    if self.new_flight.poll_take(cx).is_ready() {
                        // Clear any stale armed deadline before re-evaluating
                        // the tracker in the arm body below.
                        self.recv_timers.resend.disarm();
                        return std::task::Poll::Ready(true);
                    }
                    self.recv_timers.resend.poll_fire(cx).map(|()| false)
                }) => {
                    self.resend_yield_until = None;
                    if woke_by_new_flight {
                        // Resuming from an empty flight can trigger BBR
                        // cold-start recovery inside `on_send`; sync the token
                        // bucket before waiting for the first ACK.
                        self.maybe_update_pacing_rate();
                    }
                    let mut resend_count = 0;
                    loop {
                        tracing::trace!(
                            peer_addr = %self.remote_conn.remote_addr,
                            "Checking for resends"
                        );
                        // With a node-wide egress cap, a resend or probe goes
                        // only if the cap takes it (`EgressCap::admit_retransmit`,
                        // no await, no lock): a refused RTO resend is deferred
                        // with its state unchanged, at most until it has been
                        // due for one effective RTO, then sent uncapped; a
                        // refused probe is skipped. Without a cap nothing is
                        // asked. A deferred resend calls the congestion
                        // controller's on_timeout when it goes (below), once
                        // per expiry as on main, at most one RTO later.
                        let socket = &self.remote_conn.socket;
                        let cap = socket.egress_cap().filter(|cap| cap.caps_retransmits());
                        let mut take = None;
                        let mut deferred = false;
                        #[cfg(test)]
                        let mut uncapped = false;
                        let maybe_resend = {
                            let mut tracker = self.remote_conn.sent_tracker.lock();
                            let rto = tracker.effective_rto();
                            let now = self.time_source.now_nanos();
                            let retx_deferral = &mut self.retx_deferral;
                            tracker.get_resend_admitted(|kind, len| {
                                let Some(cap) = cap else {
                                    retx_deferral.end_run(None);
                                    return Ok(());
                                };
                                match retx_deferral.admit(cap, kind, len, rto, now) {
                                    RetxAdmit::Take(taken) => {
                                        take = Some(taken);
                                        Ok(())
                                    }
                                    RetxAdmit::Uncapped => {
                                        #[cfg(test)]
                                        {
                                            uncapped = true;
                                        }
                                        Ok(())
                                    }
                                    RetxAdmit::Defer(wait) => {
                                        deferred = true;
                                        Err(wait)
                                    }
                                    RetxAdmit::SkipProbe => Err(Duration::ZERO),
                                }
                            })
                        };
                        // Extract (idx, packet) from the resend action, applying
                        // action-specific side effects (congestion notification, logging).
                        // Abandon releases flight size and is handled inline (it neither
                        // re-sends nor re-registers). See #4345.
                        #[cfg(test)]
                        if uncapped {
                            self.telemetry_test_counts.retransmits_uncapped += 1;
                        }
                        let (idx, packet, is_rto) = match maybe_resend {
                            ResendAction::Idle => {
                                // Nothing in flight: disarm the resend timer
                                // completely until `NewFlightSignal` fires.
                                self.retx_deferral.end_run(cap);
                                self.recv_timers.resend.disarm();
                                self.resend_needs_rearm = false;
                                break;
                            }
                            // Also where the cap deferred a resend: it keeps its
                            // place, and the timer brings the arm back when the
                            // rate has made room. The loop never waits here.
                            ResendAction::WaitUntil(deadline_nanos) => {
                                if deferred {
                                    #[cfg(test)]
                                    {
                                        self.telemetry_test_counts.retransmits_deferred += 1;
                                    }
                                } else {
                                    // Nothing due was refused: a run of
                                    // refusals, if any, is over.
                                    self.retx_deferral.end_run(cap);
                                }
                                self.recv_timers.resend.arm_at(deadline_nanos);
                                self.resend_needs_rearm = false;
                                break;
                            }

                            ResendAction::Abandon { packet_id, payload_len } => {
                                // The packet was retransmitted MAX_PACKET_RETRANSMITS times
                                // with no ACK and is now permanently lost. Release its bytes
                                // from flight size — this is the give-up that drains a flight
                                // size pinned by a never-ACKed packet (issue #4345). The
                                // tracker already dropped it, so we neither re-send nor
                                // re-register; continue draining the resend queue.
                                self.remote_conn
                                    .congestion_controller
                                    .release_flightsize(payload_len);
                                super::TRANSPORT_METRICS.record_packet_abandoned();
                                #[cfg(test)]
                                {
                                    self.telemetry_test_counts.abandoned += 1;
                                }
                                tracing::debug!(
                                    peer_addr = %self.remote_conn.remote_addr,
                                    packet_id,
                                    payload_len,
                                    "Resend abandoned packet — released flight size (#4345)"
                                );
                                resend_count += 1;
                                if resend_count >= MAX_RESENDS_PER_ITERATION {
                                    let yield_at = self
                                        .time_source
                                        .now_nanos()
                                        .saturating_add(resend_yield.as_nanos() as u64);
                                    self.resend_yield_until = Some(yield_at);
                                    self.recv_timers.resend.arm_at(yield_at);
                                    self.resend_needs_rearm = false;
                                    break;
                                }
                                continue;
                            }
                            ResendAction::Resend(idx, packet) => {
                                // Notify congestion controller of packet loss (timeout-based
                                // retransmission). The packet stays in flight — it is
                                // immediately re-sent and re-registered below — so flight size
                                // is unchanged; on_timeout only applies the cwnd loss response.
                                self.remote_conn.congestion_controller.on_timeout();
                                super::TRANSPORT_METRICS.record_rto_expiry();
                                (idx, packet, true)
                            }
                            ResendAction::TlpProbe(idx, packet) => {
                                // TLP (Tail Loss Probe) - send probe to detect tail loss earlier.
                                // Unlike RTO, TLP does NOT call on_timeout() because it's speculative.
                                // If the probe gets an ACK, no loss occurred. If not, RTO will fire later.
                                tracing::trace!(
                                    peer_addr = %self.remote_conn.remote_addr,
                                    packet_id = idx,
                                    "Sending TLP probe"
                                );
                                super::TRANSPORT_METRICS.record_tlp_probe();
                                (idx, packet, false)
                            }
                        };

                        if is_rto {
                            Self::maybe_update_pacing_rate_fields(
                                &self.remote_conn,
                                &self.time_source,
                                &mut self.last_rate_update_nanos,
                                &mut self.last_applied_bandwidth_state,
                                &mut self.recv_timers.rate_update,
                            );
                        }

                        // Common path for both Resend and TlpProbe: send the packet,
                        // re-register for ACK tracking, and enforce per-iteration limit.
                        // Mark `resend_needs_rearm` before awaiting `send_to` so if
                        // `recv()` is cancelled mid-send, the next `recv()` entry
                        // re-arms `resend` rather than stranding in-flight packets.
                        self.resend_needs_rearm = true;
                        // Charged once: by the cap's take when there is one,
                        // else as an unpaced send by the socket.
                        let sent = match take {
                            Some(take) => {
                                self.remote_conn
                                    .socket
                                    .send_to_paced(&packet, self.remote_conn.remote_addr, take)
                                    .await
                            }
                            None => {
                                self.remote_conn
                                    .socket
                                    .send_to(&packet, self.remote_conn.remote_addr)
                                    .await
                            }
                        };
                        match sent {
                            Ok(_) => {
                                let resent_bytes = packet.len() as u64;
                                super::TRANSPORT_METRICS.record_retransmission_sent(resent_bytes);
                                #[cfg(test)]
                                {
                                    self.telemetry_test_counts.retransmissions += 1;
                                    self.telemetry_test_counts.retransmitted_bytes += resent_bytes;
                                }
                                // Refresh the packet's send timestamp to the actual
                                // post-send instant. Since #4345 get_resend KEEPS the
                                // packet in the tracker across a resend, so this is an
                                // in-place refresh — BUT only if the packet is still
                                // tracked. A concurrent drop_stream (spawned abort task)
                                // may have removed and released it while we were awaiting
                                // send_to; refresh_sent_packet then no-ops instead of
                                // resurrecting it as a Control zombie (which a later
                                // ACK/abandon would double-release). When the packet IS
                                // still tracked, flight size is unchanged: it never left
                                // flight (on_timeout did not decrement), so no on_send /
                                // re-add runs. See refresh_sent_packet's rustdoc.
                                //
                                // `false` (the deliberate no-op-on-drop) is the
                                // resurrection-safe path, not an error — surface it at
                                // trace level rather than silently discarding the bool.
                                let still_tracked = self
                                    .remote_conn
                                    .sent_tracker
                                    .lock()
                                    .refresh_sent_packet(idx, packet, None);
                                if !still_tracked {
                                    tracing::trace!(
                                        peer_addr = %self.remote_conn.remote_addr,
                                        packet_id = idx,
                                        "Resent packet was dropped (stream aborted) before \
                                         re-registration — refresh no-op (#4345)"
                                    );
                                }
                            }
                            Err(e) => {
                                tracing::warn!(
                                    peer_addr = %self.remote_conn.remote_addr,
                                    packet_id = idx,
                                    error = %e,
                                    "Resend send failed, will retry on next RTO"
                                );
                                // Refresh only if still tracked — RTO then retries it.
                                // If a concurrent drop_stream already removed it, this
                                // no-ops (the stream is being torn down anyway), avoiding
                                // a resurrected zombie. See refresh_sent_packet's rustdoc.
                                // The bool is intentionally discarded: on this error path
                                // we're breaking out regardless of whether the packet was
                                // still tracked.
                                let _ = self
                                    .remote_conn
                                    .sent_tracker
                                    .lock()
                                    .refresh_sent_packet(idx, packet, None);
                                let yield_at = self
                                    .time_source
                                    .now_nanos()
                                    .saturating_add(resend_yield.as_nanos() as u64);
                                self.resend_yield_until = Some(yield_at);
                                self.recv_timers.resend.arm_at(yield_at);
                                self.resend_needs_rearm = false;
                                break;
                            }
                        }
                        resend_count += 1;
                        if resend_count >= MAX_RESENDS_PER_ITERATION {
                            let yield_at = self
                                .time_source
                                .now_nanos()
                                .saturating_add(resend_yield.as_nanos() as u64);
                            self.resend_yield_until = Some(yield_at);
                            self.recv_timers.resend.arm_at(yield_at);
                            self.resend_needs_rearm = false;
                            break;
                        }
                    }
                },
                // Event-driven ACK deadline: armed only while pending receipts
                // exist, so idle connections do zero ACK timer wakeups.
                _ = std::future::poll_fn(|cx| self.recv_timers.ack_deadline.poll_fire(cx)) => {
                    self.flush_receipts_now().await?;
                },
                // Event-driven rate update: fires once at startup for initial
                // pacing alignment and thereafter only when an ACK/timeout
                // update is deferred by the RTT-adaptive throttle.
                _ = std::future::poll_fn(|cx| self.recv_timers.rate_update.poll_fire(cx)) => {
                    self.maybe_update_pacing_rate();
                },
                // Cancel-safe, and nothing here waits: `mpsc::recv` loses nothing when
                // `recv` is cancelled, and each body returns or loops at once. A Short
                // or a Stream moves neither of the UDP session's clocks.
                short = next_on(&mut self.quic_shorts), if self.quic_shorts.is_some() => {
                    let msg = self.take_quic_short(short);
                    super::TRANSPORT_METRICS.record_inbound_completed(msg.len() as u64);
                    return Ok(msg);
                },
                arrival = next_on(&mut self.quic_streams), if self.quic_streams.is_some() => {
                    if let Some(msg) = self.take_quic_stream(arrival) {
                        return Ok(msg);
                    }
                },
            }
        }
    }

    /// Returns the external address of the peer holding this connection.
    #[allow(dead_code)]
    pub fn my_address(&self) -> Option<SocketAddr> {
        self.remote_conn.my_address
    }

    pub fn remote_addr(&self) -> SocketAddr {
        self.remote_conn.remote_addr
    }

    /// Whether the listener has let go of this connection's inbound channel,
    /// for tests that check a session was or was not ended.
    #[cfg(test)]
    pub(crate) fn inbound_closed(&self) -> bool {
        self.remote_conn.inbound_packet_recv.is_closed()
    }

    /// The per-connection `bandwidth-limit` this connection applies on every
    /// rate update, for tests that check the listener hands it on (#6047).
    #[cfg(test)]
    pub(crate) fn bandwidth_limit(&self) -> Option<usize> {
        self.remote_conn.bandwidth_limit
    }

    /// The token bucket's burst capacity, fixed when the connection was set up
    /// from its initial rate, for tests of that initial rate (#6047).
    #[cfg(test)]
    pub(crate) fn pacing_capacity(&self) -> usize {
        self.remote_conn.token_bucket.capacity()
    }

    /// Remote peer's negotiated protocol version, if the handshake carried it.
    /// `None` when it did not: a joiner's connection to a gateway below the
    /// version-carrying ack floor (#5161).
    pub fn remote_version(&self) -> Option<(u8, u8, u16)> {
        self.remote_conn.remote_protoc_version
    }

    /// Test-only counts of the control traffic this connection has sent:
    /// `(retransmissions, Pongs answering the remote's keepalive Pings,
    /// standalone ACK NoOps)`.
    #[cfg(test)]
    pub(crate) fn control_traffic_counts(&self) -> (u32, u32, u32) {
        let c = &self.telemetry_test_counts;
        (c.retransmissions, c.pongs_sent, c.standalone_ack_flushes)
    }

    /// Test-only snapshot of the sender-side state the WAN bench asserts on.
    #[cfg(test)]
    pub(crate) fn congestion_probe(&self) -> CongestionProbe {
        use super::congestion_control::CongestionControl;
        let tracker = self.remote_conn.sent_tracker.lock();
        CongestionProbe {
            flightsize: self.remote_conn.congestion_controller.flightsize(),
            cwnd: self.remote_conn.congestion_controller.current_cwnd(),
            min_rtt_sample: tracker.smoothed_rtt().map(|_| tracker.min_rtt()),
            max_rtt_sample: tracker.max_rtt_sample(),
            srtt: tracker.smoothed_rtt(),
            rto_expiries: tracker.rto_expiries(),
            abandoned_packets: self.telemetry_test_counts.abandoned,
            outbound_streams_failed: self.telemetry_test_counts.outbound_streams_failed,
            retransmissions: self.telemetry_test_counts.retransmissions,
            retransmits_deferred: self.telemetry_test_counts.retransmits_deferred,
            retransmits_uncapped: self.telemetry_test_counts.retransmits_uncapped,
            pending_packets: tracker.pending_len(),
            probe_timeout: tracker.probe_timeout(),
        }
    }

    /// The counters of the node-wide egress cap on this connection's socket,
    /// if it has one.
    #[cfg(test)]
    pub(crate) fn egress_stats(&self) -> Option<super::egress_cap::EgressStats> {
        self.egress_cap().map(|cap| cap.stats())
    }

    /// The node-wide egress cap on this connection's socket, if it has one.
    #[cfg(test)]
    pub(crate) fn egress_cap(&self) -> Option<&super::egress_cap::EgressCap> {
        self.remote_conn.socket.egress_cap()
    }

    /// Returns a handle for accessing an inbound stream incrementally.
    ///
    /// This provides a `futures::Stream` interface for consuming fragments
    /// as they arrive, without waiting for complete reassembly. Useful for
    /// large transfers where you want to process data incrementally.
    ///
    /// # Arguments
    ///
    /// * `stream_id` - The ID of the stream to access
    ///
    /// # Returns
    ///
    /// * `Some(StreamHandle)` - If the stream exists
    /// * `None` - If no stream with that ID is registered
    ///
    /// # Example
    ///
    /// ```ignore
    /// if let Some(handle) = peer_conn.recv_stream_handle(stream_id) {
    ///     let mut stream = handle.stream();
    ///     loop {
    ///         // Bound the wait. See the note below on why `stream.next()`
    ///         // must never be awaited unbounded.
    ///         let next = tokio::select! {
    ///             r = stream.next() => r,
    ///             _ = time_source.sleep(STREAM_INACTIVITY_TIMEOUT) => break,
    ///         };
    ///         let Some(chunk) = next else { break };
    ///         process_chunk(chunk?);
    ///     }
    /// }
    /// ```
    ///
    /// **Always bound the wait.** `StreamingInboundStream::poll_next` yields
    /// `Pending` until every advertised byte has been delivered, so a peer that
    /// advertises a `total_length_bytes` it never sends, or a lost final
    /// fragment, leaves an unbounded `stream.next().await` hanging forever. The
    /// one production consumer, `pipe_stream`, wraps it in exactly this
    /// `select!` against `STREAM_INACTIVITY_TIMEOUT` and reports a diagnostic
    /// failure; anything new must do the same.
    #[allow(dead_code)]
    pub(crate) fn recv_stream_handle(
        &self,
        stream_id: StreamId,
    ) -> Option<streaming::StreamHandle> {
        self.streaming_handles
            .get(&stream_id)
            .map(|(handle, _)| handle.clone())
    }

    /// Returns the streaming registry for this connection.
    ///
    /// The registry allows external code to:
    /// - Look up streams by ID
    /// - Subscribe to new stream notifications
    /// - Get handles for incremental stream consumption
    pub fn streaming_registry(&self) -> Arc<streaming::StreamRegistry> {
        Arc::clone(&self.streaming_registry)
    }

    /// This connection's inbound budget, to build a QUIC path to the same
    /// peer on (`QuicPath::with_budget`), so the peer has one reassembly
    /// allowance across both.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) fn inbound_budget(&self) -> inbound_budget::SharedInboundBudget {
        self.inbound_budget.clone()
    }

    /// Decide whether a new inbound stream declaring `total_length_bytes` may
    /// get reassembly state on this connection. Runs before anything is
    /// created for it. `budget` is this connection's budget, locked by the
    /// caller until the stream is charged (or found not to need a charge),
    /// so a QUIC path sharing it cannot take the room in between.
    fn admit_inbound_stream_locked(
        &mut self,
        budget: &mut inbound_budget::InboundStreamBudget,
        stream_id: StreamId,
        total_length_bytes: u64,
    ) -> std::result::Result<(), InboundStreamRejection> {
        // A stream refused once stays refused: admitting it later (say, once
        // the allowance frees up) would only create state for a stream whose
        // earlier fragments were already dropped.
        let now_nanos = self.time_source.now_nanos();
        if self.rejected_inbound_streams.contains(stream_id, now_nanos) {
            return Err(InboundStreamRejection::PreviouslyRefused);
        }
        // A late retransmission of a stream that already completed and was
        // released must not start it again.
        if self.dispatch.completed_inbound_streams.contains(&stream_id) {
            return Err(InboundStreamRejection::AlreadyCompleted);
        }
        streaming::check_declared_stream_length(total_length_bytes)
            .map_err(InboundStreamRejection::Length)?;
        budget
            .check(total_length_bytes, inbound_budget::Releaser::Udp)
            .map_err(InboundStreamRejection::Budget)
    }

    /// What `process_inbound` returns for a dropped stream fragment: nothing,
    /// unless a refusal could not be remembered, which ends the connection.
    fn inbound_refusal_result(&self) -> Result<Option<Vec<u8>>> {
        if self.closed_by_stream_refusals {
            Err(TransportError::ConnectionClosed(
                self.remote_conn.remote_addr,
            ))
        } else {
            Ok(None)
        }
    }

    /// Count an inbound stream outcome, process-wide and on this connection.
    fn record_inbound_outcome(&mut self, outcome: super::metrics::InboundStreamOutcome) {
        super::TRANSPORT_METRICS.record_inbound_stream_outcome(outcome);
        self.inbound_outcomes[outcome as usize] += 1;
    }

    /// Remember a refused stream and log the refusal, at most one `warn` per
    /// [`REFUSAL_WARN_INTERVAL`] per connection. If the refusal cannot be
    /// remembered, sets `closed_by_stream_refusals`: the caller must then end
    /// the connection, since the stream's later fragments could not be kept
    /// out.
    fn note_refused_stream(
        &mut self,
        stream_id: StreamId,
        total_length_bytes: u64,
        rejection: InboundStreamRejection,
        now_nanos: u64,
    ) {
        use super::metrics::InboundStreamOutcome as O;
        use inbound_budget::BudgetRejection as B;
        // A refused stream is remembered for as long as a stream of its
        // length could be arriving: an admitted one would be evicted by then.
        let expiry = now_nanos.saturating_add(
            u64::try_from(
                inbound_stream_age_limit(total_length_bytes.min(streaming::MAX_STREAM_TOTAL_BYTES))
                    .as_nanos(),
            )
            .unwrap_or(u64::MAX),
        );
        let outcome = match rejection {
            InboundStreamRejection::Length(_) => O::RefusedInvalidLength,
            InboundStreamRejection::Budget(B::Bytes { .. }) => O::RefusedConnectionBytes,
            InboundStreamRejection::Budget(B::Streams { .. }) => O::RefusedConnectionStreams,
            // A later fragment of a stream already counted when first
            // refused, or a retransmission of a completed one: dropped
            // quietly, and not counted again.
            InboundStreamRejection::PreviouslyRefused
            | InboundStreamRejection::AlreadyCompleted => {
                tracing::debug!(
                    peer_addr = %self.remote_conn.remote_addr,
                    stream_id = %stream_id,
                    ?rejection,
                    "Dropping fragment"
                );
                return;
            }
        };
        if !self
            .rejected_inbound_streams
            .remember(stream_id, expiry, now_nanos)
        {
            self.closed_by_stream_refusals = true;
            self.record_inbound_outcome(O::ClosedTooManyRefusals);
            tracing::warn!(
                peer_addr = %self.remote_conn.remote_addr,
                "Closing connection: too many refused inbound streams outstanding"
            );
            return;
        }
        self.record_inbound_outcome(outcome);
        let interval_nanos = REFUSAL_WARN_INTERVAL.as_nanos() as u64;
        let due = self
            .refusal_log
            .last_warn_nanos
            .is_none_or(|last| now_nanos.saturating_sub(last) >= interval_nanos);
        if due {
            // Peer-wide: includes a QUIC path's charges once shared.
            let (open_streams, charged_bytes) = {
                let budget = self.inbound_budget.lock();
                (budget.stream_count(), budget.charged_bytes())
            };
            tracing::warn!(
                peer_addr = %self.remote_conn.remote_addr,
                stream_id = %stream_id,
                total_length_bytes,
                ?rejection,
                open_streams,
                charged_bytes,
                refusals_since_last_warning = self.refusal_log.suppressed,
                "Refusing inbound stream"
            );
            self.refusal_log.last_warn_nanos = Some(now_nanos);
            self.refusal_log.suppressed = 0;
        } else {
            self.refusal_log.suppressed += 1;
            tracing::debug!(
                peer_addr = %self.remote_conn.remote_addr,
                stream_id = %stream_id,
                ?rejection,
                "Refusing inbound stream"
            );
        }
    }

    /// Handle a fragment of an operations-level stream (its bytes are a
    /// streaming payload claimed through the orphan registry, not a
    /// `NetMessage`). Returns whether the fragment belongs to an admitted
    /// stream (false if it was refused or its stream's state was released).
    /// An incomplete admitted stream stays in `streaming_handles`; a complete
    /// one is retired from it (see `retire_handle_if_complete`).
    fn process_operations_fragment(
        &mut self,
        stream_id: StreamId,
        total_length_bytes: u64,
        fragment_number: u32,
        payload: bytes::Bytes,
        now_nanos: u64,
        queued_nanos: u64,
    ) -> bool {
        if let Some((streaming_handle, last_activity_nanos)) =
            self.streaming_handles.get_mut(&stream_id)
        {
            let push_result = streaming_handle.push_fragment(fragment_number, payload);
            // Refresh `last_activity_nanos` ONLY on real forward
            // progress (`Ok(true)` = new fragment inserted).
            // Duplicates (`Ok(false)`) and invalid fragments
            // (`Err(InvalidFragment)`) MUST NOT extend the sweep
            // deadline; otherwise a peer can keep a dead stream alive
            // indefinitely by replaying the same fragment every <30s,
            // defeating the bound issue #4079 enforces. This honors
            // "Cleanup exemptions MUST be time-bounded" — the
            // exemption must not be refreshable by no-progress traffic.
            if matches!(push_result, Ok(true)) {
                *last_activity_nanos = now_nanos;
                self.inbound_budget
                    .lock()
                    .note_progress(InboundKey::Udp(stream_id), now_nanos);
            }
            return match push_result {
                Ok(inserted) => {
                    if inserted {
                        self.retire_handle_if_complete(stream_id);
                    }
                    true
                }
                Err(streaming::StreamError::Cancelled) => {
                    // Stream was cancelled (e.g., transaction timeout). Remove handle
                    // to stop processing further fragments for this stream.
                    self.streaming_handles.remove(&stream_id);
                    self.streaming_registry.remove(stream_id);
                    self.inbound_budget
                        .lock()
                        .release_if_gone(InboundKey::Udp(stream_id));
                    tracing::debug!(
                        peer_addr = %self.remote_conn.remote_addr,
                        stream_id = %stream_id,
                        fragment_number,
                        "Stream cancelled, removed from handles and registry"
                    );
                    false
                }
                Err(e) => {
                    tracing::warn!(
                        peer_addr = %self.remote_conn.remote_addr,
                        stream_id = %stream_id,
                        fragment_number,
                        error = %e,
                        "Failed to push fragment to streaming handle"
                    );
                    true
                }
            };
        }

        // Locked from the check to the charge (see
        // `admit_inbound_stream_locked`).
        let shared_budget = self.inbound_budget.clone();
        let mut budget = shared_budget.lock();
        if budget.contains(InboundKey::Udp(stream_id)) {
            drop(budget);
            // Its handle was released (cancelled, swept or evicted) while a
            // consumer still holds the buffer; do not start it again.
            tracing::debug!(
                peer_addr = %self.remote_conn.remote_addr,
                stream_id = %stream_id,
                fragment_number,
                "Dropping fragment of a released inbound stream"
            );
            return false;
        }
        if let Err(rejection) =
            self.admit_inbound_stream_locked(&mut budget, stream_id, total_length_bytes)
        {
            drop(budget);
            // Notify the orphan registry so any companion ShortMessage waiter
            // fails fast instead of waiting out STREAM_CLAIM_TIMEOUT. Skip
            // `AlreadyCompleted` (late retransmission of a finished stream) and
            // `PreviouslyRefused` (already notified on first refusal; avoids
            // redundant registry work on trailing fragments).
            if !matches!(
                rejection,
                InboundStreamRejection::AlreadyCompleted
                    | InboundStreamRejection::PreviouslyRefused
            ) && let Some(registry) = &self.dispatch.inbound_stream_registry
            {
                registry.fail_inbound_stream(self.remote_conn.remote_addr, stream_id);
            }
            // The caller checks `closed_by_stream_refusals`.
            self.note_refused_stream(stream_id, total_length_bytes, rejection, now_nanos);
            return false;
        }

        // New stream - register with streaming registry
        let streaming_handle = self
            .streaming_registry
            .register(stream_id, total_length_bytes);
        budget.charge(
            InboundKey::Udp(stream_id),
            total_length_bytes,
            now_nanos,
            inbound_stream_age_limit(total_length_bytes),
            inbound_budget::Liveness::Buffer(streaming_handle.buffer_weak()),
        );
        drop(budget);
        match streaming_handle.push_fragment(fragment_number, payload) {
            Err(streaming::StreamError::Cancelled) => {
                // Stream was already cancelled, don't register it
                tracing::debug!(
                    peer_addr = %self.remote_conn.remote_addr,
                    stream_id = %stream_id,
                    fragment_number,
                    "New stream already cancelled, not registering"
                );
                self.streaming_registry.remove(stream_id);
                drop(streaming_handle);
                self.inbound_budget
                    .lock()
                    .release_if_gone(InboundKey::Udp(stream_id));
                if let Some(registry) = &self.dispatch.inbound_stream_registry {
                    registry.fail_inbound_stream(self.remote_conn.remote_addr, stream_id);
                }
                return false;
            }
            Err(e) => {
                // Still register the handle for non-cancellation errors
                tracing::warn!(
                    peer_addr = %self.remote_conn.remote_addr,
                    stream_id = %stream_id,
                    fragment_number,
                    error = %e,
                    "Failed to push first fragment to streaming handle"
                );
            }
            Ok(_) => {}
        }
        // After the push, so a stream found already cancelled is not counted.
        self.sample_inbound_concurrency(false, queued_nanos);
        // Phase 4: Register with orphan stream registry for race condition handling.
        // This allows operations layer to claim the stream when metadata arrives,
        // even if the stream fragments arrived first.
        if let Some(registry) = &self.dispatch.inbound_stream_registry {
            registry.register_inbound_stream(
                self.remote_conn.remote_addr,
                stream_id,
                super::IncomingStream::from(streaming_handle.clone()),
            );
            tracing::trace!(
                peer_addr = %self.remote_conn.remote_addr,
                stream_id = %stream_id,
                "Registered stream as orphan for operations layer"
            );
        } else {
            // CRITICAL: Operations-level streams require orphan registry for claim_or_wait().
            // If registry is None, the stream won't be registered and the operations
            // layer will timeout waiting for it. This indicates a bug in connection setup.
            tracing::error!(
                peer_addr = %self.remote_conn.remote_addr,
                stream_id = %stream_id,
                "Operations stream fragment arrived but inbound_stream_registry is None! \
                 This will cause claim_or_wait() to timeout. Check connection setup."
            );
        }
        self.streaming_handles
            .insert(stream_id, (streaming_handle, now_nanos));
        self.retire_handle_if_complete(stream_id);
        true
    }

    /// Once an operations stream has received all its bytes, nothing more is
    /// pushed into it: drop the connection's own references (handle map and
    /// registry row) so that only its consumers hold the buffer, and its
    /// charge is released when they let go.
    fn retire_handle_if_complete(&mut self, stream_id: StreamId) {
        let complete = self
            .streaming_handles
            .get(&stream_id)
            .is_some_and(|(handle, _)| handle.is_complete());
        if complete {
            self.streaming_handles.remove(&stream_id);
            self.streaming_registry.remove(stream_id);
            self.inbound_budget
                .lock()
                .release_if_gone(InboundKey::Udp(stream_id));
            self.dispatch.completed_inbound_streams.put(stream_id, ());
        }
    }

    /// Evict inbound streams that have been idle too long, have reached
    /// their maximum age or have fallen below their progress floor
    /// ([`inbound_budget::EvictionReason`]), on either reassembly path, then
    /// release the charges of streams whose state is gone. Runs on the
    /// `timeout_check` tick.
    fn sweep_inbound_streams(&mut self) {
        let now_nanos = self.time_source.now_nanos();
        let expired = self
            .inbound_budget
            .lock()
            .take_expired(now_nanos, streaming_handle_idle_timeout());
        let mut evicted = Vec::with_capacity(expired.len());
        for (stream_id, reason) in &expired {
            // A stream below its minimum progress rate ends with that reason,
            // which its consumers (assembling, piping, or not yet claimed)
            // report; any other eviction cancels it.
            let end = |handle: &streaming::StreamHandle| {
                if matches!(reason, inbound_budget::EvictionReason::BelowRate) {
                    handle.end_below_floor();
                } else {
                    handle.cancel();
                }
            };
            if let Some((handle, _)) = self.streaming_handles.remove(stream_id) {
                end(&handle);
            }
            if let Some(handle) = self.streaming_registry.remove(*stream_id) {
                end(&handle);
            }
            // Dropping the sender alone would let the `recv_stream` task drain
            // fragments already queued, and still assemble and deliver the
            // message; cancelling makes it end at its next fragment.
            self.inbound_streams.remove(stream_id);
            if let Some(token) = self.legacy_tokens.remove(stream_id) {
                if !token.cancel() {
                    // It completed first and will be delivered: not evicted.
                    continue;
                }
            }
            use super::metrics::InboundStreamOutcome as O;
            self.record_inbound_outcome(match reason {
                inbound_budget::EvictionReason::Idle => O::EvictedIdle,
                inbound_budget::EvictionReason::Age => O::EvictedAge,
                inbound_budget::EvictionReason::BelowRate => O::EvictedBelowRate,
            });
            evicted.push(*reason);
        }
        if !evicted.is_empty() {
            tracing::info!(
                peer_addr = %self.remote_conn.remote_addr,
                evicted = evicted.len(),
                reasons = ?evicted,
                "Evicted stale inbound streams"
            );
        }
        // Gone QUIC charges too (see `inbound_budget::Releaser::Udp`).
        let held_past_age = {
            let mut budget = self.inbound_budget.lock();
            budget.release_gone(inbound_budget::Releaser::Udp);
            budget.take_complete_past_age(now_nanos)
        };
        for _ in 0..held_past_age {
            self.record_inbound_outcome(
                super::metrics::InboundStreamOutcome::CompleteChargePastAge,
            );
        }
        self.flush_refusal_log(now_nanos);
    }

    /// Report refusals still suppressed by the warning rate limit once the
    /// interval has passed, even if no further refusal arrives to carry them.
    fn flush_refusal_log(&mut self, now_nanos: u64) {
        let interval_nanos = REFUSAL_WARN_INTERVAL.as_nanos() as u64;
        let due = self
            .refusal_log
            .last_warn_nanos
            .is_some_and(|last| now_nanos.saturating_sub(last) >= interval_nanos);
        if due && self.refusal_log.suppressed > 0 {
            tracing::warn!(
                peer_addr = %self.remote_conn.remote_addr,
                refusals_since_last_warning = self.refusal_log.suppressed,
                "Refused further inbound streams"
            );
            self.refusal_log.last_warn_nanos = Some(now_nanos);
            self.refusal_log.suppressed = 0;
        }
    }

    /// Record this connection's inbound concurrency estimate (telemetry
    /// only; see `inbound_concurrency`) on a short message's arrival
    /// (`short`) or a new inbound stream's admission. Never on a later
    /// fragment of a stream. `queued_nanos` is when the listener queued the
    /// packet ([`InboundPacket`]), not when this task got to it: a burst
    /// that waited in the channel is counted as arriving together, not
    /// spread over the time it took to drain. The window uses the
    /// connection's published smoothed RTT (data-ACK or keep-alive,
    /// whichever is newer), read without taking the sent tracker's lock.
    fn sample_inbound_concurrency(&mut self, short: bool, queued_nanos: u64) {
        let now_nanos = queued_nanos;
        let srtt = self.remote_conn.rolling_rtt_stats.srtt();
        // The budget's count is peer-wide: it includes a QUIC path's streams
        // once the budget is shared. Packets still waiting in the channel
        // would hold their QUIC slots unread. The count also includes ACK-only packets and fragments of
        // streams already counted, so it errs high.
        let outstanding = self
            .inbound_budget
            .stream_count()
            .saturating_add(self.remote_conn.inbound_packet_recv.len());
        let estimate = if short {
            self.inbound_concurrency
                .on_short_message(now_nanos, srtt, outstanding)
        } else {
            self.inbound_concurrency
                .on_stream_admitted(now_nanos, srtt, outstanding)
        };
        self.inbound_concurrency_metrics
            .record_inbound_concurrency(&mut self.inbound_concurrency_peak, estimate);
        #[cfg(test)]
        {
            let counts = &mut self.telemetry_test_counts;
            counts.inbound_concurrency_samples += 1;
            counts.inbound_concurrency_max = counts.inbound_concurrency_max.max(estimate);
        }
    }

    /// `queued_nanos` is when the listener queued the packet carrying
    /// `payload` (see [`InboundPacket`]), used only by telemetry.
    async fn process_inbound(
        &mut self,
        payload: SymmetricMessagePayload,
        queued_nanos: u64,
    ) -> Result<Option<Vec<u8>>> {
        use SymmetricMessagePayload::*;
        match payload {
            ShortMessage { payload } => {
                let bytes = payload.to_vec();
                // Record this message's hash so that if the same metadata arrives
                // embedded in a stream fragment, it will be suppressed as a duplicate.
                // We always dispatch ShortMessages — dedup only suppresses the
                // redundant embedded-metadata copy, never the ShortMessage itself.
                self.dispatch
                    .dispatched_msg_hashes
                    .put(inbound_dispatch::InboundDispatch::msg_hash(&bytes), ());
                self.sample_inbound_concurrency(true, queued_nanos);
                self.note_udp_data("a short");
                Ok(Some(bytes))
            }
            AckConnection { result: Err(cause) } => {
                Err(TransportError::ConnectionEstablishmentFailure { cause })
            }
            // QUIC upgrade control (#5940). Reached once per packet id inside
            // the dedup window; a retransmission arriving after its id left
            // the window (past `RETAIN_TIME`, or evicted at the
            // `ReceivedPacketTracker` cap) is processed again. That is safe:
            // `pending_decline` is rate-limited by `decline_gate`, and with
            // QUIC on the upgrade machine ignores a repeated message. The
            // repeat is counted again by `record_upgrade_control_received`.
            // That counter is checked by
            // `upgrade_control_with_quic_off_is_counted_and_only_an_offer_is_answered`
            // through the delta of its never-reset twin. This arm never
            // closes the connection: the UDP session carries on whatever the
            // message says.
            Upgrade(control) => {
                super::TRANSPORT_METRICS.record_upgrade_control_received();
                #[cfg(any(test, feature = "testing"))]
                if let Some(trace) = &self.upgrade_trace {
                    trace.record(
                        self.remote_conn.remote_addr,
                        0,
                        format!("received {control:?}"),
                    );
                }
                #[cfg(test)]
                {
                    self.telemetry_test_counts.upgrade_controls_ignored += 1;
                }
                // `try_send` to the session's driver, which never waits here.
                if let Some(quic_path) = &self.quic_path {
                    quic_path.on_upgrade(control);
                    return Ok(None);
                }
                // QUIC is off here, so an Offer can only be refused. A reply to
                // a received Offer needs no version gate. Accept and Decline
                // answer offers this node never made. The reply is sent at the
                // top of `recv`'s loop: this Offer is already in the dedup
                // window, so a send cancelled here would lose it for good.
                match control {
                    UpgradeControl::Offer { attempt, .. } => {
                        if self.decline_gate.admit(self.time_source.now_nanos()) {
                            self.pending_decline = Some(attempt);
                        }
                    }
                    UpgradeControl::Accept { .. } | UpgradeControl::Decline { .. } => {}
                }
                Ok(None)
            }
            // A duplicate success ack on an ESTABLISHED connection, in either
            // encoding (#5161): the remote did not see our completion ack, so
            // re-send it. The reply is deliberately the legacy `ack_ok` in both
            // cases — this side is the joiner, the remote already learned our
            // version from our intro packet, and answering a V2 ack with a V2
            // ack would tell it nothing it does not have.
            AckConnection { result: Ok(_) } | AckConnectionV2 { .. } => {
                // Answer at most ONCE per connection (#5795 review). Our reply
                // is itself an `AckConnection { Ok }`, so two peers that both
                // answered every one would bounce acks forever. Before #5795
                // the dedup window stopped that by accident (every connection
                // ack has id 0, so the second one was dropped as a duplicate);
                // connection acks are no longer recorded for dedup, so the
                // limit is explicit. An earlier-release remote's tracked
                // handshake ack is still acked by receipt on every arrival
                // (`receipt_policy`).
                if self.answered_connection_ack {
                    return Ok(None);
                }
                self.answered_connection_ack = true;
                let packet = SymmetricMessage::ack_ok(
                    &self.remote_conn.outbound_symmetric_key,
                    self.remote_conn.inbound_symmetric_key_bytes,
                    self.remote_conn.remote_addr,
                )?;
                if let Err(e) = self
                    .remote_conn
                    .socket
                    .send_to(packet.data(), self.remote_conn.remote_addr)
                    .await
                {
                    tracing::warn!(
                        peer_addr = %self.remote_conn.remote_addr,
                        error = %e,
                        "AckOk send failed, peer will retransmit if needed"
                    );
                }
                Ok(None)
            }
            StreamFragment {
                stream_id,
                total_length_bytes,
                fragment_number,
                payload,
                metadata_bytes,
            } => {
                if fragment_number == 1 {
                    self.note_udp_data("a stream");
                }
                let now_nanos = self.time_source.now_nanos();
                if stream_id.is_caller_named() {
                    let accepted = self.process_operations_fragment(
                        stream_id,
                        total_length_bytes,
                        fragment_number,
                        payload,
                        now_nanos,
                        queued_nanos,
                    );
                    // A refused or dropped fragment carries no metadata worth
                    // dispatching: its stream holds no state to claim.
                    if !accepted {
                        return self.inbound_refusal_result();
                    }
                    // If fragment #1 carries embedded metadata bytes (fix #2757),
                    // dispatch them as if they were a ShortMessage so the operations
                    // layer processes the metadata even if the separate metadata
                    // message was lost over UDP.
                    if let Some(meta) = metadata_bytes {
                        let bytes = meta.to_vec();
                        if self.dispatch.is_duplicate_dispatch(&bytes) {
                            tracing::debug!(
                                peer_addr = %self.remote_conn.remote_addr,
                                stream_id = %stream_id,
                                "Suppressing duplicate embedded metadata (already dispatched via ShortMessage)"
                            );
                        } else {
                            tracing::debug!(
                                peer_addr = %self.remote_conn.remote_addr,
                                stream_id = %stream_id,
                                meta_len = bytes.len(),
                                "Dispatching embedded metadata from fragment #1"
                            );
                            return Ok(Some(bytes));
                        }
                    }
                    return Ok(None);
                }

                // Legacy path: a transport-level stream carrying one
                // serialized `NetMessage`, reassembled by a `recv_stream` task.
                // These streams are never claimed through the orphan registry
                // (only operations streams are), so they take this path alone.
                //
                // Pushing into the task's channel is one of the rare in-tree
                // exceptions to the `.send().await`-in-recv-loop ban from
                // `.claude/rules/channel-safety.md`. The receiver here is
                // the freenet-spawned `recv_stream` reassembly task in
                // `inbound_stream_futures` — it is NOT an external client
                // consumer, and it has no upstream dependency on this
                // recv loop. The cascading-backpressure deadlock pattern
                // the rule prevents (slow external consumer stalls our
                // event loop, which feeds another channel the consumer
                // is waiting on) cannot form here because:
                //   - the consumer is internal and same-runtime, with
                //     bounded per-fragment work (BTreeMap insert + Vec extend),
                //   - blocking is scoped per-connection (each peer has
                //     its own recv loop), so it cannot starve other peers,
                //   - the only effect of transient backpressure is brief
                //     ACK/keepalive delay for THIS peer until `recv_stream`
                //     drains.
                //
                // Switching to `try_send` was attempted in #3961 and reverted
                // on review (Codex P1, skeptical reviewer M2): turning
                // transient executor pressure into `ConnectionClosed` would
                // abort otherwise-healthy large transfers whenever more than
                // 64 fragments back up before `recv_stream` is scheduled.
                if self.inbound_streams.contains_key(&stream_id) {
                    // Cancel-safe hand-off (#5803 review). This packet is
                    // already in the dedup window, so if `recv()` were
                    // cancelled while this send waits for channel space the
                    // fragment would be lost for good (its retransmission is
                    // dropped as a duplicate). Park it on `self` first; a
                    // cancelled send leaves it parked and the next `recv()`
                    // iteration finishes delivering it.
                    // One slot: the top of the recv loop always finishes a
                    // parked fragment before another packet is processed.
                    debug_assert!(
                        self.stalled_fragment.is_none(),
                        "a parked fragment must be delivered before the next one"
                    );
                    // Not progress by itself: the fragment may be a replay.
                    // The sweep counts progress from the bytes the task
                    // reports holding (see `InboundStreamBudget::take_expired`).
                    self.stalled_fragment = Some((stream_id, fragment_number, payload));
                    self.deliver_stalled_fragment().await?;
                    tracing::trace!(
                        peer_addr = %self.remote_conn.remote_addr,
                        stream_id = %stream_id,
                        fragment_number,
                        "Fragment pushed to existing stream"
                    );
                    return Ok(None);
                }
                // Locked from the check to the charge (see
                // `admit_inbound_stream_locked`).
                let shared_budget = self.inbound_budget.clone();
                let mut budget = shared_budget.lock();
                if budget.contains(InboundKey::Udp(stream_id)) {
                    drop(budget);
                    // Its reassembly state was evicted and is still winding
                    // down; do not start it again.
                    tracing::debug!(
                        peer_addr = %self.remote_conn.remote_addr,
                        stream_id = %stream_id,
                        fragment_number,
                        "Dropping fragment of an evicted inbound stream"
                    );
                    return Ok(None);
                }
                if let Err(rejection) =
                    self.admit_inbound_stream_locked(&mut budget, stream_id, total_length_bytes)
                {
                    drop(budget);
                    self.note_refused_stream(stream_id, total_length_bytes, rejection, now_nanos);
                    return self.inbound_refusal_result();
                }
                tracing::trace!(
                    peer_addr = %self.remote_conn.remote_addr,
                    stream_id = %stream_id,
                    fragment_number,
                    "New stream"
                );
                // The token carries the bytes received and the stream's
                // state. The task holds it while it (and the `InboundStream` it
                // owns) runs, and returns it with its output, so the charge is
                // held until `recv()` has taken that output.
                let token = inbound_budget::LegacyStreamToken::new();
                let mut stream = inbound_stream::InboundStream::new(total_length_bytes)
                    .with_token(Arc::clone(&token));
                if let Some(msg) = stream.push_fragment(fragment_number, payload) {
                    drop(budget);
                    tracing::trace!(
                        peer_addr = %self.remote_conn.remote_addr,
                        stream_id = %stream_id,
                        fragment_number,
                        "Stream finished"
                    );
                    self.dispatch.completed_inbound_streams.put(stream_id, ());
                    // Whole on arrival and never charged: on QUIC it would
                    // hold its stream about as long as a short message.
                    self.sample_inbound_concurrency(true, queued_nanos);
                    return Ok(Some(msg));
                }
                budget.charge(
                    InboundKey::Udp(stream_id),
                    total_length_bytes,
                    now_nanos,
                    inbound_stream_age_limit(total_length_bytes),
                    inbound_budget::Liveness::Task(Arc::downgrade(&token)),
                );
                drop(budget);
                self.sample_inbound_concurrency(false, queued_nanos);
                let (sender, receiver) = mpsc::channel(64);
                self.inbound_streams.insert(stream_id, sender);
                self.legacy_tokens.insert(stream_id, Arc::clone(&token));
                self.inbound_stream_futures
                    .push(GlobalExecutor::spawn(async move {
                        let result = inbound_stream::recv_stream(stream_id, receiver, stream).await;
                        (result, token)
                    }));
                Ok(None)
            }
            NoOp => Ok(None),
            // Ping and Pong are handled earlier in recv() before process_inbound is called
            Ping { .. } | Pong { .. } => Ok(None),
        }
    }

    /// Deliver the legacy stream fragment parked in `stalled_fragment`, if
    /// any. Cancel-safe: the fragment stays parked until the send completes.
    async fn deliver_stalled_fragment(&mut self) -> Result<()> {
        let Some((stream_id, fragment_number, payload)) = self.stalled_fragment.as_ref() else {
            return Ok(());
        };
        let Some(sender) = self.inbound_streams.get(stream_id) else {
            // The stream finished or was dropped meanwhile; nothing to feed.
            self.stalled_fragment = None;
            return Ok(());
        };
        sender
            .send((*fragment_number, payload.clone()))
            .await
            .map_err(|_| TransportError::ConnectionClosed(self.remote_conn.remote_addr))?;
        self.stalled_fragment = None;
        Ok(())
    }

    /// Current node-wide per-connection bandwidth share and whether a live
    /// dashboard update has cleared any startup per-connection `bandwidth_limit`.
    fn current_bandwidth_state(&self) -> (Option<usize>, bool) {
        let global = self
            .remote_conn
            .global_bandwidth
            .as_ref()
            .and_then(|global| global.effective_per_connection_rate());
        let cleared = self
            .remote_conn
            .global_bandwidth
            .as_ref()
            .is_some_and(|global| global.is_per_connection_limit_cleared());
        (global, cleared)
    }

    /// Sync the token bucket pacing rate with the congestion controller and
    /// configured bandwidth limits, subject to the `[50 ms, 500 ms]`
    /// RTT-adaptive throttle.
    ///
    /// If the throttle window has not yet elapsed, arms the one-shot
    /// `rate_update` deadline for the end of the window so the pending change
    /// is still applied without polling continuously while idle.
    fn maybe_update_pacing_rate(&mut self) {
        Self::maybe_update_pacing_rate_fields(
            &self.remote_conn,
            &self.time_source,
            &mut self.last_rate_update_nanos,
            &mut self.last_applied_bandwidth_state,
            &mut self.recv_timers.rate_update,
        );
    }

    fn maybe_update_pacing_rate_fields(
        remote_conn: &RemoteConnection<S, T>,
        time_source: &T,
        last_rate_update_nanos: &mut Option<u64>,
        last_applied_bandwidth_state: &mut (Option<usize>, bool),
        rate_update: &mut DeadlineSleep<T>,
    ) {
        let now_nanos = time_source.now_nanos();

        // Use congestion controller's base delay for rate calculation.
        // Fallback to min_rtt only if base_delay is not yet established.
        let base_delay = remote_conn.congestion_controller.base_delay();
        let rtt = if base_delay.is_zero() {
            remote_conn.sent_tracker.lock().min_rtt()
        } else {
            base_delay
        };

        let min_interval_nanos = rtt
            .clamp(Duration::from_millis(50), Duration::from_millis(500))
            .as_nanos() as u64;

        if let Some(last_update_nanos) = *last_rate_update_nanos {
            let next_allowed = last_update_nanos.saturating_add(min_interval_nanos);
            if now_nanos < next_allowed {
                rate_update.arm_no_later_than(next_allowed);
                return;
            }
        }

        let cc_rate = remote_conn.congestion_controller.current_rate(rtt);
        let cwnd = remote_conn.congestion_controller.current_cwnd();
        let queuing_delay = remote_conn.congestion_controller.queuing_delay();

        let global_limit = remote_conn
            .global_bandwidth
            .as_ref()
            .and_then(|global| global.effective_per_connection_rate());
        // Read `per_connection_limit_cleared` once (after `global_limit`) so
        // `per_conn_limit` and `*last_applied_bandwidth_state` observe the
        // exact same state; a split read could apply the stale legacy limit
        // while recording `per_conn_cleared = true`.
        let per_conn_cleared = remote_conn
            .global_bandwidth
            .as_ref()
            .is_some_and(|global| global.is_per_connection_limit_cleared());
        let per_conn_limit = if per_conn_cleared {
            None
        } else {
            remote_conn.bandwidth_limit
        };
        let new_rate = paced_rate(cc_rate, global_limit, per_conn_limit);

        let since_last_update_ms = last_rate_update_nanos
            .map(|last| Duration::from_nanos(now_nanos.saturating_sub(last)).as_millis())
            .unwrap_or(0);

        remote_conn.token_bucket.set_rate(new_rate);
        remote_conn.token_bucket.set_capacity(
            (new_rate / 10).max(crate::transport::connection_handler::MIN_BUCKET_CAPACITY_BYTES),
        );
        *last_rate_update_nanos = Some(now_nanos);
        *last_applied_bandwidth_state = (global_limit, per_conn_cleared);
        rate_update.disarm();

        tracing::debug!(
            peer_addr = %remote_conn.remote_addr,
            // Rate control
            new_rate_bytes_per_sec = new_rate,
            new_rate_mbps = (new_rate as f64) / 1_000_000.0,
            cc_rate_mbps = (cc_rate as f64) / 1_000_000.0,
            global_limit_mbps = global_limit.map(|r| (r as f64) / 1_000_000.0),
            bandwidth_limit = ?per_conn_limit,
            // Congestion controller state
            cwnd_bytes = cwnd,
            cwnd_packets = cwnd / MAX_DATA_SIZE,
            // Delay measurements
            base_delay_ms = base_delay.as_millis(),
            rtt_ms = rtt.as_millis(),
            queuing_delay_ms = queuing_delay.as_millis(),
            // Derived metrics
            since_last_update_ms = since_last_update_ms,
            "Congestion control metrics (RTT-adaptive rate update)"
        );
    }

    /// Drain every pending receipt into ack-only NoOps right now.
    ///
    /// A transient send failure is logged and swallowed (the drained receipts
    /// are recovered by the remote's retransmission and our duplicate re-ack,
    /// see `noop`); any other error is returned so `recv` tears down.
    async fn flush_receipts_now(&mut self) -> Result<()> {
        let receipts = self.received_tracker.get_receipts();
        self.recv_timers.ack_deadline.disarm();
        if receipts.is_empty() {
            return Ok(());
        }
        match self.noop(receipts).await {
            Ok(()) => Ok(()),
            Err(e) if e.is_transient() => {
                tracing::warn!(
                    peer_addr = %self.remote_conn.remote_addr,
                    "ACK noop send failed; the remote's retransmission will be re-acked"
                );
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    /// Send an ack-only `NoOp` carrying `receipts`, fire-and-forget.
    ///
    /// The packet is deliberately NOT registered with the `SentPacketTracker`
    /// and does NOT touch congestion-control flight size (#5795). Before this,
    /// every ack-only NoOp was tracked, so the remote had to ack it, which it
    /// did with another tracked NoOp, which we then had to ack — an endless
    /// ack-of-ack ping-pong at ~5 pps per direction on every connection, even
    /// fully idle ones.
    ///
    /// Reliability of the receipts we carry does not depend on tracking this
    /// packet: if it is lost, the remote's own TLP/RTO retransmits the
    /// original packet, and `recv` re-acks a duplicate of any packet type the
    /// sender tracks (see `reack_duplicate`). A receipt is therefore never
    /// lost for good, it just arrives one retransmission later — the same
    /// recovery TCP uses for a lost pure ACK.
    ///
    /// Wire-compatible in both directions: the bytes are an ordinary
    /// `NoOp { confirm_receipt }`. An old remote acks it as before (we ignore
    /// a receipt for an untracked packet); whether WE ack the remote's NoOps
    /// is decided separately, by `ack_remote_noops`.
    async fn noop(&mut self, receipts: Vec<u32>) -> Result<()> {
        #[cfg(test)]
        if self.legacy_wire_behaviour {
            // Pre-#5795: the ack-only NoOp is tracked for retransmission.
            return packet_sending(
                self.remote_conn.remote_addr,
                &self.remote_conn.socket,
                self.remote_conn
                    .last_packet_id
                    .fetch_add(1, std::sync::atomic::Ordering::Release),
                &self.remote_conn.outbound_symmetric_key,
                receipts,
                (),
                &self.remote_conn.sent_tracker,
                50,
                &self.remote_conn.congestion_controller,
                PacketStream::Control,
                &self.remote_conn.last_packet_id,
            )
            .await;
        }
        let result = send_untracked_receipts(
            self.remote_conn.remote_addr,
            &self.remote_conn.socket,
            &self.remote_conn.outbound_symmetric_key,
            &receipts,
            &self.remote_conn.last_packet_id,
        )
        .await;
        #[cfg(test)]
        if result.is_ok() {
            self.telemetry_test_counts.standalone_ack_flushes += 1;
        }
        result
    }

    /// Send a Pong response to a received Ping.
    /// This confirms bidirectional liveness to the remote peer.
    async fn send_pong(&mut self, sequence: u64) -> Result<()> {
        let packet_id = self
            .remote_conn
            .last_packet_id
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);

        let pong_packet = SymmetricMessage::serialize_msg_to_packet_data(
            packet_id,
            SymmetricMessagePayload::Pong { sequence },
            &self.remote_conn.outbound_symmetric_key,
            vec![], // No receipts for pong
        )?
        .prepared_send();

        match self
            .remote_conn
            .socket
            .send_to(&pong_packet, self.remote_conn.remote_addr)
            .await
        {
            Ok(_) => {
                // Phase 1.6 (#4074): Pong bypasses `packet_sending`, so
                // classify it as must-flow here. Observation only.
                super::shadow_demand::record_outbound(
                    super::shadow_demand::OutboundClass::MustFlow,
                    pong_packet.len(),
                );
                #[cfg(test)]
                {
                    self.telemetry_test_counts.pongs_sent += 1;
                }
                tracing::trace!(
                    peer_addr = %self.remote_conn.remote_addr,
                    packet_id,
                    pong_sequence = sequence,
                    "Pong packet sent"
                );
            }
            Err(e) => {
                tracing::warn!(
                    peer_addr = %self.remote_conn.remote_addr,
                    error = %e,
                    pong_sequence = sequence,
                    "Pong send failed, keepalive will handle liveness"
                );
            }
        }

        Ok(())
    }

    /// Send one short message. Never paced by the node-wide egress cap: this
    /// runs inline in the connection's task, which also receives for the
    /// connection, so a wait here would delay its ACK processing (see
    /// `transport::egress_cap`). The socket charges it as unpaced.
    #[inline]
    pub(crate) async fn outbound_short_message(&mut self, data: SerializedMessage) -> Result<()> {
        let receipts = self.received_tracker.get_receipts();
        self.recv_timers.ack_deadline.disarm();
        self.receipts_flush_due = false;
        let packet_id = self
            .remote_conn
            .last_packet_id
            .fetch_add(1, std::sync::atomic::Ordering::Release);
        // Use actual data length plus overhead estimate. Flight size is charged
        // inside `packet_sending` only after `socket.send_to` succeeds (issue #5852).
        let packet_size = data.len() + 40; // ShortMessage header overhead
        packet_sending(
            self.remote_conn.remote_addr,
            &self.remote_conn.socket,
            packet_id,
            &self.remote_conn.outbound_symmetric_key,
            receipts,
            symmetric_message::ShortMessage(data.into()),
            &self.remote_conn.sent_tracker,
            packet_size,
            &self.remote_conn.congestion_controller,
            PacketStream::Control,
            &self.remote_conn.last_packet_id,
        )
        .await?;
        Ok(())
    }

    /// A message past one packet. On a path it is a Short, and only on UDP a
    /// stream of its own, so the id is taken here for the UDP form either way.
    /// Returns how it was carried: only the UDP stream reports its fate on
    /// `completion_tx`; the path drops it.
    async fn outbound_stream(
        &mut self,
        data: SerializedMessage,
        completion_tx: Option<tokio::sync::oneshot::Sender<super::StreamSendOutcome>>,
    ) -> super::ObservedSend {
        if self.current_bandwidth_state() != self.last_applied_bandwidth_state {
            self.maybe_update_pacing_rate();
        }
        let stream_id = StreamId::next_transport_internal();
        let Some(route) = self.quic_data_route() else {
            self.outbound_stream_with_id(stream_id, data.into(), None, completion_tx, None)
                .await;
            return super::ObservedSend::Stream;
        };
        drop(completion_tx);
        let task = GlobalExecutor::spawn(
            quic_send::send_large_short_on_path(
                route,
                stream_id,
                data.into(),
                self.udp_stream_sender(),
            )
            .instrument(span!(tracing::Level::DEBUG, "outbound_stream")),
        );
        self.outbound_stream_futures.push(task);
        super::ObservedSend::Unobserved
    }

    /// What starts a stream on the UDP session.
    fn udp_stream_sender(&self) -> quic_send::UdpStreamSender<S, T> {
        quic_send::UdpStreamSender {
            last_packet_id: self.remote_conn.last_packet_id.clone(),
            socket: self.remote_conn.socket.clone(),
            remote_addr: self.remote_conn.remote_addr,
            outbound_symmetric_key: self.remote_conn.outbound_symmetric_key.clone(),
            sent_tracker: self.remote_conn.sent_tracker.clone(),
            token_bucket: self.remote_conn.token_bucket.clone(),
            congestion_controller: self.remote_conn.congestion_controller.clone(),
            time_source: self.time_source.clone(),
        }
    }

    /// Send stream data with a caller-provided StreamId.
    /// Used by operations-level streaming where the StreamId is communicated
    /// in the metadata message and must match the data stream.
    ///
    /// If `completion_tx` is provided, it will be signaled when the stream
    /// transfer completes, carrying a [`StreamSendOutcome`] that
    /// distinguishes delivery from a drop (#4235). Used by the broadcast queue
    /// to hold a semaphore permit until the actual transfer finishes.
    async fn outbound_stream_with_id(
        &mut self,
        stream_id: StreamId,
        data: bytes::Bytes,
        metadata: Option<bytes::Bytes>,
        completion_tx: Option<tokio::sync::oneshot::Sender<super::StreamSendOutcome>>,
        progress: Option<std::sync::Arc<dyn super::StreamProgressObserver>>,
    ) {
        self.outbound_stream_with_id_observed(
            stream_id,
            data,
            metadata,
            completion_tx,
            progress,
            None,
        )
        .await;
    }

    /// Spawn an outbound stream transfer with an optional transport-level
    /// delivery callback invoked only upon acknowledged completion.
    async fn outbound_stream_with_id_observed(
        &mut self,
        stream_id: StreamId,
        data: bytes::Bytes,
        metadata: Option<bytes::Bytes>,
        completion_tx: Option<tokio::sync::oneshot::Sender<super::StreamSendOutcome>>,
        progress: Option<std::sync::Arc<dyn super::StreamProgressObserver>>,
        on_delivered: Option<super::StreamDeliveryCallback>,
    ) {
        if self.current_bandwidth_state() != self.last_applied_bandwidth_state {
            self.maybe_update_pacing_rate();
        }
        let udp = self.udp_stream_sender();
        let allow_zstd =
            crate::transport::wire_compression::version_supports_wire_zstd(self.remote_version());
        let task = match self.quic_data_route() {
            Some(route) => GlobalExecutor::spawn(
                quic_send::send_stream_on_path(
                    route,
                    stream_id,
                    data,
                    metadata,
                    completion_tx,
                    progress,
                    udp,
                    allow_zstd,
                    on_delivered,
                )
                .instrument(span!(tracing::Level::DEBUG, "outbound_stream")),
            ),
            None => GlobalExecutor::spawn(
                async move {
                    let result = udp
                        .send_stream(stream_id, data, metadata, completion_tx, progress)
                        .await;
                    if let (Ok(stats), Some(cb)) = (&result, on_delivered) {
                        cb(stats.bytes_transferred);
                    }
                    result
                }
                .instrument(span!(tracing::Level::DEBUG, "outbound_stream")),
            ),
        };
        self.outbound_stream_futures.push(task);
    }

    #[cfg(test)]
    async fn pipe_stream_to_remote(
        &mut self,
        outbound_stream_id: StreamId,
        inbound_handle: super::IncomingStream,
        metadata: Option<bytes::Bytes>,
        progress: Option<std::sync::Arc<dyn super::StreamProgressObserver>>,
    ) {
        self.pipe_stream_to_remote_observed(
            outbound_stream_id,
            inbound_handle,
            metadata,
            progress,
            None,
        )
        .await;
    }

    /// Pipe an inbound stream to an outbound connection.
    ///
    /// This forwards fragments from `inbound_handle` to the remote peer as they arrive,
    /// without waiting for full reassembly. Used by intermediate nodes for low-latency
    /// stream forwarding. Invokes `on_delivered` only upon acknowledged completion.
    async fn pipe_stream_to_remote_observed(
        &mut self,
        outbound_stream_id: StreamId,
        inbound_handle: super::IncomingStream,
        metadata: Option<bytes::Bytes>,
        progress: Option<std::sync::Arc<dyn super::StreamProgressObserver>>,
        on_delivered: Option<super::StreamDeliveryCallback>,
    ) {
        if self.current_bandwidth_state() != self.last_applied_bandwidth_state {
            self.maybe_update_pacing_rate();
        }
        let udp = self.udp_stream_sender();
        let task = match self.quic_data_route() {
            Some(route) => GlobalExecutor::spawn(
                quic_send::pipe_stream_on_path(
                    route,
                    outbound_stream_id,
                    inbound_handle,
                    metadata,
                    progress,
                    udp,
                    on_delivered,
                )
                .instrument(span!(tracing::Level::DEBUG, "pipe_stream")),
            ),
            None => GlobalExecutor::spawn(
                async move {
                    let result = udp
                        .pipe_stream(outbound_stream_id, inbound_handle, metadata, progress)
                        .await;
                    if let (Ok(stats), Some(cb)) = (&result, on_delivered) {
                        cb(stats.bytes_transferred);
                    }
                    result
                }
                .instrument(span!(tracing::Level::DEBUG, "pipe_stream")),
            ),
        };
        self.outbound_stream_futures.push(task);
    }
}

/// Register a freshly-sent packet with the tracker, tagging it with its owning
/// stream for flight-size accounting (issue #4345).
///
/// `Stream(id)` first sends route to `report_sent_stream_packet_with_size`
/// (which records the tag); `Control` sends route to
/// `report_sent_packet_with_token_and_size` (which preserves any existing tag,
/// so resend re-registration of a stream fragment keeps its stream, and
/// genuinely-new control packets stay `Control`).
fn report_sent_tagged<T: crate::simulation::TimeSource>(
    tracker: &mut SentPacketTracker<T>,
    packet_id: u32,
    payload: Box<[u8]>,
    packet_size: usize,
    delivery_token: Option<DeliveryRateToken>,
    stream: PacketStream,
) {
    match stream {
        PacketStream::Stream(stream_id) => {
            tracker.report_sent_stream_packet_with_size(
                packet_id,
                payload,
                delivery_token,
                stream_id,
                packet_size,
            );
        }
        PacketStream::Control => {
            tracker.report_sent_packet_with_token_and_size(
                packet_id,
                payload,
                delivery_token,
                packet_size,
            );
        }
    }
}

/// Sends one tracked packet on one UDP session from outside the connection's
/// task: an upgrade message, or a short message a QUIC path could not carry.
/// Holds only what a send needs, so what holds it can reach nothing of the
/// session's receive state, its liveness included.
pub(in crate::transport) struct UdpSender<S, T: TimeSource> {
    remote_addr: SocketAddr,
    socket: Arc<S>,
    outbound_symmetric_key: Aes128Gcm,
    sent_tracker: Arc<parking_lot::Mutex<SentPacketTracker<T>>>,
    last_packet_id: Arc<AtomicU32>,
    congestion_controller: Arc<CongestionController<T>>,
}

impl<S: super::Socket, T: TimeSource> UdpSender<S, T> {
    /// Send `control`.
    pub(in crate::transport) async fn send_upgrade(&self, control: UpgradeControl) -> Result<()> {
        /// A small upgrade message, with its packet overhead.
        const PACKET_SIZE: usize = 64;
        self.send_tracked(SymmetricMessagePayload::Upgrade(control), PACKET_SIZE)
            .await
    }

    /// Send a short message of one packet (`fits_one_packet`), as
    /// `outbound_short_message` does.
    async fn send_short(&self, data: SerializedMessage) -> Result<()> {
        let packet_size = data.len() + 40; // ShortMessage header overhead
        self.send_tracked(
            symmetric_message::ShortMessage(data.into()).into(),
            packet_size,
        )
        .await
    }

    /// Send `payload` as one tracked packet. Its receipts go on the receive
    /// path's own packets.
    ///
    /// Cancellation safe: flight size is charged and the packet tracked only
    /// after the socket took it, with no await between, so a send that fails or
    /// is dropped leaves nothing in flight (#4345).
    async fn send_tracked(
        &self,
        payload: SymmetricMessagePayload,
        packet_size: usize,
    ) -> Result<()> {
        let packet_id = self
            .last_packet_id
            .fetch_add(1, std::sync::atomic::Ordering::Release);
        let outbound_class = super::shadow_demand::classify(&payload);
        let packet = SymmetricMessage::serialize_msg_to_packet_data(
            packet_id,
            payload,
            &self.outbound_symmetric_key,
            Vec::new(),
        )?
        .prepared_send();
        self.socket
            .send_to(&packet, self.remote_addr)
            .await
            .map_err(|e| TransportError::send_failed(self.remote_addr, e.kind()))?;
        super::shadow_demand::record_outbound(outbound_class, packet.len());
        let token = self.congestion_controller.on_send_with_token(packet_size);
        report_sent_tagged(
            &mut self.sent_tracker.lock(),
            packet_id,
            packet,
            packet_size,
            token,
            PacketStream::Control,
        );
        Ok(())
    }
}

impl<S: super::Socket, T: TimeSource> super::quic::upgrade::data_route::UdpShorts
    for UdpSender<S, T>
{
    fn send_short(
        &self,
        payload: SerializedMessage,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        Box::pin(UdpSender::send_short(self, payload))
    }
}

/// Send one payload, unpaced by the node-wide egress cap (it is charged at
/// the socket; see `packet_sending_paced`).
#[allow(clippy::too_many_arguments)]
async fn packet_sending<S: super::Socket, T: crate::simulation::TimeSource>(
    remote_addr: SocketAddr,
    socket: &Arc<S>,
    packet_id: u32,
    outbound_sym_key: &Aes128Gcm,
    confirm_receipt: Vec<u32>,
    payload: impl Into<SymmetricMessagePayload>,
    sent_tracker: &parking_lot::Mutex<SentPacketTracker<T>>,
    packet_size: usize,
    congestion_controller: &CongestionController<T>,
    // Owning stream for flight-size accounting (issue #4345). `Stream(id)` for
    // `StreamFragment` sends so an aborted stream's bytes can be released
    // atomically via `SentPacketTracker::drop_stream`; `Control` for everything
    // else (handshake, NoOp, short message).
    stream: PacketStream,
    // Source of fresh packet ids for receipts that do not fit alongside the
    // payload (the connection's `last_packet_id`).
    next_packet_id: &AtomicU32,
) -> Result<()> {
    packet_sending_paced(
        remote_addr,
        socket,
        packet_id,
        outbound_sym_key,
        confirm_receipt,
        payload,
        sent_tracker,
        packet_size,
        congestion_controller,
        stream,
        next_packet_id,
        None,
    )
    .await
}

/// [`packet_sending`] for a payload a pacing point has already waited for.
///
/// `egress_take` is what the pacing point took with `egress_cap::try_take`
/// (`None` when the socket has no cap). The payload's datagram is sent with
/// it, so it is charged once at its real size; receipts that do not fit
/// beside the payload go in separate datagrams that are charged unpaced. If
/// the payload is not sent (serialization fails), dropping the take returns
/// it.
///
/// Cancellation safe and leak-free (#4345, #5852): `on_send_with_token` and
/// `report_sent_tagged` run back-to-back with no `.await` between them, only
/// after `socket.send_to` succeeds. Serialization errors, socket errors, and
/// dropped futures therefore leave nothing charged in flight size and nothing
/// in the tracker; on the split-receipts (`Either::Right`) path, if the payload
/// succeeds and a trailing untracked receipt fails, the payload is charged once
/// and tracked once (so neither leaked nor double-released).
#[allow(clippy::too_many_arguments)]
async fn packet_sending_paced<S: super::Socket, T: crate::simulation::TimeSource>(
    remote_addr: SocketAddr,
    socket: &Arc<S>,
    packet_id: u32,
    outbound_sym_key: &Aes128Gcm,
    confirm_receipt: Vec<u32>,
    payload: impl Into<SymmetricMessagePayload>,
    sent_tracker: &parking_lot::Mutex<SentPacketTracker<T>>,
    packet_size: usize,
    congestion_controller: &CongestionController<T>,
    stream: PacketStream,
    next_packet_id: &AtomicU32,
    egress_take: Option<super::egress_cap::EgressTake<'_>>,
) -> Result<()> {
    let start_time = tokio::time::Instant::now();
    tracing::trace!(
        peer_addr = %remote_addr,
        packet_id,
        "Attempting to send packet"
    );

    // Phase 1.6 shadow telemetry (#4074): classify this outbound payload
    // (must-flow / short / bulk) before it is consumed by serialization,
    // so the must-flow-vs-bulk split can be measured. Converting to the
    // concrete payload here is a no-op for callers that already pass one
    // and a cheap `Into` for the rest; `try_serialize_msg_to_packet_data`
    // still accepts it via `Into<Self>`. Observation only — see
    // `transport/shadow_demand.rs` and `.claude/rules/transport.md`.
    let payload: SymmetricMessagePayload = payload.into();
    let outbound_class = super::shadow_demand::classify(&payload);

    match SymmetricMessage::try_serialize_msg_to_packet_data(
        packet_id,
        payload,
        outbound_sym_key,
        confirm_receipt,
    )? {
        either::Either::Left(packet) => {
            let on_wire_packet_size = packet.data().len();
            tracing::trace!(
                peer_addr = %remote_addr,
                packet_id,
                packet_size,
                on_wire_packet_size,
                "Sending single packet"
            );
            let packet_data = packet.prepared_send();
            let sent = match egress_take {
                Some(take) => socket.send_to_paced(&packet_data, remote_addr, take).await,
                None => socket.send_to(&packet_data, remote_addr).await,
            };
            match sent {
                Ok(_) => {
                    let elapsed = start_time.elapsed();
                    tracing::trace!(
                        peer_addr = %remote_addr,
                        packet_id,
                        elapsed_ms = elapsed.as_millis(),
                        "Successfully sent packet"
                    );
                    // Record the classified on-wire bytes once the packet
                    // is actually sent (not on the error path).
                    super::shadow_demand::record_outbound(outbound_class, packet_data.len());
                    let delivery_token = congestion_controller.on_send_with_token(packet_size);
                    report_sent_tagged(
                        &mut sent_tracker.lock(),
                        packet_id,
                        packet_data,
                        packet_size,
                        delivery_token,
                        stream,
                    );
                    Ok(())
                }
                Err(e) => {
                    tracing::warn!(
                        peer_addr = %remote_addr,
                        packet_id,
                        error = %e,
                        "Failed to send packet (transient)"
                    );
                    Err(TransportError::send_failed(remote_addr, e.kind()))
                }
            }
        }
        either::Either::Right((payload, confirm_receipt)) => {
            tracing::trace!(
                peer_addr = %remote_addr,
                packet_id,
                receipts = confirm_receipt.len(),
                "Payload and receipts do not fit one packet; sending receipts separately"
            );
            // The payload goes alone under `packet_id` and is the ONLY packet
            // tracked for it. The receipts that did not fit go in separate,
            // untracked NoOps with FRESH ids (#5795 review). Before, those
            // NoOps reused `packet_id` and were each registered with the
            // tracker, so the last one overwrote the payload's stored bytes:
            // a lost ack then made us retransmit a NoOp instead of the
            // message, which a capable receiver never acks, so the message
            // was retried 12 times and abandoned although it was delivered.
            // Fresh ids also stop an old receiver from deduplicating the
            // payload against a NoOp that arrived first.
            let packet = SymmetricMessage::serialize_msg_to_packet_data(
                packet_id,
                payload,
                outbound_sym_key,
                vec![],
            )?
            .prepared_send();
            match egress_take {
                Some(take) => socket.send_to_paced(&packet, remote_addr, take).await,
                None => socket.send_to(&packet, remote_addr).await,
            }
            .map_err(|e| TransportError::send_failed(remote_addr, e.kind()))?;
            super::shadow_demand::record_outbound(outbound_class, packet.len());
            let delivery_token = congestion_controller.on_send_with_token(packet_size);
            report_sent_tagged(
                &mut sent_tracker.lock(),
                packet_id,
                packet,
                packet_size,
                delivery_token,
                stream,
            );
            send_untracked_receipts(
                remote_addr,
                socket,
                outbound_sym_key,
                &confirm_receipt,
                next_packet_id,
            )
            .await
        }
    }
}

/// Send `receipts` in as many ack-only `NoOp`s as needed, each with a fresh
/// packet id, none tracked for retransmission (see `PeerConnection::noop`).
async fn send_untracked_receipts<S: super::Socket>(
    remote_addr: SocketAddr,
    socket: &Arc<S>,
    outbound_sym_key: &Aes128Gcm,
    receipts: &[u32],
    next_packet_id: &AtomicU32,
) -> Result<()> {
    let max_per_packet = SymmetricMessage::max_num_of_confirm_receipts_of_noop_message().max(1);
    for chunk in receipts.chunks(max_per_packet) {
        let packet_id = next_packet_id.fetch_add(1, std::sync::atomic::Ordering::Release);
        let packet = SymmetricMessage::serialize_msg_to_packet_data(
            packet_id,
            SymmetricMessagePayload::NoOp,
            outbound_sym_key,
            chunk.to_vec(),
        )?
        .prepared_send();
        socket
            .send_to(&packet, remote_addr)
            .await
            .map_err(|e| TransportError::send_failed(remote_addr, e.kind()))?;
        // Phase 1.6 (#4074): ack-only NoOps are must-flow.
        super::shadow_demand::record_outbound(
            super::shadow_demand::OutboundClass::MustFlow,
            packet.len(),
        );
        super::TRANSPORT_METRICS.record_standalone_ack(packet.len() as u64);
    }
    Ok(())
}

/// The [`CloseReason`](super::CloseReason) a connection reports from its two
/// close flags. If both are set, the idle timeout wins, as it did when the
/// node read the flags itself.
pub(crate) fn close_reason_from_flags(
    closed_by_idle_timeout: bool,
    closed_by_stream_refusals: bool,
) -> Option<super::CloseReason> {
    if closed_by_idle_timeout {
        Some(super::CloseReason::IdleTimeout)
    } else if closed_by_stream_refusals {
        Some(super::CloseReason::InboundStreamRefusals)
    } else {
        None
    }
}

// =============================================================================
// PeerConnectionApi implementation for type erasure
// =============================================================================

impl<S: super::Socket> super::PeerConnectionApi for PeerConnection<S> {
    fn remote_addr(&self) -> std::net::SocketAddr {
        self.remote_conn.remote_addr
    }

    fn remote_version(&self) -> Option<(u8, u8, u16)> {
        PeerConnection::remote_version(self)
    }

    fn close_reason(&self) -> Option<super::CloseReason> {
        close_reason_from_flags(self.closed_by_idle_timeout, self.closed_by_stream_refusals)
    }

    // The stamp is advanced by authenticated packets on this UDP session and
    // by frames on its active QUIC path, or a live upgraded connection would look
    // quiet and lose its key to a newer claim
    // (`node::network_bridge::p2p_protoc::identity::HOLD_WINDOW`).
    fn receipt_stamp(&self) -> Option<super::ReceiptStamp> {
        Some(self.receipt_stamp_handle())
    }

    fn send_bytes(
        &mut self,
        data: Vec<u8>,
    ) -> std::pin::Pin<
        Box<dyn futures::Future<Output = Result<(), super::TransportError>> + Send + '_>,
    > {
        Box::pin(async move { self.send_serialized(data).await })
    }

    fn send_bytes_observed(
        &mut self,
        data: Vec<u8>,
        completion_tx: tokio::sync::oneshot::Sender<super::StreamSendOutcome>,
    ) -> std::pin::Pin<
        Box<
            dyn futures::Future<Output = Result<super::ObservedSend, super::TransportError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async move { self.send_serialized_observed(data, completion_tx).await })
    }

    fn recv(
        &mut self,
    ) -> std::pin::Pin<
        Box<dyn futures::Future<Output = Result<Vec<u8>, super::TransportError>> + Send + '_>,
    > {
        Box::pin(async move { PeerConnection::recv(self).await })
    }

    fn set_inbound_stream_registry(
        &mut self,
        registry: std::sync::Arc<dyn super::InboundStreamRegistry>,
    ) {
        PeerConnection::set_inbound_stream_registry(self, registry);
    }

    fn set_peer_identity(&mut self, key: super::TransportPublicKey) {
        PeerConnection::set_peer_identity(self, key);
    }

    fn send_stream_data(
        &mut self,
        stream_id: StreamId,
        data: bytes::Bytes,
        metadata: Option<bytes::Bytes>,
        completion_tx: Option<tokio::sync::oneshot::Sender<super::StreamSendOutcome>>,
        progress: Option<std::sync::Arc<dyn super::StreamProgressObserver>>,
    ) -> std::pin::Pin<
        Box<dyn futures::Future<Output = Result<(), super::TransportError>> + Send + '_>,
    > {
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
        completion_tx: Option<tokio::sync::oneshot::Sender<super::StreamSendOutcome>>,
        progress: Option<std::sync::Arc<dyn super::StreamProgressObserver>>,
        on_delivered: Option<super::StreamDeliveryCallback>,
    ) -> std::pin::Pin<
        Box<dyn futures::Future<Output = Result<(), super::TransportError>> + Send + '_>,
    > {
        Box::pin(async move {
            self.outbound_stream_with_id_observed(
                stream_id,
                data,
                metadata,
                completion_tx,
                progress,
                on_delivered,
            )
            .await;
            Ok(())
        })
    }

    fn pipe_stream_data(
        &mut self,
        outbound_stream_id: StreamId,
        inbound_handle: super::IncomingStream,
        metadata: Option<bytes::Bytes>,
        progress: Option<std::sync::Arc<dyn super::StreamProgressObserver>>,
    ) -> std::pin::Pin<
        Box<dyn futures::Future<Output = Result<(), super::TransportError>> + Send + '_>,
    > {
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
        inbound_handle: super::IncomingStream,
        metadata: Option<bytes::Bytes>,
        progress: Option<std::sync::Arc<dyn super::StreamProgressObserver>>,
        on_delivered: Option<super::StreamDeliveryCallback>,
    ) -> std::pin::Pin<
        Box<dyn futures::Future<Output = Result<(), super::TransportError>> + Send + '_>,
    > {
        Box::pin(async move {
            self.pipe_stream_to_remote_observed(
                outbound_stream_id,
                inbound_handle,
                metadata,
                progress,
                on_delivered,
            )
            .await;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use aes_gcm::KeyInit;
    use futures::TryFutureExt;
    use std::net::Ipv4Addr;

    use super::{
        inbound_stream::{InboundStream, recv_stream},
        outbound_stream::send_stream,
        *,
    };
    use crate::transport::packet_data::MAX_PACKET_SIZE;
    use crate::transport::received_packet_tracker::MAX_PENDING_RECEIPTS;
    use crate::transport::sent_packet_tracker::MAX_CONFIRMATION_DELAY;

    /// Simple test socket that writes to a channel
    struct TestSocket {
        sender: mpsc::Sender<(SocketAddr, Arc<[u8]>)>,
    }

    impl TestSocket {
        fn new(sender: mpsc::Sender<(SocketAddr, Arc<[u8]>)>) -> Self {
            Self { sender }
        }
    }

    impl crate::transport::Socket for TestSocket {
        async fn bind(_addr: SocketAddr) -> std::io::Result<Self> {
            unimplemented!()
        }

        async fn recv_from(&self, _buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
            unimplemented!()
        }

        async fn send_to(&self, buf: &[u8], target: SocketAddr) -> std::io::Result<usize> {
            self.sender
                .send((target, buf.into()))
                .await
                .map_err(|_| std::io::ErrorKind::ConnectionAborted)?;
            Ok(buf.len())
        }

        fn send_to_blocking(&self, buf: &[u8], target: SocketAddr) -> std::io::Result<usize> {
            self.sender
                .blocking_send((target, buf.into()))
                .map_err(|_| std::io::ErrorKind::ConnectionAborted)?;
            Ok(buf.len())
        }
    }

    /// Test socket with configurable send failures for testing transient error resilience.
    struct FailableTestSocket {
        sender: mpsc::Sender<(SocketAddr, Arc<[u8]>)>,
        fail_sends: Arc<std::sync::atomic::AtomicBool>,
    }

    impl FailableTestSocket {
        fn new(
            sender: mpsc::Sender<(SocketAddr, Arc<[u8]>)>,
            fail_sends: Arc<std::sync::atomic::AtomicBool>,
        ) -> Self {
            Self { sender, fail_sends }
        }
    }

    impl crate::transport::Socket for FailableTestSocket {
        async fn bind(_addr: SocketAddr) -> std::io::Result<Self> {
            unimplemented!()
        }

        async fn recv_from(&self, _buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
            unimplemented!()
        }

        async fn send_to(&self, buf: &[u8], target: SocketAddr) -> std::io::Result<usize> {
            if self.fail_sends.load(std::sync::atomic::Ordering::Relaxed) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::NetworkUnreachable,
                    "simulated ENETUNREACH",
                ));
            }
            self.sender
                .send((target, buf.into()))
                .await
                .map_err(|_| std::io::ErrorKind::ConnectionAborted)?;
            Ok(buf.len())
        }

        fn send_to_blocking(&self, buf: &[u8], target: SocketAddr) -> std::io::Result<usize> {
            if self.fail_sends.load(std::sync::atomic::Ordering::Relaxed) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::NetworkUnreachable,
                    "simulated ENETUNREACH",
                ));
            }
            self.sender
                .blocking_send((target, buf.into()))
                .map_err(|_| std::io::ErrorKind::ConnectionAborted)?;
            Ok(buf.len())
        }
    }

    /// Verify that packet_sending returns SendFailed (not ConnectionClosed) on send errors,
    /// and that SendFailed is classified as a transient failure.
    #[test]
    fn send_failure_returns_transient_error() {
        let fail_flag = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let (tx, _rx) = mpsc::channel(16);
        let socket = Arc::new(FailableTestSocket::new(tx, fail_flag));
        let remote_addr: SocketAddr = "127.0.0.1:9999".parse().unwrap();

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async {
            let outbound_key = {
                use aes_gcm::KeyInit;
                Aes128Gcm::new(&[0u8; 16].into())
            };
            let sent_tracker = Arc::new(parking_lot::Mutex::new(
                crate::transport::sent_packet_tracker::tests::mock_sent_packet_tracker(),
            ));
            let congestion_controller =
                crate::transport::congestion_control::CongestionControlConfig::default()
                    .build_with_time_source(crate::simulation::VirtualTime::new());

            let result = packet_sending(
                remote_addr,
                &socket,
                1,
                &outbound_key,
                vec![],
                (),
                &sent_tracker,
                50,
                &congestion_controller,
                PacketStream::Control,
                &AtomicU32::new(1_000_000),
            )
            .await;

            let err = result.expect_err("should fail");
            assert!(err.is_transient(), "expected SendFailed, got: {err:?}");
            assert!(
                !matches!(err, TransportError::ConnectionClosed(_)),
                "should NOT be ConnectionClosed"
            );
            assert_eq!(
                congestion_controller.flightsize(),
                0,
                "failed packet_sending must not charge flightsize"
            );
        });
    }

    /// Regression guard for issue #3318/#3321 at the `packet_sending` layer:
    /// a transient send failure must map to a recoverable, transient error and
    /// must not leave the send path in a poisoned state.
    ///
    /// The production incident saw a brief ENETUNREACH blip tear down all 11
    /// ring connections in under two seconds because every failed
    /// `socket.send_to()` surfaced as `ConnectionClosed`.  This drives the
    /// exact same `packet_sending` path through a transient failure and then
    /// asserts that, once the blip clears, the *same* socket and key send
    /// successfully again.
    ///
    /// Scope note: `packet_sending` is a stateless free function, so this locks
    /// only its error-mapping (blip → transient, not `ConnectionClosed`) and
    /// its statelessness/recoverability — a failed datagram leaves nothing
    /// behind that blocks the next send on the same socket+key. It does NOT
    /// exercise connection teardown: the decision to keep or drop the
    /// connection lives in the callers that consume this error
    /// (`is_transient` dispatch sites), which this free function
    /// does not drive. That residual caller-level gap is the #3321 follow-up.
    #[test]
    fn transient_send_failure_then_recovery_succeeds() {
        let fail_flag = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let (tx, mut rx) = mpsc::channel(16);
        let socket = Arc::new(FailableTestSocket::new(tx, fail_flag.clone()));
        let remote_addr: SocketAddr = "127.0.0.1:9999".parse().unwrap();

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async {
            let outbound_key = {
                use aes_gcm::KeyInit;
                Aes128Gcm::new(&[0u8; 16].into())
            };
            let sent_tracker = Arc::new(parking_lot::Mutex::new(
                crate::transport::sent_packet_tracker::tests::mock_sent_packet_tracker(),
            ));
            let congestion_controller =
                crate::transport::congestion_control::CongestionControlConfig::default()
                    .build_with_time_source(crate::simulation::VirtualTime::new());

            // ---- blip: send fails transiently ----
            let err = packet_sending(
                remote_addr,
                &socket,
                1,
                &outbound_key,
                vec![],
                (),
                &sent_tracker,
                50,
                &congestion_controller,
                PacketStream::Control,
                &AtomicU32::new(1_000_000),
            )
            .await
            .expect_err("send during blip should fail");
            assert!(
                err.is_transient(),
                "blip must surface as a transient failure callers can swallow, got: {err:?}"
            );
            assert!(
                !matches!(err, TransportError::ConnectionClosed(_)),
                "a single failed datagram must NOT report the connection closed — issue #3321"
            );
            assert_eq!(congestion_controller.flightsize(), 0);

            // ---- blip clears: the same socket + key recover ----
            fail_flag.store(false, std::sync::atomic::Ordering::Relaxed);
            packet_sending(
                remote_addr,
                &socket,
                2,
                &outbound_key,
                vec![],
                (),
                &sent_tracker,
                50,
                &congestion_controller,
                PacketStream::Control,
                &AtomicU32::new(1_000_000),
            )
            .await
            .expect("send after the blip clears must succeed on the same connection");
            assert_eq!(congestion_controller.flightsize(), 50);

            let (target, _) = rx.recv().await.expect("recovered packet must be sent");
            assert_eq!(
                target, remote_addr,
                "recovered packet must go to the same peer"
            );
        });
    }

    /// All transient send error kinds observed in production (the ENETUNREACH
    /// family and friends) must classify as transient so the p2p error
    /// handlers swallow them instead of closing the connection.  This locks
    /// the `is_transient` contract the #3321 fix relies on.
    ///
    /// Classification is deliberately kind-agnostic: `is_transient`
    /// matches `SendFailed(..)` on the *variant*, not the inner `ErrorKind`, so
    /// every send error is connection-local regardless of errno. The loop below
    /// therefore pins "every `SendFailed` is transient"; the explicit negative
    /// assertion on a non-`SendFailed` variant pins the *boundary* — a genuine
    /// `ConnectionClosed` must NOT be swallowed as transient — so the test
    /// nails down both sides of the predicate rather than only the true case.
    #[test]
    fn send_failed_kinds_classify_as_transient() {
        use std::io::ErrorKind;
        let remote_addr: SocketAddr = "127.0.0.1:9999".parse().unwrap();
        for kind in [
            ErrorKind::NetworkUnreachable,
            ErrorKind::HostUnreachable,
            ErrorKind::ConnectionReset,
            ErrorKind::WouldBlock,
            ErrorKind::TimedOut,
        ] {
            let err = TransportError::send_failed(remote_addr, kind);
            assert!(
                err.is_transient(),
                "SendFailed({kind:?}) must be transient so the connection survives — issue #3321"
            );
        }

        // Boundary: a real connection-teardown error must NOT be classified as
        // a transient send blip, otherwise the swallow path would mask genuine
        // closures. `ConnectionClosed` and `ChannelClosed` are the canonical
        // non-transient variants.
        assert!(
            !TransportError::ConnectionClosed(remote_addr).is_transient(),
            "ConnectionClosed must NOT be swallowed as a transient send failure — issue #3321"
        );
        assert!(
            !TransportError::ChannelClosed.is_transient(),
            "ChannelClosed must NOT be swallowed as a transient send failure — issue #3321"
        );
    }

    #[test]
    fn packet_sending_tracks_caller_flight_size_for_metadata_stream_fragment() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async {
            let outbound_key = {
                use aes_gcm::KeyInit;
                Aes128Gcm::new(&[0u8; 16].into())
            };
            let sent_tracker = Arc::new(parking_lot::Mutex::new(
                crate::transport::sent_packet_tracker::tests::mock_sent_packet_tracker(),
            ));
            let congestion_controller =
                crate::transport::congestion_control::CongestionControlConfig::default()
                    .build_with_time_source(crate::simulation::VirtualTime::new());
            let remote_addr: SocketAddr = "127.0.0.1:9999".parse().unwrap();
            let ok_flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let (tx, _rx) = mpsc::channel(16);
            let socket = Arc::new(FailableTestSocket::new(tx, ok_flag));
            let stream_id = StreamId::next_transport_internal();
            let packet_size = 128;

            packet_sending(
                remote_addr,
                &socket,
                1,
                &outbound_key,
                vec![],
                SymmetricMessagePayload::StreamFragment {
                    stream_id,
                    total_length_bytes: 200,
                    fragment_number: 1,
                    payload: bytes::Bytes::from(vec![9u8; 80]),
                    metadata_bytes: Some(bytes::Bytes::from(vec![7u8; 32])),
                },
                &sent_tracker,
                packet_size,
                &congestion_controller,
                PacketStream::Stream(stream_id),
                &AtomicU32::new(1_000_000),
            )
            .await
            .expect("metadata-bearing stream fragment send should succeed");

            let released = sent_tracker.lock().drop_stream(stream_id);
            assert_eq!(
                released, packet_size as u64,
                "drop_stream must release the exact flight-size bytes passed by the caller"
            );
        });
    }

    /// Phase 1.6 (#4074): the hot-path instrumentation must feed the
    /// classified byte counters, and only on a successful send. A
    /// `ShortMessage` advances `short`, a `StreamFragment` advances `bulk`,
    /// and a failing send records nothing. The class counters are
    /// process-global and monotonic, so the success assertions are framed
    /// as lower bounds (delta ≥ payload) and the failure assertion as an
    /// upper bound well below the payload size — both robust under
    /// shared-process (`cargo test`) execution where another test might
    /// also touch the same statics.
    #[test]
    fn packet_sending_feeds_classified_counters_on_success_only() {
        use crate::transport::shadow_demand::outbound_counters_snapshot;

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async {
            let outbound_key = {
                use aes_gcm::KeyInit;
                Aes128Gcm::new(&[0u8; 16].into())
            };
            let sent_tracker = Arc::new(parking_lot::Mutex::new(
                crate::transport::sent_packet_tracker::tests::mock_sent_packet_tracker(),
            ));
            let congestion_controller =
                crate::transport::congestion_control::CongestionControlConfig::default()
                    .build_with_time_source(crate::simulation::VirtualTime::new());
            let remote_addr: SocketAddr = "127.0.0.1:9999".parse().unwrap();

            // ---- success: ShortMessage advances `short` ----
            let ok_flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let (tx, _rx) = mpsc::channel(16);
            let socket = Arc::new(FailableTestSocket::new(tx, ok_flag));

            let (_, short_before, bulk_before) = outbound_counters_snapshot();
            packet_sending(
                remote_addr,
                &socket,
                1,
                &outbound_key,
                vec![],
                SymmetricMessagePayload::ShortMessage {
                    payload: bytes::Bytes::from(vec![7u8; 200]),
                },
                &sent_tracker,
                240,
                &congestion_controller,
                PacketStream::Control,
                &AtomicU32::new(1_000_000),
            )
            .await
            .expect("short send should succeed");
            let (_, short_after, _) = outbound_counters_snapshot();
            assert!(
                short_after - short_before >= 200,
                "ShortMessage send must add >= its 200-byte payload to `short` (delta {})",
                short_after - short_before
            );

            // ---- success: StreamFragment advances `bulk` ----
            let frag_stream_id = StreamId::next_transport_internal();
            packet_sending(
                remote_addr,
                &socket,
                2,
                &outbound_key,
                vec![],
                SymmetricMessagePayload::StreamFragment {
                    stream_id: frag_stream_id,
                    total_length_bytes: 300,
                    fragment_number: 0,
                    payload: bytes::Bytes::from(vec![9u8; 300]),
                    metadata_bytes: None,
                },
                &sent_tracker,
                300,
                &congestion_controller,
                PacketStream::Stream(frag_stream_id),
                &AtomicU32::new(1_000_000),
            )
            .await
            .expect("stream fragment send should succeed");
            let (_, _, bulk_after) = outbound_counters_snapshot();
            assert!(
                bulk_after - bulk_before >= 300,
                "StreamFragment send must add >= its 300-byte payload to `bulk` (delta {})",
                bulk_after - bulk_before
            );

            // ---- failure: a failing send records nothing ----
            let fail_flag = Arc::new(std::sync::atomic::AtomicBool::new(true));
            let (tx2, _rx2) = mpsc::channel(16);
            let failing = Arc::new(FailableTestSocket::new(tx2, fail_flag));
            let (_, short_pre_fail, _) = outbound_counters_snapshot();
            let res = packet_sending(
                remote_addr,
                &failing,
                3,
                &outbound_key,
                vec![],
                SymmetricMessagePayload::ShortMessage {
                    payload: bytes::Bytes::from(vec![3u8; 600]),
                },
                &sent_tracker,
                640,
                &congestion_controller,
                PacketStream::Control,
                &AtomicU32::new(1_000_000),
            )
            .await;
            assert!(res.is_err(), "failing socket must return Err");
            let (_, short_post_fail, _) = outbound_counters_snapshot();
            // A wrongly-recorded error path would jump `short` by >= 600;
            // concurrent unit tests only add tiny amounts, so a delta well
            // under 600 proves nothing was recorded on the failure path.
            assert!(
                short_post_fail - short_pre_fail < 600,
                "failing send must not record its 600-byte payload (delta {})",
                short_post_fail - short_pre_fail
            );
        });
    }

    /// Verify that ACK_CHECK_INTERVAL is properly configured relative to MAX_CONFIRMATION_DELAY.
    /// The ACK timer should ensure ACKs are sent within the sender's expected confirmation window.
    #[test]
    fn ack_check_interval_is_within_confirmation_window() {
        // ACK_CHECK_INTERVAL should not exceed MAX_CONFIRMATION_DELAY
        // to ensure receipts are sent within the allowed window
        assert!(
            ACK_CHECK_INTERVAL <= MAX_CONFIRMATION_DELAY,
            "ACK_CHECK_INTERVAL ({:?}) must not exceed MAX_CONFIRMATION_DELAY ({:?})",
            ACK_CHECK_INTERVAL,
            MAX_CONFIRMATION_DELAY
        );
    }

    /// Verify that the ACK timer interval is reasonable (not too fast or too slow).
    #[test]
    fn ack_check_interval_is_reasonable() {
        // Should not be too fast (would cause excessive CPU usage)
        assert!(
            ACK_CHECK_INTERVAL >= Duration::from_millis(10),
            "ACK_CHECK_INTERVAL ({:?}) should be at least 10ms to avoid excessive CPU usage",
            ACK_CHECK_INTERVAL
        );

        // Should not be too slow (would cause unnecessary delays)
        assert!(
            ACK_CHECK_INTERVAL <= Duration::from_millis(100),
            "ACK_CHECK_INTERVAL ({:?}) should be at most 100ms to ensure timely ACK delivery",
            ACK_CHECK_INTERVAL
        );
    }

    /// Test that MAX_PENDING_RECEIPTS is appropriate for typical stream sizes.
    /// A 40KB stream splits into ~28 packets, so buffer should be able to handle
    /// at least one batch before triggering an ACK send.
    #[test]
    fn pending_receipts_buffer_size_documented() {
        // Document the current buffer size - this affects when buffer-full ACKs are sent
        // With MAX_PENDING_RECEIPTS = 20 and typical streams of ~28 packets:
        // - First 20 packets: buffer fills, ACK sent
        // - Remaining 8 packets: rely on timer for ACK delivery
        // The background ACK timer ensures these remaining packets get ACKed within 100ms
        assert_eq!(
            MAX_PENDING_RECEIPTS, 20,
            "MAX_PENDING_RECEIPTS changed - verify ACK timing behavior is still correct"
        );
    }

    #[tokio::test]
    async fn test_inbound_outbound_interaction() -> Result<(), Box<dyn std::error::Error>> {
        const MSG_LEN: usize = 1000;
        let (sender, mut receiver) = mpsc::channel(1);
        let remote_addr = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 8080);
        let mut message = vec![0u8; MSG_LEN];
        crate::config::GlobalRng::fill_bytes(&mut message);
        let mut key = [0u8; 16];
        crate::config::GlobalRng::fill_bytes(&mut key);
        let cipher = Aes128Gcm::new(&key.into());

        // Initialize with VirtualTime for deterministic testing
        // Token bucket has enough capacity (10KB) for 1KB message without sleeping
        let time_source = crate::simulation::VirtualTime::new();
        let sent_tracker = Arc::new(parking_lot::Mutex::new(
            SentPacketTracker::new_with_time_source(time_source.clone()),
        ));
        let congestion_controller =
            crate::transport::congestion_control::CongestionControlConfig::default()
                .with_initial_cwnd(2928)
                .with_min_cwnd(2928)
                .with_max_cwnd(1_000_000_000)
                .build_arc_with_time_source(time_source.clone());
        let token_bucket = Arc::new(TokenBucket::new_with_time_source(
            10_000,
            10_000_000,
            time_source.clone(),
        ));

        let stream_id = StreamId::next_transport_internal();
        // Send a long message using the outbound stream
        let outbound = GlobalExecutor::spawn(send_stream(
            stream_id,
            Arc::new(AtomicU32::new(0)),
            Arc::new(TestSocket::new(sender)),
            remote_addr,
            bytes::Bytes::from(message.clone()),
            cipher.clone(),
            sent_tracker,
            token_bucket,
            congestion_controller,
            time_source,
            None,
            None,
            None,
        ))
        .map_err(|e| e.into());

        let inbound = async {
            // need to take care of decrypting and deserializing the inbound data before collecting into the message
            let (tx, rx) = mpsc::channel(1);
            let stream = InboundStream::new(MSG_LEN as u64);
            let inbound_msg = GlobalExecutor::spawn(recv_stream(stream_id, rx, stream));
            while let Some((_, network_packet)) = receiver.recv().await {
                let decrypted = PacketData::<_, MAX_PACKET_SIZE>::from_buf(&network_packet)
                    .try_decrypt_sym(&cipher)
                    .map_err(|e| e.to_string())?;
                let SymmetricMessage {
                    payload:
                        SymmetricMessagePayload::StreamFragment {
                            fragment_number,
                            payload,
                            ..
                        },
                    ..
                } = SymmetricMessage::deser(decrypted.data()).expect("symmetric message")
                else {
                    return Err("unexpected message".into());
                };
                tx.send((fragment_number, payload)).await?;
            }
            let (_, msg) = inbound_msg
                .await?
                .map_err(|_| anyhow::anyhow!("stream failed"))?;
            Ok::<_, Box<dyn std::error::Error>>(msg)
        };

        let (out_res, inbound_msg) = tokio::try_join!(outbound, inbound)?;
        out_res?;
        assert_eq!(message, inbound_msg);
        Ok(())
    }

    // ------------------------------------------------------------------
    // Multi-fragment byte-identity roundtrip coverage (#5256)
    // ------------------------------------------------------------------
    //
    // `test_inbound_outbound_interaction` above sends 1000 bytes, which is a
    // SINGLE fragment, so nothing in the transport crate exercised
    // fragmentation plus reassembly end to end. That is the path every large
    // contract state travels.
    //
    // The tests below drive the real `send_stream` fragmentation, capture the
    // fragments off the simulated wire, and reassemble them through the real
    // `recv_stream`/`InboundStream`, asserting the received bytes are
    // BYTE-IDENTICAL to what was sent.
    //
    // Byte identity, not length, is the assertion that matters here.
    // Reassembly already completes only on an exact byte count, so a length
    // check proves nothing about a length-preserving mid-payload corruption -
    // which is exactly the failure mode observed on the live network (16
    // contiguous bytes zeroed inside an otherwise byte-identical contract
    // state).
    //
    // SCOPE: `InboundStream` carries large NetMessage sends. It is NOT the
    // reassembler a contract state travels through - operations-level streams
    // bypass it entirely (see `process_inbound`'s
    // `if stream_id.is_caller_named() { return Ok(None) }`) in favour of
    // `LockFreeStreamBuffer`. The equivalent coverage for that buffer is the
    // `streaming_buffer_*` block further down; neither block's result carries
    // over to the other.

    /// Fragment payload capacities, stated as literals rather than re-derived
    /// from the sender's own `MAX_DATA_SIZE - (1 + 8 + meta.len())`. An
    /// expectation computed by the expression under test agrees with that
    /// expression even when it is wrong, so it cannot fail;
    /// `fragment_count_literals_are_computed_for_this_max_data_size` is what
    /// ties these literals to the constants they were computed for.
    const FULL_FRAGMENT_PAYLOAD: usize = 1130;
    /// The metadata length every metadata-carrying test below uses.
    const ROUNDTRIP_METADATA_LEN: usize = 256;
    /// Fragment #1's payload capacity once `ROUNDTRIP_METADATA_LEN` bytes of
    /// metadata, a 1-byte `Option` discriminant and an 8-byte length prefix
    /// have taken their share of `FULL_FRAGMENT_PAYLOAD`.
    const FIRST_FRAGMENT_PAYLOAD_WITH_METADATA: usize = 865;

    /// A multi-fragment stream captured off the simulated wire.
    struct CapturedStream {
        /// `(fragment_number, payload)` in the order the sender emitted them.
        fragments: Vec<(u32, bytes::Bytes)>,
        /// Metadata the sender embedded in fragment #1, if any.
        embedded_metadata: Option<bytes::Bytes>,
        /// `total_length_bytes` as advertised on the wire.
        total_length_bytes: u64,
    }

    /// Runs `payload` through the real outbound fragmentation path and returns
    /// every fragment the sender put on the wire, decrypted and deserialized.
    ///
    /// Uses the in-test `TestSocket` (a channel-backed `Socket` impl) rather
    /// than a real UDP socket, and `VirtualTime` rather than the wall clock.
    async fn capture_stream_fragments(
        payload: &[u8],
        metadata: Option<bytes::Bytes>,
    ) -> CapturedStream {
        let (sender, mut receiver) = mpsc::channel(8);
        let remote_addr = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 8080);
        let mut key = [0u8; 16];
        crate::config::GlobalRng::fill_bytes(&mut key);
        let cipher = Aes128Gcm::new(&key.into());

        let time_source = crate::simulation::VirtualTime::new();
        let sent_tracker = Arc::new(parking_lot::Mutex::new(
            SentPacketTracker::new_with_time_source(time_source.clone()),
        ));

        // Nothing ACKs in this harness, so flightsize only ever grows, and
        // `VirtualTime` does not advance on its own - a token-bucket wait would
        // deadlock the test rather than merely slow it down. Budget the
        // congestion window and the token bucket above the whole transfer so
        // neither can gate a fragment.
        //
        // This budget is a belt, not a guarantee: today's default congestion
        // algorithm is `FixedRate`, which ignores these settings: its window
        // is its own flight-size ceiling (seconds of data at its rate, far
        // above the payloads here), so liveness here is partly accidental. Should the default become BBR or LEDBAT, a
        // shortfall would park the sender forever on a clock that never
        // advances. `CAPTURE_TIMEOUT` below turns that into a named failure
        // instead of a CI run that hangs with no diagnostic.
        let budget = payload.len() + metadata.as_ref().map_or(0, |m| m.len()) + 64 * 1024;
        let congestion_controller =
            crate::transport::congestion_control::CongestionControlConfig::default()
                .with_initial_cwnd(budget)
                .with_min_cwnd(budget)
                .with_max_cwnd(budget)
                .build_arc_with_time_source(time_source.clone());
        let token_bucket = Arc::new(TokenBucket::new_with_time_source(
            budget,
            budget,
            time_source.clone(),
        ));

        let stream_id = StreamId::next_transport_internal();
        let outbound = GlobalExecutor::spawn(send_stream(
            stream_id,
            Arc::new(AtomicU32::new(0)),
            Arc::new(TestSocket::new(sender)),
            remote_addr,
            bytes::Bytes::copy_from_slice(payload),
            cipher.clone(),
            sent_tracker,
            token_bucket,
            congestion_controller,
            time_source,
            metadata,
            None,
            None,
        ));

        let collect = async {
            let mut fragments = Vec::new();
            let mut embedded_metadata: Option<bytes::Bytes> = None;
            let mut total_length_bytes: Option<u64> = None;
            while let Some((_, network_packet)) = receiver.recv().await {
                let decrypted = PacketData::<_, MAX_PACKET_SIZE>::from_buf(&network_packet)
                    .try_decrypt_sym(&cipher)
                    .expect("every emitted fragment must decrypt");
                let SymmetricMessage {
                    payload:
                        SymmetricMessagePayload::StreamFragment {
                            fragment_number,
                            payload,
                            metadata_bytes,
                            total_length_bytes: advertised,
                            ..
                        },
                    ..
                } = SymmetricMessage::deser(decrypted.data()).expect("symmetric message")
                else {
                    panic!("send_stream must only emit StreamFragment packets");
                };
                if let Some(previous) = total_length_bytes {
                    assert_eq!(
                        previous, advertised,
                        "every fragment must advertise the same total_length_bytes"
                    );
                }
                total_length_bytes = Some(advertised);
                if let Some(meta) = metadata_bytes {
                    assert_eq!(fragment_number, 1, "metadata may only ride on fragment #1");
                    assert!(
                        embedded_metadata.replace(meta).is_none(),
                        "metadata must be embedded exactly once"
                    );
                }
                fragments.push((fragment_number, payload));
            }
            CapturedStream {
                fragments,
                embedded_metadata,
                total_length_bytes: total_length_bytes
                    .expect("send_stream must emit at least one fragment"),
            }
        };

        // Wall-clock bound on a virtual-time transfer: reaching it means the
        // sender stopped making progress, not that the machine is slow. Every
        // capture in this module completes in well under a second.
        const CAPTURE_TIMEOUT: Duration = Duration::from_secs(60);
        let (send_result, captured) =
            tokio::time::timeout(CAPTURE_TIMEOUT, async { tokio::join!(outbound, collect) })
                .await
                .expect(
                    "send_stream stalled: it is gated on a cwnd or token-bucket wait that \
                     VirtualTime will never satisfy, so the budget above no longer covers \
                     the transfer",
                );
        send_result
            .expect("send_stream task panicked")
            .expect("send_stream failed");
        captured
    }

    /// Feeds `delivery` through the real `recv_stream`/`InboundStream` path.
    ///
    /// Returns the reassembled payload, or `Err(stream_id)` if reassembly never
    /// completed after every fragment in `delivery` had been offered.
    async fn reassemble(
        total_length_bytes: u64,
        delivery: Vec<(u32, bytes::Bytes)>,
    ) -> std::result::Result<Vec<u8>, StreamId> {
        let (tx, rx) = mpsc::channel(delivery.len().max(1));
        for fragment in delivery {
            tx.send(fragment).await.expect("receiver is alive");
        }
        drop(tx);
        recv_stream(
            StreamId::next_transport_internal(),
            rx,
            InboundStream::new(total_length_bytes),
        )
        .await
        .map(|(_, msg)| msg)
    }

    /// Strict reverse arrival: fragment #1, the one that may carry metadata and
    /// is the only one that can start the contiguous run, lands last.
    fn deliver_reversed(captured: &CapturedStream) -> Vec<(u32, bytes::Bytes)> {
        let mut delivery = captured.fragments.clone();
        delivery.reverse();
        delivery
    }

    /// Every even-numbered fragment, then every odd-numbered one: a maximally
    /// interleaved arrival that keeps a gap open until the final fragment.
    fn deliver_interleaved(captured: &CapturedStream) -> Vec<(u32, bytes::Bytes)> {
        let (odd, even): (Vec<_>, Vec<_>) = captured
            .fragments
            .iter()
            .cloned()
            .partition(|(number, _)| number % 2 == 1);
        even.into_iter().chain(odd).collect()
    }

    /// Every fragment delivered twice, back to back, in send order.
    fn deliver_duplicated(captured: &CapturedStream) -> Vec<(u32, bytes::Bytes)> {
        captured
            .fragments
            .iter()
            .flat_map(|fragment| [fragment.clone(), fragment.clone()])
            .collect()
    }

    /// The adversarial replay pattern: deliver a prefix in order, replay a
    /// fragment the reassembler has ALREADY consumed, then deliver the rest out
    /// of order.
    ///
    /// A reassembler that buffers the replay rather than dropping it wedges its
    /// own drain loop: the stale key sits at the front of the pending map
    /// forever, so no later fragment can drain and the stream never completes.
    fn deliver_replay_then_gap(captured: &CapturedStream) -> Vec<(u32, bytes::Bytes)> {
        assert!(
            captured.fragments.len() >= 4,
            "replay-then-gap needs at least 4 fragments to open a gap behind the replay"
        );
        let mut delivery = captured.fragments[..2].to_vec();
        delivery.push(captured.fragments[0].clone());
        delivery.extend(captured.fragments[2..].iter().rev().cloned());
        delivery
    }

    /// Byte-identity assertion with a compact failure message. A bare
    /// `assert_eq!` on a megabyte payload would dump both copies.
    fn assert_bytes_identical(received: &[u8], sent: &[u8], context: &str) {
        assert_eq!(
            received.len(),
            sent.len(),
            "{context}: reassembled length differs from what was sent"
        );
        if let Some(offset) = received.iter().zip(sent).position(|(a, b)| a != b) {
            let differing = received.iter().zip(sent).filter(|(a, b)| a != b).count();
            panic!(
                "{context}: payload CORRUPTED in transit - first differing byte at offset \
                 {offset} of {}: sent {:#04x}, received {:#04x}; {differing} bytes differ in total",
                sent.len(),
                sent[offset],
                received[offset],
            );
        }
    }

    /// Asserts a `payload_len`-byte payload survives fragmentation and
    /// reassembly byte-identically under every delivery order.
    ///
    /// `expected_fragments` is stated explicitly rather than recomputed from
    /// the sender's own formula: re-deriving it here would make the assertion
    /// self-checking and blind to an off-by-one in that formula.
    /// `fragment_count_literals_are_computed_for_this_max_data_size` pins the
    /// constant these literals were computed against.
    async fn assert_multi_fragment_roundtrip(
        payload_len: usize,
        metadata: Option<bytes::Bytes>,
        expected_fragments: usize,
    ) {
        assert!(
            expected_fragments >= 2,
            "this helper exists to cover MULTI-fragment payloads"
        );

        let mut payload = vec![0u8; payload_len];
        crate::config::GlobalRng::fill_bytes(&mut payload);

        let captured = capture_stream_fragments(&payload, metadata.clone()).await;
        let described = format!(
            "{payload_len} bytes, metadata={}",
            metadata.as_ref().map_or(0, |m| m.len())
        );

        assert_eq!(
            captured.fragments.len(),
            expected_fragments,
            "{described}: unexpected fragment count"
        );
        assert_eq!(
            captured.total_length_bytes, payload_len as u64,
            "{described}: advertised total_length_bytes must match the payload"
        );
        assert_eq!(
            captured.embedded_metadata, metadata,
            "{described}: embedded metadata must round-trip byte-identically"
        );

        // Fragment numbers are 1-indexed, contiguous, and emitted in order.
        assert_eq!(
            captured
                .fragments
                .iter()
                .map(|(number, _)| *number)
                .collect::<Vec<_>>(),
            (1..=expected_fragments as u32).collect::<Vec<_>>(),
            "{described}: fragment numbering must be 1-indexed and contiguous"
        );

        // The sender's own fragmentation must be lossless before reassembly is
        // even in the picture.
        let concatenated: Vec<u8> = captured
            .fragments
            .iter()
            .flat_map(|(_, fragment)| fragment.iter().copied())
            .collect();
        assert_bytes_identical(
            &concatenated,
            &payload,
            &format!("{described}: fragmentation"),
        );

        // Fragment #1 is the asymmetric one: embedded metadata steals room from
        // its payload. Pin that capacity explicitly - an off-by-one in the
        // metadata overhead is invisible to a whole-payload check because the
        // sender's total_packets calculation compensates for it.
        let first_fragment_capacity = match &metadata {
            Some(meta) => {
                assert_eq!(
                    meta.len(),
                    ROUNDTRIP_METADATA_LEN,
                    "FIRST_FRAGMENT_PAYLOAD_WITH_METADATA was computed for this metadata length"
                );
                FIRST_FRAGMENT_PAYLOAD_WITH_METADATA
            }
            None => FULL_FRAGMENT_PAYLOAD,
        };
        assert_eq!(
            captured.fragments[0].1.len(),
            first_fragment_capacity,
            "{described}: fragment #1 must be filled to its metadata-reduced capacity"
        );
        for (number, fragment) in &captured.fragments[1..expected_fragments - 1] {
            assert_eq!(
                fragment.len(),
                FULL_FRAGMENT_PAYLOAD,
                "{described}: interior fragment #{number} must be full"
            );
        }

        let mut orders: Vec<(&str, Vec<(u32, bytes::Bytes)>)> = vec![
            ("in order", captured.fragments.clone()),
            ("reversed", deliver_reversed(&captured)),
            ("interleaved", deliver_interleaved(&captured)),
            ("duplicated", deliver_duplicated(&captured)),
        ];
        if captured.fragments.len() >= 4 {
            orders.push(("replay then gap", deliver_replay_then_gap(&captured)));
        }

        for (order, delivery) in orders {
            let context = format!("{described}, delivered {order}");
            let received = reassemble(captured.total_length_bytes, delivery)
                .await
                .unwrap_or_else(|_| {
                    panic!("{context}: reassembly never completed despite every byte arriving")
                });
            assert_bytes_identical(&received, &payload, &context);
        }
    }

    // ------------------------------------------------------------------
    // The reassembler contract state ACTUALLY uses: LockFreeStreamBuffer
    // ------------------------------------------------------------------
    //
    // `assert_multi_fragment_roundtrip` above exercises `InboundStream`, which
    // is NOT the reassembler a contract state travels through. Operations-level
    // streams (`StreamId::next()` - every GET/PUT/broadcast payload)
    // return from `PeerConnection::process_inbound` BEFORE the legacy
    // `InboundStream` path is reached, and are reassembled instead by
    // `LockFreeStreamBuffer` behind `streaming::StreamHandle`, which
    // `operations/{get,put,update}/op_ctx_task.rs` drain via
    // `StreamHandle::assemble()`.
    //
    // That buffer is a materially different structure - an `AtomicPtr` slot
    // array with CAS insertion, a contiguous frontier, and a separate consumed
    // frontier - so a byte-identity result for one says nothing about the
    // other. These tests run the SAME captured fragments and the SAME delivery
    // orders through it.

    /// Reassembles `delivery` through the operations-stream path:
    /// `StreamHandle::push_fragment` into a `LockFreeStreamBuffer`, drained by
    /// `StreamHandle::assemble()`.
    ///
    /// A rejected fragment is surfaced rather than swallowed: the buffer sizes
    /// its slot array from `total_length_bytes` alone, so a sender that emits
    /// more fragments than the buffer allocated shows up here as
    /// `InvalidFragment` instead of as a silently short assembly.
    async fn reassemble_via_streaming_buffer(
        total_length_bytes: u64,
        delivery: Vec<(u32, bytes::Bytes)>,
    ) -> std::result::Result<Vec<u8>, streaming::StreamError> {
        let handle = streaming::StreamHandle::new(StreamId::next(), total_length_bytes);
        for (number, fragment) in delivery {
            handle.push_fragment(number, fragment)?;
        }
        handle.assemble().await
    }

    /// Asserts a `payload_len`-byte payload survives the real sender's
    /// fragmentation and `LockFreeStreamBuffer` reassembly byte-identically
    /// under every delivery order.
    ///
    /// Deliberately reuses `capture_stream_fragments`, so the bytes offered to
    /// the buffer are the same bytes the sender put on the wire, not a
    /// hand-rolled approximation of them.
    async fn assert_streaming_buffer_roundtrip(
        payload_len: usize,
        metadata: Option<bytes::Bytes>,
        expected_fragments: usize,
    ) {
        assert!(
            expected_fragments >= 2,
            "this helper exists to cover MULTI-fragment payloads"
        );

        let mut payload = vec![0u8; payload_len];
        crate::config::GlobalRng::fill_bytes(&mut payload);

        let captured = capture_stream_fragments(&payload, metadata.clone()).await;
        let described = format!(
            "{payload_len} bytes, metadata={}",
            metadata.as_ref().map_or(0, |m| m.len())
        );
        assert_eq!(
            captured.fragments.len(),
            expected_fragments,
            "{described}: unexpected fragment count"
        );

        let mut orders: Vec<(&str, Vec<(u32, bytes::Bytes)>)> = vec![
            ("in order", captured.fragments.clone()),
            ("reversed", deliver_reversed(&captured)),
            ("interleaved", deliver_interleaved(&captured)),
            ("duplicated", deliver_duplicated(&captured)),
        ];
        if captured.fragments.len() >= 4 {
            orders.push(("replay then gap", deliver_replay_then_gap(&captured)));
        }

        for (order, delivery) in orders {
            let context = format!("{described}, delivered {order}");
            let received = reassemble_via_streaming_buffer(captured.total_length_bytes, delivery)
                .await
                .unwrap_or_else(|e| {
                    panic!("{context}: LockFreeStreamBuffer reassembly failed: {e}")
                });
            assert_bytes_identical(&received, &payload, &context);
        }
    }

    /// The 24,832-byte case against the reassembler contract state really uses.
    #[tokio::test]
    async fn streaming_buffer_roundtrip_is_byte_identical() {
        assert_streaming_buffer_roundtrip(24_832, None, 22).await;
    }

    /// With metadata embedded in fragment #1, the buffer's `+1` overflow slot
    /// is load-bearing: the sender emits one more fragment than
    /// `ceil(total / MAX_DATA_SIZE)`.
    #[tokio::test]
    async fn streaming_buffer_roundtrip_with_metadata_is_byte_identical() {
        let mut metadata = vec![0u8; ROUNDTRIP_METADATA_LEN];
        crate::config::GlobalRng::fill_bytes(&mut metadata);
        assert_streaming_buffer_roundtrip(24_832, Some(bytes::Bytes::from(metadata)), 23).await;
    }

    /// 1 MiB over 928 fragments through the CAS slot array.
    #[tokio::test]
    async fn large_streaming_buffer_roundtrip_is_byte_identical() {
        assert_streaming_buffer_roundtrip(1_048_576, None, 928).await;
    }

    /// Fragment-multiple boundaries, with and without metadata. The
    /// with-metadata triple is where the buffer's slot allocation
    /// (`ceil(total / MAX_DATA_SIZE) + 1`) is exactly consumed, so an
    /// off-by-one there rejects the sender's genuine final fragment.
    #[tokio::test]
    async fn streaming_buffer_size_boundaries_are_byte_identical() {
        assert_streaming_buffer_roundtrip(FULL_FRAGMENT_PAYLOAD * 8, None, 8).await;
        assert_streaming_buffer_roundtrip(FULL_FRAGMENT_PAYLOAD * 8 - 1, None, 8).await;
        assert_streaming_buffer_roundtrip(FULL_FRAGMENT_PAYLOAD * 8 + 1, None, 9).await;

        let mut metadata = vec![0u8; ROUNDTRIP_METADATA_LEN];
        crate::config::GlobalRng::fill_bytes(&mut metadata);
        let metadata = bytes::Bytes::from(metadata);
        let exact = FIRST_FRAGMENT_PAYLOAD_WITH_METADATA + FULL_FRAGMENT_PAYLOAD * 7;

        assert_streaming_buffer_roundtrip(exact, Some(metadata.clone()), 8).await;
        assert_streaming_buffer_roundtrip(exact - 1, Some(metadata.clone()), 8).await;
        assert_streaming_buffer_roundtrip(exact + 1, Some(metadata), 9).await;
    }

    /// The incremental consumer (`stream_with_reclaim`; it has no production
    /// caller today, piped-stream forwarding uses `stream()`) reads through `take()`, which empties the slot. Reading and
    /// inserting interleaved is an ordering `assemble()` never sees, so it gets
    /// its own byte-identity assertion.
    #[tokio::test]
    async fn streaming_buffer_reclaim_consumer_is_byte_identical() {
        let mut payload = vec![0u8; 24_832];
        crate::config::GlobalRng::fill_bytes(&mut payload);
        let captured = capture_stream_fragments(&payload, None).await;

        let handle = streaming::StreamHandle::new(StreamId::next(), 24_832);
        let mut consumer = handle.stream_with_reclaim();
        let mut received = Vec::with_capacity(payload.len());

        // Push one fragment, read one fragment, all the way through: the
        // consumer is always reading a slot the writer touched moments ago.
        for (number, fragment) in &captured.fragments {
            handle
                .push_fragment(*number, fragment.clone())
                .expect("fragment must be accepted");
            let chunk = consumer
                .next()
                .await
                .expect("a fragment was just pushed")
                .expect("stream must not be cancelled");
            received.extend_from_slice(&chunk);
        }

        assert_bytes_identical(&received, &payload, "reclaiming consumer");
    }

    /// `LockFreeStreamBuffer::take()` does not advance `consumed_frontier`, so
    /// a retransmission of a fragment a reclaiming consumer has already read
    /// finds its slot holding the `TAKEN` marker (empty to readers). The claim
    /// fails on the marker, so it is treated as a duplicate and the reclaimed
    /// slot is not refilled.
    ///
    /// This test also pins the question that matters for the #5256 corruption
    /// hunt: the consumer has already advanced past that fragment and never
    /// re-reads it, and `assemble()` concatenates slots strictly in order and
    /// stops at the first empty one, so it can return `None` but cannot return
    /// mis-ordered or holed bytes.
    #[tokio::test]
    async fn streaming_buffer_replay_after_reclaim_does_not_corrupt_bytes() {
        let mut payload = vec![0u8; FULL_FRAGMENT_PAYLOAD * 4];
        crate::config::GlobalRng::fill_bytes(&mut payload);
        let captured = capture_stream_fragments(&payload, None).await;
        assert_eq!(captured.fragments.len(), 4);

        let handle = streaming::StreamHandle::new(StreamId::next(), payload.len() as u64);
        for (number, fragment) in &captured.fragments {
            handle.push_fragment(*number, fragment.clone()).unwrap();
        }

        // A reclaiming consumer takes fragment #1, leaving `TAKEN` in its slot.
        let mut consumer = handle.stream_with_reclaim();
        let first = consumer.next().await.unwrap().unwrap();
        assert_eq!(first, captured.fragments[0].1);

        // A retransmission of that same fragment arrives afterwards. Readers
        // see its slot as empty (`take()` left `consumed_frontier` at 0), but
        // it holds `TAKEN`, so the replay is a duplicate and is not stored.
        let replay = handle.push_fragment(1, captured.fragments[0].1.clone());
        assert!(
            matches!(replay, Ok(false)),
            "a replay below the frontier must not refill the slot: {replay:?}"
        );

        // The consumer never re-reads it: the remaining fragments come back in
        // order and the concatenation is byte-identical.
        let mut received = first.to_vec();
        for _ in 1..captured.fragments.len() {
            let chunk = consumer.next().await.unwrap().unwrap();
            received.extend_from_slice(&chunk);
        }
        assert_bytes_identical(&received, &payload, "replay after reclaim");

        // And a second consumer assembling the same buffer either sees the
        // whole payload or nothing - never a corrupted middle.
        match handle.try_assemble() {
            Some(assembled) => {
                assert_bytes_identical(&assembled, &payload, "assemble after reclaim + replay")
            }
            None => { /* slots emptied by the consumer: a short read, not a wrong one */ }
        }
    }

    /// The `expected_fragments` literals in the tests below were computed for
    /// this fragment payload size. Pin it so a change to the fragment overhead
    /// fails loudly here instead of silently re-scoping that coverage.
    #[test]
    fn fragment_count_literals_are_computed_for_this_max_data_size() {
        assert_eq!(
            MAX_DATA_SIZE, FULL_FRAGMENT_PAYLOAD,
            "MAX_DATA_SIZE changed - recompute the expected fragment counts in the \
             multi-fragment roundtrip tests"
        );
        // Literal-only arithmetic: the metadata overhead is 1 byte of `Option`
        // discriminant plus an 8-byte length prefix. Written out here so the
        // capacity expectations above never have to call the sender's own
        // expression to know what they expect.
        assert_eq!(
            FIRST_FRAGMENT_PAYLOAD_WITH_METADATA + 1 + 8 + ROUNDTRIP_METADATA_LEN,
            FULL_FRAGMENT_PAYLOAD,
            "the metadata-reduced first-fragment capacity literal no longer adds up"
        );
    }

    /// 24,832 bytes is the size of the corrupt contract state observed on the
    /// live network (16 contiguous bytes zeroed inside an otherwise
    /// byte-identical copy). It spans 22 fragments.
    ///
    /// What this rules out is `InboundStream`: sender-side fragmentation,
    /// AES-128-GCM sealing, and ordered `InboundStream` reassembly do not
    /// perforate a payload at this size under any delivery order tested. It
    /// does NOT clear the path that contract state actually takes - operations
    /// streams never reach `InboundStream` - so it is not on its own an answer
    /// to where the observed corruption came from. See
    /// `streaming_buffer_roundtrip_is_byte_identical` for the same payload
    /// through the reassembler contract state does use.
    #[tokio::test]
    async fn multi_fragment_roundtrip_is_byte_identical() {
        assert_multi_fragment_roundtrip(24_832, None, 22).await;
    }

    /// Same payload, but with metadata embedded in fragment #1 (fix #2757).
    /// The first fragment then carries less payload than every other fragment,
    /// and that asymmetry is exactly where an off-by-one would live.
    #[tokio::test]
    async fn multi_fragment_roundtrip_with_metadata_is_byte_identical() {
        let mut metadata = vec![0u8; 256];
        crate::config::GlobalRng::fill_bytes(&mut metadata);
        assert_multi_fragment_roundtrip(24_832, Some(bytes::Bytes::from(metadata)), 23).await;
    }

    /// A payload far larger than any single-fragment case: 1 MiB over 928
    /// fragments. Corruption that only shows up deep into a long stream (a
    /// wrapped counter, an exhausted window, a reused buffer) needs a stream
    /// long enough to reach it.
    #[tokio::test]
    async fn large_multi_fragment_roundtrip_is_byte_identical() {
        assert_multi_fragment_roundtrip(1_048_576, None, 928).await;
    }

    /// Boundary triple with no metadata: exactly N full fragments, one byte
    /// under (still N, last one short), and one byte over (N+1, last one a
    /// single byte).
    #[tokio::test]
    async fn fragment_size_boundaries_are_byte_identical() {
        assert_multi_fragment_roundtrip(FULL_FRAGMENT_PAYLOAD * 8, None, 8).await;
        assert_multi_fragment_roundtrip(FULL_FRAGMENT_PAYLOAD * 8 - 1, None, 8).await;
        assert_multi_fragment_roundtrip(FULL_FRAGMENT_PAYLOAD * 8 + 1, None, 9).await;
    }

    /// The same boundary triple with metadata embedded, where the exact
    /// multiple is `first_fragment_capacity + 7 * MAX_DATA_SIZE` rather than a
    /// multiple of `MAX_DATA_SIZE`. This is the boundary the sender's
    /// `total_packets` calculation gets wrong if the metadata overhead is
    /// mis-stated.
    #[tokio::test]
    async fn metadata_fragment_size_boundaries_are_byte_identical() {
        let mut metadata = vec![0u8; ROUNDTRIP_METADATA_LEN];
        crate::config::GlobalRng::fill_bytes(&mut metadata);
        let metadata = bytes::Bytes::from(metadata);
        let exact = FIRST_FRAGMENT_PAYLOAD_WITH_METADATA + FULL_FRAGMENT_PAYLOAD * 7;

        assert_multi_fragment_roundtrip(exact, Some(metadata.clone()), 8).await;
        assert_multi_fragment_roundtrip(exact - 1, Some(metadata.clone()), 8).await;
        assert_multi_fragment_roundtrip(exact + 1, Some(metadata), 9).await;
    }

    /// Verify that bincode serialization is fast enough to run on async runtime.
    ///
    /// This test documents the assumption behind removing spawn_blocking from send().
    /// Bincode serialization of typical messages should complete in < 1ms, making
    /// spawn_blocking overhead unnecessary and actually harmful (causes thread churn).
    ///
    /// See issue #2310 for details on the thread explosion this caused.
    #[test]
    fn bincode_serialization_is_fast_enough_for_async() {
        use crate::message::{NeighborHostingMessage, NetMessage, NetMessageV1};
        use freenet_stdlib::prelude::ContractInstanceId;
        use std::time::Instant;

        // Helper to time serialization and assert it's fast enough
        fn assert_fast_serialize<T: serde::Serialize>(name: &str, value: &T) {
            let start = Instant::now();
            let serialized = bincode::serialize(value).expect("serialization failed");
            let elapsed = start.elapsed();

            // Serialization should complete in well under 10ms (typically < 1ms)
            // We use 10ms as a generous upper bound to avoid flaky tests on slow CI
            assert!(
                elapsed.as_millis() < 10,
                "{} serialization ({} bytes) took {:?}, expected < 10ms. \
                 If this fails consistently, reconsider whether spawn_blocking is needed.",
                name,
                serialized.len(),
                elapsed
            );
        }

        // Test 1: Simple byte payloads at various sizes (baseline)
        for size in [100, 1000, MAX_DATA_SIZE / 2, MAX_DATA_SIZE] {
            let payload: Vec<u8> = (0..size).map(|i| i as u8).collect();
            assert_fast_serialize(&format!("Vec<u8>[{}]", size), &payload);
        }

        // Test 2: Actual network message types used in production
        // These are the types that go through peer_connection.send()

        // NeighborHosting messages (common during connection setup)
        let cache_msg = NetMessage::V1(NetMessageV1::NeighborHosting {
            message: NeighborHostingMessage::HostingAnnounce {
                added: vec![ContractInstanceId::new([1u8; 32])],
                removed: vec![],
                is_response: false,
            },
        });
        assert_fast_serialize("NeighborHostingMessage", &cache_msg);

        // Large hosting state response (worst case for NeighborHosting)
        let large_cache = NetMessage::V1(NetMessageV1::NeighborHosting {
            message: NeighborHostingMessage::HostingStateResponse {
                contracts: (0..100)
                    .map(|i| ContractInstanceId::new([i as u8; 32]))
                    .collect(),
            },
        });
        assert_fast_serialize("Large HostingStateResponse", &large_cache);
    }

    /// Test that flightsize is properly accounted for retransmitted packets.
    ///
    /// This test verifies the fix for the flightsize leak bug where retransmitted
    /// packet ACKs didn't decrement flightsize because Karn's algorithm skipped
    /// RTT calculation and the code also skipped returning packet_size entirely.
    ///
    /// The fix ensures that when a retransmitted packet is ACKed:
    /// 1. The packet size is returned (so flightsize can be decremented)
    /// 2. But no RTT sample is returned (Karn's algorithm - don't pollute RTT estimates)
    ///
    /// Without the fix, flightsize would leak on every retransmission, eventually
    /// causing flightsize > cwnd, blocking all sends indefinitely.
    #[test]
    fn test_flightsize_accounting_for_retransmitted_packets() {
        use crate::transport::bbr::{BbrConfig, BbrController};
        use crate::transport::sent_packet_tracker::SentPacketTracker;
        use std::sync::Arc;

        // Create BBR controller with realistic values
        // Initial cwnd = ~38KB, min cwnd = 2KB
        let congestion = Arc::new(BbrController::new(BbrConfig {
            initial_cwnd: 38_000,
            min_cwnd: 2_000,
            max_cwnd: 10_000_000,
            ..Default::default()
        }));

        // Create sent packet tracker
        let mut tracker = SentPacketTracker::new();

        // Simulate sending 5 packets of 1424 bytes each
        let packet_size = 1424;
        for packet_id in 0..5u32 {
            let payload: Box<[u8]> = vec![0u8; packet_size].into_boxed_slice();
            tracker.report_sent_packet(packet_id, payload);
            congestion.on_send(packet_size);
        }

        // Verify initial flightsize
        assert_eq!(
            congestion.flightsize(),
            5 * packet_size,
            "Initial flightsize should be 5 * packet_size"
        );

        // Simulate ACK for packets 0, 1, 2 (normal ACKs with RTT samples)
        let (ack_info, _) = tracker.report_received_receipts(&[0, 1, 2]);
        assert_eq!(ack_info.len(), 3, "Should have 3 ACK entries");

        // All 3 should have RTT samples (not retransmitted)
        for (rtt_opt, size, _token) in &ack_info {
            assert!(
                rtt_opt.is_some(),
                "Non-retransmitted packets should have RTT samples"
            );
            assert_eq!(*size, packet_size, "Packet size should match");
        }

        // Apply ACKs to BBR - this should decrement flightsize
        for (rtt_opt, size, _token) in ack_info {
            match rtt_opt {
                Some(rtt) => congestion.on_ack(rtt, size),
                None => congestion.on_ack_without_rtt(size),
            }
        }

        assert_eq!(
            congestion.flightsize(),
            2 * packet_size,
            "Flightsize should be decremented to 2 * packet_size"
        );

        // Now simulate a timeout and retransmission for packet 3
        // Mark it as retransmitted
        tracker.mark_retransmitted(3);

        // Re-register the packet (simulating retransmission)
        // In real code, this happens in check_resend_receipts
        let payload: Box<[u8]> = vec![0u8; packet_size].into_boxed_slice();
        tracker.report_sent_packet(3, payload);

        // Simulate ACK for retransmitted packet 3
        let (ack_info, _) = tracker.report_received_receipts(&[3]);
        assert_eq!(
            ack_info.len(),
            1,
            "Should have 1 ACK entry for retransmitted packet"
        );

        // THIS IS THE KEY TEST: Retransmitted packet should return size but NO RTT
        let (rtt_opt, size, _token) = &ack_info[0];
        assert!(
            rtt_opt.is_none(),
            "Retransmitted packets should NOT have RTT samples (Karn's algorithm)"
        );
        assert_eq!(
            *size, packet_size,
            "Retransmitted packet ACK MUST still return packet size for flightsize decrement"
        );

        // Apply the ACK - should call on_ack_without_rtt, NOT skip the call entirely
        for (rtt_opt, size, _token) in ack_info {
            match rtt_opt {
                Some(rtt) => congestion.on_ack(rtt, size),
                None => congestion.on_ack_without_rtt(size),
            }
        }

        // Verify flightsize was properly decremented
        assert_eq!(
            congestion.flightsize(),
            packet_size,
            "Flightsize should be decremented even for retransmitted packet ACKs"
        );

        // Also ACK the last packet (4) to verify normal flow still works
        let (ack_info, _) = tracker.report_received_receipts(&[4]);
        for (rtt_opt, size, _token) in ack_info {
            match rtt_opt {
                Some(rtt) => congestion.on_ack(rtt, size),
                None => congestion.on_ack_without_rtt(size),
            }
        }

        assert_eq!(
            congestion.flightsize(),
            0,
            "All packets ACKed, flightsize should be 0"
        );
    }

    /// Regression test for issue #4345: flight size must drain when a packet is
    /// retransmitted forever with no ACK — the real production recv-loop path.
    ///
    /// This drives the EXACT production sequence (not a synthetic give-up): for
    /// each fired RTO the recv loop calls `on_timeout()` (cwnd loss response
    /// only — flight size unchanged), successfully re-sends, and re-registers
    /// the packet, because with no ACK arriving the tracker keeps re-queueing
    /// it. Crucially, since `on_timeout()` never touches flight size, it would
    /// stay pinned forever WITHOUT a give-up mechanism. The fix is the
    /// tracker's bounded-retransmit abandonment: after `MAX_PACKET_RETRANSMITS`
    /// it returns `ResendAction::Abandon`, the recv loop calls
    /// `release_flightsize(len)`, and the packet is dropped — so flight size
    /// finally drains.
    ///
    /// This is the integration-level companion to the pure-controller unit
    /// tests (`bbr`/`fixed_rate`
    /// `test_issue_4345_release_flightsize_drains_abandoned_bytes`): it confirms
    /// the END-TO-END path through `SentPacketTracker` actually reaches the
    /// give-up branch in production, which the earlier draft missed (the recv
    /// loop always re-sends on RTO, so only abandonment drains the leak).
    ///
    /// Before this fix, no abandonment existed: a never-ACKed packet was
    /// retransmitted forever, its initial `on_send` bytes pinned flight size at
    /// `cwnd`, and every subsequent stream on the connection aborted with
    /// "cwnd wait timeout".
    #[test]
    fn test_issue_4345_flightsize_drains_via_bounded_retransmit() {
        use crate::simulation::VirtualTime;
        use crate::transport::bbr::{BbrConfig, BbrController};
        use crate::transport::sent_packet_tracker::{ResendAction, SentPacketTracker};
        use std::sync::Arc;

        let time = VirtualTime::new();
        let congestion = Arc::new(BbrController::new_with_time_source(
            BbrConfig {
                initial_cwnd: 60_000,
                min_cwnd: 2_000,
                max_cwnd: 10_000_000,
                ..Default::default()
            },
            time.clone(),
        ));
        let mut tracker = SentPacketTracker::new_with_time_source(time.clone());

        // Send a burst that will never be ACKed (dead reverse-ACK path).
        let packet_size = 1424usize;
        let num_packets = 30u32;
        for packet_id in 0..num_packets {
            let payload: Box<[u8]> = vec![0u8; packet_size].into_boxed_slice();
            tracker.report_sent_packet(packet_id, payload);
            congestion.on_send(packet_size);
        }
        assert_eq!(
            congestion.flightsize(),
            num_packets as usize * packet_size,
            "flightsize should account for the whole in-flight burst"
        );

        // Drive the REAL production recv-loop sequence: each RTO calls
        // on_timeout() (cwnd loss response only — the packet is immediately
        // re-sent and stays in flight, so flight size is UNCHANGED) and
        // re-registers, repeating (no ACK ever arrives). Because every re-send
        // leaves flight size untouched, it would stay pinned forever WITHOUT a
        // give-up. The fix: after MAX_PACKET_RETRANSMITS the tracker returns
        // Abandon, the recv loop calls release_flightsize(len), and flight size
        // finally drains.
        let mut abandoned = 0u32;
        let mut resends = 0u32;
        for _ in 0..20_000 {
            match tracker.get_resend() {
                ResendAction::Resend(id, packet) => {
                    // Production recv-loop Resend arm: cwnd loss response, re-send
                    // (succeeds here), re-register. Flight size unchanged.
                    congestion.on_timeout();
                    tracker.report_sent_packet(id, packet);
                    resends += 1;
                }
                ResendAction::Abandon { payload_len, .. } => {
                    // The give-up that actually drains the leak.
                    congestion.release_flightsize(payload_len);
                    abandoned += 1;
                }
                ResendAction::TlpProbe(_id, _packet) => {
                    // Speculative probe — no flight-size effect.
                }
                ResendAction::Idle | ResendAction::WaitUntil(_) => {
                    if abandoned >= num_packets {
                        break; // every packet abandoned
                    }
                    // Jump past the (backed-off) next deadline and retry.
                    time.advance(std::time::Duration::from_secs(120));
                }
            }
        }

        // Sanity: flight size stayed pinned across the net-zero re-send rounds,
        // i.e. on_timeout alone never released it — only abandonment does.
        assert!(
            resends >= num_packets,
            "issue #4345: expected the production re-send path to run before \
             abandonment (resends={resends}); the test did not exercise the \
             real recv-loop re-send sequence"
        );
        assert_eq!(
            abandoned, num_packets,
            "issue #4345: every never-ACKed packet must eventually be abandoned \
             (abandoned={abandoned}/{num_packets})"
        );
        assert!(
            congestion.flightsize() <= packet_size,
            "issue #4345: flight size did not drain after bounded-retransmit \
             abandonment — got {} bytes ({} packets still in flight). Re-sends \
             alone never release a never-ACKed packet (on_timeout leaves flight \
             size unchanged); the tracker MUST abandon it (ResendAction::Abandon) \
             so the recv loop calls release_flightsize().",
            congestion.flightsize(),
            congestion.flightsize() / packet_size,
        );
    }

    /// Keepalive interval backs off exponentially past the unanswered-ping threshold (#3252).
    #[test]
    fn keepalive_interval_backs_off_for_unanswered_pings() {
        use super::{
            KEEP_ALIVE_INTERVAL, MAX_KEEPALIVE_INTERVAL, MAX_UNANSWERED_PINGS,
            keepalive_interval_for_pending,
        };

        // NAT-keepalive guarantee (#5795): never longer than 15 s.
        assert!(MAX_KEEPALIVE_INTERVAL <= Duration::from_secs(15));

        // At or below threshold: base interval (5s)
        for count in 0..=MAX_UNANSWERED_PINGS {
            assert_eq!(
                keepalive_interval_for_pending(count),
                KEEP_ALIVE_INTERVAL,
                "pending_count={count} should use base interval"
            );
        }

        // Above threshold: exponential backoff, capped at MAX_KEEPALIVE_INTERVAL
        let expected = [
            (1, Duration::from_secs(10)),  // 5s * 2^1
            (2, MAX_KEEPALIVE_INTERVAL),   // 5s * 2^2 = 20s, capped at 15s
            (3, MAX_KEEPALIVE_INTERVAL),   // capped
            (100, MAX_KEEPALIVE_INTERVAL), // far beyond threshold, still capped
        ];
        for (above, interval) in expected {
            assert_eq!(
                keepalive_interval_for_pending(MAX_UNANSWERED_PINGS + above),
                interval,
                "pending_count={} should produce {:?}",
                MAX_UNANSWERED_PINGS + above,
                interval,
            );
        }
    }

    /// Helper to compute msg_hash the same way PeerConnection does.
    fn msg_hash(bytes: &[u8]) -> u64 {
        use std::hash::{Hash, Hasher};
        let mut h = std::collections::hash_map::DefaultHasher::new();
        bytes.hash(&mut h);
        h.finish()
    }

    /// Helper that mirrors PeerConnection::is_duplicate_dispatch using LRU.
    fn is_duplicate_dispatch(cache: &mut lru::LruCache<u64, ()>, bytes: &[u8]) -> bool {
        cache.put(msg_hash(bytes), ()).is_some()
    }

    /// Create a dedup cache with the given capacity.
    fn dedup_cache(cap: usize) -> lru::LruCache<u64, ()> {
        lru::LruCache::new(NonZeroUsize::new(cap).unwrap())
    }

    // Superseded: dedup store replaced with LRU cache in #3418;
    // HashSet.insert() return-value semantics no longer apply.
    // Equivalent behavior now tested by duplicate_embedded_metadata_suppressed.
    #[ignore]
    #[test]
    fn dispatched_short_message_always_recorded() {
        let mut cache = dedup_cache(1000);
        let bytes = b"metadata-payload";
        assert!(
            cache.put(msg_hash(bytes), ()).is_none(),
            "first insert should return None (not present)"
        );
        assert!(
            cache.put(msg_hash(bytes), ()).is_some(),
            "second insert returns Some (was present)"
        );
    }

    #[test]
    fn duplicate_embedded_metadata_suppressed() {
        // Same bytes: first insert is new, second is a duplicate.
        let mut cache = dedup_cache(1000);
        let bytes = b"metadata-payload";
        assert!(
            !is_duplicate_dispatch(&mut cache, bytes),
            "first insert is not a duplicate"
        );
        assert!(
            is_duplicate_dispatch(&mut cache, bytes),
            "second insert is a duplicate"
        );
    }

    #[test]
    fn different_metadata_not_suppressed() {
        // Different metadata bytes must not be treated as duplicates.
        let mut cache = dedup_cache(1000);
        assert!(!is_duplicate_dispatch(&mut cache, b"first-metadata"));
        assert!(!is_duplicate_dispatch(&mut cache, b"different-metadata"));
    }

    #[test]
    fn lru_eviction_preserves_recent_entries() {
        // Regression test for #3317: LRU eviction only removes the oldest entry,
        // unlike the old HashSet cap-and-clear which cleared everything.
        let mut cache = dedup_cache(3);

        // Fill cache to capacity, then insert a 4th to evict the oldest
        for i in 1..=4 {
            cache.put(msg_hash(format!("msg-{i}").as_bytes()), ());
        }

        // Recent entries survive; oldest (msg-1) was evicted
        assert!(cache.contains(&msg_hash(b"msg-4")), "msg-4 should survive");
        assert!(cache.contains(&msg_hash(b"msg-3")), "msg-3 should survive");
        assert!(
            !cache.contains(&msg_hash(b"msg-1")),
            "msg-1 should be evicted"
        );
    }

    /// A duplicate `AckConnectionV2` on an ESTABLISHED connection is answered
    /// with the LEGACY `ack_ok`, and does not disturb the connection (#5161).
    ///
    /// The arm handling it is shared with the legacy duplicate ack, and the
    /// choice to reply in the old encoding is deliberate rather than an
    /// oversight: this side is the joiner, so the remote already learned our
    /// version from our intro packet, and answering V2 with V2 would tell it
    /// nothing it does not have. That reasoning was load-bearing and unpinned
    /// until this test — a reviewer flagged that nothing drove `process_inbound`
    /// with either success ack.
    ///
    /// Sends a `ShortMessage` behind the ack so `recv()` has something to
    /// return: the ack arm yields `Ok(None)` and loops, so a test that sent only
    /// the ack would hang rather than assert.
    #[tokio::test]
    async fn duplicate_v2_ack_on_established_connection_is_answered_with_legacy_ack() {
        use crate::transport::crypto::TransportKeypair;
        use crate::transport::packet_data::PacketData;
        use crate::transport::symmetric_message::SymmetricMessagePayload;
        use crate::util::time_source::SharedMockTimeSource;
        use bytes::Bytes;

        let time_source = SharedMockTimeSource::new();
        let (inbound_tx, inbound_rx) = mpsc::channel(16);
        let remote_addr = SocketAddr::new(Ipv4Addr::new(10, 99, 99, 2).into(), 50002);

        let mut key = [0u8; 16];
        crate::config::GlobalRng::fill_bytes(&mut key);
        let cipher = Aes128Gcm::new(&key.into());
        let keypair = TransportKeypair::new();

        let sent_tracker = Arc::new(parking_lot::Mutex::new(
            SentPacketTracker::new_with_time_source(time_source.clone()),
        ));
        let congestion_controller =
            crate::transport::congestion_control::CongestionControlConfig::default()
                .build_arc_with_time_source(time_source.clone());
        let token_bucket = Arc::new(TokenBucket::new_with_time_source(
            10_000,
            10_000_000,
            time_source.clone(),
        ));
        let (sock_tx, mut sock_rx) = mpsc::channel::<(SocketAddr, Arc<[u8]>)>(16);
        let socket = Arc::new(TestSocket::new(sock_tx));

        let rolling_rtt_stats = crate::transport::rolling_rtt_stats::RollingRttStatsHandle::new(
            remote_addr,
            time_source.clone(),
        );
        let remote_conn = RemoteConnection {
            outbound_symmetric_key: cipher.clone(),
            remote_addr,
            sent_tracker,
            last_packet_id: crate::transport::connection_handler::data_packet_ids(),
            inbound_packet_recv: inbound_rx,
            inbound_symmetric_key: cipher.clone(),
            inbound_symmetric_key_bytes: key,
            my_address: None,
            remote_protoc_version: Some((0, 2, 120)),
            transport_secret_key: keypair.secret,
            congestion_controller,
            token_bucket,
            socket,
            global_bandwidth: None,
            bandwidth_limit: None,
            rolling_rtt_stats,
            _peer_stats: crate::transport::TRANSPORT_METRICS.track_peer(remote_addr),
            time_source,
        };

        // A retransmitted V2 success ack, as an upgraded acceptor would resend
        // if it never saw our completion ack.
        let v2 = SymmetricMessage::ack_ok_with_version(
            &cipher,
            key,
            remote_addr,
            [0xFF, 0, 2, 0, 120, 0, 80, 1],
        )
        .expect("encode v2 ack");
        inbound_tx
            .send(InboundPacket::unstamped(PacketData::<
                crate::transport::packet_data::UnknownEncryption,
            >::from_buf(v2.data())))
            .await
            .expect("send v2 ack");

        // Something for `recv()` to actually return.
        let follow_up = SymmetricMessage::serialize_msg_to_packet_data(
            7,
            SymmetricMessagePayload::ShortMessage {
                payload: Bytes::from_static(b"after-the-ack"),
            },
            &cipher,
            vec![],
        )
        .expect("encode short message");
        inbound_tx
            .send(InboundPacket::unstamped(PacketData::<
                crate::transport::packet_data::UnknownEncryption,
            >::from_buf(
                follow_up.data()
            )))
            .await
            .expect("send short message");

        let mut conn = PeerConnection::new(remote_conn);
        let msg = conn.recv().await.expect("recv");
        assert_eq!(
            msg.as_slice(),
            b"after-the-ack".as_slice(),
            "the V2 ack must be consumed and the connection carry on"
        );

        let (target, sent) = sock_rx.try_recv().expect("a reply must have been sent");
        assert_eq!(target, remote_addr);
        let decrypted =
            PacketData::<crate::transport::packet_data::UnknownEncryption>::from_buf(&sent)
                .try_decrypt_sym(&cipher)
                .expect("reply is encrypted under the shared key");
        let reply = SymmetricMessage::deser(decrypted.data()).expect("reply decodes");
        assert!(
            matches!(
                reply.payload,
                SymmetricMessagePayload::AckConnection { result: Ok(_) }
            ),
            "the reply must be the LEGACY ack — replying V2 here would tell the \
             acceptor nothing it did not already learn from our intro packet, \
             and would be an ungated send of the new encoding. Got: {:?}",
            reply.payload
        );
    }

    /// Regression test for #3369: `last_received_nanos` is a struct field, not a local.
    ///
    /// Before the fix, `last_received_nanos` was a local variable in `recv()`,
    /// initialized to `now()` on each call. When `peer_connection_listener`'s select
    /// picked the outbound branch, `recv()` was cancelled and re-called, resetting the
    /// timeout window indefinitely — the gateway could never detect a dead peer as long
    /// as outbound traffic existed.
    ///
    /// After the fix, `last_received_nanos` is a struct field initialized once in `new()`
    /// and only updated when an actual inbound packet arrives. This test verifies:
    /// 1. The field is initialized to the creation-time timestamp
    /// 2. The field persists and is not reset when time advances (unlike a local that
    ///    would be re-initialized to `now()` on each recv() entry)
    /// 3. Multiple time advances don't affect the stored value
    #[tokio::test]
    async fn last_received_nanos_is_persistent_field() {
        use crate::transport::crypto::TransportKeypair;
        use crate::util::time_source::SharedMockTimeSource;

        let time_source = SharedMockTimeSource::new();
        let (_inbound_tx, inbound_rx) = mpsc::channel(16);
        let remote_addr = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 9999);

        let mut key = [0u8; 16];
        crate::config::GlobalRng::fill_bytes(&mut key);
        let cipher = Aes128Gcm::new(&key.into());

        let keypair = TransportKeypair::new();

        let sent_tracker = Arc::new(parking_lot::Mutex::new(
            SentPacketTracker::new_with_time_source(time_source.clone()),
        ));
        let congestion_controller =
            crate::transport::congestion_control::CongestionControlConfig::default()
                .build_arc_with_time_source(time_source.clone());
        let token_bucket = Arc::new(TokenBucket::new_with_time_source(
            10_000,
            10_000_000,
            time_source.clone(),
        ));

        let socket = Arc::new(TestSocket::new(
            mpsc::channel::<(SocketAddr, Arc<[u8]>)>(16).0,
        ));

        let rolling_rtt_stats = crate::transport::rolling_rtt_stats::RollingRttStatsHandle::new(
            remote_addr,
            time_source.clone(),
        );
        let remote_conn = RemoteConnection {
            outbound_symmetric_key: cipher.clone(),
            remote_addr,
            sent_tracker,
            last_packet_id: crate::transport::connection_handler::data_packet_ids(),
            inbound_packet_recv: inbound_rx,
            inbound_symmetric_key: cipher,
            inbound_symmetric_key_bytes: key,
            my_address: None,
            remote_protoc_version: None,
            transport_secret_key: keypair.secret,
            congestion_controller,
            token_bucket,
            socket,
            global_bandwidth: None,
            bandwidth_limit: None,
            rolling_rtt_stats,
            _peer_stats: crate::transport::TRANSPORT_METRICS.track_peer(remote_addr),
            time_source: time_source.clone(),
        };

        let creation_time = time_source.now_nanos();
        let conn = PeerConnection::new(remote_conn);

        // Field is initialized to creation-time timestamp
        assert_eq!(
            conn.last_received_nanos, creation_time,
            "last_received_nanos should be set to creation time"
        );

        // Advance time and verify the field does NOT change.
        // Before the fix, recv() would reinitialize a local `last_received_nanos = now()`
        // on every call. As a struct field, it stays at the creation-time value until
        // an actual inbound packet updates it.
        for i in 0..5 {
            time_source.advance_time(Duration::from_secs(10));
            let now = time_source.now_nanos();
            assert_ne!(now, creation_time, "time should have advanced");
            assert_eq!(
                conn.last_received_nanos, creation_time,
                "last_received_nanos must not change without inbound packets \
                 (iteration {i}, bug #3369). A local variable in recv() would \
                 return now()={now} instead of the stored creation_time={creation_time}"
            );
        }
    }

    /// Regression test for #3999: an authenticated inbound packet (one that
    /// passes `try_decrypt_sym`) must update both the per-peer entry and the
    /// cumulative receive counter, AND the byte count must equal the
    /// encrypted (wire) packet size, not the decrypted payload size.
    ///
    /// Without an explicit test, a future refactor that drops the
    /// `record_packet_received` call from the post-auth hook in `recv` would
    /// rot the dashboard silently — the spoof regression test only proves
    /// the *absence* of pre-auth counting, not the *presence* of post-auth
    /// counting. This test pins both halves.
    #[tokio::test]
    async fn recv_records_packet_metrics_post_authentication() {
        use crate::transport::crypto::TransportKeypair;
        use crate::transport::packet_data::PacketData;
        use crate::transport::symmetric_message::SymmetricMessagePayload;
        use crate::util::time_source::SharedMockTimeSource;
        use bytes::Bytes;

        let time_source = SharedMockTimeSource::new();
        let (inbound_tx, inbound_rx) = mpsc::channel(16);
        // Use a deterministic, never-otherwise-used port so concurrent tests
        // can't accidentally observe our per-peer entry.
        let remote_addr = SocketAddr::new(Ipv4Addr::new(10, 99, 99, 1).into(), 50001);

        let mut key = [0u8; 16];
        crate::config::GlobalRng::fill_bytes(&mut key);
        let cipher = Aes128Gcm::new(&key.into());
        let keypair = TransportKeypair::new();

        let sent_tracker = Arc::new(parking_lot::Mutex::new(
            SentPacketTracker::new_with_time_source(time_source.clone()),
        ));
        let congestion_controller =
            crate::transport::congestion_control::CongestionControlConfig::default()
                .build_arc_with_time_source(time_source.clone());
        let token_bucket = Arc::new(TokenBucket::new_with_time_source(
            10_000,
            10_000_000,
            time_source.clone(),
        ));
        let socket = Arc::new(TestSocket::new(
            mpsc::channel::<(SocketAddr, Arc<[u8]>)>(16).0,
        ));

        let rolling_rtt_stats = crate::transport::rolling_rtt_stats::RollingRttStatsHandle::new(
            remote_addr,
            time_source.clone(),
        );
        let remote_conn = RemoteConnection {
            outbound_symmetric_key: cipher.clone(),
            remote_addr,
            sent_tracker,
            last_packet_id: crate::transport::connection_handler::data_packet_ids(),
            inbound_packet_recv: inbound_rx,
            inbound_symmetric_key: cipher.clone(),
            inbound_symmetric_key_bytes: key,
            my_address: None,
            remote_protoc_version: None,
            transport_secret_key: keypair.secret,
            congestion_controller,
            token_bucket,
            socket,
            global_bandwidth: None,
            bandwidth_limit: None,
            rolling_rtt_stats,
            _peer_stats: crate::transport::TRANSPORT_METRICS.track_peer(remote_addr),
            time_source,
        };

        // Build an encrypted ShortMessage so `recv` returns immediately
        // after metering. Plaintext payload is 100 bytes; the encrypted
        // wire packet will be larger (nonce + AEAD tag + framing).
        let plaintext: Vec<u8> = (0..100u8).collect();
        let payload = SymmetricMessagePayload::ShortMessage {
            payload: Bytes::from(plaintext.clone()),
        };
        let encrypted = SymmetricMessage::serialize_msg_to_packet_data(1, payload, &cipher, vec![])
            .expect("encrypt");
        let encrypted_bytes = encrypted.data().to_vec();
        let wire_size = encrypted_bytes.len() as u64;
        assert!(
            wire_size > plaintext.len() as u64,
            "encrypted wire size ({wire_size}) must exceed plaintext size ({}) — \
             AEAD tag + nonce + framing always grows the packet",
            plaintext.len()
        );

        // Wrap as the unknown-encryption type the inbound channel actually
        // carries (the listener doesn't know yet whether decryption will
        // succeed).
        let packet = PacketData::<crate::transport::packet_data::UnknownEncryption>::from_buf(
            &encrypted_bytes,
        );
        inbound_tx
            .send(InboundPacket::unstamped(packet))
            .await
            .expect("send");

        let metrics_before_recv = crate::transport::TRANSPORT_METRICS
            .per_peer_snapshot()
            .into_iter()
            .find(|(a, _, _)| *a == remote_addr);
        assert!(
            metrics_before_recv.is_none(),
            "test precondition: no entry for our unique remote_addr"
        );
        let cumulative_before = crate::transport::TRANSPORT_METRICS.cumulative_bytes_received();

        let mut conn = PeerConnection::new(remote_conn);
        let _msg = conn.recv().await.expect("recv");

        // Per-peer entry must reflect the wire (encrypted) size — pinning
        // the byte semantics so a future refactor using
        // `decrypted.data().len()` would silently regress this.
        let entry = crate::transport::TRANSPORT_METRICS
            .per_peer_snapshot()
            .into_iter()
            .find(|(a, _, _)| *a == remote_addr)
            .expect("post-auth recv must create a per-peer entry");
        assert_eq!(
            entry.2, wire_size,
            "per-peer bytes_received must equal the encrypted wire size"
        );

        // Cumulative counter must also have moved by at least wire_size.
        // Other concurrent tests may push it higher.
        let cumulative_after = crate::transport::TRANSPORT_METRICS.cumulative_bytes_received();
        assert!(
            cumulative_after >= cumulative_before + wire_size,
            "cumulative_bytes_received must include this packet (before={cumulative_before}, \
             after={cumulative_after}, wire_size={wire_size})"
        );

        // Cleanup so the singleton doesn't leak our address into other tests.
        crate::transport::TRANSPORT_METRICS.remove_peer(remote_addr);
    }

    /// Regression test for #6304: dropping a UDP `PeerConnection` must remove
    /// its per-peer entry from `TRANSPORT_METRICS`, block late in-flight
    /// updates from recreating it, and let a reconnect to the same address
    /// start fresh.
    #[tokio::test]
    async fn peer_connection_drop_removes_per_peer_stats_and_reconnect_starts_fresh() {
        use crate::transport::crypto::TransportKeypair;
        use crate::util::time_source::SharedMockTimeSource;

        let remote_addr = SocketAddr::new(Ipv4Addr::new(10, 99, 99, 104).into(), 50104);
        let make_conn = || {
            let time_source = SharedMockTimeSource::new();
            let (_inbound_tx, inbound_rx) = mpsc::channel(16);
            let mut key = [0u8; 16];
            crate::config::GlobalRng::fill_bytes(&mut key);
            let cipher = Aes128Gcm::new(&key.into());
            let keypair = TransportKeypair::new();
            let sent_tracker = Arc::new(parking_lot::Mutex::new(
                SentPacketTracker::new_with_time_source(time_source.clone()),
            ));
            let congestion_controller =
                crate::transport::congestion_control::CongestionControlConfig::default()
                    .build_arc_with_time_source(time_source.clone());
            let token_bucket = Arc::new(TokenBucket::new_with_time_source(
                10_000,
                10_000_000,
                time_source.clone(),
            ));
            let socket = Arc::new(TestSocket::new(
                mpsc::channel::<(SocketAddr, Arc<[u8]>)>(16).0,
            ));
            let rolling_rtt_stats = crate::transport::rolling_rtt_stats::RollingRttStatsHandle::new(
                remote_addr,
                time_source.clone(),
            );
            PeerConnection::new(RemoteConnection {
                outbound_symmetric_key: cipher.clone(),
                remote_addr,
                sent_tracker,
                last_packet_id: crate::transport::connection_handler::data_packet_ids(),
                inbound_packet_recv: inbound_rx,
                inbound_symmetric_key: cipher,
                inbound_symmetric_key_bytes: key,
                my_address: None,
                remote_protoc_version: None,
                transport_secret_key: keypair.secret,
                congestion_controller,
                token_bucket,
                socket,
                global_bandwidth: None,
                bandwidth_limit: None,
                rolling_rtt_stats,
                _peer_stats: crate::transport::TRANSPORT_METRICS.track_peer(remote_addr),
                time_source,
            })
        };

        let conn1 = make_conn();
        crate::transport::TRANSPORT_METRICS.record_packet_sent(remote_addr, 250);
        crate::transport::TRANSPORT_METRICS.record_packet_received(remote_addr, 400);
        assert_eq!(
            crate::transport::TRANSPORT_METRICS.peer_bytes(remote_addr),
            Some((250, 400))
        );

        drop(conn1);
        assert_eq!(
            crate::transport::TRANSPORT_METRICS.peer_bytes(remote_addr),
            None,
            "dropping PeerConnection must remove its per-peer stats entry"
        );

        // Late in-flight packet after teardown must not recreate the entry.
        crate::transport::TRANSPORT_METRICS.record_packet_sent(remote_addr, 64);
        assert_eq!(
            crate::transport::TRANSPORT_METRICS.peer_bytes(remote_addr),
            None,
            "in-flight update after teardown must not recreate the removed entry"
        );

        // Reconnect to the same peer starts fresh and records new traffic.
        let conn2 = make_conn();
        assert_eq!(
            crate::transport::TRANSPORT_METRICS.peer_bytes(remote_addr),
            None
        );
        crate::transport::TRANSPORT_METRICS.record_packet_sent(remote_addr, 32);
        assert_eq!(
            crate::transport::TRANSPORT_METRICS.peer_bytes(remote_addr),
            Some((32, 0)),
            "reconnected peer must start fresh with only new bytes"
        );
        drop(conn2);
        assert_eq!(
            crate::transport::TRANSPORT_METRICS.peer_bytes(remote_addr),
            None
        );
    }

    /// The receipt stamp the bridge reads (`receipt_stamp`) advances only on
    /// a packet that authenticates: a packet that fails decryption leaves it
    /// where it was, and an authenticated one moves it to now.
    // Two worker threads: `recv` runs in its own task, and while it has
    // nothing to return it does not yield to the runtime (measured: on a
    // `current_thread` runtime the test's own task never runs again).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn receipt_stamp_advances_only_on_an_authenticated_packet() {
        use crate::transport::crypto::TransportKeypair;
        use crate::transport::packet_data::PacketData;
        use crate::transport::symmetric_message::SymmetricMessagePayload;
        use crate::util::time_source::SharedMockTimeSource;
        use bytes::Bytes;

        let time_source = SharedMockTimeSource::new();
        let (inbound_tx, inbound_rx) = mpsc::channel(16);
        let remote_addr = SocketAddr::new(Ipv4Addr::new(10, 99, 99, 2).into(), 50002);
        let mut key = [0u8; 16];
        crate::config::GlobalRng::fill_bytes(&mut key);
        let cipher = Aes128Gcm::new(&key.into());
        let keypair = TransportKeypair::new();
        let remote_conn = RemoteConnection {
            outbound_symmetric_key: cipher.clone(),
            remote_addr,
            sent_tracker: Arc::new(parking_lot::Mutex::new(
                SentPacketTracker::new_with_time_source(time_source.clone()),
            )),
            last_packet_id: Arc::new(AtomicU32::new(0)),
            inbound_packet_recv: inbound_rx,
            inbound_symmetric_key: cipher.clone(),
            inbound_symmetric_key_bytes: key,
            my_address: None,
            remote_protoc_version: None,
            transport_secret_key: keypair.secret,
            congestion_controller:
                crate::transport::congestion_control::CongestionControlConfig::default()
                    .build_arc_with_time_source(time_source.clone()),
            token_bucket: Arc::new(TokenBucket::new_with_time_source(
                10_000,
                10_000_000,
                time_source.clone(),
            )),
            socket: Arc::new(TestSocket::new(
                mpsc::channel::<(SocketAddr, Arc<[u8]>)>(16).0,
            )),
            global_bandwidth: None,
            bandwidth_limit: None,
            rolling_rtt_stats: crate::transport::rolling_rtt_stats::RollingRttStatsHandle::new(
                remote_addr,
                time_source.clone(),
            ),
            _peer_stats: crate::transport::TRANSPORT_METRICS.track_peer(remote_addr),
            time_source: time_source.clone(),
        };
        let mut conn = PeerConnection::new(remote_conn);
        let stamp = conn.receipt_stamp_handle();
        assert_eq!(stamp.since_last_receipt(), Duration::ZERO);

        // A packet under another key does not authenticate.
        time_source.advance_time(Duration::from_secs(10));
        let mut other_key = [0u8; 16];
        crate::config::GlobalRng::fill_bytes(&mut other_key);
        let other_cipher = Aes128Gcm::new(&other_key.into());
        let undecryptable = SymmetricMessage::serialize_msg_to_packet_data(
            1,
            SymmetricMessagePayload::ShortMessage {
                payload: Bytes::from_static(b"not under the session key"),
            },
            &other_cipher,
            vec![],
        )
        .expect("encrypt");
        inbound_tx
            .send(InboundPacket::unstamped(PacketData::<
                crate::transport::packet_data::UnknownEncryption,
            >::from_buf(
                undecryptable.data()
            )))
            .await
            .expect("send");
        let receiver = tokio::spawn(async move { conn.recv().await.map(|_| ()) });
        // The channel is back to full capacity once `recv` has taken the
        // packet off it; it then fails to decrypt it, drops it and waits for
        // the next one, so it has not returned.
        tokio::time::timeout(Duration::from_secs(10), async {
            while inbound_tx.capacity() < inbound_tx.max_capacity() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("recv takes the packet off the channel");
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            !receiver.is_finished(),
            "premise: the packet was not accepted"
        );
        assert_eq!(
            stamp.since_last_receipt(),
            Duration::from_secs(10),
            "a packet that does not authenticate must not advance the stamp"
        );

        // An authenticated packet moves it to now.
        time_source.advance_time(Duration::from_secs(5));
        let genuine = SymmetricMessage::serialize_msg_to_packet_data(
            2,
            SymmetricMessagePayload::ShortMessage {
                payload: Bytes::from_static(b"under the session key"),
            },
            &cipher,
            vec![],
        )
        .expect("encrypt");
        inbound_tx
            .send(InboundPacket::unstamped(PacketData::<
                crate::transport::packet_data::UnknownEncryption,
            >::from_buf(
                genuine.data()
            )))
            .await
            .expect("send");
        tokio::time::timeout(Duration::from_secs(10), receiver)
            .await
            .expect("recv returns on the authenticated packet")
            .expect("recv task")
            .expect("recv");
        assert_eq!(stamp.since_last_receipt(), Duration::ZERO);
        crate::transport::TRANSPORT_METRICS.remove_peer(remote_addr);
    }

    /// #6143: `send_serialized_observed` reports how a message was carried.
    /// A message that fits one packet is a `Short` and leaves as one packet;
    /// a larger one is a `Stream` whose completion sender reports
    /// `Delivered` once its last fragment has left the socket.
    #[tokio::test]
    async fn observed_send_reports_short_and_stream_and_the_streams_fate() {
        use crate::transport::crypto::TransportKeypair;
        use crate::util::time_source::SharedMockTimeSource;

        let time_source = SharedMockTimeSource::new();
        let (_inbound_tx, inbound_rx) = mpsc::channel(16);
        let remote_addr = SocketAddr::new(Ipv4Addr::new(10, 99, 99, 61).into(), 50061);
        let mut key = [0u8; 16];
        crate::config::GlobalRng::fill_bytes(&mut key);
        let cipher = Aes128Gcm::new(&key.into());
        let keypair = TransportKeypair::new();
        let sent_tracker = Arc::new(parking_lot::Mutex::new(
            SentPacketTracker::new_with_time_source(time_source.clone()),
        ));
        let congestion_controller =
            crate::transport::congestion_control::CongestionControlConfig::default()
                .build_arc_with_time_source(time_source.clone());
        let token_bucket = Arc::new(TokenBucket::new_with_time_source(
            10_000_000,
            10_000_000,
            time_source.clone(),
        ));
        let (sock_tx, mut sock_rx) = mpsc::channel::<(SocketAddr, Arc<[u8]>)>(64);
        let fail_sends = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let socket = Arc::new(FailableTestSocket::new(sock_tx, fail_sends));
        let rolling_rtt_stats = crate::transport::rolling_rtt_stats::RollingRttStatsHandle::new(
            remote_addr,
            time_source.clone(),
        );
        let remote_conn = RemoteConnection {
            outbound_symmetric_key: cipher.clone(),
            remote_addr,
            sent_tracker,
            last_packet_id: crate::transport::connection_handler::data_packet_ids(),
            inbound_packet_recv: inbound_rx,
            inbound_symmetric_key: cipher,
            inbound_symmetric_key_bytes: key,
            my_address: None,
            remote_protoc_version: None,
            transport_secret_key: keypair.secret,
            congestion_controller,
            token_bucket,
            socket,
            global_bandwidth: None,
            bandwidth_limit: None,
            rolling_rtt_stats,
            _peer_stats: crate::transport::TRANSPORT_METRICS.track_peer(remote_addr),
            time_source,
        };
        let mut conn = PeerConnection::new(remote_conn);
        if let Some(handle) = conn.keep_alive_handle.take() {
            handle.abort();
        }

        // One packet.
        let (tx, rx) = tokio::sync::oneshot::channel();
        let short = conn
            .send_serialized_observed(vec![7u8; 100], tx)
            .await
            .expect("short send");
        assert_eq!(short, crate::transport::ObservedSend::Short);
        assert!(rx.await.is_err(), "a short message reports no fate");
        sock_rx
            .recv()
            .await
            .expect("the short message left as one packet");
        assert!(sock_rx.try_recv().is_err(), "exactly one packet");

        // Several packets: a stream, reported delivered once it has left.
        let (tx, rx) = tokio::sync::oneshot::channel();
        let stream = conn
            .send_serialized_observed(vec![9u8; 4 * MAX_DATA_SIZE], tx)
            .await
            .expect("stream send");
        assert_eq!(stream, crate::transport::ObservedSend::Stream);
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(10), rx)
            .await
            .expect("the stream reports its fate")
            .expect("the completion sender is signalled, not dropped");
        assert_eq!(outcome, crate::transport::StreamSendOutcome::Delivered);
        let mut packets = 0;
        while sock_rx.try_recv().is_ok() {
            packets += 1;
        }
        assert!(packets >= 4, "the stream's fragments left: {packets}");
    }

    /// Outbound-`send` burst coverage related to #3321 (Gap 3 of #3367): a
    /// *burst* of consecutive UDP send failures on a live `PeerConnection`'s
    /// public `send` path must each surface as a *transient* error and must NOT
    /// consume/poison the connection object, and once the failures clear the
    /// same connection must send successfully again.
    ///
    /// SCOPE — read this before assuming more than the test proves. This test
    /// exercises the *outbound* entry point only:
    /// `send` -> `outbound_short_message` -> `packet_sending().await?`, which
    /// PROPAGATES the `SendFailed` error to the caller. It pins that this path
    /// classifies a send-failure burst as transient and recovers. It does NOT
    /// execute the #3321 connection-*teardown* decision: that decision lives in
    /// the `recv()` swallow guards (`peer_connection.rs` ~1091/1186/1428, which
    /// `continue` rather than tear down on a transient send error) and in the
    /// `p2p_protoc.rs` listener (~3092-3108). Driving those teardown sites under
    /// a transient send-failure burst is a separate follow-up; this test does
    /// not run them.
    ///
    /// The existing `send_failure_returns_transient_error` /
    /// `transient_send_failure_then_recovery_succeeds` /
    /// `send_failed_kinds_classify_as_transient` tests all drive the STATELESS
    /// `packet_sending` free function — they pin error *classification* on the
    /// free function but never go through a real `PeerConnection`'s `send`. This
    /// test adds that `PeerConnection::send` level of coverage via a
    /// `FailableTestSocket`.
    ///
    /// What the test asserts:
    ///   1. Each failed send returns `Err` classified as transient
    ///      (`is_transient()`, NOT `ConnectionClosed`), and the
    ///      `&mut PeerConnection` is neither consumed nor poisoned — we keep
    ///      calling `send` on the same object across the whole burst.
    ///   2. After flipping the failure flag off, the very same connection sends
    ///      successfully and the packet arrives on the rx side.
    ///
    /// If the transient-error contract regressed so that a send failure mapped
    /// to `ConnectionClosed` (or any non-transient variant), the per-send
    /// classification assertion below would fail before recovery is reached.
    ///
    /// NOTE on the swallow sites: the claim that the `recv()`-loop swallow
    /// guards are not unit-drivable would be overstated. Site ~1091 (the
    /// ACK-receipt `noop` send) IS drivable in principle — the
    /// `recv_records_packet_metrics_post_authentication` test below already
    /// builds a `PeerConnection` and drives `recv()` to completion with a
    /// hand-crafted encrypted inbound packet, which is the same machinery a
    /// recv-loop swallow-guard test would need. The `ack_deadline` arm uses
    /// the one-shot receipt deadline timer, which resolves immediately when
    /// armed under this module's no-op mock clock rather than simulating the
    /// production `ACK_CHECK_INTERVAL` delay. A recv-loop swallow-guard test
    /// for site ~1091 is the natural follow-up to this PR.
    #[tokio::test]
    async fn connection_survives_burst_of_transient_send_failures() {
        use crate::transport::crypto::TransportKeypair;
        use crate::util::time_source::SharedMockTimeSource;

        let time_source = SharedMockTimeSource::new();
        let (_inbound_tx, inbound_rx) = mpsc::channel(16);
        let remote_addr = SocketAddr::new(Ipv4Addr::new(10, 99, 99, 3).into(), 50003);

        let mut key = [0u8; 16];
        crate::config::GlobalRng::fill_bytes(&mut key);
        let cipher = Aes128Gcm::new(&key.into());
        let keypair = TransportKeypair::new();

        let sent_tracker = Arc::new(parking_lot::Mutex::new(
            SentPacketTracker::new_with_time_source(time_source.clone()),
        ));
        let congestion_controller =
            crate::transport::congestion_control::CongestionControlConfig::default()
                .build_arc_with_time_source(time_source.clone());
        let token_bucket = Arc::new(TokenBucket::new_with_time_source(
            10_000,
            10_000_000,
            time_source.clone(),
        ));

        // Drive the connection's outbound path through a socket whose sends we
        // can flip to failing on demand. The rx end lets us prove a post-burst
        // send actually leaves the connection.
        let (sock_tx, mut sock_rx) = mpsc::channel::<(SocketAddr, Arc<[u8]>)>(16);
        let fail_sends = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let socket = Arc::new(FailableTestSocket::new(sock_tx, fail_sends.clone()));

        let rolling_rtt_stats = crate::transport::rolling_rtt_stats::RollingRttStatsHandle::new(
            remote_addr,
            time_source.clone(),
        );
        let remote_conn = RemoteConnection {
            outbound_symmetric_key: cipher.clone(),
            remote_addr,
            sent_tracker,
            last_packet_id: crate::transport::connection_handler::data_packet_ids(),
            inbound_packet_recv: inbound_rx,
            inbound_symmetric_key: cipher,
            inbound_symmetric_key_bytes: key,
            my_address: None,
            remote_protoc_version: None,
            transport_secret_key: keypair.secret,
            congestion_controller,
            token_bucket,
            socket,
            global_bandwidth: None,
            bandwidth_limit: None,
            rolling_rtt_stats,
            _peer_stats: crate::transport::TRANSPORT_METRICS.track_peer(remote_addr),
            time_source,
        };

        let mut conn = PeerConnection::new(remote_conn);
        // This test is about the send path. Stop the keepalive task: with this
        // module's no-op mock sleep it would emit Pings back to back once the
        // socket recovers (since #5795 it no longer exits on a send error) and
        // race the `sock_rx` assertions below.
        if let Some(handle) = conn.keep_alive_handle.take() {
            handle.abort();
        }

        // Burst phase: several consecutive io::Errors hit the same live
        // connection. Each must surface as a transient error and must NOT
        // consume/poison `conn` — we keep reusing the same `&mut conn`.
        const BURST: usize = 5;
        for attempt in 0..BURST {
            let err = conn
                .send(b"payload".to_vec())
                .await
                .expect_err("send must fail while the socket is failing");
            assert!(
                err.is_transient(),
                "burst send #{attempt} must be a transient send failure so the \
                 connection survives (#3321/#3367), got: {err:?}"
            );
            assert!(
                !matches!(err, TransportError::ConnectionClosed(_)),
                "burst send #{attempt} must NOT be ConnectionClosed — the \
                 outbound send path must report a transient failure, not a \
                 closed connection (#3321 classification contract)"
            );
        }
        // Nothing should have reached the wire during the burst.
        assert!(
            sock_rx.try_recv().is_err(),
            "no packet should leave the socket while sends are failing"
        );

        // Recovery phase: stop failing and send once more on the SAME
        // connection object. Success + an actual packet on the rx side proves
        // the outbound path recovered on the same `&mut conn`.
        //
        // The keepalive task was aborted above, so it cannot emit a Ping into
        // the now-succeeding socket.
        fail_sends.store(false, std::sync::atomic::Ordering::Relaxed);
        conn.send(b"payload".to_vec())
            .await
            .expect("send must succeed once the transient failure clears");
        let (target, _bytes) = sock_rx
            .try_recv()
            .expect("the post-burst send must actually leave the connection");
        assert_eq!(
            target, remote_addr,
            "recovered send must be addressed to the connected peer"
        );
    }

    /// Socket that allows a fixed number of `send_to` calls to succeed before
    /// failing subsequent calls with `NetworkUnreachable`. Used to exercise
    /// multi-datagram send paths (`Either::Right` payload + separate receipts)
    /// where the first datagram succeeds and a later one fails.
    struct FailAfterNTestSocket {
        sender: mpsc::Sender<(SocketAddr, Arc<[u8]>)>,
        remaining_ok: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl crate::transport::Socket for FailAfterNTestSocket {
        async fn bind(_addr: SocketAddr) -> std::io::Result<Self> {
            unimplemented!()
        }

        async fn recv_from(&self, _buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
            unimplemented!()
        }

        async fn send_to(&self, buf: &[u8], target: SocketAddr) -> std::io::Result<usize> {
            let allowed = self
                .remaining_ok
                .fetch_update(
                    std::sync::atomic::Ordering::AcqRel,
                    std::sync::atomic::Ordering::Acquire,
                    |n| n.checked_sub(1),
                )
                .is_ok();
            if !allowed {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::NetworkUnreachable,
                    "simulated ENETUNREACH after budget exhausted",
                ));
            }
            self.sender
                .send((target, buf.into()))
                .await
                .map_err(|_| std::io::ErrorKind::ConnectionAborted)?;
            Ok(buf.len())
        }

        fn send_to_blocking(&self, buf: &[u8], target: SocketAddr) -> std::io::Result<usize> {
            let allowed = self
                .remaining_ok
                .fetch_update(
                    std::sync::atomic::Ordering::AcqRel,
                    std::sync::atomic::Ordering::Acquire,
                    |n| n.checked_sub(1),
                )
                .is_ok();
            if !allowed {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::NetworkUnreachable,
                    "simulated ENETUNREACH after budget exhausted",
                ));
            }
            self.sender
                .blocking_send((target, buf.into()))
                .map_err(|_| std::io::ErrorKind::ConnectionAborted)?;
            Ok(buf.len())
        }
    }

    fn build_flightsize_test_conn<S: crate::transport::Socket>(
        socket: Arc<S>,
    ) -> (PeerConnection<S, crate::simulation::VirtualTime>, Aes128Gcm) {
        use crate::simulation::VirtualTime;
        use crate::transport::crypto::TransportKeypair;

        // `VirtualTime` returns `supports_keepalive() == false`, so no
        // keepalive task spawns and tests never race a background Ping.
        let time_source = VirtualTime::new();
        let (_inbound_tx, inbound_rx) = mpsc::channel(16);
        let remote_addr = SocketAddr::new(Ipv4Addr::new(10, 99, 99, 4).into(), 50004);

        let mut key = [0u8; 16];
        crate::config::GlobalRng::fill_bytes(&mut key);
        let cipher = Aes128Gcm::new(&key.into());
        let keypair = TransportKeypair::new();

        let sent_tracker = Arc::new(parking_lot::Mutex::new(
            SentPacketTracker::new_with_time_source(time_source.clone()),
        ));
        let congestion_controller =
            crate::transport::congestion_control::CongestionControlConfig::new(
                crate::transport::congestion_control::CongestionControlAlgorithm::Bbr,
            )
            .build_arc_with_time_source(time_source.clone());
        let token_bucket = Arc::new(TokenBucket::new_with_time_source(
            10_000,
            10_000_000,
            time_source.clone(),
        ));
        let rolling_rtt_stats = crate::transport::rolling_rtt_stats::RollingRttStatsHandle::new(
            remote_addr,
            time_source.clone(),
        );
        let remote_conn = RemoteConnection {
            outbound_symmetric_key: cipher.clone(),
            remote_addr,
            sent_tracker,
            last_packet_id: crate::transport::connection_handler::data_packet_ids(),
            inbound_packet_recv: inbound_rx,
            inbound_symmetric_key: cipher.clone(),
            inbound_symmetric_key_bytes: key,
            my_address: None,
            remote_protoc_version: None,
            transport_secret_key: keypair.secret,
            congestion_controller,
            token_bucket,
            socket,
            global_bandwidth: None,
            bandwidth_limit: None,
            rolling_rtt_stats,
            _peer_stats: crate::transport::TRANSPORT_METRICS.track_peer(remote_addr),
            time_source,
        };
        let conn = PeerConnection::new(remote_conn);
        (conn, cipher)
    }

    /// Regression test for #5852: when `outbound_short_message` fails on
    /// `socket.send_to` (single-packet `Either::Left` path), flight size must
    /// return to its exact prior value (non-zero baseline catches both leaks
    /// and accidental double-releases).
    #[tokio::test]
    async fn outbound_short_message_send_failure_does_not_leak_flightsize() {
        let (sock_tx, mut sock_rx) = mpsc::channel::<(SocketAddr, Arc<[u8]>)>(16);
        let fail_sends = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let socket = Arc::new(FailableTestSocket::new(sock_tx, fail_sends.clone()));
        let (mut conn, _cipher) = build_flightsize_test_conn(socket);

        // Establish a non-zero prior flight size with one successful short message.
        conn.outbound_short_message(vec![1u8; 100])
            .await
            .expect("baseline short send must succeed");
        let _ = sock_rx.try_recv().expect("baseline packet on wire");
        let prior = conn.remote_conn.congestion_controller.flightsize();
        assert_eq!(prior, 140, "baseline short message charges payload + 40B");
        assert_eq!(conn.remote_conn.sent_tracker.lock().pending_len(), 1);

        // Fail a burst of short-message sends: flight size, tracker, and BBR's
        // delivery_sampler (app_limited) must not be mutated.
        conn.remote_conn
            .congestion_controller
            .as_bbr()
            .expect("BBR controller")
            .set_app_limited(true);
        fail_sends.store(true, std::sync::atomic::Ordering::Relaxed);
        for _ in 0..5 {
            let err = conn
                .outbound_short_message(vec![2u8; 200])
                .await
                .expect_err("send must fail while socket is failing");
            assert!(err.is_transient(), "expected SendFailed, got: {err:?}");
            assert_eq!(
                conn.remote_conn.congestion_controller.flightsize(),
                prior,
                "failed outbound_short_message must not leak or underflow flightsize (#5852)"
            );
            assert_eq!(
                conn.remote_conn.sent_tracker.lock().pending_len(),
                1,
                "failed outbound_short_message must not register an unsent packet"
            );
            assert!(
                conn.remote_conn
                    .congestion_controller
                    .bbr_stats()
                    .expect("BBR stats")
                    .is_app_limited,
                "failed outbound_short_message must not call BbrController::on_send"
            );
        }
    }

    /// Regression test for #5852: when `outbound_short_message` fails during
    /// serialization (payload exceeds `MAX_DATA_SIZE`), flight size must stay
    /// at its exact prior value.
    #[tokio::test]
    async fn outbound_short_message_serialization_failure_does_not_leak_flightsize() {
        let (sock_tx, mut sock_rx) = mpsc::channel::<(SocketAddr, Arc<[u8]>)>(16);
        let fail_sends = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let socket = Arc::new(FailableTestSocket::new(sock_tx, fail_sends));
        let (mut conn, _cipher) = build_flightsize_test_conn(socket);

        conn.outbound_short_message(vec![1u8; 100])
            .await
            .expect("baseline short send must succeed");
        let _ = sock_rx.try_recv().expect("baseline packet on wire");
        let prior = conn.remote_conn.congestion_controller.flightsize();
        assert_eq!(prior, 140);

        conn.remote_conn
            .congestion_controller
            .as_bbr()
            .expect("BBR controller")
            .set_app_limited(true);
        let err = conn
            .outbound_short_message(vec![0xAAu8; packet_data::MAX_DATA_SIZE + 1])
            .await
            .expect_err("oversized short message must fail serialization");
        assert!(
            matches!(
                err,
                TransportError::Udp(crate::transport::UdpError(
                    crate::transport::UdpErrorKind::Serialization(_)
                ))
            ),
            "expected Udp(Serialization) error, got: {err:?}"
        );
        assert_eq!(
            conn.remote_conn.congestion_controller.flightsize(),
            prior,
            "serialization failure in outbound_short_message must not leak flightsize (#5852)"
        );
        assert_eq!(conn.remote_conn.sent_tracker.lock().pending_len(), 1);
        assert!(
            conn.remote_conn
                .congestion_controller
                .bbr_stats()
                .expect("BBR stats")
                .is_app_limited,
            "serialization failure must not call BbrController::on_send"
        );
    }

    /// Regression test for #5852 on the `Either::Right` split path (payload +
    /// pending receipts exceed `MAX_DATA_SIZE`): when sending the payload
    /// datagram itself fails, flight size must stay at its exact prior value.
    #[tokio::test]
    async fn outbound_short_message_split_receipts_payload_failure_does_not_leak_flightsize() {
        let (sock_tx, mut sock_rx) = mpsc::channel::<(SocketAddr, Arc<[u8]>)>(16);
        let fail_sends = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let socket = Arc::new(FailableTestSocket::new(sock_tx, fail_sends.clone()));
        let (mut conn, _cipher) = build_flightsize_test_conn(socket);

        conn.outbound_short_message(vec![1u8; 100])
            .await
            .expect("baseline short send must succeed");
        let _ = sock_rx.try_recv().expect("baseline packet on wire");
        let prior = conn.remote_conn.congestion_controller.flightsize();
        assert_eq!(prior, 140);

        // Queue enough pending receipts so payload + receipts exceed MAX_DATA_SIZE,
        // forcing `packet_sending_paced` onto the `Either::Right` branch.
        for id in 1..=250u32 {
            assert!(
                matches!(
                    conn.received_tracker.report_received_packet(id),
                    ReportResult::Ok | ReportResult::QueueFull
                ),
                "fresh packet id {id} must be recorded for receipt"
            );
        }

        conn.remote_conn
            .congestion_controller
            .as_bbr()
            .expect("BBR controller")
            .set_app_limited(true);
        fail_sends.store(true, std::sync::atomic::Ordering::Relaxed);
        let err = conn
            .outbound_short_message(vec![3u8; 700])
            .await
            .expect_err("payload send on Either::Right must fail");
        assert!(err.is_transient(), "expected SendFailed, got: {err:?}");
        assert_eq!(
            conn.remote_conn.congestion_controller.flightsize(),
            prior,
            "failed payload send on Either::Right must not leak flightsize (#5852)"
        );
        assert_eq!(conn.remote_conn.sent_tracker.lock().pending_len(), 1);
        assert!(
            conn.remote_conn
                .congestion_controller
                .bbr_stats()
                .expect("BBR stats")
                .is_app_limited,
            "failed Either::Right payload send must not call BbrController::on_send"
        );
    }

    /// Regression test for #5852 on the `Either::Right` split path when the
    /// payload datagram SUCCEEDS (and is tracked) but the trailing untracked
    /// receipt `NoOp` fails: `outbound_short_message` returns `Err`, yet the
    /// payload IS on the wire and tracked, so flight size must hold its bytes
    /// ONCE (no double-release) and return to `prior` when that packet is ACKed.
    #[tokio::test]
    async fn outbound_short_message_split_receipts_receipt_failure_does_not_double_release() {
        let (sock_tx, mut sock_rx) = mpsc::channel::<(SocketAddr, Arc<[u8]>)>(16);
        // Allow 2 sends: #1 baseline short message, #2 Either::Right payload.
        // Send #3 (trailing untracked receipt NoOp) will fail.
        let remaining_ok = Arc::new(std::sync::atomic::AtomicUsize::new(2));
        let socket = Arc::new(FailAfterNTestSocket {
            sender: sock_tx,
            remaining_ok,
        });
        let (mut conn, cipher) = build_flightsize_test_conn(socket);

        conn.outbound_short_message(vec![1u8; 100])
            .await
            .expect("baseline short send must succeed");
        let _ = sock_rx.try_recv().expect("baseline packet on wire");
        let prior = conn.remote_conn.congestion_controller.flightsize();
        assert_eq!(prior, 140);

        for id in 1..=250u32 {
            assert!(
                matches!(
                    conn.received_tracker.report_received_packet(id),
                    ReportResult::Ok | ReportResult::QueueFull
                ),
                "fresh packet id {id} must be recorded for receipt"
            );
        }

        let payload_len = 700;
        let expected_packet_size = payload_len + 40;
        let err = conn
            .outbound_short_message(vec![4u8; payload_len])
            .await
            .expect_err("trailing send_untracked_receipts must fail");
        assert!(err.is_transient(), "expected SendFailed, got: {err:?}");

        // The payload datagram reached the wire and was registered in sent_tracker.
        let (_, raw) = sock_rx
            .try_recv()
            .expect("Either::Right payload packet must have reached the wire");
        let decrypted = PacketData::<_, MAX_PACKET_SIZE>::from_buf(&raw)
            .try_decrypt_sym(&cipher)
            .expect("decrypt sent payload");
        let msg = SymmetricMessage::deser(decrypted.data()).expect("deser sent payload");
        assert!(
            msg.confirm_receipt.is_empty(),
            "Either::Right payload datagram must carry no piggybacked receipts"
        );

        assert_eq!(
            conn.remote_conn.sent_tracker.lock().pending_len(),
            2,
            "sent payload must remain tracked even when trailing receipt NoOp failed"
        );
        assert_eq!(
            conn.remote_conn.congestion_controller.flightsize(),
            prior + expected_packet_size,
            "tracked payload must keep its flightsize charged once (must not double-release)"
        );

        // ACKing the sent payload must release its bytes cleanly back to `prior`.
        let (acks, _) = conn
            .remote_conn
            .sent_tracker
            .lock()
            .report_received_receipts(&[msg.packet_id]);
        assert_eq!(acks.len(), 1);
        for (rtt, size, token) in acks {
            assert!(
                token.is_some(),
                "BBR delivery rate token must be recorded for the tracked Either::Right payload"
            );
            conn.remote_conn.congestion_controller.on_ack_with_token(
                rtt.unwrap_or(Duration::from_millis(1)),
                size,
                token,
            );
        }
        assert_eq!(
            conn.remote_conn.congestion_controller.flightsize(),
            prior,
            "ACKing the tracked Either::Right payload must return flightsize to exact prior"
        );
    }

    /// Regression test for #5852 cancellation safety: dropping an
    /// `outbound_short_message` future while it is suspended inside
    /// `socket.send_to().await` must not leak flight size.
    #[tokio::test]
    async fn outbound_short_message_cancelled_mid_send_does_not_leak_flightsize() {
        // 1-slot channel so we can force the next `send_to().await` to suspend.
        let (sock_tx, mut sock_rx) = mpsc::channel::<(SocketAddr, Arc<[u8]>)>(1);
        let fail_sends = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let socket = Arc::new(FailableTestSocket::new(sock_tx, fail_sends));
        let (mut conn, _cipher) = build_flightsize_test_conn(socket);

        conn.outbound_short_message(vec![1u8; 100])
            .await
            .expect("baseline short send must succeed");
        // Leave the baseline packet in the 1-slot channel so the channel is FULL.
        let prior = conn.remote_conn.congestion_controller.flightsize();
        assert_eq!(prior, 140);

        conn.remote_conn
            .congestion_controller
            .as_bbr()
            .expect("BBR controller")
            .set_app_limited(true);

        // Poll `outbound_short_message` once: it enters `socket.send_to().await`,
        // suspends because the channel is full, and is then dropped.
        let mut fut = Box::pin(conn.outbound_short_message(vec![5u8; 250]));
        let poll = futures::poll!(fut.as_mut());
        assert!(
            poll.is_pending(),
            "send_to must suspend on full 1-slot channel"
        );
        drop(fut);

        assert_eq!(
            conn.remote_conn.congestion_controller.flightsize(),
            prior,
            "dropping outbound_short_message mid-send must not leak flightsize (#5852)"
        );
        assert_eq!(conn.remote_conn.sent_tracker.lock().pending_len(), 1);
        assert!(
            conn.remote_conn
                .congestion_controller
                .bbr_stats()
                .expect("BBR stats")
                .is_app_limited,
            "cancelled outbound_short_message must not call BbrController::on_send"
        );
        let _ = sock_rx.try_recv().expect("baseline packet still present");
        assert!(sock_rx.try_recv().is_err(), "cancelled send sent nothing");
    }

    /// Regression test for #5852 on the legacy `#[cfg(test)]` `noop` path:
    /// when `legacy_wire_behaviour` sends a tracked NoOp and `send_to` fails,
    /// flight size must stay at its exact prior value.
    #[tokio::test]
    async fn legacy_noop_send_failure_does_not_leak_flightsize() {
        let (sock_tx, mut sock_rx) = mpsc::channel::<(SocketAddr, Arc<[u8]>)>(16);
        let fail_sends = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let socket = Arc::new(FailableTestSocket::new(sock_tx, fail_sends.clone()));
        let (mut conn, _cipher) = build_flightsize_test_conn(socket);
        conn.legacy_wire_behaviour = true;

        conn.outbound_short_message(vec![1u8; 100])
            .await
            .expect("baseline short send must succeed");
        let _ = sock_rx.try_recv().expect("baseline packet on wire");
        let prior = conn.remote_conn.congestion_controller.flightsize();
        assert_eq!(prior, 140);

        fail_sends.store(true, std::sync::atomic::Ordering::Relaxed);
        let err = conn
            .noop(vec![1, 2, 3])
            .await
            .expect_err("legacy noop send must fail while socket is failing");
        assert!(err.is_transient(), "expected SendFailed, got: {err:?}");
        assert_eq!(
            conn.remote_conn.congestion_controller.flightsize(),
            prior,
            "failed legacy noop must not leak flightsize (#5852)"
        );
        assert_eq!(conn.remote_conn.sent_tracker.lock().pending_len(), 1);
    }

    /// Build a `PeerConnection` wired to a no-op socket, for tests that only
    /// need to drive `recv()`'s outbound-stream arms.
    ///
    /// Uses `RealTime` deliberately: the recv loop's timers sleep on the
    /// connection's `TimeSource`, and a mock clock whose `sleep` is a no-op
    /// would spin those arms hot.
    ///
    /// `rate_update` fires once at `ACK_CHECK_INTERVAL` (100 ms) for the
    /// initial pacing sync and then disarms; `ack_deadline` and `resend` remain
    /// disarmed while the fixture is idle, and `timeout_check` (5 s) does not
    /// fire within the bounded wait these tests use.
    ///
    /// Returns the inbound sender alongside the connection: it MUST be held
    /// alive by the caller. Dropping it closes `inbound_packet_recv`, and the
    /// recv loop treats a closed inbound channel as a dead connection and
    /// returns immediately — before the outbound-stream arm is ever polled.
    #[allow(clippy::type_complexity)]
    fn test_conn_for_outbound_stream_arm(
        remote_addr: SocketAddr,
    ) -> (
        PeerConnection<TestSocket, crate::simulation::RealTime>,
        mpsc::Sender<InboundPacket>,
    ) {
        test_conn_with_bandwidth_limit(remote_addr, None)
    }

    /// [`test_conn_for_outbound_stream_arm`] with a configured per-connection
    /// `bandwidth-limit`. The token bucket starts at 10 MB/s, above both the
    /// default FixedRate rate and any limit the tests use, so a rate below that
    /// can only come from a rate update.
    #[allow(clippy::type_complexity)]
    fn test_conn_with_bandwidth_limit(
        remote_addr: SocketAddr,
        bandwidth_limit: Option<usize>,
    ) -> (
        PeerConnection<TestSocket, crate::simulation::RealTime>,
        mpsc::Sender<InboundPacket>,
    ) {
        use crate::simulation::RealTime;
        use crate::transport::crypto::TransportKeypair;

        let time_source = RealTime::new();
        let (inbound_tx, inbound_rx) = mpsc::channel(16);

        let mut key = [0u8; 16];
        crate::config::GlobalRng::fill_bytes(&mut key);
        let cipher = Aes128Gcm::new(&key.into());
        let keypair = TransportKeypair::new();

        let sent_tracker = Arc::new(parking_lot::Mutex::new(
            SentPacketTracker::new_with_time_source(time_source.clone()),
        ));
        let congestion_controller =
            crate::transport::congestion_control::CongestionControlConfig::default()
                .build_arc_with_time_source(time_source.clone());
        let token_bucket = Arc::new(TokenBucket::new_with_time_source(
            10_000,
            10_000_000,
            time_source.clone(),
        ));
        let socket = Arc::new(TestSocket::new(
            mpsc::channel::<(SocketAddr, Arc<[u8]>)>(16).0,
        ));
        let rolling_rtt_stats = crate::transport::rolling_rtt_stats::RollingRttStatsHandle::new(
            remote_addr,
            time_source.clone(),
        );

        let conn = PeerConnection::new(RemoteConnection {
            outbound_symmetric_key: cipher.clone(),
            remote_addr,
            sent_tracker,
            last_packet_id: crate::transport::connection_handler::data_packet_ids(),
            inbound_packet_recv: inbound_rx,
            inbound_symmetric_key: cipher,
            inbound_symmetric_key_bytes: key,
            my_address: None,
            remote_protoc_version: None,
            transport_secret_key: keypair.secret,
            congestion_controller,
            token_bucket,
            socket,
            global_bandwidth: None,
            bandwidth_limit,
            rolling_rtt_stats,
            _peer_stats: crate::transport::TRANSPORT_METRICS.track_peer(remote_addr),
            time_source,
        });
        (conn, inbound_tx)
    }

    /// A connection paces its QUIC data at a limit only when one is set
    /// (`bandwidth-limit`, or `total-bandwidth-limit`), and at that limit, not
    /// at the UDP bucket's rate: 5 MB/s is above FixedRate's 1.25 MB/s.
    #[tokio::test]
    async fn quic_data_is_paced_only_under_a_limit_and_at_that_limit() {
        let addr: SocketAddr = "127.0.0.1:41000".parse().unwrap();
        let (unlimited, _tx) = test_conn_with_bandwidth_limit(addr, None);
        assert!(unlimited.path_rate_limit().is_none(), "no limit, no pacing");
        let (zero, _tx) = test_conn_with_bandwidth_limit(addr, Some(0));
        assert!(zero.path_rate_limit().is_none(), "0 is unset");
        let (limited, _tx) = test_conn_with_bandwidth_limit(addr, Some(5_000_000));
        assert_eq!(
            limited.path_rate_limit().and_then(|limit| limit.rate()),
            Some(5_000_000)
        );
        let (mut shared, _tx) = test_conn_with_bandwidth_limit(addr, None);
        shared.remote_conn.global_bandwidth =
            Some(Arc::new(GlobalBandwidthManager::new(500_000, Some(1000))));
        assert_eq!(
            shared.path_rate_limit().and_then(|limit| limit.rate()),
            Some(500_000),
            "total-bandwidth-limit paces at the connection's share"
        );
        // A total of 0 builds no manager, so it reaches no connection
        // (config::tests::a_total_of_zero_paces_neither_transport).
    }

    /// Runs `conn`'s real `recv()` loop until its token bucket's rate is
    /// `expected` or `limit` passes, and returns the rate it ended at.
    /// `rate_update` first fires after `ACK_CHECK_INTERVAL` (100 ms) on this
    /// fixture; `limit` is a generous upper bound for a loaded machine, and
    /// the wait ends as soon as the rate is reached.
    async fn rate_after_updates(
        conn: &mut PeerConnection<TestSocket, crate::simulation::RealTime>,
        expected: usize,
        limit: Duration,
    ) -> usize {
        let token_bucket = conn.remote_conn.token_bucket.clone();
        let reached = async {
            while token_bucket.rate() != expected {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::select! {
            result = conn.recv() => panic!("recv() ended on an idle connection: {:?}", result.err()),
            _ = reached => {}
            _ = tokio::time::sleep(limit) => {}
        }
        token_bucket.rate()
    }

    /// Regression test for #6047: a configured `bandwidth-limit` must hold for
    /// the life of the connection. Before the fix the first rate update replaced
    /// it with the congestion controller's rate (1.25 MB/s for FixedRate), so the
    /// flag only set the initial rate. Fails without the fix: the rate settles at
    /// 1.25 MB/s, never at the limit.
    #[tokio::test]
    async fn rate_update_keeps_the_configured_bandwidth_limit() {
        const LIMIT: usize = 200_000;
        let fixed_rate = crate::transport::fixed_rate::DEFAULT_RATE_BYTES_PER_SEC;
        assert!(LIMIT < fixed_rate, "test premise: the limit must bind");

        let remote_addr = SocketAddr::new(Ipv4Addr::new(10, 99, 99, 60).into(), 50060);
        let (mut conn, _inbound_tx) = test_conn_with_bandwidth_limit(remote_addr, Some(LIMIT));

        let rate = rate_after_updates(&mut conn, LIMIT, Duration::from_secs(5)).await;
        assert_eq!(
            rate, LIMIT,
            "the rate update must keep the configured per-connection limit (#6047)"
        );
    }

    /// The other side of #6047: with no `bandwidth-limit`, a rate update still
    /// paces at the congestion controller's rate, and a limit above that rate
    /// does not raise it.
    #[tokio::test]
    async fn rate_update_uses_the_controller_rate_when_the_limit_does_not_bind() {
        let fixed_rate = crate::transport::fixed_rate::DEFAULT_RATE_BYTES_PER_SEC;
        for (port, limit) in [(50061, None), (50062, Some(fixed_rate * 4))] {
            let remote_addr = SocketAddr::new(Ipv4Addr::new(10, 99, 99, 61).into(), port);
            let (mut conn, _inbound_tx) = test_conn_with_bandwidth_limit(remote_addr, limit);

            let rate = rate_after_updates(&mut conn, fixed_rate, Duration::from_secs(5)).await;
            assert_eq!(
                rate, fixed_rate,
                "with bandwidth_limit = {limit:?}, the rate update must pace at the \
                 congestion controller's rate"
            );
        }
    }

    /// `paced_rate` caps the controller's rate by the node's fair share when
    /// `total-bandwidth-limit` is set (the per-connection limit is then ignored,
    /// even when it is lower), otherwise by `bandwidth-limit`. No limit raises
    /// the rate.
    #[test]
    fn paced_rate_applies_the_configured_limit() {
        const CC: usize = 1_250_000;
        let cases = [
            (None, None, CC),
            (None, Some(200_000), 200_000),
            (None, Some(10_000_000), CC),
            (Some(500_000), None, 500_000),
            (Some(500_000), Some(100_000), 500_000),
            (Some(5_000_000), Some(100_000), CC),
        ];
        for (global_rate, bandwidth_limit, expected) in cases {
            assert_eq!(
                paced_rate(CC, global_rate, bandwidth_limit),
                expected,
                "paced_rate({CC}, {global_rate:?}, {bandwidth_limit:?})"
            );
        }
    }

    /// `effective_bandwidth_limit` turns the configured `bandwidth-limit` into
    /// the one the transport applies: ignored under `total-bandwidth-limit`, 0
    /// is unset, and a value below `MIN_BANDWIDTH_LIMIT` is raised to it, so a
    /// stray small value cannot make every long stream fail.
    #[test]
    fn effective_bandwidth_limit_sanitizes_the_configured_value() {
        let floor = MIN_BANDWIDTH_LIMIT;
        assert!(
            floor > streaming::MIN_INBOUND_STREAM_RATE_BYTES_PER_SEC as usize,
            "the floor must leave margin over the receiver's slowest accepted rate"
        );
        let cases = [
            (None, false, None),
            (Some(0), false, None),
            (Some(0), true, None),
            (Some(1), false, Some(floor)),
            (Some(floor - 1), false, Some(floor)),
            (Some(floor), false, Some(floor)),
            (Some(500_000), false, Some(500_000)),
            (Some(500_000), true, None),
            (Some(1), true, None),
            (None, true, None),
        ];
        for (configured, total_limit_set, expected) in cases {
            assert_eq!(
                effective_bandwidth_limit(configured, total_limit_set),
                expected,
                "effective_bandwidth_limit({configured:?}, total set: {total_limit_set})"
            );
        }

        // `Some(0)` with `total_limit_set = true` (default peer 1 MB/s cap)
        // must hit the unset warning, not the overridden-by-total warning.
        let (logs, guard) = crate::util::test_log_capture::install();
        assert_eq!(effective_bandwidth_limit(Some(0), true), None);
        drop(guard);
        let captured = logs.lock().unwrap().clone();
        assert!(
            captured
                .iter()
                .any(|l| l.contains("bandwidth-limit = 0 is ignored")),
            "expected unset warning for Some(0), got: {captured:?}"
        );
        assert!(
            !captured
                .iter()
                .any(|l| l.contains("ignored because total-bandwidth-limit is set")),
            "must not emit overridden-by-total warning for Some(0), got: {captured:?}"
        );
    }

    /// `initial_paced_rate`: the global share is taken as is (main's behaviour),
    /// otherwise a per-connection limit can lower the controller's rate but not
    /// raise it, and 0 is unset.
    #[test]
    fn initial_paced_rate_never_raises_the_controller_rate() {
        const CC: usize = 1_250_000;
        let cases = [
            (None, None, CC),
            (None, Some(200_000), 200_000),
            (None, Some(10_000_000), CC),
            (None, Some(0), CC),
            (Some(5_000_000), Some(200_000), 5_000_000),
            (Some(300_000), None, 300_000),
        ];
        for (global_share, bandwidth_limit, expected) in cases {
            assert_eq!(
                initial_paced_rate(global_share, bandwidth_limit, CC),
                expected,
                "initial_paced_rate({global_share:?}, {bandwidth_limit:?}, {CC})"
            );
        }
    }

    /// The #4827 `transfers_failed` tests assert an EXACT +1 delta, so they
    /// read the per-thread counter (`thread_transfers_failed`), not the
    /// process-wide `TRANSPORT_METRICS` one: any other test whose connection
    /// fails a stream bumps the global, and a lock shared by only these two
    /// tests cannot stop that (#6365). An exact delta (rather than a weaker
    /// `>=`) is what makes them fail on a double-count as well as on the
    /// original never-counts bug.
    fn failed_transfers_on_this_thread() -> u64 {
        crate::transport::metrics::thread_transfers_failed()
    }

    /// Regression test for #4827: a failed outbound stream must increment
    /// `transfers_failed`.
    ///
    /// The bug: `transfers_failed` was declared, read, reset, rendered on the
    /// dashboard, and uploaded to telemetry, but NOTHING ever incremented it —
    /// it was structurally pinned at 0, so a node whose transfers were all
    /// failing rendered as `N ok / 0 fail` and looked perfectly healthy.
    ///
    /// This drives the REAL `recv()` loop rather than calling
    /// `record_transfer_failed` directly, because the bug was missing WIRING,
    /// not a missing counter: a test that only exercised the metrics function
    /// would pass even with both call sites deleted. The pre-existing tests
    /// (`metrics.rs`) only assert the counter STAYS 0, which is exactly why CI
    /// never caught this — do not copy that pattern.
    ///
    /// Both arms are covered because both are real transfer failures and both
    /// emit `emit_transfer_failed`; see the call sites for why "transient"
    /// classifies connection liveness, not the transfer's fate.
    #[tokio::test]
    async fn recv_records_transfer_failed_on_transient_stream_failure() {
        let remote_addr = SocketAddr::new(Ipv4Addr::new(10, 99, 99, 4).into(), 50004);
        // `_inbound_tx` must stay alive: dropping it closes the inbound channel
        // and recv() returns before the outbound-stream arm is polled.
        let (mut conn, _inbound_tx) = test_conn_for_outbound_stream_arm(remote_addr);

        let before = failed_transfers_on_this_thread();

        // `OutboundStreamFailed` is what send_stream/pipe_stream's stream-scoped
        // error sites return (cwnd-wait timeout, pipe inactivity stall,
        // inbound-feed error) — the dominant outbound-stream failure by far. It
        // is `is_transient()`, so it takes the connection-survives
        // arm.
        let err = TransportError::OutboundStreamFailed(remote_addr);
        assert!(
            err.is_transient(),
            "test premise: OutboundStreamFailed must be classified transient, \
             otherwise this test is silently exercising the other arm"
        );
        conn.outbound_stream_futures
            .push(tokio::spawn(async move { Err(err) }));

        // The transient arm logs and keeps looping, so recv() never returns
        // here — the bounded wait is just an upper bound for giving up. The
        // arm itself fires as soon as the future is ready.
        let recv_result = tokio::time::timeout(Duration::from_millis(500), conn.recv()).await;
        assert!(
            recv_result.is_err(),
            "a transient stream failure must NOT end recv() — the connection \
             survives and only the stream fails (#4345)"
        );

        let after = failed_transfers_on_this_thread();
        assert_eq!(
            after,
            before + 1,
            "a transient outbound-stream failure must increment transfers_failed \
             (#4827): the counter had no writer and was permanently 0"
        );
    }

    /// Regression test for #4827, terminal arm — see
    /// `recv_records_transfer_failed_on_transient_stream_failure`.
    ///
    /// A non-transient stream error tears the connection down. The transfer
    /// still failed, and `emit_transfer_failed` still fired for it, so the
    /// counter must move before the error propagates.
    ///
    /// Reachability note: from an outbound stream this arm is only reachable
    /// via a serialization error (`UdpErrorKind::Serialization`) — the sole
    /// non-transient error `packet_sending` can produce (a bincode failure from
    /// `try_serialize_msg_to_packet_data`); every other outbound-stream error
    /// is `OutboundStreamFailed` or `SendFailed`, both transient. That is
    /// exactly why instrumenting ONLY this arm would have left the counter
    /// ~always 0 and not fixed #4827.
    ///
    /// The injected error is `ConnectionEstablishmentFailure` carrying a unique
    /// sentinel `cause`, NOT `ConnectionClosed`: a closed inbound channel also
    /// yields `ConnectionClosed` (see the `inbound.ok_or_else(..)` site in
    /// `recv`), so asserting on that variant could pass for the wrong reason.
    /// The sentinel proves the error came from OUR stream task. What the arm
    /// actually keys off is the `!is_transient()` predicate, which
    /// the test asserts directly.
    #[tokio::test]
    async fn recv_records_transfer_failed_on_terminal_stream_failure() {
        let remote_addr = SocketAddr::new(Ipv4Addr::new(10, 99, 99, 5).into(), 50005);
        // `_inbound_tx` must stay alive — see the transient test above.
        let (mut conn, _inbound_tx) = test_conn_for_outbound_stream_arm(remote_addr);

        let before = failed_transfers_on_this_thread();

        const SENTINEL: &str = "4827-terminal-stream-failure-sentinel";
        let err = TransportError::ConnectionEstablishmentFailure {
            cause: SENTINEL.into(),
        };
        assert!(
            !err.is_transient(),
            "test premise: the injected error must NOT be classified transient, \
             otherwise this test is silently exercising the other arm"
        );
        conn.outbound_stream_futures
            .push(tokio::spawn(async move { Err(err) }));

        // The terminal arm returns the error, so recv() resolves on its own.
        let recv_result = tokio::time::timeout(Duration::from_millis(500), conn.recv())
            .await
            .expect("recv() must return promptly on a terminal stream failure");
        match recv_result {
            Err(TransportError::ConnectionEstablishmentFailure { cause }) => assert_eq!(
                cause, SENTINEL,
                "the terminal arm must propagate OUR stream error unchanged"
            ),
            other => panic!(
                "the terminal arm must propagate the injected stream error; a \
                 different error means recv() bailed out somewhere else and the \
                 outbound-stream arm was never reached. Got: {other:?}"
            ),
        }

        let after = failed_transfers_on_this_thread();
        assert_eq!(
            after,
            before + 1,
            "a terminal outbound-stream failure must increment transfers_failed \
             (#4827) before the error propagates"
        );
    }

    /// Regression test for #4000: a Pong received for a pending keep-alive
    /// Ping must record an RTT sample, so quiet connections that never
    /// complete a stream transfer still contribute to the RTT statistics.
    ///
    /// Before the fix, the Pong handler removed the matching ping timestamp
    /// from `pending_pings` and discarded it — `record_rtt_sample` was only
    /// reachable from `record_transfer_completed` (stream completion), so a
    /// connection exchanging only keep-alive traffic recorded zero RTT
    /// samples. This test seeds a pending ping, advances the (mock) clock,
    /// feeds an encrypted Pong, and asserts the global RTT sample counter
    /// moved by at least one.
    #[tokio::test]
    async fn pong_records_rtt_sample_from_keepalive_cycle() {
        use crate::transport::crypto::TransportKeypair;
        use crate::transport::packet_data::PacketData;
        use crate::transport::symmetric_message::SymmetricMessagePayload;
        use crate::util::time_source::SharedMockTimeSource;
        use bytes::Bytes;

        let time_source = SharedMockTimeSource::new();
        let (inbound_tx, inbound_rx) = mpsc::channel(16);
        let remote_addr = SocketAddr::new(Ipv4Addr::new(10, 99, 99, 2).into(), 50002);

        let mut key = [0u8; 16];
        crate::config::GlobalRng::fill_bytes(&mut key);
        let cipher = Aes128Gcm::new(&key.into());
        let keypair = TransportKeypair::new();

        let sent_tracker = Arc::new(parking_lot::Mutex::new(
            SentPacketTracker::new_with_time_source(time_source.clone()),
        ));
        let congestion_controller =
            crate::transport::congestion_control::CongestionControlConfig::default()
                .build_arc_with_time_source(time_source.clone());
        let token_bucket = Arc::new(TokenBucket::new_with_time_source(
            10_000,
            10_000_000,
            time_source.clone(),
        ));
        let socket = Arc::new(TestSocket::new(
            mpsc::channel::<(SocketAddr, Arc<[u8]>)>(16).0,
        ));

        let rolling_rtt_stats = crate::transport::rolling_rtt_stats::RollingRttStatsHandle::new(
            remote_addr,
            time_source.clone(),
        );
        let remote_conn = RemoteConnection {
            outbound_symmetric_key: cipher.clone(),
            remote_addr,
            sent_tracker,
            last_packet_id: crate::transport::connection_handler::data_packet_ids(),
            inbound_packet_recv: inbound_rx,
            inbound_symmetric_key: cipher.clone(),
            inbound_symmetric_key_bytes: key,
            my_address: None,
            remote_protoc_version: None,
            transport_secret_key: keypair.secret,
            congestion_controller,
            token_bucket,
            socket,
            global_bandwidth: None,
            bandwidth_limit: None,
            rolling_rtt_stats,
            _peer_stats: crate::transport::TRANSPORT_METRICS.track_peer(remote_addr),
            time_source: time_source.clone(),
        };

        // Build the encrypted Pong (sequence 7) and a trailing ShortMessage.
        // The Pong handler does not make `recv()` return (it produces no
        // message), so the ShortMessage gives the loop a value to yield once
        // the Pong has been processed.
        let pong_seq = 7u64;
        let pong = SymmetricMessage::serialize_msg_to_packet_data(
            1,
            SymmetricMessagePayload::Pong { sequence: pong_seq },
            &cipher,
            vec![],
        )
        .expect("encrypt pong");
        let pong_packet =
            PacketData::<crate::transport::packet_data::UnknownEncryption>::from_buf(pong.data());

        let short = SymmetricMessage::serialize_msg_to_packet_data(
            2,
            SymmetricMessagePayload::ShortMessage {
                payload: Bytes::from_static(b"done"),
            },
            &cipher,
            vec![],
        )
        .expect("encrypt short");
        let short_packet =
            PacketData::<crate::transport::packet_data::UnknownEncryption>::from_buf(short.data());

        let mut conn = PeerConnection::new(remote_conn);

        // Advance past zero before seeding so the ping's send timestamp is
        // strictly positive. The recv loop's stale-ping cleanup retains only
        // pings with `sent_at_nanos > now_nanos - idle_timeout`; at small mock
        // times that threshold saturates to 0, so a ping stamped at exactly 0
        // would be pruned before the Pong arrives. Stamp at 10 ms, then
        // advance another 50 ms so the round-trip is a deterministic 50 ms.
        time_source.advance_time(Duration::from_millis(10));
        let send_nanos = time_source.now_nanos();
        conn.pending_pings.write().insert(pong_seq, send_nanos);
        time_source.advance_time(Duration::from_millis(50));

        inbound_tx
            .send(InboundPacket::unstamped(pong_packet))
            .await
            .expect("send pong");
        inbound_tx
            .send(InboundPacket::unstamped(short_packet))
            .await
            .expect("send short");

        let _msg = conn.recv().await.expect("recv");

        // Per-connection: concurrent tests also record into the process-wide
        // TRANSPORT_METRICS, so a delta there could not fail.
        assert_eq!(
            conn.telemetry_test_counts.keepalive_rtt_samples, 1,
            "Pong for a pending ping must record exactly one RTT sample. \
             The keep-alive RTT path (#4000) is not wired up."
        );

        // The matching ping must have been consumed so it isn't sampled twice
        // or treated as still-unanswered by the keep-alive backoff.
        assert!(
            !conn.pending_pings.read().contains_key(&pong_seq),
            "Pong must remove the matching pending ping"
        );

        crate::transport::TRANSPORT_METRICS.remove_peer(remote_addr);
    }

    /// Regression test for #4079.
    ///
    /// Reproduces both leak scenarios called out in the issue:
    ///
    /// 1. The orphan registry GC cancelled the handle on its 5 s tick but
    ///    didn't notify the owning `PeerConnection`, so the
    ///    `streaming_handles` entry stayed pinned (and with it the
    ///    `Arc<LockFreeStreamBuffer>` pre-allocation).
    /// 2. The operations driver claimed the orphan, hit an internal timeout,
    ///    and dropped its clone — but no inbound fragment was ever going to
    ///    arrive again to trip the `Cancelled` path that removes the entry.
    ///
    /// Both scenarios share the same observable state: a stale entry in
    /// `streaming_handles` with no further activity. The sweep treats them
    /// identically — drop entries whose `last_activity_nanos` is older than
    /// the configured `streaming_handle_idle_timeout()`.
    ///
    /// Without the fix `sweep_streaming_handles_inner` does not exist and the
    /// stale entry persists for the life of the connection. With the fix,
    /// stale entries are removed, the underlying handle is cancelled (so any
    /// late fragment short-circuits on `StreamError::Cancelled` instead of
    /// allocating), and the companion `streaming_registry` entry is dropped.
    #[test]
    fn sweep_streaming_handles_inner_drops_idle_entries() {
        use streaming::{StreamError, StreamRegistry};
        // Threshold from the production constant: 30 s. Build "stale" and
        // "fresh" timestamps relative to a synthetic `now` so we don't depend
        // on wall-clock or test runtime speed.
        let now_nanos = STREAMING_HANDLE_IDLE_TIMEOUT_PROD.as_nanos() as u64 * 4;
        let stale_nanos = 0u64; // idle window much greater than threshold
        let fresh_nanos = now_nanos.saturating_sub(Duration::from_secs(1).as_nanos() as u64);

        let registry = StreamRegistry::new();
        let stale_id = StreamId::next_transport_internal();
        let fresh_id = StreamId::next_transport_internal();
        // `register` returns a fresh handle and also stores a clone inside
        // the registry — mirroring the production code path at
        // `process_inbound` line 1383.
        let stale_handle = registry.register(stale_id, 64 * 1024);
        let fresh_handle = registry.register(fresh_id, 64 * 1024);

        // Keep our own clone of the stale handle so we can prove it was
        // cancelled by the sweep (push_fragment must return Cancelled after).
        let stale_clone = stale_handle.clone();

        let mut streaming_handles: crate::util::DecisionHashMap<
            StreamId,
            (streaming::StreamHandle, u64),
        > = Default::default();
        streaming_handles.insert(stale_id, (stale_handle, stale_nanos));
        streaming_handles.insert(fresh_id, (fresh_handle, fresh_nanos));

        assert_eq!(streaming_handles.len(), 2);
        assert_eq!(registry.stream_count(), 2);

        let peer_addr = SocketAddr::new(Ipv4Addr::new(127, 0, 0, 1).into(), 9000);
        sweep_streaming_handles_inner(
            &mut streaming_handles,
            &registry,
            now_nanos,
            STREAMING_HANDLE_IDLE_TIMEOUT_PROD,
            peer_addr,
        );

        // Stale entry removed from BOTH maps; fresh entry untouched.
        assert_eq!(
            streaming_handles.len(),
            1,
            "stale entry should have been swept out of streaming_handles"
        );
        assert!(streaming_handles.contains_key(&fresh_id));
        assert!(!streaming_handles.contains_key(&stale_id));
        assert_eq!(
            registry.stream_count(),
            1,
            "stale entry should have been removed from streaming_registry"
        );

        // Stale handle was cancelled: any fragment that finally arrives short
        // circuits on Cancelled, which is what the existing `process_inbound`
        // line-1361 path uses to clean up.
        let push_result =
            stale_clone.push_fragment(1, bytes::Bytes::from_static(b"would-leak-without-fix"));
        assert!(
            matches!(push_result, Err(StreamError::Cancelled)),
            "stale handle should be cancelled; got {:?}",
            push_result
        );
    }

    /// A second, narrower assertion: when every entry is within the idle
    /// window the sweep is a strict no-op (no spurious cancellation of
    /// in-flight streams). Pins the lower bound of the threshold so a future
    /// reduction of `STREAMING_HANDLE_IDLE_TIMEOUT_PROD` can't accidentally
    /// reap an actively-receiving stream.
    #[test]
    fn sweep_streaming_handles_inner_keeps_recent_entries() {
        use streaming::StreamRegistry;
        let registry = StreamRegistry::new();
        let id = StreamId::next_transport_internal();
        let handle = registry.register(id, 64 * 1024);

        let now_nanos = Duration::from_secs(3600).as_nanos() as u64;
        // Last activity was JUST under the threshold — sweep must keep this entry.
        let last_activity_nanos =
            now_nanos.saturating_sub(STREAMING_HANDLE_IDLE_TIMEOUT_PROD.as_nanos() as u64) + 1;

        let mut streaming_handles: crate::util::DecisionHashMap<
            StreamId,
            (streaming::StreamHandle, u64),
        > = Default::default();
        streaming_handles.insert(id, (handle.clone(), last_activity_nanos));

        let peer_addr = SocketAddr::new(Ipv4Addr::new(127, 0, 0, 1).into(), 9001);
        sweep_streaming_handles_inner(
            &mut streaming_handles,
            &registry,
            now_nanos,
            STREAMING_HANDLE_IDLE_TIMEOUT_PROD,
            peer_addr,
        );

        assert_eq!(
            streaming_handles.len(),
            1,
            "in-window entry must not be swept"
        );
        assert_eq!(registry.stream_count(), 1);
        // And the kept handle must still be usable for incoming fragments.
        let result = handle.push_fragment(1, bytes::Bytes::from_static(b"still-alive"));
        assert!(
            result.is_ok(),
            "in-window handle must not be cancelled by sweep, got {:?}",
            result
        );
    }

    /// Boundary pin: confirms the `idle_nanos > threshold_nanos` comparison
    /// (strict greater-than). An entry at exactly the threshold must be
    /// KEPT; one even a single nanosecond past must be DROPPED. Without this
    /// test, a future change to `>=` (or vice versa) would silently shift
    /// the eviction window and could either reap not-yet-stalled streams
    /// (`>=`) or leak by one tick (`>` with off-by-one in the body).
    #[test]
    fn sweep_streaming_handles_inner_threshold_boundary_is_strict_greater_than() {
        use streaming::StreamRegistry;
        let registry = StreamRegistry::new();
        let exact_id = StreamId::next_transport_internal();
        let past_id = StreamId::next_transport_internal();
        let exact_handle = registry.register(exact_id, 64 * 1024);
        let past_handle = registry.register(past_id, 64 * 1024);

        let threshold_nanos = STREAMING_HANDLE_IDLE_TIMEOUT_PROD.as_nanos() as u64;
        let now_nanos = threshold_nanos * 10;
        // idle = exactly threshold -> KEEP
        let exact_last_activity = now_nanos - threshold_nanos;
        // idle = threshold + 1 ns -> DROP
        let past_last_activity = now_nanos - threshold_nanos - 1;

        let mut streaming_handles: crate::util::DecisionHashMap<
            StreamId,
            (streaming::StreamHandle, u64),
        > = Default::default();
        streaming_handles.insert(exact_id, (exact_handle, exact_last_activity));
        streaming_handles.insert(past_id, (past_handle, past_last_activity));

        let peer_addr = SocketAddr::new(Ipv4Addr::new(127, 0, 0, 1).into(), 9002);
        sweep_streaming_handles_inner(
            &mut streaming_handles,
            &registry,
            now_nanos,
            STREAMING_HANDLE_IDLE_TIMEOUT_PROD,
            peer_addr,
        );

        assert!(
            streaming_handles.contains_key(&exact_id),
            "entry at idle = threshold must be KEPT (strict greater-than)"
        );
        assert!(
            !streaming_handles.contains_key(&past_id),
            "entry at idle = threshold + 1 ns must be DROPPED"
        );
    }

    /// A second sweep over already-swept state must be a strict no-op and
    /// must not double-cancel any handle. `timeout_check` fires every 5 s
    /// for the life of the connection so the sweep runs many times after
    /// the entry is gone — that must remain harmless.
    #[test]
    fn sweep_streaming_handles_inner_is_idempotent_on_repeat() {
        use streaming::StreamRegistry;
        let registry = StreamRegistry::new();
        let id = StreamId::next_transport_internal();
        let handle = registry.register(id, 64 * 1024);
        let now_nanos = STREAMING_HANDLE_IDLE_TIMEOUT_PROD.as_nanos() as u64 * 4;

        let mut streaming_handles: crate::util::DecisionHashMap<
            StreamId,
            (streaming::StreamHandle, u64),
        > = Default::default();
        streaming_handles.insert(id, (handle, 0));

        let peer_addr = SocketAddr::new(Ipv4Addr::new(127, 0, 0, 1).into(), 9003);
        sweep_streaming_handles_inner(
            &mut streaming_handles,
            &registry,
            now_nanos,
            STREAMING_HANDLE_IDLE_TIMEOUT_PROD,
            peer_addr,
        );
        assert_eq!(streaming_handles.len(), 0);
        assert_eq!(registry.stream_count(), 0);

        // A second sweep with the map already empty must not panic, must not
        // log spuriously, and must leave both maps at zero.
        sweep_streaming_handles_inner(
            &mut streaming_handles,
            &registry,
            now_nanos,
            STREAMING_HANDLE_IDLE_TIMEOUT_PROD,
            peer_addr,
        );
        assert_eq!(streaming_handles.len(), 0);
        assert_eq!(registry.stream_count(), 0);
    }

    /// The leak this PR fixes is fundamentally about the
    /// `Arc<LockFreeStreamBuffer>` (a pre-allocated slot array sized for the
    /// full stream) staying alive. The map-cardinality assertions above are
    /// observable proxies; this test asserts the actual invariant — after
    /// sweep, the only surviving Arc reference is the one the test itself
    /// holds. If a future change adds another internal owner (e.g., the
    /// orphan registry now holds a third clone), the cardinality tests
    /// would still pass but this one would fail.
    #[test]
    fn sweep_streaming_handles_inner_releases_buffer_arc() {
        use streaming::StreamRegistry;
        let registry = StreamRegistry::new();
        let id = StreamId::next_transport_internal();
        let handle = registry.register(id, 64 * 1024);

        // After register: registry holds 1 clone, our local `handle` holds 1.
        // The handle's internal Arc<LockFreeStreamBuffer> is shared by both,
        // so strong_count starts at 2.
        let initial_strong = handle.buffer_strong_count();
        assert_eq!(
            initial_strong, 2,
            "registry + local handle = 2 buffer clones at start"
        );

        let mut streaming_handles: crate::util::DecisionHashMap<
            StreamId,
            (streaming::StreamHandle, u64),
        > = Default::default();
        streaming_handles.insert(id, (handle.clone(), 0));
        // Now: registry + local handle + map = 3 Arc clones of the buffer.
        assert_eq!(handle.buffer_strong_count(), 3);

        let now_nanos = STREAMING_HANDLE_IDLE_TIMEOUT_PROD.as_nanos() as u64 * 4;
        let peer_addr = SocketAddr::new(Ipv4Addr::new(127, 0, 0, 1).into(), 9004);
        sweep_streaming_handles_inner(
            &mut streaming_handles,
            &registry,
            now_nanos,
            STREAMING_HANDLE_IDLE_TIMEOUT_PROD,
            peer_addr,
        );

        // Sweep dropped the map clone and the registry clone — only our
        // local `handle` clone of the buffer remains.
        assert_eq!(
            handle.buffer_strong_count(),
            1,
            "post-sweep, only the test's local handle clone of \
             Arc<LockFreeStreamBuffer> should remain — production code \
             must release the slot-array allocation, see issue #4079"
        );
    }

    /// Mirrors production load: the per-peer `streaming_handles` map can
    /// hold hundreds of entries spanning a range of last-activity times
    /// (report `JTDY6J` showed peak 230 outstanding). One sweep pass must
    /// correctly partition them by the threshold in a single iteration.
    #[test]
    fn sweep_streaming_handles_inner_partitions_mixed_age_entries() {
        use streaming::StreamRegistry;
        let registry = StreamRegistry::new();
        let threshold_nanos = STREAMING_HANDLE_IDLE_TIMEOUT_PROD.as_nanos() as u64;
        let now_nanos = threshold_nanos * 100;

        let mut streaming_handles: crate::util::DecisionHashMap<
            StreamId,
            (streaming::StreamHandle, u64),
        > = Default::default();
        let mut expected_to_keep = Vec::new();
        let mut expected_to_drop = Vec::new();
        for i in 0..10u64 {
            let id = StreamId::next_transport_internal();
            let handle = registry.register(id, 64 * 1024);
            // i = 0..5 -> within window (kept); i = 5..10 -> outside (dropped).
            let last_activity_nanos = if i < 5 {
                now_nanos - (threshold_nanos / 2) // 15 s idle
            } else {
                now_nanos - threshold_nanos * 2 // 60 s idle
            };
            streaming_handles.insert(id, (handle, last_activity_nanos));
            if i < 5 {
                expected_to_keep.push(id);
            } else {
                expected_to_drop.push(id);
            }
        }
        assert_eq!(streaming_handles.len(), 10);
        assert_eq!(registry.stream_count(), 10);

        let peer_addr = SocketAddr::new(Ipv4Addr::new(127, 0, 0, 1).into(), 9005);
        sweep_streaming_handles_inner(
            &mut streaming_handles,
            &registry,
            now_nanos,
            STREAMING_HANDLE_IDLE_TIMEOUT_PROD,
            peer_addr,
        );

        assert_eq!(streaming_handles.len(), 5, "5 fresh entries should survive");
        assert_eq!(
            registry.stream_count(),
            5,
            "5 fresh registry rows should survive"
        );
        for id in &expected_to_keep {
            assert!(streaming_handles.contains_key(id), "kept entry missing");
        }
        for id in &expected_to_drop {
            assert!(
                !streaming_handles.contains_key(id),
                "dropped entry still present"
            );
        }
    }

    /// Pin test: the production call site at `timeout_check.tick()` MUST
    /// invoke `sweep_idle_streaming_handles()`. Both unit tests above call
    /// `sweep_streaming_handles_inner` directly — they would still pass
    /// if a future refactor accidentally deleted the call from the `recv()`
    /// loop, silently re-introducing the #4079 leak with green CI. This
    /// pin catches that exact failure mode by greppting the source.
    #[test]
    fn sweep_idle_streaming_handles_is_invoked_from_timeout_check() {
        let source = include_str!("peer_connection.rs");
        assert!(
            source.contains("self.sweep_idle_streaming_handles();"),
            "PR #4083 / issue #4079: recv()'s timeout_check.tick() arm must \
             call self.sweep_idle_streaming_handles() — without it the \
             streaming_handles leak comes back. If you intentionally moved \
             the call, update this pin (and ensure the new site fires at \
             least as often as the 5 s timeout_check tick)."
        );
    }

    /// `streaming_handle_idle_timeout()` MUST honor the same simulation flag
    /// (`SimulationIdleTimeout`) that gates `connection_idle_timeout()`,
    /// otherwise the direct simulation runner — where virtual time can jump
    /// past 30s when a task awaits `spawn_blocking` (WASM execution) — will
    /// falsely reap in-flight streaming-relay handles, producing flaky CI
    /// failures. Pattern mirrors `simulation/time.rs::connection_idle_timeout`.
    #[test]
    fn streaming_handle_idle_timeout_switches_to_sim_value_when_flag_enabled() {
        use crate::config::SimulationIdleTimeout;

        // Test runs on its own thread (each `#[test]` is a fresh thread).
        // The flag is thread-local, so toggling here cannot disturb other tests.
        SimulationIdleTimeout::disable();
        assert_eq!(
            streaming_handle_idle_timeout(),
            STREAMING_HANDLE_IDLE_TIMEOUT_PROD,
            "production threshold required when flag is OFF"
        );

        SimulationIdleTimeout::enable();
        assert_eq!(
            streaming_handle_idle_timeout(),
            STREAMING_HANDLE_IDLE_TIMEOUT_SIM,
            "simulation threshold required when flag is ON"
        );

        // Restore so a later test inheriting this thread isn't surprised.
        SimulationIdleTimeout::disable();
    }

    /// Pins the `last_activity_nanos` refresh path in `process_inbound`
    /// against the only progress signal that should advance the sweep
    /// deadline. Background: the original fix refreshed the timestamp
    /// before checking `push_fragment`'s return value, which Codex flagged
    /// as a replay-extension vector (a peer can keep a dead stream alive
    /// indefinitely by replaying the same fragment every <30 s). The fix
    /// gates the refresh on `Ok(true)` — actual new fragment inserted.
    ///
    /// This test combines a behavioral exercise of `StreamHandle::push_fragment`
    /// (so the test breaks if the underlying API ever stops returning
    /// `Ok(false)` for duplicates or `Err(InvalidFragment)` for OOB indices)
    /// with a source-grep pin on the production guard. Without both, a
    /// regression that loosens the guard (e.g., to `Ok(_)`) or removes it
    /// entirely would silently re-open the replay vector while leaving all
    /// the sweep-mechanic tests green.
    #[test]
    fn last_activity_refresh_strictly_gated_on_ok_true() {
        use streaming::{StreamError, StreamRegistry};
        use streaming_buffer::FRAGMENT_PAYLOAD_SIZE;

        // --- Part 1: behavioral pin on push_fragment's return values ---
        let registry = StreamRegistry::new();
        let id = StreamId::next_transport_internal();
        // 2 fragments + 1 overflow slot = 3 valid indices; index 99 is OOB.
        let handle = registry.register(id, (FRAGMENT_PAYLOAD_SIZE * 2) as u64);

        let r_new = handle.push_fragment(1, bytes::Bytes::from(vec![1u8; FRAGMENT_PAYLOAD_SIZE]));
        assert!(
            matches!(r_new, Ok(true)),
            "first push of fragment 1 must be Ok(true); got {:?}",
            r_new
        );

        let r_dup = handle.push_fragment(1, bytes::Bytes::from(vec![1u8; FRAGMENT_PAYLOAD_SIZE]));
        assert!(
            matches!(r_dup, Ok(false)),
            "duplicate push of fragment 1 must be Ok(false); got {:?}",
            r_dup
        );

        let r_invalid = handle.push_fragment(99, bytes::Bytes::from_static(b"oob"));
        assert!(
            matches!(r_invalid, Err(StreamError::InvalidFragment { .. })),
            "out-of-range push must be Err(InvalidFragment); got {:?}",
            r_invalid
        );

        // --- Part 2: source pin on the production refresh guard ---
        let source = include_str!("peer_connection.rs");
        assert!(
            source.contains("if matches!(push_result, Ok(true)) {"),
            "PR #4083 / issue #4079: `last_activity_nanos` refresh in \
             process_inbound must be gated on Ok(true) ONLY. Loosening \
             this to Ok(_) or removing the guard re-opens the replay \
             vector that lets a peer keep a dead stream alive \
             indefinitely by replaying the same fragment every <30 s. \
             See the comment block above the guard in process_inbound."
        );
        assert!(
            source.contains("Refresh `last_activity_nanos` ONLY on real forward"),
            "PR #4083 / issue #4079: the production code block explaining \
             why the refresh is gated on Ok(true) must remain in place. \
             If you intentionally rewrote it, update this pin to match \
             the new comment."
        );
    }
}
