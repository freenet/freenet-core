//! Transport layer metrics collection for periodic telemetry snapshots.
//!
//! Instead of emitting telemetry events per-transfer (which could flood the server),
//! we accumulate metrics and emit periodic snapshots every N seconds.
//!
//! Metrics always accumulate (negligible overhead from atomic ops). Snapshots
//! are only taken by TelemetryWorker when telemetry is enabled - if telemetry
//! is disabled, no TelemetryWorker runs and `take_snapshot()` is never called.
//!
//! # Usage
//!
//! ```ignore
//! use freenet::transport::metrics::TRANSPORT_METRICS;
//!
//! // Record a completed transfer
//! TRANSPORT_METRICS.record_transfer_completed(&stats);
//!
//! // Periodically take snapshots (done by TelemetryWorker when telemetry enabled)
//! if let Some(snapshot) = TRANSPORT_METRICS.take_snapshot() {
//!     // Send to telemetry
//! }
//! ```

#[cfg(any(test, feature = "testing"))]
use dashmap::DashMap;
use std::net::SocketAddr;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, Ordering};
use tokio::sync::mpsc;

use crate::tracing::{TransferDirection, TransferEvent, TransferTransport};

mod quic_data;
pub use quic_data::QuicDataSnapshot;
#[cfg(test)]
pub(crate) use quic_data::STALL_CLOSE_LABELS;
pub(crate) use quic_data::{
    AckWaitKind, DarkEnd, PathGateWindow, PathLossWindow, PipeDropCause, QuicDataCounters,
    SHORT_DROP_LABELS, ShareSource, ShortDropCause, StreamsOpenPeak,
};

/// Global transport metrics instance.
///
/// All peer connections report to this single instance, which aggregates
/// metrics for periodic telemetry snapshots.
pub static TRANSPORT_METRICS: LazyLock<TransportMetrics> = LazyLock::new(TransportMetrics::new);

#[cfg(test)]
thread_local! {
    /// Failed transfers recorded on THIS thread, for tests only (#6365).
    ///
    /// `TRANSPORT_METRICS.transfers_failed` is shared by every test in the
    /// process, and any test that drives a real connection's stream task can
    /// bump it, so an exact before/after delta on it is racy under plain
    /// `cargo test`. A current-thread test runtime runs `recv()` on the test's
    /// own thread, so this counter sees that test's increments and no one
    /// else's.
    static THREAD_TRANSFERS_FAILED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Test hook: failed transfers recorded on the calling thread so far.
#[cfg(test)]
pub(crate) fn thread_transfers_failed() -> u64 {
    THREAD_TRANSFERS_FAILED.with(|c| c.get())
}

/// Test hook: connection identity decisions since the process started, by
/// [`ConnIdentity`]. Unlike the period counters, never reset by
/// `take_snapshot`, so a simulation can read its totals at the end.
#[cfg(any(test, feature = "testing"))]
static CONN_IDENTITY_TOTAL: [AtomicU64; ConnIdentity::COUNT] =
    [const { AtomicU64::new(0) }; ConnIdentity::COUNT];

/// Test hook: [`CONN_IDENTITY_TOTAL`] as `(label, count)` pairs, every kind
/// included. Process-wide: under plain `cargo test` it also counts other
/// tests running in the same process.
#[cfg(any(test, feature = "testing"))]
pub fn conn_identity_totals() -> Vec<(&'static str, u64)> {
    ConnIdentity::ALL
        .iter()
        .map(|kind| {
            (
                kind.label(),
                CONN_IDENTITY_TOTAL[*kind as usize].load(Ordering::Relaxed),
            )
        })
        .collect()
}

/// Declares a telemetry label enum with `COUNT`, `ALL` and `label` generated
/// from the one variant list, so a variant cannot be added without growing the
/// per-variant counter arrays (indexed by `variant as usize`). Each enum's
/// tests then fail to compile until the new variant has a snapshot field.
macro_rules! labelled_counters {
    (
        $(#[$emeta:meta])*
        $vis:vis enum $name:ident {
            $($(#[$meta:meta])* $variant:ident => $label:literal,)+
        }
    ) => {
        $(#[$emeta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        $vis enum $name {
            $($(#[$meta])* $variant,)+
        }

        // Not every enum reads every item outside tests.
        #[allow(dead_code)]
        impl $name {
            /// Every variant, in declaration order, so `ALL[i] as usize == i`.
            $vis const ALL: [Self; Self::COUNT] = [$(Self::$variant),+];
            $vis const COUNT: usize = [$(Self::$variant),+].len();

            /// Metric label.
            $vis fn label(self) -> &'static str {
                match self {
                    $(Self::$variant => $label,)+
                }
            }
        }
    };
}

labelled_counters! {
    /// A decision about the peer identity (public key) the node binds to a
    /// connection, counted where the node makes it. A connection is bound at
    /// most once and keeps its key until it closes. Exported per period as
    /// `conn_identity_<label>`, each key only when its count is non-zero.
    /// Each `set_*`, `same_*` and `changed_*` kind is one per decision on its
    /// path; `own_key` and `duplicate_key` are counted in addition to the
    /// kind of the decision they qualify. `connect_request_known_addr` is not
    /// a decision about the connection's key and is counted on its own.
    ///
    /// An outbound connection is bound to the key it was dialled with
    /// (`set_dialed`). An inbound connection that matched an expected-inbound
    /// registration is bound to the key the connect op dialled
    /// (`expected_inbound_bound`), or, when the registration carried no key,
    /// starts with none (`expected_inbound_unbound`). Any other inbound
    /// connection starts with no key, so its first key is counted as
    /// `set_connect_peer` or `set_connect_request`, whichever names the peer
    /// first. Both kinds of inbound match happen on a gateway, and on any
    /// node that accepts a reconnection from an address it already has a
    /// session with. A connection is bound to this node's own key only when
    /// a dial, a registration, a ConnectRequest or a ConnectPeer names that
    /// key, so `own_key` is expected to stay at zero.
    ///
    /// `changed_connect_request` and `changed_connect_peer` changed meaning
    /// when a connection's identity became fixed at establishment: they now
    /// count a ConnectRequest that closed the connection and a ConnectPeer
    /// that was refused. Before that change they counted a connection's key
    /// being replaced or promoted under another key, so their values are not
    /// comparable across node versions.
    pub(crate) enum ConnIdentity {
        /// An outbound connection was established and bound to the key
        /// it was dialled with.
        SetDialed => "set_dialed",
        /// A QUIC-native connection was established and bound to the key its
        /// peer proved in the TLS handshake (`IdentitySource::Proven`).
        SetProven => "set_proven",
        /// An inbound connection matched an expected-inbound registration and
        /// was bound to the key the connect op dialled, which the
        /// registration carried. The match is by address only, so this
        /// binding is a claim (see `claim_held`).
        ExpectedInboundBound => "expected_inbound_bound",
        /// An inbound connection matched an expected-inbound registration
        /// that carried no key, so it starts with none, like an unexpected
        /// one.
        ExpectedInboundUnbound => "expected_inbound_unbound",
        /// A ConnectRequest gave the joiner key of a connection that had none.
        SetConnectRequest => "set_connect_request",
        /// A ConnectRequest named the key the connection already had.
        SameConnectRequest => "same_connect_request",
        /// A ConnectRequest named a key other than the one the connection is
        /// bound to or waiting for. The connection keeps its key: the request
        /// is dropped and the connection closed.
        ChangedConnectRequest => "changed_connect_request",
        /// A ConnectRequest gave the joiner a known address equal to the
        /// connection's remote address, or an unspecified one, rather than an
        /// unknown one. It is not an identity claim: nothing is bound. The
        /// request is passed on only if the address is the connection's own and
        /// it names the key the connection is bound to; otherwise it is dropped
        /// and the connection kept.
        ConnectRequestKnownAddr => "connect_request_known_addr",
        /// A ConnectPeer for an existing connection gave the key of a
        /// connection that had none.
        SetConnectPeer => "set_connect_peer",
        /// A ConnectPeer for an existing connection named the key it had.
        SameConnectPeer => "same_connect_peer",
        /// A ConnectPeer for an existing connection named a key other than the
        /// one it is bound to or waiting for. The connection keeps its key and
        /// is not promoted; the connect op is told the connection failed.
        ChangedConnectPeer => "changed_connect_peer",
        /// A ConnectPeer promoted a connection under a key other than the one
        /// recorded for it. No longer recorded: a connection's key is bound
        /// once and a ConnectPeer naming another is refused
        /// (`changed_connect_peer`). Kept, always zero, so readers of the
        /// snapshot that expect the field still parse it.
        ChangedRingPromotion => "changed_ring_promotion",
        /// An attempt to bind a key to a connection (a dial, an
        /// expected-inbound match or a ConnectRequest) was refused because
        /// another open connection, heard from within the last 30 s, is bound
        /// to it. Counted per attempt, so
        /// a connection whose peer repeats its ConnectRequest counts once per
        /// request. The claiming connection stays without an identity, with
        /// the claim kept pending until the holder closes or goes quiet
        /// (`pending_claim_bound`); a ConnectRequest carrying the claim is
        /// dropped.
        ClaimHeld => "claim_held",
        /// A claim held back by `claim_held` was bound later, on the
        /// connection that made it, after the connection holding its key
        /// closed (on its own, or replaced: `quiet_holder_replaced`).
        PendingClaimBound => "pending_claim_bound",
        /// A connection bound to a key that a newer connection claimed had not
        /// been heard from within 30 s, and was closed so the claim could be
        /// bound. Counted on the closed connection.
        QuietHolderReplaced => "quiet_holder_replaced",
        /// A claim held back by `claim_held` had waited more than three
        /// times the 30 s hold window behind a holder that is still heard
        /// from. Counted once per claim, on the waiting connection. Two
        /// sessions with one peer established at the same time can stay
        /// crossed this way (each side binds the one the other keeps
        /// waiting). An upper bound on crossed sessions: any claim that
        /// waits this long behind a live holder is counted, crossed or not.
        ClaimHeldLong => "claim_held_long",
        /// A connection was bound to this node's own key, on any path.
        OwnKey => "own_key",
        /// A key was bound to a connection while another open connection was
        /// still bound to it. No longer recorded: a key is bound to one
        /// connection at a time, and a second one waits (`claim_held`). Kept,
        /// reading zero, so readers of the snapshot that expect the field
        /// still parse it; releases before the rule recorded it in the
        /// hundreds per version, so its drop to zero is also the
        /// before-and-after comparison for the rule. `changed_ring_promotion`
        /// is kept, always zero, for the same reason.
        DuplicateKey => "duplicate_key",
        /// Cleanup ran for a connection whose key is mapped to a different
        /// connection. That connection keeps the mapping and the peer's
        /// state. Counted on transport close, on an explicit drop, on the
        /// unpromoted-connection sweep and when a new connection at the same
        /// address replaces the entry; not on the cleanup when the event loop
        /// shuts down. Not expected to be recorded: a key is bound to one
        /// connection at a time, and the map points at it.
        TeardownKeyElsewhere => "teardown_key_elsewhere",
        /// Cleanup, on the same paths, ran for a connection with no bound
        /// key, so no per-peer cleanup ran for it.
        TeardownUnidentified => "teardown_unidentified",
        /// Cleanup, on the same paths, ran for a connection whose key is not
        /// mapped to any connection. Not expected to be recorded, since the
        /// map holds every bound key; the cleanup then runs the per-peer
        /// cleanup unless the key is in the ring at another address.
        TeardownKeyUnmapped => "teardown_key_unmapped",
        /// A connection was promoted into the ring under a key other than
        /// the one bound to it, or with no key bound. Its transport is not
        /// given the key. Not expected to be recorded: a connection is
        /// promoted only under the key bound to it.
        PromotionKeyMismatch => "promotion_key_mismatch",
        /// A connection's transport, holding no peer key, was given the key
        /// the connection was promoted under (an inbound connection).
        TransportKeySet => "transport_key_set",
        /// A connection's transport was given, at promotion, the key it
        /// already held (the key it dialled).
        TransportKeySame => "transport_key_same",
        /// A connection's transport was given, at promotion, a key other
        /// than the one it holds. It keeps the key it holds. Not expected to
        /// be recorded.
        TransportKeyRefused => "transport_key_refused",
        /// The node handed a promoted connection's peer key to the
        /// connection's task, to give to its transport (only with a QUIC
        /// endpoint). Compare with `transport_key_set` + `_same` + `_refused`,
        /// which the transport counts when it takes the key.
        TransportKeySent => "transport_key_sent",
        /// A promoted connection's peer key could not be handed to the
        /// connection's task within 1 s (its channel stayed full), so its
        /// transport holds no key from the promotion. Not re-sent.
        TransportKeyUndelivered => "transport_key_undelivered",
    }
}

labelled_counters! {
    /// Why an inbound stream was refused or evicted. Each has its own
    /// counter because each has a different remedy.
    pub(crate) enum InboundStreamOutcome {
        /// Refused: declared length 0 or above `MAX_STREAM_TOTAL_BYTES`.
        RefusedInvalidLength => "refused_invalid_length",
        /// Refused: the connection's byte allowance was full.
        RefusedConnectionBytes => "refused_connection_bytes",
        /// Refused: the connection's stream count was full.
        RefusedConnectionStreams => "refused_connection_streams",
        /// Connection closed: a refused stream could not be remembered, because
        /// the connection already had as many refused streams outstanding as are
        /// remembered.
        ClosedTooManyRefusals => "closed_too_many_refusals",
        /// Evicted: no new data within the idle timeout.
        EvictedIdle => "evicted_idle",
        /// Evicted: past its age limit.
        EvictedAge => "evicted_age",
        /// A QUIC stream cancelled because its id was already used, on either
        /// path, or a UDP stream refused because a QUIC stream holds its id.
        /// Only a faulty peer or a bug sends one.
        StreamIdOnBothPaths => "stream_id_on_both_paths",
        /// Neither a refusal nor an eviction, and not a limit being hit: a
        /// complete stream, of either path, still held past its age limit by a
        /// consumer that has not let go. Nothing evicts one. Read it as a
        /// consumer that is slow to take what it was given.
        CompleteChargePastAge => "complete_charge_past_age",
        /// Evicted: below its minimum progress rate
        /// (`peer_connection::streaming::stream_below_floor`).
        EvictedBelowRate => "evicted_below_rate",
    }
}

labelled_counters! {
    /// Why an outbound NAT traversal was started. Internal only (never on the
    /// wire). Exported per period as `nat_attempts_<label>` and
    /// `nat_established_<label>`, and on each `NatFailureSample`. A dial to a
    /// configured gateway is `Gateway` whichever path started it.
    pub(crate) enum NatAttemptOrigin {
        /// A CONNECT joiner dialling an acceptor that already started punching.
        ConnectJoiner => "connect_joiner",
        /// A CONNECT acceptor punching towards the joiner it just accepted.
        ConnectAcceptor => "connect_acceptor",
        /// A dial to a configured gateway (bootstrap, or any other path).
        Gateway => "gateway",
        /// The event loop had a message for a non-gateway peer that the ring
        /// still lists but has no transport to (the connection was lost), and
        /// dialled it to send the message. The remote is usually not
        /// expecting us, so this works only if it still holds our session.
        /// Cached-peer joins never dial at all (#5954), so they are not here.
        /// Also the tag for callers that use the transport directly (tests,
        /// benchmarks), which have no origin.
        RingPeerNoTransport => "ring_peer_no_transport",
    }
}

labelled_counters! {
    /// An intro packet a non-gateway dropped because no connection or
    /// traversal exists for its exact address. Exactly one per dropped intro;
    /// exported per period as `stray_intro_<label>`.
    pub(crate) enum StrayIntro {
        /// The same address had an outbound traversal time out (failure kind
        /// `no_response`, `undecryptable` or `incomplete`) in the last
        /// `STRAY_INTRO_WINDOW` (10 s): the remote punched after we gave up.
        /// Other failures (version mismatch, send error, ...) are not
        /// remembered, even when their attempt ran to the deadline. Checked
        /// first, as the more specific match. If more than
        /// `MAX_RECENT_TRAVERSAL_FAILURES` failed within the window, the
        /// oldest were forgotten early and their late intros count as another
        /// kind; `stray_intro_failures_evicted` counts how often.
        AfterDeadline => "after_deadline",
        /// A traversal to the same IP on another port is running. Either the
        /// remote's NAT mapped it to a port we are not punching
        /// (endpoint-dependent mapping) and our NAT let the packet through, or
        /// a DIFFERENT peer shares that IP (CGNAT, several peers behind one
        /// NAT). This counter cannot tell the two apart, so it is not direct
        /// evidence of endpoint-dependent mapping on its own.
        SameIpOtherPort => "same_ip_other_port",
        /// Neither.
        Other => "other",
    }
}

labelled_counters! {
    /// How the demultiplexer classified an inbound datagram by its first
    /// byte. Exactly one per datagram received; exported per period as
    /// `demux_<label>`.
    pub(crate) enum DemuxClass {
        /// First byte is a type byte the UDP transport uses (`0x01` or
        /// `0x02`). Passed on to the listener unchanged.
        Legacy => "legacy",
        /// First byte has the QUIC fixed bit or long-header bit set (mask
        /// `0xC0`) and is not a UDP transport type byte. Dropped, or queued
        /// for the QUIC ingress when one is enabled (see
        /// [`QuicIngressOutcome`]).
        Quic => "quic",
        /// Anything else, including an empty datagram. Dropped.
        Other => "other",
    }
}

labelled_counters! {
    /// What the demultiplexer did with a QUIC-class datagram
    /// ([`DemuxClass::Quic`]). Exactly one per such datagram; exported per
    /// period as `quic_ingress_<label>`. Every node counts `no_ingress` until
    /// a QUIC endpoint is running (#5940).
    pub(crate) enum QuicIngressOutcome {
        /// Queued for the QUIC endpoint.
        Forwarded => "forwarded",
        /// Dropped: its source address is not in the ingress allow-set.
        NotAllowed => "not_allowed",
        /// Dropped: the ingress queue was full.
        QueueFull => "queue_full",
        /// Dropped: the datagrams already queued from this source address
        /// filled its share of the queue (`demux::QUIC_INGRESS_PER_SOURCE_DATAGRAMS`),
        /// so one source cannot take the whole queue from the others.
        SourceFull => "source_full",
        /// Dropped: no QUIC ingress is enabled, or its receiver is gone.
        NoIngress => "no_ingress",
        /// Dropped: only the queue's reserve for quiet sources was free
        /// (`demux::QUIC_INGRESS_QUIET_RESERVE`) and this source already had
        /// `demux::QUIC_INGRESS_QUIET_SOURCE_DATAGRAMS` or more queued.
        ReserveFull => "reserve_full",
    }
}

labelled_counters! {
    /// The application error code this node closed a QUIC connection with
    /// (`quic::error::close_code`, which also maps each to its wire value).
    /// Exactly one per connection this node closed; exported per period as
    /// `quic_close_sent_<label>`. Zero while QUIC carries no traffic.
    pub(crate) enum QuicCloseCode {
        /// The node dropped the peer (or the connection's handle).
        NodeDroppedPeer => "node_dropped_peer",
        /// Downgrade: the peer should fall back to UDP.
        Downgrade => "downgrade",
        /// The peer proved a key this node does not have on record for it.
        IdentityMismatch => "identity_mismatch",
        /// This side reset too many sends on the connection
        /// (`quic::recycle::SEND_ABORT_LIMIT`).
        SendAbortLimit => "send_abort_limit",
        /// The peer kept sending but acknowledged none of this side's
        /// packets for `quic::recycle::ACK_WATCH_WINDOW`.
        PeerNotAcknowledging => "peer_not_acknowledging",
        /// A control frame this node cannot read arrived while the path was
        /// being set up (an unknown version or type).
        ControlRefused => "control_refused",
        /// This node's UDP session to the peer ended, so the path went with
        /// it.
        SessionEnded => "session_ended",
        /// A path with no data closed so the next attempt carries the data
        /// bit that came on while it was up (the ramp). Not a fallback.
        RecycleForData => "recycle_for_data",
        /// The peer held more of this node's QUIC buffer budget than it
        /// allows (its gaps past the cap a second time).
        OverBudget => "over_budget",
        /// A native connection's peer sent a `Hello` with a version this node
        /// cannot talk to.
        VersionIncompatible => "version_incompatible",
        /// A native connection's peer sent a malformed or oversized `Hello`.
        HelloRefused => "hello_refused",
    }
}

labelled_counters! {
    /// What a QUIC upgrade negotiation decided, counted by the code making
    /// the decision (`quic::upgrade::machine::Outcome`, recorded by the
    /// driver) or, for the last three, where the event is seen. Exported per
    /// period as `quic_upgrade_<label>`.
    ///
    /// Success rate on eligible pairs: `established_as_offerer` over
    /// `accepted` (attempts the peer accepted, by its Accept or, if that was
    /// lost, by its connection), reported beside `offered` and
    /// `declined_uncharged`. Offers repeat every 60 s while a peer
    /// answers Busy, NotReady or Backoff, so a per-offer rate is not
    /// meaningful. `accept_sent` and `established` also count the client
    /// side. Zero while QUIC is off.
    pub(crate) enum QuicUpgradeOutcome {
        /// This node sent an Offer.
        Offered => "offered",
        /// The peer accepted this node's Offer.
        Accepted => "accepted",
        /// This node accepted the peer's Offer.
        AcceptSent => "accept_sent",
        /// A path became active on this node's evidence (either role).
        Established => "established",
        /// As `established`, for a path this node offered (the server).
        EstablishedAsOfferer => "established_as_offerer",
        /// An Offer got no reply in time.
        NoReply => "no_reply",
        /// A setup stage ran out of time.
        Timeout => "timeout",
        /// The connection failed during setup, or a send of setup failed.
        HandshakeFailed => "handshake_failed",
        /// The key proved on the path is not the key on record. Counted on
        /// both ends: a peer's close with the identity-mismatch code ends
        /// this node's attempt as `identity_mismatch` too, so a sum across
        /// the fleet counts one mismatch up to twice.
        IdentityMismatch => "identity_mismatch",
        /// Both sides acted as server, or the keys were equal.
        RoleConflict => "role_conflict",
        /// The `allow_peer` set was full.
        AllowSetFull => "allow_set_full",
        /// The key was already allowed for another address.
        KeyConflict => "key_conflict",
        /// A control frame this node cannot read ended the setup.
        ControlRefused => "control_refused",
        /// A peer below the version floor was not offered.
        IneligibleVersion => "ineligible_version",
        /// The peer declined this node's Offer, by reason.
        DeclinedDisabled => "declined_disabled",
        DeclinedBackoff => "declined_backoff",
        DeclinedBusy => "declined_busy",
        DeclinedNotReady => "declined_not_ready",
        /// A reason this node does not know.
        DeclinedUnknown => "declined_unknown",
        /// A decline of any reason that the machine did not charge to the
        /// peer's backoff (Busy, NotReady, Backoff).
        DeclinedUncharged => "declined_uncharged",
        /// This node declined the peer's Offer, by reason. Counted when the
        /// decline passes the rate gate; one the gate holds back is not.
        DeclineSentDisabled => "decline_sent_disabled",
        DeclineSentBackoff => "decline_sent_backoff",
        DeclineSentBusy => "decline_sent_busy",
        DeclineSentNotReady => "decline_sent_not_ready",
        /// A peer's upgrade message was dropped because the session's inbox
        /// was full. A closed inbox (the session is ending) is not counted.
        InboxOverflow => "inbox_overflow",
        /// A QUIC connection attempt reached no session, a full or closed
        /// session inbox, or no attempt waiting for it, and was ignored. It
        /// counts attempts that reached this node, not dials: a client
        /// retransmits its Initial, and each one that arrives can count.
        AttemptUnrouted => "attempt_unrouted",
        /// A QUIC connection attempt whose source address was not yet
        /// validated: a Retry was attempted and the attempt did not take the
        /// waiting slot. The Retry is not known to have been sent; a refused
        /// send is `quic_send_refused`. An upgrade with no loss counts one.
        /// Each Initial that arrives unvalidated counts, whoever sent it.
        AttemptRetried => "attempt_retried",
        /// A session's driver or a path's pump panicked.
        TaskPanicked => "task_panicked",
        /// The peer closed the connection of an attempt that was not yet
        /// active with a downgrade-class code. After activation the same
        /// close is `quic_fallback_downgrade_rx`.
        SetupDowngraded => "setup_downgrade_rx",
        /// The QUIC endpoint went down under an attempt that was not yet
        /// active. After activation it is `quic_fallback_endpoint_down`.
        SetupEndpointDown => "setup_endpoint_down",
        /// The UDP session ended under an attempt that was not yet active
        /// (a peer restart or a dropped connection). Together with the
        /// setup outcomes above it accounts for an `accepted` that never
        /// reached `established_as_offerer`.
        SessionEndedSetup => "session_ended_setup",
        /// The UDP session ended under a path that was active, or one
        /// waiting out a protocol recheck after it was. Not a `quic_fallback`.
        SessionEndedActive => "session_ended_active",
    }
}

labelled_counters! {
    /// Why a QUIC path that had been active ended and traffic stayed on UDP,
    /// as the upgrade machine decided. Exported per period as
    /// `quic_fallback_<label>`. An attempt that ended before it was active is
    /// not here; see `quic_upgrade_*`. The UDP session ending under a path is
    /// `quic_upgrade_session_ended_active`.
    /// A close this node sent reaches the machine as a lost connection; it is
    /// counted by the reason the closer recorded (`liveness_tx`, `closed_tx`),
    /// and its code by `quic_close_sent_*`; the codes sent
    /// by the peer are `downgrade_rx`, with the raw code in
    /// `quic_close_received_*`. A key mismatch is
    /// `quic_upgrade_identity_mismatch`.
    pub(crate) enum QuicFallback {
        /// The path timed out idle.
        Idle => "idle",
        /// The connection was lost or reset, or a send on it failed.
        Reset => "reset",
        /// A QUIC protocol error ended it.
        Protocol => "protocol",
        /// The peer closed it with a downgrade-class code.
        DowngradeReceived => "downgrade_rx",
        /// The QUIC endpoint went down.
        EndpointDown => "endpoint_down",
        /// The peer closed it with `session_ended`: its UDP session to this
        /// node ended (it pruned the connection or restarted). Peer churn,
        /// not a QUIC failure. A peer on a release before the code sends
        /// `downgrade` in the same case, which counts as `downgrade_rx`.
        SessionEndedReceived => "session_ended_rx",
        /// The peer closed it with `over_budget`: this node held more of the
        /// peer's QUIC buffer budget than it allows. A peer on a release
        /// before the code does not send it.
        OverBudgetReceived => "over_budget_rx",
        /// This node closed it because the peer stopped making progress on
        /// it: an acknowledgement-watch rule (`quic_stall_close_<stall>`
        /// says which) or the stalled-sends count. Counted as `reset` by
        /// releases before the label.
        LivenessClosed => "liveness_tx",
        /// This node closed it for another recorded reason: too many reset
        /// sends, the peer over its buffer budget, refused data, or a
        /// panicked receive task. Counted as `reset` by releases before the
        /// label.
        LocallyClosed => "closed_tx",
    }
}

labelled_counters! {
    /// How long an active QUIC path lasted when it ended. Exported per period
    /// as `quic_path_age_at_close_<label>`.
    pub(crate) enum QuicPathAge {
        /// Under 1 minute.
        Lt1M => "lt_1m",
        /// 1 minute to under 10 minutes (`STABLE_PATH`).
        Lt10M => "lt_10m",
        /// 10 minutes to under 1 hour.
        Lt1H => "lt_1h",
        /// 1 hour to under 1 day.
        Lt1D => "lt_1d",
        /// 1 day or more.
        Ge1D => "ge_1d",
    }
}

/// The side a node had in a CONNECT: the joiner dials the acceptors its
/// request was routed to; the acceptor dials back the joiner it accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NativeConnectSide {
    Joiner,
    Acceptor,
}

/// The comparison arm of a CONNECT's transport decision (QUIC-NATIVE-CONNECT
/// 3.2). Only pairs where both ends offered are in an arm.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ConnectArm {
    /// Both offered, the offer's `min` was above 0 and the pair's bucket was
    /// below it: the pair dials native.
    Treated,
    /// Both offered and the bucket was at or above `min` (every pair when
    /// `min` is 0): the pair dials UDP BECAUSE of the slice.
    Control,
}

labelled_counters! {
    /// Outcomes of the CONNECT dials of each [`ConnectArm`], by the side this
    /// node had, counted once per dial that ended: `attempts` for every one,
    /// `established` for those that gave a connection. Exported per period as
    /// `connect_arm_<label>`. A control UDP dial counts only when it was the
    /// decided transport; the UDP dial that follows a failed native setup (the
    /// rescue) and one run beside a native dial are in no arm.
    ///
    /// Joiner control includes pairs where the acceptor already held a
    /// transport to the joiner and reused it without dialling (the joiner
    /// cannot see that), and is a subset of control by the bucket rule; use the
    /// acceptor's control counters for rates. The acceptor's attempt is counted
    /// when its dial starts, the joiner's when its dial ends.
    pub(crate) enum ConnectArmCounter {
        TreatedAttemptsJoiner => "treated_attempts_joiner",
        TreatedEstablishedJoiner => "treated_established_joiner",
        TreatedAttemptsAcceptor => "treated_attempts_acceptor",
        TreatedEstablishedAcceptor => "treated_established_acceptor",
        ControlAttemptsJoiner => "control_attempts_joiner",
        ControlEstablishedJoiner => "control_established_joiner",
        ControlAttemptsAcceptor => "control_attempts_acceptor",
        ControlEstablishedAcceptor => "control_established_acceptor",
    }
}

impl ConnectArmCounter {
    /// The counter for a dial of `arm` as `side`: its attempts counter, or
    /// its established counter.
    fn of(arm: ConnectArm, side: NativeConnectSide, established: bool) -> Self {
        use ConnectArmCounter as C;
        match (arm, side, established) {
            (ConnectArm::Treated, NativeConnectSide::Joiner, false) => C::TreatedAttemptsJoiner,
            (ConnectArm::Treated, NativeConnectSide::Joiner, true) => C::TreatedEstablishedJoiner,
            (ConnectArm::Treated, NativeConnectSide::Acceptor, false) => C::TreatedAttemptsAcceptor,
            (ConnectArm::Treated, NativeConnectSide::Acceptor, true) => {
                C::TreatedEstablishedAcceptor
            }
            (ConnectArm::Control, NativeConnectSide::Joiner, false) => C::ControlAttemptsJoiner,
            (ConnectArm::Control, NativeConnectSide::Joiner, true) => C::ControlEstablishedJoiner,
            (ConnectArm::Control, NativeConnectSide::Acceptor, false) => C::ControlAttemptsAcceptor,
            (ConnectArm::Control, NativeConnectSide::Acceptor, true) => {
                C::ControlEstablishedAcceptor
            }
        }
    }
}

labelled_counters! {
    /// How a QUIC-native connection setup ended, counted where the setup
    /// decides it (`QuicUpgrades::setup_native`), one per setup. Exported per
    /// period as `connect_native_setup_<label>`. Zero until the connect op
    /// asks for native connections (`connect::native::NATIVE_DIAL_READY`, true
    /// since A+ step 1).
    pub(crate) enum NativeSetupOutcome {
        /// The setup gave a connection, after the Hello exchange.
        Established => "established",
        /// Less than `setup::MIN_WINDOW_LEFT` of the window was left.
        TooLate => "too_late",
        /// The destination's punch budget was spent.
        OverBudgetDestination => "over_budget_destination",
        /// The node's punch budget was spent.
        OverBudgetNode => "over_budget_node",
        /// The punch budget's table had no destination it could forget.
        OverBudgetTable => "over_budget_table",
        /// The node already ran `QuicPolicy::native_setups_max` setups.
        SetupsFull => "setups_full",
        /// A native setup from this address was already waiting.
        AlreadyWaiting => "already_waiting",
        /// The QUIC allow-set was full.
        AllowSetFull => "allow_set_full",
        /// The address was allowed for another key or kind.
        KeyConflict => "key_conflict",
        /// The peer's key cannot be used in a QUIC handshake.
        UnusableKey => "unusable_key",
        /// No connection within the window.
        TimedOut => "timed_out",
        /// The handshake failed (TLS, the dial, or the connection).
        HandshakeFailed => "handshake_failed",
        /// A Hello was refused, by this node or the peer.
        HelloRefused => "hello_refused",
        /// The two versions cannot talk to each other.
        HelloVersion => "hello_version",
        /// The Hello exchange ran out of time or lost its connection.
        HelloLost => "hello_lost",
        /// The node has no QUIC upgrades hub (no endpoint, policy or task
        /// registrar), so it cannot set one up.
        Unavailable => "unavailable",
        /// QUIC-native connections are disabled by local policy (mode,
        /// breaker, `quic-max-paths = 0`, or endpoint unavailable).
        Disabled => "disabled",
        /// Every QUIC path permit (`quic-max-paths`) is held.
        PathsFull => "paths_full",
    }
}

labelled_counters! {
    /// How a joiner's native join at a gateway marked native went (#5940,
    /// phase B), counted by the handshake driver. Kept apart from
    /// [`NativeSetupOutcome`]'s `connect_native_setup_<label>`, which the
    /// peer-to-peer comparison reads. Exported per period as
    /// `gateway_native_join_<label>`. Counts only joins to a gateway the
    /// index marks native (`connect::native::GATEWAY_NATIVE_JOIN_PERCENT` is
    /// 100); zero while no gateway is marked.
    pub(crate) enum GatewayNativeJoin {
        /// The native attempt gave a connection, after the Hello exchange.
        Established => "established",
        /// The native attempt gave no connection (the legacy join runs next
        /// while `breaker::udp_fallback()` is true).
        Failed => "failed",
        /// The legacy join after a failed native attempt connected: a join
        /// that would be lost once there is no legacy join.
        FallbackConnected => "fallback_connected",
        /// The legacy join after a failed native attempt failed too.
        FallbackFailed => "fallback_failed",
        /// The gateway is marked native, but a recent native failure with it
        /// sent this join straight to legacy
        /// (`connect::native::GATEWAY_NATIVE_FAILURE_COOLDOWN`).
        SkippedCooldown => "skipped_cooldown",
    }
}

labelled_counters! {
    /// How long a joiner's join took, from the start of the native attempt
    /// to a connection, whichever join gave it (#5940, phase B): a
    /// fallback's time includes the failed native attempt. ONLY joins that
    /// tried native first are timed. A join to a marked gateway that went
    /// straight to UDP (cooldown, outside the slice) is not, so these
    /// counters have no legacy control arm; compare against the
    /// [`GatewayNativeJoin`] counts instead (`established`,
    /// `fallback_connected`, `fallback_failed`, `skipped_cooldown`). Joins
    /// that gave no connection are not counted. Exported per period as `gateway_native_join_time_<label>`.
    pub(crate) enum GatewayNativeJoinTime {
        /// Under 1 second.
        Lt1S => "lt_1s",
        /// 1 to under 2 seconds.
        Lt2S => "lt_2s",
        /// 2 to under 5 seconds.
        Lt5S => "lt_5s",
        /// 5 to under 10 seconds.
        Lt10S => "lt_10s",
        /// 10 to under 20 seconds.
        Lt20S => "lt_20s",
        /// 20 seconds or more.
        Ge20S => "ge_20s",
    }
}

impl GatewayNativeJoinTime {
    /// The bucket for a join that took `took`.
    pub(crate) fn bucket(took: std::time::Duration) -> Self {
        match took.as_millis() {
            0..1_000 => Self::Lt1S,
            1_000..2_000 => Self::Lt2S,
            2_000..5_000 => Self::Lt5S,
            5_000..10_000 => Self::Lt10S,
            10_000..20_000 => Self::Lt20S,
            _ => Self::Ge20S,
        }
    }
}

labelled_counters! {
    /// What a gateway's admission of native joins from sources it was not
    /// told about did (`quic::admission`, #5940 A7b): per datagram from such
    /// a source, then per connection attempt, then per admitted connection.
    /// Exported per period as `quic_gateway_admission_<label>`. Zero on a
    /// node that is not a gateway; on a gateway (admission is on, `admission::GATEWAY_NATIVE_ADMISSION`)
    /// it counts every unknown source that sends QUIC datagrams, scanners included.
    pub(crate) enum GatewayAdmission {
        /// A datagram was queued for the endpoint.
        Queued => "queued",
        /// A datagram was dropped: the queue for unknown sources was full.
        QueueFull => "queue_full",
        /// A datagram was dropped: a short header.
        ShortHeader => "short_header",
        /// A datagram was dropped: shorter than a client Initial.
        Runt => "runt",
        /// A datagram was dropped: a QUIC version the endpoint does not speak.
        UnknownVersion => "unknown_version",
        /// A datagram was dropped: a long header of a type other than Initial.
        NotInitial => "not_initial",
        /// An attempt without a Retry token was answered with a Retry.
        Retried => "retried",
        /// An attempt was ignored: its address had one admitted within a second.
        ThrottledAddress => "throttled_address",
        /// An attempt was ignored: the node's rate was spent.
        ThrottledGlobal => "throttled_global",
        /// An attempt was ignored: the gateway restart join ramp
        /// (`transport::ramp`) had no slot left this second.
        ThrottledRamp => "throttled_ramp",
        /// An attempt was ignored: the allow-set was full.
        AllowSetFull => "allow_set_full",
        /// An attempt was admitted: recorded against both limits.
        Admitted => "admitted",
        /// An admission was given back before its handshake started (the
        /// allow-set full, the attempt dropped on a full queue or at
        /// shutdown); `admitted - refunded` is the admissions used.
        Refunded => "refunded",
        /// An admitted attempt was dropped: the queue of joins waiting to
        /// start was full.
        JoinQueueFull => "join_queue_full",
        /// An admitted attempt's handshake failed or timed out.
        HandshakeFailed => "handshake_failed",
        /// A handshake completed without a proven client key.
        Unproven => "unproven",
        /// The Hello exchange failed.
        HelloFailed => "hello_failed",
        /// A joiner connection reached the end of admission and was handed
        /// to the node as an inbound connection (#5940, phase B).
        Joined => "joined",
        /// A joiner connection reached the end of admission, but the node's
        /// queue of handed-over joins was full (or the node gone), so it was
        /// closed.
        HandoffFull => "handoff_full",
        /// A joiner connection reached the end of admission after its QUIC
        /// stack was gone (the endpoint died and was rebuilt, or the node is
        /// stopping), so it was closed. Not a full queue: the rebuilt stack
        /// hands off its own joins.
        StackGone => "stack_gone",
        /// A joiner connection handed to the node sent no ConnectRequest in
        /// time, so the node closed it.
        NoConnectRequest => "no_connect_request",
        /// A join panicked; its task's owner caught it and goes on.
        JoinPanicked => "join_panicked",
        /// An attempt was ignored: no room for another joiner inside the
        /// node's QUIC connection cap (`admission`, `QuicPathPermits`), or
        /// the cap is not attached yet.
        JoinerCapFull => "joiner_cap_full",
        /// A datagram from an admitted, unpromoted joiner was dropped: the
        /// joiners' share of the ingress queue was full
        /// (`demux::QUIC_INGRESS_JOINER_DATAGRAMS`).
        JoinerShareFull => "joiner_share_full",
    }
}

labelled_counters! {
    /// What the Kleinberg connection evaluator did that differs from before
    /// #6347 (`topology::connection_evaluator`). Exported per period as
    /// `connect_evaluator_<label>`.
    pub(crate) enum EvaluatorEvent {
        /// A candidate was accepted although its own earlier entry, which
        /// the evaluator no longer compares it with, would have refused it.
        AcceptedOverOwnEntry => "accepted_over_own_entry",
        /// The window held more than its cap of candidates and dropped the
        /// lowest-scoring one.
        CapEviction => "cap_eviction",
    }
}

impl NativeSetupOutcome {
    /// Whether this end says native does not work on the path to that peer,
    /// so a UDP connection to the same peer after it is a rescue. A refusal
    /// by this node's own limits or policy (disabled, path cap, budget, setup
    /// cap, allow-set, window left, no hub) says nothing about the path, nor
    /// does a Hello the peer answered: the connection worked.
    pub(crate) fn says_native_failed_on_path(self) -> bool {
        match self {
            Self::TimedOut | Self::HandshakeFailed | Self::HelloLost => true,
            Self::Established
            | Self::TooLate
            | Self::OverBudgetDestination
            | Self::OverBudgetNode
            | Self::OverBudgetTable
            | Self::SetupsFull
            | Self::AlreadyWaiting
            | Self::AllowSetFull
            | Self::KeyConflict
            | Self::UnusableKey
            | Self::HelloRefused
            | Self::HelloVersion
            | Self::Unavailable
            | Self::Disabled
            | Self::PathsFull => false,
        }
    }
}

impl QuicPathAge {
    /// The bucket for a path that lasted `age`.
    pub(crate) fn bucket(age: std::time::Duration) -> Self {
        match age.as_secs() {
            0..60 => Self::Lt1M,
            60..600 => Self::Lt10M,
            600..3600 => Self::Lt1H,
            3600..86400 => Self::Lt1D,
            _ => Self::Ge1D,
        }
    }
}

/// Most establish-latency samples kept per period; `quic_establish_samples`
/// counts all of them.
const QUIC_ESTABLISH_SAMPLES_MAX: usize = 256;

labelled_counters! {
    /// What took most of a paced stream's gap between fragments, for a gap
    /// that reached the egress cap's long-wait threshold or its deadline.
    /// Exported per period as `egress_long_waits_<label>`,
    /// `egress_streams_abandoned_<label>` and `egress_streams_refused_<label>`.
    pub(crate) enum WaitCause {
        /// Sleeping for the node-wide cap.
        Cap => "cap",
        /// Sleeping for the connection's own bucket.
        Connection => "connection",
        /// Anything else, such as waiting for the congestion window.
        Other => "other",
    }
}

labelled_counters! {
    /// How a datagram the node sent was paced by the node-wide egress cap
    /// (`transport::egress_cap`). Exactly one per datagram sent while a cap
    /// is configured, recorded when it is charged after a successful send;
    /// exported per period as `egress_<label>`. Nothing is recorded without
    /// a cap.
    pub(crate) enum EgressDecision {
        /// A paced send (stream fragment) that did not have to wait.
        Immediate => "immediate",
        /// A paced send that waited for the bucket.
        Waited => "waited",
        /// A send that is never paced (handshake, short message, ACK,
        /// receipt, keepalive, Pong, retransmission). Charged at once, into
        /// debt if the bucket is empty.
        Unpaced => "unpaced",
    }
}

labelled_counters! {
    /// How long a CONNECT joiner held an acceptor in its dial queue between
    /// the acceptor's Response arriving and the dial being dispatched. The
    /// acceptor starts punching when it accepts and gives up after
    /// `NAT_TRAVERSAL_DEADLINE` (3 s), so a wait past that is a missed window.
    /// Exported per period as `dial_queue_wait_<label>`.
    pub(crate) enum DialQueueWait {
        /// Under 100 ms (dialled at once).
        Lt100Ms => "lt_100ms",
        /// 100 ms to under 1 s.
        Lt1S => "lt_1s",
        /// 1 s to under 3 s.
        Lt3S => "lt_3s",
        /// 3 s or more.
        Ge3S => "ge_3s",
    }
}

impl DialQueueWait {
    /// The bucket for a wait of `wait`.
    pub(crate) fn bucket(wait: std::time::Duration) -> Self {
        match wait.as_millis() {
            0..100 => Self::Lt100Ms,
            100..1000 => Self::Lt1S,
            1000..3000 => Self::Lt3S,
            _ => Self::Ge3S,
        }
    }
}

/// The inbound concurrency levels counted per period, in ascending order
/// (see [`TransportMetrics::record_inbound_concurrency`]). Fixed so the
/// series stays comparable across releases, and independent of
/// `quic::config::MAX_UNI_STREAMS`: 256 was the limit when the gauge was
/// added and stays as the top level; with the limit at 64, `ge_64` counts
/// the connections that would have reached it.
pub(crate) const INBOUND_CONCURRENCY_THRESHOLDS: [u32; 6] = [8, 16, 32, 64, 128, 256];

// The `inbound_concurrency_conns_ge_<T>` snapshot fields are read by
// position in the list above; reordering it would mislabel them.
const _: () = {
    let t = INBOUND_CONCURRENCY_THRESHOLDS;
    assert!(t[0] == 8 && t[1] == 16 && t[2] == 32 && t[3] == 64 && t[4] == 128 && t[5] == 256);
};

/// The inbound concurrency counts of one snapshot period. Guarded as a
/// whole by `TransportMetrics::inbound_concurrency`, so a snapshot drains a
/// consistent set (see [`TransportMetrics::record_inbound_concurrency`]).
#[derive(Debug, Default, Clone, Copy)]
struct InboundConcurrencyCounts {
    /// Connections with at least one sample this period.
    conns_sampled: u32,
    /// Connections whose peak this period reached each
    /// [`INBOUND_CONCURRENCY_THRESHOLDS`] entry, in that order.
    conns_ge: [u32; INBOUND_CONCURRENCY_THRESHOLDS.len()],
    /// Largest estimate on any connection this period.
    max: u32,
}

/// One connection's highest inbound concurrency estimate in the current
/// snapshot period. Owned by the connection's recv loop; see
/// [`TransportMetrics::record_inbound_concurrency`].
#[derive(Debug, Default)]
pub(crate) struct InboundConcurrencyPeak {
    /// The period (`TransportMetrics::inbound_concurrency_epoch`) `peak`
    /// belongs to; 0 before the first sample, which no period has.
    epoch: u64,
    peak: u32,
}

/// Accumulates transport metrics for periodic reporting.
///
/// Most counters are relaxed atomics, written without a lock. A few rare
/// records take a small `parking_lot::Mutex`: the NAT detail state
/// (observed addresses, failure samples) and the inbound concurrency
/// counts, whose common case (no new peak) is a lock-free fast path and
/// whose rare case (a connection's first sample of a period, or a new peak)
/// locks so the snapshot drains a consistent set (see
/// [`Self::record_inbound_concurrency`]). Metrics are accumulated until
/// `take_snapshot()` is called, which resets the counters.
///
/// # Thread Safety
///
/// This struct is designed for concurrent updates from multiple connections.
/// The snapshot operation is not atomic across all fields, but this is
/// acceptable for telemetry purposes.
///
/// # When Telemetry is Disabled
///
/// Metrics still accumulate (negligible overhead), but `take_snapshot()`
/// is never called since TelemetryWorker doesn't run.
#[derive(Debug)]
pub struct TransportMetrics {
    /// When [`Self::take_snapshot`] last reset the period counters. `None` if
    /// it never has, which is every node that does not report telemetry.
    period_reset_at: parking_lot::Mutex<Option<tokio::time::Instant>>,

    // Transfer counters (reset each snapshot)
    transfers_completed: AtomicU32,
    transfers_failed: AtomicU32,
    bytes_sent: AtomicU64,
    bytes_received: AtomicU64,

    // Cumulative wire-byte counters (never reset, used by the local dashboard).
    //
    // `cumulative_bytes_sent` is updated at the UDP socket layer for every
    // successful `send_to`, so it reflects every byte we put on the wire
    // including keep-alives, ACKs, NAT-traversal probes, and small control
    // messages.
    //
    // `cumulative_bytes_received` is updated post-authentication (see
    // `record_packet_received`), so it counts bytes from packets that pass
    // `try_decrypt_sym` against a symmetric session key (including a
    // handshake's completion ACK), plus intro packets that decrypt with our
    // static key on an existing connection (peer restart). The intro packet
    // that opens a connection is not counted.
    // Counting at the raw socket would let an attacker spoofing UDP source
    // addresses inflate this counter arbitrarily (#3999).
    cumulative_bytes_sent: AtomicU64,
    cumulative_bytes_received: AtomicU64,

    // Cumulative wire-packet counters (never reset). Metered at exactly the
    // same two call sites as the cumulative byte counters above, so the same
    // send-at-socket / receive-post-auth asymmetry applies. Kept here rather
    // than incremented as an OTel counter at the call site because these fire
    // once per UDP datagram — an observable counter reading these costs
    // nothing on the hot path.
    cumulative_packets_sent: AtomicU64,
    cumulative_packets_received: AtomicU64,

    // Cumulative outcome counters (never reset), incremented alongside the
    // period counters they shadow. They exist because the period counters are
    // `swap`ped to zero by `take_snapshot` for the legacy telemetry worker, so
    // an observable OTel counter reading those directly would report a
    // non-monotonic series whenever `telemetry-enabled` is also on.
    //
    // Deliberately a second counter rather than an `otel::record_*` call at
    // each site: a hand-placed mirror rots silently (#4009, #4010 —
    // `.claude/rules/bug-prevention-patterns.md`), while a counter the same
    // function already increments cannot drift from itself.
    cumulative_transfers_completed: AtomicU64,
    cumulative_transfers_failed: AtomicU64,
    cumulative_nat_attempts: AtomicU64,
    cumulative_nat_established: AtomicU64,
    cumulative_nat_failed_error: AtomicU64,
    cumulative_nat_failed_version: AtomicU64,
    /// Inbound streams refused admission or evicted, by reason (never reset).
    /// See [`InboundStreamOutcome`].
    cumulative_inbound_stream_outcomes: [AtomicU64; InboundStreamOutcome::COUNT],

    // Timing accumulators (for computing averages)
    total_transfer_time_ms: AtomicU64,

    // Throughput tracking
    peak_throughput_bps: AtomicU64,

    // LEDBAT stats (peak values during period)
    peak_cwnd_bytes: AtomicU32,
    min_cwnd_bytes: AtomicU32,
    cwnd_sum: AtomicU64,     // For computing average
    cwnd_samples: AtomicU32, // Number of samples

    // Slowdowns during period
    slowdowns_triggered: AtomicU32,

    // NAT hole-punch traversal counters (reset each snapshot).
    /// Outbound NAT traversal attempts started during the period.
    nat_traversal_attempts: AtomicU32,
    /// NAT traversal attempts that established a connection during the period.
    nat_traversal_established: AtomicU32,
    /// NAT traversal attempts that failed for a non-version reason during the
    /// period (unreachable / symmetric-NAT / generic transport error bucket).
    nat_traversal_failed_error: AtomicU32,
    /// NAT traversal attempts that failed due to a protocol version mismatch
    /// during the period.
    nat_traversal_failed_version: AtomicU32,

    // Per-peer wire-byte stats (bounded to MAX_TRACKED_PEERS entries).
    //
    // Receive side is metered post-authentication in
    // `transport::peer_connection::PeerConnection::recv` — only packets that
    // pass `try_decrypt_sym` for an established connection contribute. Send
    // side is metered at the socket layer because outbound targets are
    // controlled by us, not influenced by remote peers.
    //
    // When the table is full a new entry evicts the `PEER_EVICTION_BATCH`
    // least-recently-updated entries (LRU on `last_seen_tick`).
    per_peer_stats: crate::util::DecisionDashMap<SocketAddr, PeerTransferStats>,

    // Slow-path-only session refcounts and bounded closed-peer fence for
    // `per_peer_stats`. Hot-path updates hit `per_peer_stats.get(&addr)` and
    // never acquire this lock; slow-path updates take a shared read lock so
    // concurrent inserts/fenced probes do not serialize against each other.
    // Strict lock order: `peer_lifecycle` -> `per_peer_stats`.
    peer_lifecycle: parking_lot::RwLock<PeerLifecycle>,

    // Monotonically increasing tick stamped onto each per-peer entry on
    // update. Used purely for LRU ordering — no wall-clock semantics, so
    // simulation determinism is unaffected.
    per_peer_tick: AtomicU64,

    // Held for one eviction pass over `per_peer_stats`, so that concurrent
    // newcomers evict one batch between them. Taken after `peer_lifecycle`
    // and before any `per_peer_stats` shard, and nowhere else.
    per_peer_eviction: parking_lot::Mutex<()>,
    // Eviction passes so far: how often the per-peer table has overflowed.
    per_peer_eviction_passes: AtomicU64,

    // RTT tracking (in microseconds for precision)
    min_rtt_us: AtomicU64,
    max_rtt_us: AtomicU64,
    rtt_sum_us: AtomicU64,
    rtt_samples: AtomicU32,

    /// Loss / retransmission / ACK-overhead counters (reset each snapshot).
    /// Every write is a single relaxed `fetch_add`; see [`LossCounters`].
    loss: LossCounters,

    /// NAT hole-punch failure sub-reasons and the NAT-mapping signal (reset
    /// each snapshot). Written once per handshake, never per packet.
    nat_detail: NatDetailCounters,

    /// Stream transfers whose every fragment was acknowledged, and the
    /// time from stream start to the final ACK (reset each snapshot).
    transfers_acked: AtomicU32,
    transfer_ack_time_sum_ms: AtomicU64,
    transfer_ack_time_max_ms: AtomicU64,

    /// Listener-to-connection inbound packet channel: depth high-water mark
    /// and packets dropped because the channel was full (reset each snapshot).
    inbound_queue_depth_hwm: AtomicU32,
    inbound_queue_drops: AtomicU64,
    /// Gateway legacy intros dropped undecrypted because the global decrypt bucket was empty.
    gw_intro_bucket_drops: AtomicU64,
    /// Gateway legacy intros deferred because their sender group was demoted and the decrypt bucket was under half full.
    gw_intro_demotion_denials: AtomicU64,
    /// Pending gateway handshakes evicted to admit a newer one at the pending limit.
    gw_handshake_evictions: AtomicU64,
    /// Gateway legacy intros refused undecrypted because the current restart-ramp window had no slot left.
    gw_ramp_window_full_refusals: AtomicU64,
    /// Gateway legacy intros refused undecrypted because the sender's address group had used its share of the current restart-ramp window.
    gw_ramp_group_share_refusals: AtomicU64,
    /// Gateway legacy intros decrypted and then refused by the restart ramp's slot take (expected 0: the window-full check runs first).
    gw_ramp_refusals_after_decrypt: AtomicU64,
    /// Gateway legacy intros decrypted and admitted by the ramp but dropped because no session key could be drawn.
    gw_intro_no_session_key: AtomicU64,

    /// QUIC upgrade control messages received (#5940 e1, reset each
    /// snapshot).
    upgrade_control_received: AtomicU64,
    /// Never-reset twin of `upgrade_control_received`.
    cumulative_upgrade_control_received: AtomicU64,
    /// `Decline` replies `DeclineGate` held back (reset each snapshot).
    upgrade_decline_suppressed: AtomicU64,
    /// Never-reset twin of `upgrade_decline_suppressed`.
    cumulative_upgrade_decline_suppressed: AtomicU64,

    /// Packets that would have completed a handshake, dropped because they
    /// were not encrypted under that attempt's inbound session key; one
    /// count per packet, not per attempt (reset each snapshot). Two paths
    /// count here, unlabelled: the hole-punch side that answered the
    /// remote's intro, and the wait for the ack after answering an intro
    /// with one (a gateway admitting a joiner, or any peer accepting a
    /// restarted peer). Either way the drop does not end the handshake, so
    /// a later packet under that key still completes it before its
    /// deadline.
    handshake_unauthenticated_dropped: AtomicU64,

    /// Connection identity decisions this period, by [`ConnIdentity`]
    /// (reset each snapshot).
    conn_identity: [AtomicU32; ConnIdentity::COUNT],

    /// Times the QUIC endpoint went down while the node still held it (its
    /// driver future returned, or the QUIC socket adapter caught a panic),
    /// after which the node runs with QUIC off (reset each snapshot). At
    /// most one per endpoint.
    quic_endpoint_down: AtomicU64,
    /// QUIC endpoints whose socket adapter caught a panic, at most one per
    /// endpoint however often the fault repeats; each turns that endpoint
    /// off, unless the node had already released it (reset each snapshot).
    /// A panic in a path's receive task is not counted here
    /// (`receive_task_panicked`), and a panic in quinn's own driver code is
    /// not caught at all.
    quic_adapter_panicked: AtomicU64,
    /// Times the QUIC crash-loop breaker tripped at startup (reset each
    /// snapshot; at most one per process).
    quic_breaker_trips: AtomicU64,
    /// Sends the QUIC socket refused with `WouldBlock`, at the egress cap or
    /// a full socket buffer (reset each snapshot). A connection waits for
    /// write readiness before it sends, so this is chiefly a datagram quinn's
    /// endpoint made on its own (a Retry, a close, a reset): quinn drops it
    /// without retrying, and the peer's own retransmit is what recovers.
    quic_send_refused: AtomicU64,
    /// Whether the crash-loop breaker keeps QUIC off in this process (a
    /// state, never reset).
    quic_breaker_suppressed: AtomicBool,
    /// The QUIC endpoint's state, a [`QuicEndpointState`] as `u8` (a state,
    /// never reset).
    quic_endpoint_state: AtomicU8,
    /// QUIC-native connect offers this node built as joiner, at percent 0
    /// and above 0 (#5940; reset each snapshot).
    connect_native_offered_zero: AtomicU64,
    connect_native_offered_nonzero: AtomicU64,
    /// QUIC-native decisions this node made as acceptor for a request that
    /// carried an offer, by decision (reset each snapshot). One per accept: a
    /// relay accepts a transaction at most once, but a join re-routed to
    /// several acceptors counts at each of them, so these count decisions,
    /// not joins.
    connect_native_decided_native: AtomicU64,
    connect_native_decided_udp: AtomicU64,
    /// Responses deciding `Native` this node received as joiner and could not
    /// use: to a request with no offer or percent 0, or to a real offer when
    /// it can no longer dial native (reset each snapshot). Each failed that
    /// attempt.
    connect_native_decision_without_offer: AtomicU64,
    connect_native_decision_native_unsupported: AtomicU64,
    /// `Native` responses dropped unanswered once a CONNECT had refused as
    /// many acceptors as its acceptor limit (reset each snapshot). Not counted
    /// as failures above.
    connect_native_decision_over_cap: AtomicU64,
    /// Native setups this node did not admit as acceptor
    /// (`connect::native::NativeSetupAdmission`) (reset each snapshot). With
    /// UDP each is decided UDP (equal to the second count below); without
    /// UDP each declines the joiner (the first count below), and a refusal
    /// can also be for a joiner this node would have refused anyway, since
    /// the setup is admitted before `should_accept` is asked.
    connect_native_admission_refused: AtomicU64,
    /// Declines of a joiner as acceptor, without UDP, because this node could
    /// not admit its native setup: the CONNECT went on to another acceptor or
    /// was rejected (#6615). Per decline, so a retried request counts again,
    /// and a relay near the target that only skips its extra accept (its
    /// forward was already chosen) counts too, so this overstates how many
    /// CONNECTs were redirected (reset each snapshot). Always 0 while UDP
    /// exists.
    connect_native_setup_declined: AtomicU64,
    /// Native setups this node could not admit as acceptor and decided UDP
    /// for instead, which happens only while UDP exists (#6615) (reset each
    /// snapshot).
    connect_native_refused_decided_udp: AtomicU64,
    /// Control pairs this node left out of the connect arms as acceptor
    /// because it had no room for a native setup (reset each snapshot).
    connect_native_admission_control_dropped: AtomicU64,
    /// A UDP dial that followed a failed native setup connected, by the side
    /// this node had in the CONNECT (reset each snapshot).
    connect_native_rescued_by_udp_joiner: AtomicU64,
    connect_native_rescued_by_udp_acceptor: AtomicU64,
    /// A UDP dial that followed ANY failed native setup (a path failure, a
    /// local refusal, a Hello mismatch) connected, by side: every join a node
    /// without UDP would lose, which phase D's gate reads (reset each
    /// snapshot).
    connect_native_fallback_connected_joiner: AtomicU64,
    connect_native_fallback_connected_acceptor: AtomicU64,
    /// A native dial and the UDP dial beside it both connected, UDP first or
    /// native first; the native connection was kept (reset each snapshot).
    connect_native_both_dials_connected_udp_first: AtomicU64,
    connect_native_both_dials_connected_native_first: AtomicU64,
    /// Survivor-rule decisions, from any source: a native connection swapped
    /// in for a UDP one to the same peer, or a UDP connection dropped because
    /// a native one holds the peer (reset each snapshot).
    connect_native_survivor_swapped: AtomicU64,
    connect_native_survivor_udp_dropped: AtomicU64,
    /// Native setups to a proven destination charged to the punch allowance, those
    /// that found the allowance spent and fell back to the shared budget, and
    /// those the shared budget then refused (reset each snapshot).
    connect_native_punch_allowance_used: AtomicU64,
    connect_native_punch_allowance_exhausted_peer: AtomicU64,
    connect_native_punch_allowance_exhausted_node: AtomicU64,
    connect_native_punch_refused_proven: AtomicU64,
    connect_native_punch_refused_unproven: AtomicU64,
    /// The last offer this node built: level, percent and whether it was
    /// ready to dial native (a state, never reset).
    connect_native_offer_level: AtomicU8,
    connect_native_offer_percent: AtomicU8,
    connect_native_offer_ready: AtomicBool,
    /// QUIC connections this node closed, by [`QuicCloseCode`] (reset each
    /// snapshot). Counted when the close is queued, and only while it can
    /// still be sent (not after the endpoint went Down or its socket adapter
    /// caught a panic); a panic between the count and quinn's transmit can
    /// still leave a counted close unsent, so this is an upper bound.
    quic_close_sent: [AtomicU64; QuicCloseCode::COUNT],
    /// QUIC connections the peer (or the transport) ended with an application
    /// close, by [`QuicCloseCode`]; the last slot is a code this node does
    /// not know. One per connection, counted where quinn reports the close
    /// (reset each snapshot).
    quic_close_received: [AtomicU64; QuicCloseCode::COUNT + 1],
    /// Upgrade decisions this period, by [`QuicUpgradeOutcome`].
    quic_upgrade: [AtomicU64; QuicUpgradeOutcome::COUNT],
    /// Path fallbacks this period, by [`QuicFallback`].
    quic_fallback: [AtomicU64; QuicFallback::COUNT],
    /// Fallbacks this period that the UDP session's end followed, by the
    /// fallback's [`QuicFallback`].
    quic_churned_fallback: [AtomicU64; QuicFallback::COUNT],
    /// Fallbacks this period of paths that carried data when they ended, by
    /// [`QuicFallback`].
    quic_carried_fallback: [AtomicU64; QuicFallback::COUNT],
    /// Active paths that ended this period, by [`QuicPathAge`].
    quic_path_age: [AtomicU64; QuicPathAge::COUNT],
    /// QUIC-native setups this period, by [`NativeSetupOutcome`].
    connect_native_setup: [AtomicU64; NativeSetupOutcome::COUNT],
    /// The same, for the setups of a CONNECT's joiner and of its acceptor
    /// (the dial's origin). Every setup is in the total (`setup_native`, or
    /// `Unavailable` in the connection handler), but these are counted when the
    /// dial's result reaches `connect_outbound`, so they can be below it: a
    /// setup with another origin (a gateway join) is in the total only, and so
    /// is one whose dial future was dropped before its result.
    connect_native_setup_joiner: [AtomicU64; NativeSetupOutcome::COUNT],
    connect_native_setup_acceptor: [AtomicU64; NativeSetupOutcome::COUNT],
    /// CONNECT dials by arm and side, by [`ConnectArmCounter`].
    connect_arm: [AtomicU64; ConnectArmCounter::COUNT],
    /// Gateway admission of native joins this period, by [`GatewayAdmission`].
    quic_gateway_admission: [AtomicU64; GatewayAdmission::COUNT],
    /// Connection evaluator events this period, by [`EvaluatorEvent`].
    connect_evaluator: [AtomicU64; EvaluatorEvent::COUNT],
    /// Native gateway joins this period, by [`GatewayNativeJoin`].
    gateway_native_join: [AtomicU64; GatewayNativeJoin::COUNT],
    /// Why native gateway joins gave no connection this period, by
    /// [`NativeSetupOutcome`].
    gateway_native_join_failure: [AtomicU64; NativeSetupOutcome::COUNT],
    /// How long joins to gateways marked native took this period, by
    /// [`GatewayNativeJoinTime`].
    gateway_native_join_time: [AtomicU64; GatewayNativeJoinTime::COUNT],
    /// Establish latencies this period in ms (bounded), and how many there
    /// were.
    quic_establish_ms: parking_lot::Mutex<Vec<u64>>,
    quic_establish_samples: AtomicU64,
    /// Paths with a live attempt that is not active yet (state, never reset).
    quic_paths_offered_or_dialing: AtomicU64,
    /// Paths active on this node's evidence (state, never reset).
    quic_paths_active: AtomicU64,
    /// The flow-control window every QUIC connection of this node starts
    /// with, per direction (`quic::config::QuicSettings::window_bytes`, the
    /// floor): a state set when the endpoint is built, 0 without one. A data
    /// path's windows then move within the buffer budget
    /// (`quic_budget_*`, `quic_window_*`).
    quic_flow_control_window_bytes: AtomicU64,
    /// What QUIC paths' data sends and receives did (`quic_data`).
    pub(crate) quic_data: QuicDataCounters,

    /// The current snapshot period, starting at 1 and advanced by each
    /// `take_snapshot`. A connection's [`InboundConcurrencyPeak`] from an
    /// earlier period is reset on its next sample. Written only while
    /// `inbound_concurrency` is locked; read without the lock only by the
    /// fast path of `record_inbound_concurrency`.
    inbound_concurrency_epoch: AtomicU64,
    /// This period's inbound concurrency counts (reset each snapshot).
    inbound_concurrency: parking_lot::Mutex<InboundConcurrencyCounts>,

    /// Inbound streams refused or evicted this period, by reason (reset each
    /// snapshot). The never-reset twin is `cumulative_inbound_stream_outcomes`,
    /// which is what the OTel instrument observes.
    inbound_stream_outcomes: [AtomicU32; InboundStreamOutcome::COUNT],

    /// Outbound NAT traversals started / established this period, by
    /// [`NatAttemptOrigin`] (reset each snapshot). Each sums to its untagged
    /// `nat_traversal_*` twin; the cumulative totals are untagged.
    nat_attempts_by_origin: [AtomicU32; NatAttemptOrigin::COUNT],
    nat_established_by_origin: [AtomicU32; NatAttemptOrigin::COUNT],

    /// Intro packets a non-gateway dropped as unknown, by [`StrayIntro`]
    /// (reset each snapshot).
    stray_intros: [AtomicU32; StrayIntro::COUNT],
    /// Recent traversal failures forgotten early because the listener's
    /// table was full (reset each snapshot). Each can turn a later
    /// `AfterDeadline` intro into another kind.
    stray_intro_failures_evicted: AtomicU32,

    /// CONNECT joiner acceptor dials by time spent queued, by
    /// [`DialQueueWait`] (reset each snapshot).
    dial_queue_wait: [AtomicU32; DialQueueWait::COUNT],

    /// Inbound datagrams by [`DemuxClass`] (reset each snapshot). Counts
    /// every datagram the socket wrapper receives, legacy ones included, so
    /// the legacy share is visible.
    demux_packets: [AtomicU64; DemuxClass::COUNT],

    /// QUIC-class datagrams by [`QuicIngressOutcome`] (reset each snapshot).
    quic_ingress: [AtomicU64; QuicIngressOutcome::COUNT],

    /// Node-wide egress cap counters (reset each snapshot). Zero unless
    /// `total-bandwidth-limit` is set.
    egress: EgressCounters,
}

/// Period counters written by `transport::egress_cap`.
#[derive(Debug, Default)]
struct EgressCounters {
    /// Datagrams sent, by [`EgressDecision`].
    packets: [AtomicU64; EgressDecision::COUNT],
    /// Bytes charged for those datagrams.
    bytes: AtomicU64,
    /// Bytes of datagrams that waited before they were sent.
    bytes_waited: AtomicU64,
    /// Sum and maximum of the waits, in microseconds.
    wait_us_sum: AtomicU64,
    wait_us_max: AtomicU64,
    /// Paced gaps that reached `egress_cap::LONG_WAIT`, by [`WaitCause`].
    long_waits: [AtomicU64; WaitCause::COUNT],
    /// Streams failed at `egress_cap::PACED_WAIT_DEADLINE`, by [`WaitCause`].
    streams_abandoned: [AtomicU64; WaitCause::COUNT],
    /// Streams failed at once because a connection reservation would have
    /// reached the deadline, by [`WaitCause`] (never `cap`).
    streams_refused: [AtomicU64; WaitCause::COUNT],
    /// Largest unpaced debt after a charge, in bytes.
    debt_hwm_bytes: AtomicU64,
    /// Unpaced bytes forgiven because the debt reached the debt limit.
    debt_forgiven_bytes: AtomicU64,
    /// Refusals of a due legacy UDP RTO resend by the node-wide egress cap
    /// (`EgressCap::admit_retransmit`). Counts refusals, not packets: a
    /// resend refused at each of several wakes counts once per wake.
    retransmits_deferred: AtomicU64,
    /// Legacy UDP RTO resends sent uncapped after being deferred for
    /// `RETX_DEFER_LIMIT_RTOS` effective RTOs.
    retransmits_uncapped: AtomicU64,
    /// Bytes of those resends: what the node sent past the retransmit limits.
    retransmits_uncapped_bytes: AtomicU64,
    /// Legacy UDP tail-loss probes skipped because the egress cap had no room for them.
    probes_skipped: AtomicU64,
}

/// Period counters for packet loss, retransmission and standalone-ACK
/// overhead on established connections.
#[derive(Debug, Default)]
struct LossCounters {
    /// UDP datagrams handed to the socket (all traffic, metered at the same
    /// call site as `cumulative_packets_sent`).
    packets_sent: AtomicU64,
    /// Retransmissions (RTO resends and TLP probes) successfully handed to
    /// the socket on legacy UDP established connections.
    packets_retransmitted: AtomicU64,
    /// On-wire datagram bytes for those legacy UDP retransmissions (QUIC loss
    /// is exported separately in `quic_lost_bytes`).
    bytes_retransmitted: AtomicU64,
    /// Packets given up on after `MAX_PACKET_RETRANSMITS` with no ACK.
    packets_abandoned: AtomicU64,
    /// Per-packet RTO expiries (each one triggers a resend).
    rto_expiries: AtomicU64,
    /// Tail-loss probes fired.
    tlp_probes: AtomicU64,
    /// Standalone ack-only `NoOp` packets sent, and their on-wire bytes.
    standalone_ack_packets: AtomicU64,
    standalone_ack_bytes: AtomicU64,
}

/// Period counters splitting failed outbound NAT traversals by cause, plus
/// the endpoint-dependent-mapping signal derived from the external address
/// other nodes report back to us.
#[derive(Debug)]
struct NatDetailCounters {
    no_response: AtomicU32,
    undecryptable: AtomicU32,
    version_incompatible: AtomicU32,
    incomplete: AtomicU32,
    send_error: AtomicU32,
    other: AtomicU32,
    observed_addr_reports: AtomicU32,
    observed_addr_port_changes: AtomicU32,
    observed_addr_ip_changes: AtomicU32,
    /// Most recent `(reporter, observed)` pair per address family (index 0 =
    /// IPv4, 1 = IPv6). Only touched when a remote reports our address during
    /// a handshake, never per packet, so a mutex is fine here. Never
    /// exported: only the change counts above leave the process.
    last_observed_addr: parking_lot::Mutex<[Option<(SocketAddr, SocketAddr)>; 2]>,
    /// Up to [`MAX_NAT_FAILURE_SAMPLES`] per-attempt failure records for the
    /// period, and how many failures did not fit. Written once per failed
    /// handshake (never per packet), so a mutex is fine.
    samples: parking_lot::Mutex<Vec<NatFailureSample>>,
    samples_dropped: AtomicU32,
    /// Test-only log of `(remote, kind, origin)` so handler-path tests can
    /// find THEIR attempt among concurrent tests' (bounded).
    #[cfg(test)]
    failures_by_remote: parking_lot::Mutex<
        std::collections::VecDeque<(SocketAddr, NatFailureKind, NatAttemptOrigin)>,
    >,
    /// Test-only log of admitted attempts `(remote, origin)` (bounded).
    #[cfg(test)]
    attempts_by_remote:
        parking_lot::Mutex<std::collections::VecDeque<(SocketAddr, NatAttemptOrigin)>>,
    /// Test-only log of established attempts `(remote, origin)` (bounded).
    #[cfg(test)]
    established_by_remote:
        parking_lot::Mutex<std::collections::VecDeque<(SocketAddr, NatAttemptOrigin)>>,
    /// Test-only log of joiner dial queue waits `(acceptor, bucket)`
    /// (bounded).
    #[cfg(test)]
    dial_queue_waits_by_remote:
        parking_lot::Mutex<std::collections::VecDeque<(SocketAddr, DialQueueWait)>>,
    /// Test-only record of demultiplexed datagrams, kept only for the
    /// remotes a test registered with `watch_demux`. Unwatched traffic costs
    /// one lookup, so busy parallel tests cannot evict a watching test's
    /// entries.
    #[cfg(test)]
    demux_watched: DashMap<SocketAddr, Vec<DemuxClass>>,
    /// Test-only record of QUIC ingress outcomes, for the remotes a test
    /// registered with `watch_quic_ingress`; same rules as `demux_watched`.
    /// Also built with the `testing` feature, for the simulation harness's
    /// endpoint probe (`SimNetwork::probe_quic_endpoints_at`).
    #[cfg(any(test, feature = "testing"))]
    quic_ingress_watched: DashMap<SocketAddr, Vec<QuicIngressOutcome>>,
    /// Test-only log of dropped stray intros `(remote, kind)` (bounded).
    #[cfg(test)]
    stray_intros_by_remote:
        parking_lot::Mutex<std::collections::VecDeque<(SocketAddr, StrayIntro)>>,
    /// Test-only log of the remotes whose handshake packets were dropped for
    /// not being under the attempt's inbound key (bounded), one per packet.
    #[cfg(test)]
    handshake_unauthenticated_by_remote: parking_lot::Mutex<std::collections::VecDeque<SocketAddr>>,
    /// Test-only record of connection identity decisions, kept only for the
    /// remotes a test registered with `watch_conn_identity`; same rules as
    /// `demux_watched`.
    #[cfg(test)]
    conn_identity_watched: DashMap<SocketAddr, Vec<ConnIdentity>>,
    /// Test-only log of the local addresses of QUIC endpoints that went
    /// down (bounded), one per `record_quic_endpoint_down`.
    #[cfg(test)]
    quic_endpoint_down_at: parking_lot::Mutex<std::collections::VecDeque<SocketAddr>>,
    /// Test-only log of the local addresses of QUIC endpoints whose socket
    /// adapter caught a panic (bounded), one per
    /// `record_quic_adapter_panicked`.
    #[cfg(test)]
    quic_adapter_panicked_at: parking_lot::Mutex<std::collections::VecDeque<SocketAddr>>,
    /// Test-only log of QUIC closes this node sent, with the remote
    /// (bounded).
    #[cfg(test)]
    quic_close_sent_to: parking_lot::Mutex<std::collections::VecDeque<(SocketAddr, QuicCloseCode)>>,
    /// Test-only log of QUIC upgrade telemetry events, as `Debug` text with
    /// the remote (bounded).
    #[cfg(test)]
    quic_events: parking_lot::Mutex<std::collections::VecDeque<(SocketAddr, String)>>,
    /// Test-only log of observed-address reporters (bounded).
    #[cfg(test)]
    observed_reporters: parking_lot::Mutex<std::collections::VecDeque<SocketAddr>>,
}

impl Default for NatDetailCounters {
    fn default() -> Self {
        Self {
            no_response: AtomicU32::new(0),
            undecryptable: AtomicU32::new(0),
            version_incompatible: AtomicU32::new(0),
            incomplete: AtomicU32::new(0),
            send_error: AtomicU32::new(0),
            other: AtomicU32::new(0),
            observed_addr_reports: AtomicU32::new(0),
            observed_addr_port_changes: AtomicU32::new(0),
            observed_addr_ip_changes: AtomicU32::new(0),
            last_observed_addr: parking_lot::Mutex::new([None, None]),
            samples: parking_lot::Mutex::new(Vec::new()),
            samples_dropped: AtomicU32::new(0),
            #[cfg(test)]
            failures_by_remote: Default::default(),
            #[cfg(test)]
            attempts_by_remote: Default::default(),
            #[cfg(test)]
            established_by_remote: Default::default(),
            #[cfg(test)]
            dial_queue_waits_by_remote: Default::default(),
            #[cfg(test)]
            demux_watched: crate::util::compact_dashmap(),
            #[cfg(any(test, feature = "testing"))]
            quic_ingress_watched: crate::util::compact_dashmap(),
            #[cfg(test)]
            stray_intros_by_remote: Default::default(),
            #[cfg(test)]
            handshake_unauthenticated_by_remote: Default::default(),
            #[cfg(test)]
            conn_identity_watched: crate::util::compact_dashmap(),
            #[cfg(test)]
            quic_endpoint_down_at: Default::default(),
            #[cfg(test)]
            quic_adapter_panicked_at: Default::default(),
            #[cfg(test)]
            quic_close_sent_to: Default::default(),
            #[cfg(test)]
            quic_events: Default::default(),
            #[cfg(test)]
            observed_reporters: Default::default(),
        }
    }
}

/// Why an outbound NAT traversal attempt failed. Exactly one is recorded per
/// failed attempt, so the six counters sum to
/// `nat_traversal_failed_error + nat_traversal_failed_version` (with a
/// different split between version and non-version causes).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NatFailureKind {
    /// Deadline expired and no packet at all arrived from the remote.
    NoResponse,
    /// Packets arrived from the remote but none could be decrypted.
    Undecryptable,
    /// The remote's protocol version is incompatible with ours.
    VersionIncompatible,
    /// Packets were decrypted but the handshake did not complete in time.
    Incomplete,
    /// Our sends to the remote were failing.
    SendError,
    /// Anything else (channel closed, malformed ack, ...).
    Other,
}

impl NatFailureKind {
    /// Stable telemetry label; matches the `nat_fail_*` snapshot field suffix.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::NoResponse => "no_response",
            Self::Undecryptable => "undecryptable",
            Self::VersionIncompatible => "version_incompatible",
            Self::Incomplete => "incomplete",
            Self::SendError => "send_error",
            Self::Other => "other",
        }
    }
}

/// Test-only: append to a bounded log, dropping the oldest entry when full,
/// so a long single-process test run never stops recording.
#[cfg(test)]
fn push_test_log<T>(log: &parking_lot::Mutex<std::collections::VecDeque<T>>, entry: T) {
    let mut log = log.lock();
    if log.len() >= 4096 {
        log.pop_front();
    }
    log.push_back(entry);
}

/// What a failed outbound NAT traversal saw, as recorded on its
/// [`NatFailureSample`].
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct NatAttemptSeen {
    /// Any packet arrived from the remote.
    pub received_any: bool,
    /// A packet from the remote was decrypted.
    pub decrypted_any: bool,
    /// The attempt ran to its deadline.
    pub deadline_reached: bool,
}

/// Per-period cap on [`NatFailureSample`]s carried by `transport_snapshot`.
/// Failures beyond it are counted in `nat_fail_samples_dropped`; the
/// `nat_fail_*` counters still count every failure.
const MAX_NAT_FAILURE_SAMPLES: usize = 8;

/// What one failed outbound NAT traversal saw. Carried in the periodic
/// `transport_snapshot` (bounded per period) rather than as an event per
/// failure, so a burst of failures costs no telemetry budget, and so the
/// samples can be read alongside the same period's `observed_addr_*`
/// mapping signal. No remote address is recorded.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[cfg_attr(test, derive(arbitrary::Arbitrary))]
pub struct NatFailureSample {
    /// [`NatFailureKind`] label, e.g. `no_response`.
    pub sub_reason: String,
    /// Any packet arrived from the remote.
    pub received_any: bool,
    /// A packet from the remote was decrypted.
    pub decrypted_any: bool,
    /// The attempt ran to its deadline.
    pub deadline_reached: bool,
    /// [`NatAttemptOrigin`] label, e.g. `connect_joiner`.
    pub origin: String,
}

/// Nearest-rank percentile of an ascending slice; `None` when empty. These are
/// exact order statistics over one value per connection, so they are
/// meaningful at small N (the connection count is reported alongside).
fn percentile(sorted: &[u64], pct: usize) -> Option<u64> {
    if sorted.is_empty() {
        return None;
    }
    // Nearest-rank percentile: ceil(pct/100 * N), 1-based.
    let rank = (pct * sorted.len()).div_ceil(100).max(1);
    sorted.get(rank - 1).copied()
}

/// Per-connection RTT distribution across live connections, computed from
/// one value per connection (not per sample).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ConnRttDistribution {
    pub connections: u32,
    pub srtt_p50_us: Option<u64>,
    pub srtt_p90_us: Option<u64>,
    pub srtt_max_us: Option<u64>,
    pub min_rtt_p50_us: Option<u64>,
    pub min_rtt_p90_us: Option<u64>,
    pub min_rtt_max_us: Option<u64>,
}

impl ConnRttDistribution {
    /// Build from `(srtt_us, min_rtt_us)` pairs, one per connection that has
    /// at least one RTT sample.
    pub(crate) fn from_samples(mut srtt: Vec<u64>, mut min_rtt: Vec<u64>) -> Self {
        srtt.sort_unstable();
        min_rtt.sort_unstable();
        Self {
            connections: srtt.len().max(min_rtt.len()) as u32,
            srtt_p50_us: percentile(&srtt, 50),
            srtt_p90_us: percentile(&srtt, 90),
            srtt_max_us: srtt.last().copied(),
            min_rtt_p50_us: percentile(&min_rtt, 50),
            min_rtt_p90_us: percentile(&min_rtt, 90),
            min_rtt_max_us: min_rtt.last().copied(),
        }
    }
}

#[cfg(test)]
thread_local! {
    /// Test-only: joiner decision failures recorded on this thread, by
    /// `JoinerDecisionFailure` discriminant. The global counters are reset by
    /// any test that takes a snapshot, so a test reads these instead.
    pub(crate) static NATIVE_DECISION_FAILURES_ON_THIS_THREAD: std::cell::Cell<[u64; 2]> =
        const { std::cell::Cell::new([0; 2]) };

    /// Test-only: `Native` responses dropped past the per-CONNECT cap on
    /// this thread, for the same reason.
    pub(crate) static NATIVE_DECISIONS_OVER_CAP_ON_THIS_THREAD: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };

    /// Test-only: QUIC-native offers recorded on this thread, for the same
    /// reason.
    pub(crate) static NATIVE_OFFERS_ON_THIS_THREAD: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };

    /// Test-only: native setups by side (joiner, acceptor) and
    /// [`NativeSetupOutcome`] on this thread, for the same reason.
    pub(crate) static CONNECT_SETUP_BY_SIDE_ON_THIS_THREAD:
        std::cell::Cell<[[u64; NativeSetupOutcome::COUNT]; 2]> =
        const { std::cell::Cell::new([[0; NativeSetupOutcome::COUNT]; 2]) };

    /// Test-only: CONNECT dials counted per [`ConnectArmCounter`] on this
    /// thread, for the same reason.
    pub(crate) static CONNECT_ARM_ON_THIS_THREAD: std::cell::Cell<[u64; ConnectArmCounter::COUNT]> =
        const { std::cell::Cell::new([0; ConnectArmCounter::COUNT]) };

    /// Test-only: gateway admission outcomes counted per [`GatewayAdmission`]
    /// on this thread, so a test reads its own run's outcomes, not other
    /// tests' in the process-wide counters.
    pub(crate) static GATEWAY_ADMISSION_ON_THIS_THREAD: std::cell::Cell<[u64; GatewayAdmission::COUNT]> =
        const { std::cell::Cell::new([0; GatewayAdmission::COUNT]) };

    /// Test-only: control pairs dropped for lack of setup room on this thread.
    pub(crate) static NATIVE_CONTROL_DROPPED_ON_THIS_THREAD: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };

    /// Test-only: joiners declined for lack of native setup room on this
    /// thread (#6615).
    pub(crate) static NATIVE_SETUPS_DECLINED_ON_THIS_THREAD: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };

    /// Test-only: refused native setups decided UDP on this thread (#6615).
    pub(crate) static NATIVE_REFUSED_DECIDED_UDP_ON_THIS_THREAD: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };

    /// Test-only: native setups not admitted as acceptor on this thread.
    pub(crate) static NATIVE_ADMISSIONS_REFUSED_ON_THIS_THREAD: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };

    /// Test-only: native setups rescued by UDP on this thread, as joiner and
    /// as acceptor, for the same reason.
    pub(crate) static NATIVE_RESCUES_ON_THIS_THREAD: std::cell::Cell<[u64; 2]> =
        const { std::cell::Cell::new([0; 2]) };

    /// Test-only: UDP dials that connected after any failed native setup on
    /// this thread, as joiner and as acceptor, for the same reason.
    pub(crate) static NATIVE_FALLBACKS_CONNECTED_ON_THIS_THREAD: std::cell::Cell<[u64; 2]> =
        const { std::cell::Cell::new([0; 2]) };

    /// Test-only: both dials connected on this thread, [UDP first, native
    /// first], for the same reason.
    pub(crate) static BOTH_DIALS_CONNECTED_ON_THIS_THREAD: std::cell::Cell<[u64; 2]> =
        const { std::cell::Cell::new([0; 2]) };

    /// Test-only: survivor-rule decisions on this thread, [UDP dropped,
    /// native swapped in], for the same reason.
    pub(crate) static SURVIVOR_ON_THIS_THREAD: std::cell::Cell<[u64; 2]> =
        const { std::cell::Cell::new([0; 2]) };
}

#[cfg(test)]
thread_local! {
    /// Test-only per-address byte totals returned by
    /// [`TransportMetrics::connection_peer_bytes`] in place of the global table.
    pub(crate) static PEER_BYTES_OVERRIDE: std::cell::RefCell<
        std::collections::HashMap<SocketAddr, (u64, u64)>,
    > = std::cell::RefCell::new(std::collections::HashMap::new());
}

/// Maximum number of peers tracked for per-peer transfer stats.
///
/// Above the peers a gateway has at its defaults: its ring connections plus the
/// transient budget, with room for leaves and pending handshakes. At 256, a busy gateway had more active peers than
/// entries, so each packet from an untracked peer evicted another active one:
/// a full-table scan per packet, and byte counts that kept restarting from 0.
const MAX_TRACKED_PEERS: usize = 4096;
const _: () = assert!(
    MAX_TRACKED_PEERS
        >= crate::config::DEFAULT_GATEWAY_MAX_CONNECTIONS + crate::config::DEFAULT_TRANSIENT_BUDGET
);

/// Entries evicted at once when the table is full. Finding the oldest scans
/// the whole table, so a node that still outgrows it must not pay that scan
/// for every new peer.
const PEER_EVICTION_BATCH: usize = MAX_TRACKED_PEERS / 64;

/// Maximum number of recently closed peers fenced against late updates. Each
/// teardown past this bound scans the fence under the lifecycle write lock, so
/// it stays small; it only has to outlast packets still in flight.
const MAX_CLOSED_PEERS: usize = 256;

/// Per-peer cumulative transfer statistics.
#[derive(Debug)]
pub struct PeerTransferStats {
    pub bytes_sent: AtomicU64,
    pub bytes_received: AtomicU64,
    /// Monotonic tick of the most recent update; smallest tick = oldest entry,
    /// used for LRU eviction when the table is full.
    last_seen_tick: AtomicU64,
}

impl Default for PeerTransferStats {
    fn default() -> Self {
        Self {
            bytes_sent: AtomicU64::new(0),
            bytes_received: AtomicU64::new(0),
            last_seen_tick: AtomicU64::new(0),
        }
    }
}

/// Tracks active per-peer transport sessions and recently torn-down peers.
///
/// Only acquired on the slow path (inserting a previously absent address into
/// `per_peer_stats`, or opening/closing/removing a peer session). Never
/// acquired on the hot path where `per_peer_stats` already holds `addr`.
/// Strict lock order: `peer_lifecycle` -> `per_peer_stats`.
#[derive(Debug, Default)]
struct PeerLifecycle {
    /// Active session / connection handle refcounts per normalized peer address.
    /// Entries are deleted as soon as the count returns to 0.
    active: std::collections::BTreeMap<SocketAddr, usize>,
    /// Recently torn-down peers whose `per_peer_stats` entry must not be
    /// recreated by late in-flight packets (such as QUIC `CONNECTION_CLOSE`,
    /// draining replies, or late `PathReport` ticks) until a new session starts
    /// for that address. Bounded to `MAX_CLOSED_PEERS` (oldest-tick eviction).
    closed: std::collections::BTreeMap<SocketAddr, u64>,
}

impl PeerLifecycle {
    fn is_closed(&self, addr: &SocketAddr) -> bool {
        self.closed.contains_key(addr)
    }

    /// Register a new active session handle for `addr`.
    /// Returns `true` if `addr` transitioned from 0 to 1 active handles.
    fn begin(&mut self, addr: SocketAddr) -> bool {
        self.closed.remove(&addr);
        let count = self.active.entry(addr).or_insert(0);
        *count += 1;
        *count == 1
    }

    /// Release one active session handle for `addr`.
    /// Returns `true` if this was the last active handle (`1 -> 0`) and `addr`
    /// is now fenced in `closed`.
    fn end(&mut self, addr: SocketAddr, tick: u64) -> bool {
        let last = match self.active.entry(addr) {
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                let count = entry.get_mut();
                *count = count.saturating_sub(1);
                if *count == 0 {
                    entry.remove();
                    true
                } else {
                    false
                }
            }
            std::collections::btree_map::Entry::Vacant(_) => false,
        };
        if last {
            if !self.closed.contains_key(&addr) && self.closed.len() >= MAX_CLOSED_PEERS {
                if let Some(oldest) = self
                    .closed
                    .iter()
                    .min_by_key(|(_, closed_tick)| **closed_tick)
                    .map(|(a, _)| *a)
                {
                    self.closed.remove(&oldest);
                }
            }
            self.closed.insert(addr, tick);
        }
        last
    }
}

/// RAII handle keeping a peer's `per_peer_stats` session open for the lifetime
/// of a connection or handshake attempt.
///
/// When the last guard for an address drops, its `per_peer_stats` entry is
/// removed and late in-flight updates for that address cannot recreate it until
/// a new session begins.
#[derive(Debug)]
pub(crate) struct PeerStatsGuard {
    metrics: &'static TransportMetrics,
    addr: SocketAddr,
}

impl PeerStatsGuard {
    pub(crate) fn new(metrics: &'static TransportMetrics, addr: SocketAddr) -> Self {
        let addr = super::normalize_mapped_addr(addr);
        metrics.begin_peer_session(addr);
        Self { metrics, addr }
    }
}

impl Drop for PeerStatsGuard {
    fn drop(&mut self) {
        self.metrics.end_peer_session(self.addr);
    }
}

impl Default for TransportMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl TransportMetrics {
    /// Create a new metrics collector.
    pub fn new() -> Self {
        Self {
            period_reset_at: parking_lot::Mutex::new(None),
            transfers_completed: AtomicU32::new(0),
            transfers_failed: AtomicU32::new(0),
            bytes_sent: AtomicU64::new(0),
            bytes_received: AtomicU64::new(0),
            cumulative_bytes_sent: AtomicU64::new(0),
            cumulative_bytes_received: AtomicU64::new(0),
            cumulative_packets_sent: AtomicU64::new(0),
            cumulative_packets_received: AtomicU64::new(0),
            cumulative_transfers_completed: AtomicU64::new(0),
            cumulative_transfers_failed: AtomicU64::new(0),
            cumulative_nat_attempts: AtomicU64::new(0),
            cumulative_nat_established: AtomicU64::new(0),
            cumulative_nat_failed_error: AtomicU64::new(0),
            cumulative_nat_failed_version: AtomicU64::new(0),
            cumulative_inbound_stream_outcomes: Default::default(),
            total_transfer_time_ms: AtomicU64::new(0),
            peak_throughput_bps: AtomicU64::new(0),
            peak_cwnd_bytes: AtomicU32::new(0),
            min_cwnd_bytes: AtomicU32::new(u32::MAX),
            cwnd_sum: AtomicU64::new(0),
            cwnd_samples: AtomicU32::new(0),
            slowdowns_triggered: AtomicU32::new(0),
            nat_traversal_attempts: AtomicU32::new(0),
            nat_traversal_established: AtomicU32::new(0),
            nat_traversal_failed_error: AtomicU32::new(0),
            nat_traversal_failed_version: AtomicU32::new(0),
            min_rtt_us: AtomicU64::new(u64::MAX),
            max_rtt_us: AtomicU64::new(0),
            rtt_sum_us: AtomicU64::new(0),
            rtt_samples: AtomicU32::new(0),
            per_peer_stats: crate::util::decision_dashmap_with_shards(
                crate::util::VERY_HOT_DASHMAP_SHARDS,
            ),
            peer_lifecycle: parking_lot::RwLock::new(PeerLifecycle::default()),
            per_peer_tick: AtomicU64::new(0),
            per_peer_eviction: parking_lot::Mutex::new(()),
            per_peer_eviction_passes: AtomicU64::new(0),
            loss: LossCounters::default(),
            nat_detail: NatDetailCounters::default(),
            transfers_acked: AtomicU32::new(0),
            transfer_ack_time_sum_ms: AtomicU64::new(0),
            transfer_ack_time_max_ms: AtomicU64::new(0),
            inbound_queue_depth_hwm: AtomicU32::new(0),
            inbound_queue_drops: AtomicU64::new(0),
            gw_intro_bucket_drops: AtomicU64::new(0),
            gw_intro_demotion_denials: AtomicU64::new(0),
            gw_handshake_evictions: AtomicU64::new(0),
            gw_ramp_window_full_refusals: AtomicU64::new(0),
            gw_ramp_group_share_refusals: AtomicU64::new(0),
            gw_ramp_refusals_after_decrypt: AtomicU64::new(0),
            gw_intro_no_session_key: AtomicU64::new(0),
            upgrade_control_received: AtomicU64::new(0),
            cumulative_upgrade_control_received: AtomicU64::new(0),
            upgrade_decline_suppressed: AtomicU64::new(0),
            cumulative_upgrade_decline_suppressed: AtomicU64::new(0),
            handshake_unauthenticated_dropped: AtomicU64::new(0),
            conn_identity: Default::default(),
            quic_endpoint_down: AtomicU64::new(0),
            quic_adapter_panicked: AtomicU64::new(0),
            quic_breaker_trips: AtomicU64::new(0),
            quic_send_refused: AtomicU64::new(0),
            quic_breaker_suppressed: AtomicBool::new(false),
            quic_endpoint_state: AtomicU8::new(QuicEndpointState::Unknown as u8),
            connect_native_offered_zero: AtomicU64::new(0),
            connect_native_offered_nonzero: AtomicU64::new(0),
            connect_native_decided_native: AtomicU64::new(0),
            connect_native_decided_udp: AtomicU64::new(0),
            connect_native_decision_without_offer: AtomicU64::new(0),
            connect_native_decision_native_unsupported: AtomicU64::new(0),
            connect_native_decision_over_cap: AtomicU64::new(0),
            connect_native_admission_refused: AtomicU64::new(0),
            connect_native_setup_declined: AtomicU64::new(0),
            connect_native_refused_decided_udp: AtomicU64::new(0),
            connect_native_admission_control_dropped: AtomicU64::new(0),
            connect_native_rescued_by_udp_joiner: AtomicU64::new(0),
            connect_native_rescued_by_udp_acceptor: AtomicU64::new(0),
            connect_native_fallback_connected_joiner: AtomicU64::new(0),
            connect_native_fallback_connected_acceptor: AtomicU64::new(0),
            connect_native_both_dials_connected_udp_first: AtomicU64::new(0),
            connect_native_both_dials_connected_native_first: AtomicU64::new(0),
            connect_native_survivor_swapped: AtomicU64::new(0),
            connect_native_survivor_udp_dropped: AtomicU64::new(0),
            connect_native_punch_allowance_used: AtomicU64::new(0),
            connect_native_punch_allowance_exhausted_peer: AtomicU64::new(0),
            connect_native_punch_allowance_exhausted_node: AtomicU64::new(0),
            connect_native_punch_refused_proven: AtomicU64::new(0),
            connect_native_punch_refused_unproven: AtomicU64::new(0),
            connect_native_offer_level: AtomicU8::new(0),
            connect_native_offer_percent: AtomicU8::new(0),
            connect_native_offer_ready: AtomicBool::new(false),
            quic_close_sent: Default::default(),
            quic_close_received: Default::default(),
            quic_upgrade: Default::default(),
            quic_fallback: Default::default(),
            quic_churned_fallback: Default::default(),
            quic_carried_fallback: Default::default(),
            quic_path_age: Default::default(),
            connect_native_setup: Default::default(),
            connect_native_setup_joiner: Default::default(),
            connect_native_setup_acceptor: Default::default(),
            connect_arm: Default::default(),
            quic_gateway_admission: Default::default(),
            connect_evaluator: Default::default(),
            gateway_native_join: Default::default(),
            gateway_native_join_failure: Default::default(),
            gateway_native_join_time: Default::default(),
            quic_establish_ms: Default::default(),
            quic_establish_samples: AtomicU64::new(0),
            quic_paths_offered_or_dialing: AtomicU64::new(0),
            quic_paths_active: AtomicU64::new(0),
            quic_flow_control_window_bytes: AtomicU64::new(0),
            quic_data: QuicDataCounters::new(),
            inbound_concurrency_epoch: AtomicU64::new(1),
            inbound_concurrency: Default::default(),
            inbound_stream_outcomes: Default::default(),
            nat_attempts_by_origin: Default::default(),
            nat_established_by_origin: Default::default(),
            stray_intros: Default::default(),
            stray_intro_failures_evicted: AtomicU32::new(0),
            dial_queue_wait: Default::default(),
            demux_packets: Default::default(),
            quic_ingress: Default::default(),
            egress: EgressCounters::default(),
        }
    }

    /// A per-packet RTO fired on an established connection.
    pub(crate) fn record_rto_expiry(&self) {
        self.loss.rto_expiries.fetch_add(1, Ordering::Relaxed);
    }

    /// A tail-loss probe fired on an established connection.
    pub(crate) fn record_tlp_probe(&self) {
        self.loss.tlp_probes.fetch_add(1, Ordering::Relaxed);
    }

    /// A retransmission (RTO resend or TLP probe) of `bytes` on-wire bytes was
    /// handed to the socket on a legacy UDP established connection.
    pub(crate) fn record_retransmission_sent(&self, bytes: u64) {
        // Uses `Ordering::Relaxed` like the other `LossCounters` fields; the
        // two swaps in `period_extras(true)` (called from `take_snapshot()`)
        // are independent, so `SnapshotExtras::has_activity()` checks
        // `bytes_retransmitted` too to ensure a split snapshot never drops
        // recorded bytes.
        self.loss
            .bytes_retransmitted
            .fetch_add(bytes, Ordering::Relaxed);
        self.loss
            .packets_retransmitted
            .fetch_add(1, Ordering::Relaxed);
    }

    /// A packet was abandoned after `MAX_PACKET_RETRANSMITS` with no ACK.
    pub(crate) fn record_packet_abandoned(&self) {
        self.loss.packets_abandoned.fetch_add(1, Ordering::Relaxed);
    }

    /// A standalone ack-only `NoOp` of `bytes` on-wire bytes was sent.
    pub(crate) fn record_standalone_ack(&self, bytes: u64) {
        self.loss
            .standalone_ack_packets
            .fetch_add(1, Ordering::Relaxed);
        self.loss
            .standalone_ack_bytes
            .fetch_add(bytes, Ordering::Relaxed);
    }

    /// Record one failed outbound NAT traversal to `remote`: its
    /// classification counter and, while the period has room, a per-attempt
    /// sample. `remote` is never exported (tests use it to find their own
    /// attempt).
    pub(crate) fn record_nat_failure(
        &self,
        remote: SocketAddr,
        kind: NatFailureKind,
        seen: NatAttemptSeen,
        origin: NatAttemptOrigin,
    ) {
        #[cfg(test)]
        push_test_log(&self.nat_detail.failures_by_remote, (remote, kind, origin));
        #[cfg(not(test))]
        let _ = remote;
        let NatAttemptSeen {
            received_any,
            decrypted_any,
            deadline_reached,
        } = seen;
        self.record_nat_failure_kind(kind);
        let mut samples = self.nat_detail.samples.lock();
        if samples.len() < MAX_NAT_FAILURE_SAMPLES {
            samples.push(NatFailureSample {
                sub_reason: kind.as_str().to_string(),
                received_any,
                decrypted_any,
                deadline_reached,
                origin: origin.label().to_string(),
            });
        } else {
            self.nat_detail
                .samples_dropped
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Test-only: the failure kinds recorded for `remote`.
    #[cfg(test)]
    pub(crate) fn nat_failures_for(&self, remote: SocketAddr) -> Vec<NatFailureKind> {
        self.nat_detail
            .failures_by_remote
            .lock()
            .iter()
            .filter(|(addr, _, _)| *addr == remote)
            .map(|(_, kind, _)| *kind)
            .collect()
    }

    /// Test-only: the origins of the failures recorded for `remote`.
    #[cfg(test)]
    pub(crate) fn nat_failure_origins_for(&self, remote: SocketAddr) -> Vec<NatAttemptOrigin> {
        self.nat_detail
            .failures_by_remote
            .lock()
            .iter()
            .filter(|(addr, _, _)| *addr == remote)
            .map(|(_, _, origin)| *origin)
            .collect()
    }

    /// Test-only: the origins of the traversals to `remote` that
    /// established.
    #[cfg(test)]
    pub(crate) fn nat_established_origins_for(&self, remote: SocketAddr) -> Vec<NatAttemptOrigin> {
        self.nat_detail
            .established_by_remote
            .lock()
            .iter()
            .filter(|(addr, _)| *addr == remote)
            .map(|(_, origin)| *origin)
            .collect()
    }

    /// Test-only: the origins of the attempts admitted to `remote`.
    #[cfg(test)]
    pub(crate) fn nat_attempt_origins_for(&self, remote: SocketAddr) -> Vec<NatAttemptOrigin> {
        self.nat_detail
            .attempts_by_remote
            .lock()
            .iter()
            .filter(|(addr, _)| *addr == remote)
            .map(|(_, origin)| *origin)
            .collect()
    }

    /// Test-only: the dial queue wait buckets recorded for `acceptor`.
    #[cfg(test)]
    pub(crate) fn dial_queue_waits_for(&self, acceptor: SocketAddr) -> Vec<DialQueueWait> {
        self.nat_detail
            .dial_queue_waits_by_remote
            .lock()
            .iter()
            .filter(|(addr, _)| *addr == acceptor)
            .map(|(_, bucket)| *bucket)
            .collect()
    }

    /// Test-only: the stray intros recorded from `remote`.
    #[cfg(test)]
    pub(crate) fn stray_intros_from(&self, remote: SocketAddr) -> Vec<StrayIntro> {
        self.nat_detail
            .stray_intros_by_remote
            .lock()
            .iter()
            .filter(|(addr, _)| *addr == remote)
            .map(|(_, kind)| *kind)
            .collect()
    }

    /// Test-only: start recording the demultiplexer class of every datagram
    /// from `remote`. Call before the datagrams are sent. Starts an empty
    /// record, discarding one left by an earlier watcher of the same address;
    /// two tests watching one address at the same time still interfere, so
    /// each test must use addresses no other test uses.
    #[cfg(test)]
    pub(crate) fn watch_demux(&self, remote: SocketAddr) {
        self.nat_detail.demux_watched.insert(remote, Vec::new());
    }

    /// Test-only: start recording what the demultiplexer's QUIC ingress did
    /// with each QUIC-class datagram from `remote`. Same rules as
    /// [`Self::watch_demux`].
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn watch_quic_ingress(&self, remote: SocketAddr) {
        self.nat_detail
            .quic_ingress_watched
            .insert(remote, Vec::new());
    }

    /// Test-only: stop recording QUIC ingress outcomes for `remote`.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn unwatch_quic_ingress(&self, remote: SocketAddr) {
        self.nat_detail.quic_ingress_watched.remove(&remote);
    }

    /// Test-only: the QUIC ingress outcomes recorded, in order, for
    /// datagrams from a `remote` registered with `watch_quic_ingress`.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn quic_ingress_from(&self, remote: SocketAddr) -> Vec<QuicIngressOutcome> {
        self.nat_detail
            .quic_ingress_watched
            .get(&remote)
            .map(|outcomes| outcomes.clone())
            .unwrap_or_default()
    }

    /// Test-only: add `outcome` to `remote`'s record if it is watched.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn note_quic_ingress_from(&self, remote: SocketAddr, outcome: QuicIngressOutcome) {
        if let Some(mut watched) = self.nat_detail.quic_ingress_watched.get_mut(&remote) {
            watched.push(outcome);
        }
    }

    /// Test-only: the demultiplexer classes recorded, in order, for datagrams
    /// from a `remote` registered with `watch_demux`.
    #[cfg(test)]
    pub(crate) fn demux_from(&self, remote: SocketAddr) -> Vec<DemuxClass> {
        self.nat_detail
            .demux_watched
            .get(&remote)
            .map(|classes| classes.clone())
            .unwrap_or_default()
    }

    /// Test-only: whether `reporter` has reported our external address.
    #[cfg(test)]
    pub(crate) fn observed_addr_reported_by(&self, reporter: SocketAddr) -> bool {
        self.nat_detail
            .observed_reporters
            .lock()
            .contains(&reporter)
    }

    /// Classify one failed outbound NAT traversal (counter only).
    fn record_nat_failure_kind(&self, kind: NatFailureKind) {
        let d = &self.nat_detail;
        let counter = match kind {
            NatFailureKind::NoResponse => &d.no_response,
            NatFailureKind::Undecryptable => &d.undecryptable,
            NatFailureKind::VersionIncompatible => &d.version_incompatible,
            NatFailureKind::Incomplete => &d.incomplete,
            NatFailureKind::SendError => &d.send_error,
            NatFailureKind::Other => &d.other,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Remote `reporter` told us the external address it sees us at
    /// (`observed`).
    ///
    /// Compared with the latest report from a DIFFERENT reporter in the same
    /// address family. Every connection leaves through one local socket, so
    /// with an endpoint-independent NAT mapping all reporters see the same
    /// `ip:port`; a different port on the same IP is the signature of an
    /// endpoint-dependent (symmetric) mapping. A different IP is counted
    /// separately (multi-homing, address change). Repeat reports from the
    /// same reporter, and reports in the other address family, are never
    /// counted as changes, so several gateways or a dual-stack host do not
    /// produce false positives. An IPv4-mapped IPv6 address is treated as
    /// IPv4. Residual false positive: a NAT that rebinds our mapping between
    /// two different reporters' reports looks the same as an
    /// endpoint-dependent mapping. Addresses are never exported.
    pub(crate) fn record_observed_external_addr(&self, reporter: SocketAddr, observed: SocketAddr) {
        let d = &self.nat_detail;
        d.observed_addr_reports.fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        {
            let mut log = d.observed_reporters.lock();
            if log.len() >= 4096 {
                log.pop_front();
            }
            log.push_back(reporter);
        }
        let observed = SocketAddr::new(observed.ip().to_canonical(), observed.port());
        let family = usize::from(observed.is_ipv6());
        let previous = d.last_observed_addr.lock()[family].replace((reporter, observed));
        let Some((prev_reporter, prev_observed)) = previous else {
            return;
        };
        if prev_reporter == reporter {
            return;
        }
        if prev_observed.ip() != observed.ip() {
            d.observed_addr_ip_changes.fetch_add(1, Ordering::Relaxed);
        } else if prev_observed.port() != observed.port() {
            d.observed_addr_port_changes.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Every fragment of an outbound stream was acknowledged `elapsed_ms`
    /// after the stream started (compare `avg_transfer_time_ms`, which stops
    /// at the hand-off of the last fragment to the socket).
    pub(crate) fn record_transfer_acked(&self, elapsed_ms: u64) {
        self.transfer_ack_time_sum_ms
            .fetch_add(elapsed_ms, Ordering::Relaxed);
        self.transfer_ack_time_max_ms
            .fetch_max(elapsed_ms, Ordering::Relaxed);
        self.transfers_acked.fetch_add(1, Ordering::Relaxed);
    }

    /// Observed depth of a listener-to-connection inbound channel right after
    /// a successful `try_send`.
    pub(crate) fn record_inbound_queue_depth(&self, depth: u32) {
        self.inbound_queue_depth_hwm
            .fetch_max(depth, Ordering::Relaxed);
    }

    /// The listener dropped an inbound packet because the connection's
    /// channel was full.
    pub(crate) fn record_inbound_queue_drop(&self) {
        self.inbound_queue_drops.fetch_add(1, Ordering::Relaxed);
    }

    /// Gateway legacy intros dropped undecrypted because the global decrypt bucket was empty.
    pub(crate) fn record_gw_intro_bucket_drop(&self) {
        self.gw_intro_bucket_drops.fetch_add(1, Ordering::Relaxed);
    }

    /// Gateway legacy intros deferred because their sender group was demoted and the decrypt bucket was under half full.
    pub(crate) fn record_gw_intro_demotion_denied(&self) {
        self.gw_intro_demotion_denials
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Pending gateway handshakes evicted to admit a newer one at the pending limit.
    pub(crate) fn record_gw_handshake_eviction(&self) {
        self.gw_handshake_evictions.fetch_add(1, Ordering::Relaxed);
    }

    /// Gateway legacy intros refused undecrypted because the current restart-ramp window had no slot left.
    pub(crate) fn record_gw_ramp_window_full(&self) {
        self.gw_ramp_window_full_refusals
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Gateway legacy intros refused undecrypted because the sender's address group had used its share of the current restart-ramp window.
    pub(crate) fn record_gw_ramp_group_share(&self) {
        self.gw_ramp_group_share_refusals
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Gateway legacy intros decrypted and then refused by the restart ramp's slot take (expected 0: the window-full check runs first).
    pub(crate) fn record_gw_ramp_refused_after_decrypt(&self) {
        self.gw_ramp_refusals_after_decrypt
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Gateway legacy intros decrypted and admitted by the ramp but dropped because no session key could be drawn.
    pub(crate) fn record_gw_intro_no_session_key(&self) {
        self.gw_intro_no_session_key.fetch_add(1, Ordering::Relaxed);
    }

    /// A QUIC upgrade control message arrived on an established connection
    /// (#5940 e1). Counted once per distinct packet.
    pub(crate) fn record_upgrade_control_received(&self) {
        self.cumulative_upgrade_control_received
            .fetch_add(1, Ordering::Relaxed);
        self.upgrade_control_received
            .fetch_add(1, Ordering::Relaxed);
    }

    /// `DeclineGate` held back a `Decline` reply to an upgrade offer.
    pub(crate) fn record_upgrade_decline_suppressed(&self) {
        self.cumulative_upgrade_decline_suppressed
            .fetch_add(1, Ordering::Relaxed);
        self.upgrade_decline_suppressed
            .fetch_add(1, Ordering::Relaxed);
    }

    /// A packet from `remote` that would have completed a handshake (the
    /// hole-punch ack, or the ack wait of a gateway or of a peer accepting
    /// a restarted peer) was dropped because it was not encrypted under the
    /// attempt's inbound session key (`remote` is never exported).
    pub(crate) fn record_handshake_unauthenticated_dropped(&self, remote: SocketAddr) {
        #[cfg(test)]
        push_test_log(&self.nat_detail.handshake_unauthenticated_by_remote, remote);
        #[cfg(not(test))]
        let _ = remote;
        self.handshake_unauthenticated_dropped
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Test-only: how many handshake packets from `remote` were dropped for
    /// not being under the attempt's inbound key.
    #[cfg(test)]
    pub(crate) fn handshake_unauthenticated_dropped_from(&self, remote: SocketAddr) -> usize {
        self.nat_detail
            .handshake_unauthenticated_by_remote
            .lock()
            .iter()
            .filter(|addr| **addr == remote)
            .count()
    }

    /// Record one connection's inbound concurrency estimate (see
    /// `peer_connection::inbound_concurrency`). Per period, each connection
    /// is counted once in `inbound_concurrency_conns_sampled` and once in
    /// each `inbound_concurrency_conns_ge_<T>` its peak reaches, so those
    /// are cumulative: a connection at 40 counts in `ge_8`, `ge_16` and
    /// `ge_32`.
    ///
    /// Most samples take the fast path: the connection was already counted
    /// this period and the estimate is not a new peak, which one relaxed
    /// load of the period decides, with no lock and no write. Anything else
    /// locks `inbound_concurrency`, re-reads the period under the lock and
    /// updates the counts and the connection's state together; a snapshot
    /// advances the period and drains the counts under the same lock. So a
    /// snapshot never sees part of an update, and every row it reports
    /// holds `ge_256 <= ... <= ge_8 <= conns_sampled`, with a non-zero
    /// maximum only when a connection was sampled. The one effect of the
    /// unlocked read: a sample that reads the period just before a
    /// snapshot advances it may take the fast path and be skipped. It is
    /// counted when the connection's next sample finds the new period. Until
    /// then the new period lacks it, so the period understates the
    /// connection only if that sample was its highest there, or its only
    /// one.
    pub(crate) fn record_inbound_concurrency(
        &self,
        conn: &mut InboundConcurrencyPeak,
        estimate: u32,
    ) {
        if conn.epoch == self.inbound_concurrency_epoch.load(Ordering::Relaxed)
            && estimate <= conn.peak
        {
            return;
        }
        let mut counts = self.inbound_concurrency.lock();
        // The period only changes under this lock, so this read is current.
        let epoch = self.inbound_concurrency_epoch.load(Ordering::Relaxed);
        if conn.epoch != epoch {
            conn.epoch = epoch;
            conn.peak = 0;
            counts.conns_sampled += 1;
        }
        if estimate <= conn.peak {
            return;
        }
        for (count, &threshold) in counts
            .conns_ge
            .iter_mut()
            .zip(&INBOUND_CONCURRENCY_THRESHOLDS)
        {
            if conn.peak < threshold && threshold <= estimate {
                *count += 1;
            }
        }
        conn.peak = estimate;
        counts.max = counts.max.max(estimate);
    }

    /// Record a connection identity decision for the connection at `remote`
    /// (`remote` is never exported).
    pub(crate) fn record_conn_identity(&self, remote: SocketAddr, kind: ConnIdentity) {
        #[cfg(test)]
        if let Some(mut watched) = self.nat_detail.conn_identity_watched.get_mut(&remote) {
            watched.push(kind);
        }
        #[cfg(not(test))]
        let _ = remote;
        self.conn_identity[kind as usize].fetch_add(1, Ordering::Relaxed);
        #[cfg(any(test, feature = "testing"))]
        CONN_IDENTITY_TOTAL[kind as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Test-only: start recording the connection identity decisions for the
    /// connection at `remote`. Call before driving them. Same rules as
    /// [`Self::watch_demux`].
    #[cfg(test)]
    pub(crate) fn watch_conn_identity(&self, remote: SocketAddr) {
        self.nat_detail
            .conn_identity_watched
            .insert(remote, Vec::new());
    }

    /// Test-only: the connection identity decisions recorded, in order, for
    /// the connection at `remote` since `watch_conn_identity`.
    #[cfg(test)]
    pub(crate) fn conn_identity_from(&self, remote: SocketAddr) -> Vec<ConnIdentity> {
        self.nat_detail
            .conn_identity_watched
            .get(&remote)
            .map(|kinds| kinds.clone())
            .unwrap_or_default()
    }

    /// The QUIC endpoint bound at `local` went down while the node held it
    /// (`local` is never exported).
    pub(crate) fn record_quic_endpoint_down(&self, local: SocketAddr) {
        #[cfg(test)]
        push_test_log(&self.nat_detail.quic_endpoint_down_at, local);
        #[cfg(not(test))]
        let _ = local;
        self.quic_endpoint_down.fetch_add(1, Ordering::Relaxed);
        self.set_quic_endpoint_state(QuicEndpointState::Died);
    }

    /// The socket adapter of the QUIC endpoint bound at `local` caught its
    /// first panic (`local` is never exported).
    pub(crate) fn record_quic_adapter_panicked(&self, local: SocketAddr) {
        #[cfg(test)]
        push_test_log(&self.nat_detail.quic_adapter_panicked_at, local);
        #[cfg(not(test))]
        let _ = local;
        self.quic_adapter_panicked.fetch_add(1, Ordering::Relaxed);
    }

    /// Test-only: how many times a socket-adapter panic was counted for the
    /// QUIC endpoint bound at `local`.
    #[cfg(test)]
    pub(crate) fn quic_adapter_panicked_at(&self, local: SocketAddr) -> usize {
        self.nat_detail
            .quic_adapter_panicked_at
            .lock()
            .iter()
            .filter(|addr| **addr == local)
            .count()
    }

    /// The QUIC crash-loop breaker tripped at startup
    /// (`quic::breaker`).
    pub(crate) fn record_quic_breaker_trip(&self) {
        self.quic_breaker_trips.fetch_add(1, Ordering::Relaxed);
    }

    /// The QUIC socket refused a send with `WouldBlock`.
    pub(crate) fn record_quic_send_refused(&self) {
        self.quic_send_refused.fetch_add(1, Ordering::Relaxed);
    }

    /// Whether the crash-loop breaker keeps QUIC off in this process.
    pub(crate) fn set_quic_breaker_suppressed(&self, suppressed: bool) {
        self.quic_breaker_suppressed
            .store(suppressed, Ordering::Relaxed);
    }

    /// Record the QUIC endpoint's state. [`QuicEndpointState::Died`] is final
    /// for the process: nothing set after it replaces it, except a rebuilt
    /// endpoint ([`Self::record_quic_endpoint_rebuilt`]).
    pub(crate) fn set_quic_endpoint_state(&self, state: QuicEndpointState) {
        let died = QuicEndpointState::Died as u8;
        // An `Err` is a death already recorded, which stays.
        self.quic_endpoint_state
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                (current != died).then_some(state as u8)
            })
            .ok();
    }

    /// The node built a new QUIC endpoint in place of one that died
    /// (`quic::rebuild`): the state is `Up` again, replacing `Died`, unless
    /// the new endpoint already died (`still_up` false): its death is then
    /// the state.
    pub(crate) fn record_quic_endpoint_rebuilt(&self, still_up: bool) {
        if still_up {
            self.quic_endpoint_state
                .store(QuicEndpointState::Up as u8, Ordering::Relaxed);
        }
    }

    /// The QUIC endpoint's state as last recorded.
    pub(crate) fn quic_endpoint_state(&self) -> QuicEndpointState {
        QuicEndpointState::from_u8(self.quic_endpoint_state.load(Ordering::Relaxed))
    }

    /// The joiner built a connect request carrying `offer`; `ready` is
    /// whether it could dial native. Also records the offer as the current
    /// state.
    pub(crate) fn record_connect_native_offered(
        &self,
        offer: crate::operations::connect::native::NativeOffer,
        ready: bool,
    ) {
        let counter = if offer.percent == 0 {
            &self.connect_native_offered_zero
        } else {
            &self.connect_native_offered_nonzero
        };
        counter.fetch_add(1, Ordering::Relaxed);
        self.connect_native_offer_level
            .store(offer.level, Ordering::Relaxed);
        self.connect_native_offer_percent
            .store(offer.percent, Ordering::Relaxed);
        self.connect_native_offer_ready
            .store(ready, Ordering::Relaxed);
        #[cfg(test)]
        NATIVE_OFFERS_ON_THIS_THREAD.with(|count| count.set(count.get() + 1));
    }

    /// A UDP dial that followed ANY failed native setup connected: a join a
    /// node without UDP would lose, whatever the native failure was. Counted
    /// by the side whose own dial connected; phase D's gate reads the sum of
    /// both sides (the joiner's dial and the acceptor's can each make the
    /// connection, and the one that does not make it counts nothing). A
    /// rescue (below) is the subset after a path failure.
    pub(crate) fn record_connect_native_fallback_connected(&self, side: NativeConnectSide) {
        match side {
            NativeConnectSide::Joiner => &self.connect_native_fallback_connected_joiner,
            NativeConnectSide::Acceptor => &self.connect_native_fallback_connected_acceptor,
        }
        .fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        NATIVE_FALLBACKS_CONNECTED_ON_THIS_THREAD.with(|count| {
            let mut counts = count.get();
            counts[side as usize] += 1;
            count.set(counts);
        });
    }

    /// A UDP dial that followed a native setup that failed ON THE PATH
    /// connected: a connection that a node without UDP would not have made
    /// because native does not work on that path (R5).
    pub(crate) fn record_connect_native_rescued_by_udp(&self, side: NativeConnectSide) {
        match side {
            NativeConnectSide::Joiner => &self.connect_native_rescued_by_udp_joiner,
            NativeConnectSide::Acceptor => &self.connect_native_rescued_by_udp_acceptor,
        }
        .fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        NATIVE_RESCUES_ON_THIS_THREAD.with(|count| {
            let mut counts = count.get();
            counts[side as usize] += 1;
            count.set(counts);
        });
    }

    /// A native dial and the UDP dial beside it both connected, UDP first
    /// (`native_first` false) or native first. The native one was kept.
    pub(crate) fn record_connect_native_both_dials_connected(&self, native_first: bool) {
        if native_first {
            &self.connect_native_both_dials_connected_native_first
        } else {
            &self.connect_native_both_dials_connected_udp_first
        }
        .fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        BOTH_DIALS_CONNECTED_ON_THIS_THREAD.with(|count| {
            let mut counts = count.get();
            counts[usize::from(native_first)] += 1;
            count.set(counts);
        });
    }

    /// The survivor rule kept a native connection over a UDP one to the same
    /// peer: the native one was swapped in for a UDP entry (`swapped`), or
    /// the UDP connection was dropped.
    pub(crate) fn record_connect_native_survivor(&self, swapped: bool) {
        if swapped {
            &self.connect_native_survivor_swapped
        } else {
            &self.connect_native_survivor_udp_dropped
        }
        .fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        SURVIVOR_ON_THIS_THREAD.with(|count| {
            let mut counts = count.get();
            counts[usize::from(swapped)] += 1;
            count.set(counts);
        });
    }

    /// A native setup to a proven destination was charged to the punch
    /// allowance.
    pub(crate) fn record_connect_native_punch_allowance_used(&self) {
        self.connect_native_punch_allowance_used
            .fetch_add(1, Ordering::Relaxed);
    }

    /// A native setup to a proven peer found the punch allowance spent: the
    /// peer's own (`exhausted_peer`) or the node's, and went to the shared
    /// budget.
    pub(crate) fn record_connect_native_punch_allowance_exhausted_peer(&self) {
        self.connect_native_punch_allowance_exhausted_peer
            .fetch_add(1, Ordering::Relaxed);
    }

    /// As [`Self::record_connect_native_punch_allowance_exhausted_peer`], for
    /// the node's allowance.
    pub(crate) fn record_connect_native_punch_allowance_exhausted_node(&self) {
        self.connect_native_punch_allowance_exhausted_node
            .fetch_add(1, Ordering::Relaxed);
    }

    /// A native setup was refused by the shared punch budget: `proven` says
    /// whether the peer had an allowance that was spent.
    pub(crate) fn record_connect_native_punch_refused(&self, proven: bool) {
        if proven {
            &self.connect_native_punch_refused_proven
        } else {
            &self.connect_native_punch_refused_unproven
        }
        .fetch_add(1, Ordering::Relaxed);
    }

    /// This node, as acceptor, left a control pair out of the connect arms:
    /// it had no room for a native setup, as a treated pair would have been
    /// refused.
    pub(crate) fn record_connect_native_control_dropped(&self) {
        self.connect_native_admission_control_dropped
            .fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        NATIVE_CONTROL_DROPPED_ON_THIS_THREAD.with(|count| count.set(count.get() + 1));
    }

    /// This node, without UDP, declined a joiner as acceptor because it
    /// could not admit the native setup, so the CONNECT went on to another
    /// acceptor or was rejected (#6615). Counted per decline: a joiner
    /// declined again on a retried request counts again.
    pub(crate) fn record_connect_native_setup_declined(&self) {
        self.connect_native_setup_declined
            .fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        NATIVE_SETUPS_DECLINED_ON_THIS_THREAD.with(|count| count.set(count.get() + 1));
    }

    /// This node could not admit a native setup as acceptor and decided UDP
    /// for the joiner instead (#6615). On a node with UDP this equals
    /// `connect_native_admission_refused`.
    pub(crate) fn record_connect_native_refused_decided_udp(&self) {
        self.connect_native_refused_decided_udp
            .fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        NATIVE_REFUSED_DECIDED_UDP_ON_THIS_THREAD.with(|count| count.set(count.get() + 1));
    }

    /// This node did not admit a native setup as acceptor.
    pub(crate) fn record_connect_native_admission_refused(&self) {
        self.connect_native_admission_refused
            .fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        NATIVE_ADMISSIONS_REFUSED_ON_THIS_THREAD.with(|count| count.set(count.get() + 1));
    }

    /// A `Native` response was dropped unanswered: the CONNECT had already
    /// refused its cap of acceptors.
    pub(crate) fn record_connect_native_decision_over_cap(&self) {
        self.connect_native_decision_over_cap
            .fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        NATIVE_DECISIONS_OVER_CAP_ON_THIS_THREAD.with(|count| count.set(count.get() + 1));
    }

    /// The acceptor decided `decision` for a request that carried an offer.
    pub(crate) fn record_connect_native_decided(
        &self,
        decision: crate::operations::connect::native::NativeDecision,
    ) {
        use crate::operations::connect::native::NativeDecision;
        let counter = match decision {
            NativeDecision::Native => &self.connect_native_decided_native,
            // This node never decides a value it does not know; were one to
            // reach here, it is not `Native`.
            NativeDecision::Udp | NativeDecision::Unknown(_) => &self.connect_native_decided_udp,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// The joiner could not use a response deciding `Native`.
    pub(crate) fn record_connect_native_decision_failure(
        &self,
        failure: crate::operations::connect::native::JoinerDecisionFailure,
    ) {
        use crate::operations::connect::native::JoinerDecisionFailure;
        let counter = match failure {
            JoinerDecisionFailure::DecisionWithoutOffer => {
                &self.connect_native_decision_without_offer
            }
            JoinerDecisionFailure::NativeUnsupported => {
                &self.connect_native_decision_native_unsupported
            }
        };
        counter.fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        NATIVE_DECISION_FAILURES_ON_THIS_THREAD.with(|counts| {
            let mut now = counts.get();
            now[failure as usize] += 1;
            counts.set(now);
        });
    }

    /// Test-only: how many times the QUIC endpoint bound at `local` went
    /// down.
    #[cfg(test)]
    pub(crate) fn quic_endpoint_down_at(&self, local: SocketAddr) -> usize {
        self.nat_detail
            .quic_endpoint_down_at
            .lock()
            .iter()
            .filter(|addr| **addr == local)
            .count()
    }

    /// This node closed a QUIC connection to `remote` with `code`
    /// (`remote` is never exported).
    /// A QUIC-native setup ended with `outcome`.
    ///
    /// `remote` is the peer's address, kept only in test builds, where
    /// `quic_events_of(remote)` shows the setups counted for it (as
    /// `("setup", outcome)`): the A+ pair comparison reads these counts, and
    /// a gateway join must stay out of them.
    pub(crate) fn record_connect_native_setup(
        &self,
        outcome: NativeSetupOutcome,
        remote: SocketAddr,
    ) {
        #[cfg(test)]
        self.note_quic_event(remote, ("setup", outcome));
        #[cfg(not(test))]
        let _ = remote;
        self.connect_native_setup[outcome as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// A native setup of a CONNECT ended with `outcome`, by the side this node
    /// had. Counted where the dial's result is known, with the side the
    /// dial's origin names; the total is [`Self::record_connect_native_setup`].
    pub(crate) fn record_connect_native_setup_by_side(
        &self,
        side: NativeConnectSide,
        outcome: NativeSetupOutcome,
    ) {
        let by_outcome = match side {
            NativeConnectSide::Joiner => &self.connect_native_setup_joiner,
            NativeConnectSide::Acceptor => &self.connect_native_setup_acceptor,
        };
        by_outcome[outcome as usize].fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        CONNECT_SETUP_BY_SIDE_ON_THIS_THREAD.with(|count| {
            let mut counts = count.get();
            counts[side as usize][outcome as usize] += 1;
            count.set(counts);
        });
    }

    /// A CONNECT dial of `arm` ended as `side`: one attempt, and one
    /// established when it gave a connection. Called by the code that holds
    /// the arm's decision, never by one that infers the arm.
    pub(crate) fn record_connect_arm(
        &self,
        arm: ConnectArm,
        side: NativeConnectSide,
        established: bool,
    ) {
        self.record_connect_arm_started(arm, side);
        if established {
            self.record_connect_arm_established(arm, side);
        }
    }

    /// A CONNECT dial of `arm` as `side` started: one attempt. For a dial whose
    /// start is its decision and whose result may never be seen; the
    /// established count follows via [`Self::record_connect_arm_established`].
    pub(crate) fn record_connect_arm_started(&self, arm: ConnectArm, side: NativeConnectSide) {
        self.count_connect_arm(ConnectArmCounter::of(arm, side, false));
    }

    /// A CONNECT dial of `arm` as `side` gave a connection.
    pub(crate) fn record_connect_arm_established(&self, arm: ConnectArm, side: NativeConnectSide) {
        self.count_connect_arm(ConnectArmCounter::of(arm, side, true));
    }

    fn count_connect_arm(&self, counter: ConnectArmCounter) {
        self.connect_arm[counter as usize].fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        CONNECT_ARM_ON_THIS_THREAD.with(|count| {
            let mut counts = count.get();
            counts[counter as usize] += 1;
            count.set(counts);
        });
    }

    /// A gateway's admission of a native join did `outcome`.
    pub(crate) fn record_gateway_admission(&self, outcome: GatewayAdmission) {
        self.quic_gateway_admission[outcome as usize].fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        GATEWAY_ADMISSION_ON_THIS_THREAD.with(|count| {
            let mut counts = count.get();
            counts[outcome as usize] += 1;
            count.set(counts);
        });
    }

    /// The connection evaluator did `event`.
    pub(crate) fn record_connect_evaluator(&self, event: EvaluatorEvent) {
        self.connect_evaluator[event as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// A joiner's native join to the gateway at `remote` did `outcome`
    /// (`remote` is never exported).
    pub(crate) fn record_gateway_native_join(
        &self,
        outcome: GatewayNativeJoin,
        remote: SocketAddr,
    ) {
        #[cfg(test)]
        self.note_quic_event(remote, outcome);
        #[cfg(not(test))]
        let _ = remote;
        self.gateway_native_join[outcome as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// A joiner's native join to the gateway at `remote` gave no connection,
    /// for `outcome` (`remote` is never exported).
    pub(crate) fn record_gateway_native_join_failure(
        &self,
        outcome: NativeSetupOutcome,
        remote: SocketAddr,
    ) {
        #[cfg(test)]
        self.note_quic_event(remote, outcome);
        #[cfg(not(test))]
        let _ = remote;
        self.gateway_native_join_failure[outcome as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// A joiner's join to the gateway at `remote`, marked native, connected
    /// `took` after its native attempt started (`remote` is never exported).
    pub(crate) fn record_gateway_native_join_time(
        &self,
        took: std::time::Duration,
        remote: SocketAddr,
    ) {
        let bucket = GatewayNativeJoinTime::bucket(took);
        #[cfg(test)]
        self.note_quic_event(remote, bucket);
        #[cfg(not(test))]
        let _ = remote;
        self.gateway_native_join_time[bucket as usize].fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_quic_close_sent(&self, code: QuicCloseCode, remote: SocketAddr) {
        #[cfg(test)]
        push_test_log(&self.nat_detail.quic_close_sent_to, (remote, code));
        #[cfg(not(test))]
        let _ = remote;
        self.quic_close_sent[code as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Test-only: the codes this node closed QUIC connections to `remote`
    /// with, in order.
    #[cfg(test)]
    pub(crate) fn quic_close_sent_to(&self, remote: SocketAddr) -> Vec<QuicCloseCode> {
        self.nat_detail
            .quic_close_sent_to
            .lock()
            .iter()
            .filter(|(addr, _)| *addr == remote)
            .map(|(_, code)| *code)
            .collect()
    }

    /// Test-only: log one QUIC upgrade telemetry event of `remote`.
    #[cfg(test)]
    fn note_quic_event(&self, remote: SocketAddr, event: impl std::fmt::Debug) {
        push_test_log(&self.nat_detail.quic_events, (remote, format!("{event:?}")));
    }

    /// Test-only: the QUIC upgrade telemetry events recorded for `remote`, in
    /// order, as `Debug` text.
    #[cfg(test)]
    pub(crate) fn quic_events_of(&self, remote: SocketAddr) -> Vec<String> {
        self.nat_detail
            .quic_events
            .lock()
            .iter()
            .filter(|(addr, _)| *addr == remote)
            .map(|(_, event)| event.clone())
            .collect()
    }

    /// The upgrade machine of the session with `remote` decided `outcome`
    /// (`remote` is never exported).
    pub(crate) fn record_quic_upgrade(&self, outcome: QuicUpgradeOutcome, remote: SocketAddr) {
        #[cfg(test)]
        self.note_quic_event(remote, outcome);
        #[cfg(not(test))]
        let _ = remote;
        self.quic_upgrade[outcome as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// A path to `remote` ended, and the upgrade machine named why.
    pub(crate) fn record_quic_fallback(&self, cause: QuicFallback, remote: SocketAddr) {
        #[cfg(test)]
        self.note_quic_event(remote, cause);
        #[cfg(not(test))]
        let _ = remote;
        self.quic_fallback[cause as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// The path to `remote` that `record_quic_fallback` counted for `cause`
    /// carried data when it ended, as the upgrade machine decided.
    pub(crate) fn record_quic_carried_fallback(&self, cause: QuicFallback, remote: SocketAddr) {
        #[cfg(test)]
        self.note_quic_event(remote, ("carrying", cause));
        #[cfg(not(test))]
        let _ = remote;
        self.quic_carried_fallback[cause as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// The UDP session to `remote` ended within the upgrade machine's churn
    /// window of a fallback of `cause`, which `record_quic_fallback` already
    /// counted.
    pub(crate) fn record_quic_churned_fallback(&self, cause: QuicFallback, remote: SocketAddr) {
        #[cfg(test)]
        self.note_quic_event(remote, ("churned", cause));
        #[cfg(not(test))]
        let _ = remote;
        self.quic_churned_fallback[cause as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// quinn reported a QUIC connection to `remote` closed by the peer's
    /// application close with raw `code`: counted under its [`QuicCloseCode`],
    /// or under `unknown_code` when this node has no name for it.
    pub(crate) fn record_quic_close_received(&self, code: u64, remote: SocketAddr) {
        let known = QuicCloseCode::from_code(code);
        #[cfg(test)]
        self.note_quic_event(remote, ("close_received", known, code));
        #[cfg(not(test))]
        let _ = remote;
        let slot = known.map_or(QuicCloseCode::COUNT, |known| known as usize);
        self.quic_close_received[slot].fetch_add(1, Ordering::Relaxed);
    }

    /// An active path to `remote` ended after `age`.
    pub(crate) fn record_quic_path_closed(&self, age: std::time::Duration, remote: SocketAddr) {
        let bucket = QuicPathAge::bucket(age);
        #[cfg(test)]
        self.note_quic_event(remote, bucket);
        #[cfg(not(test))]
        let _ = remote;
        self.quic_path_age[bucket as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// A path to `remote` went from the Offer (or Accept) to active in `took`.
    pub(crate) fn record_quic_establish_latency(
        &self,
        took: std::time::Duration,
        remote: SocketAddr,
    ) {
        #[cfg(test)]
        self.note_quic_event(remote, ("establish_ms", took.as_millis()));
        #[cfg(not(test))]
        let _ = remote;
        {
            let mut samples = self.quic_establish_ms.lock();
            if samples.len() < QUIC_ESTABLISH_SAMPLES_MAX {
                samples.push(u64::try_from(took.as_millis()).unwrap_or(u64::MAX));
            }
        }
        self.quic_establish_samples.fetch_add(1, Ordering::Relaxed);
    }

    /// A path with `remote` got a live attempt (an Offer under way or a dial).
    pub(crate) fn quic_path_attempting(&self, remote: SocketAddr) {
        #[cfg(test)]
        self.note_quic_event(remote, "path_attempting");
        #[cfg(not(test))]
        let _ = remote;
        self.quic_paths_offered_or_dialing
            .fetch_add(1, Ordering::Relaxed);
    }

    /// The path with `remote` became active.
    pub(crate) fn quic_path_activated(&self, remote: SocketAddr) {
        #[cfg(test)]
        self.note_quic_event(remote, "path_activated");
        #[cfg(not(test))]
        let _ = remote;
        self.quic_paths_offered_or_dialing
            .fetch_sub(1, Ordering::Relaxed);
        self.quic_paths_active.fetch_add(1, Ordering::Relaxed);
    }

    /// The attempt or path with `remote` ended; `was_active` says which gauge
    /// it leaves.
    pub(crate) fn quic_path_left(&self, was_active: bool, remote: SocketAddr) {
        #[cfg(test)]
        self.note_quic_event(remote, ("path_left", was_active));
        #[cfg(not(test))]
        let _ = remote;
        let gauge = if was_active {
            &self.quic_paths_active
        } else {
            &self.quic_paths_offered_or_dialing
        };
        let before = gauge.fetch_sub(1, Ordering::Relaxed);
        debug_assert!(before > 0, "a QUIC path gauge went below zero");
    }

    /// Paths active on this node's evidence now.
    pub(crate) fn quic_paths_active(&self) -> u64 {
        self.quic_paths_active.load(Ordering::Relaxed)
    }

    /// The QUIC endpoint was built with this flow-control window.
    pub(crate) fn set_quic_flow_control_window_bytes(&self, window: u64) {
        self.quic_flow_control_window_bytes
            .store(window, Ordering::Relaxed);
    }

    /// QUIC upgrade control messages received since process start, never
    /// reset (tests only).
    #[cfg(test)]
    pub(crate) fn cumulative_upgrade_control_received(&self) -> u64 {
        self.cumulative_upgrade_control_received
            .load(Ordering::Relaxed)
    }

    /// Never-reset count of `Decline` replies held back (tests only).
    #[cfg(test)]
    pub(crate) fn cumulative_upgrade_decline_suppressed(&self) -> u64 {
        self.cumulative_upgrade_decline_suppressed
            .load(Ordering::Relaxed)
    }

    /// Per-peer wire bytes as read by the ring's per-connection bookkeeping
    /// (baseline at connect, totals at disconnect). Same as
    /// [`Self::peer_bytes`]; tests can substitute values for an address via
    /// [`PEER_BYTES_OVERRIDE`] so they do not depend on the shared, bounded
    /// per-peer table.
    pub(crate) fn connection_peer_bytes(&self, addr: SocketAddr) -> Option<(u64, u64)> {
        #[cfg(test)]
        if let Some(bytes) = PEER_BYTES_OVERRIDE.with(|o| o.borrow().get(&addr).copied()) {
            return Some(bytes);
        }
        self.peer_bytes(addr)
    }

    /// Wire bytes `(sent, received)` recorded for `addr` while it has been
    /// tracked in the per-peer table. `None` if the peer is not tracked (it
    /// was evicted by LRU or already removed).
    pub fn peer_bytes(&self, addr: SocketAddr) -> Option<(u64, u64)> {
        let addr = super::normalize_mapped_addr(addr);
        self.per_peer_stats.get(&addr).map(|s| {
            (
                s.bytes_sent.load(Ordering::Relaxed),
                s.bytes_received.load(Ordering::Relaxed),
            )
        })
    }

    /// Record a completed outbound transfer.
    pub fn record_transfer_completed(&self, stats: &super::TransferStats) {
        self.cumulative_transfers_completed
            .fetch_add(1, Ordering::Relaxed);
        // Use saturating arithmetic to prevent overflow (though extremely unlikely
        // in practice - would require billions of transfers or exabytes of data)
        self.transfers_completed
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                Some(v.saturating_add(1))
            })
            .ok();
        // Note: `bytes_sent` here aggregates stream-transfer payload sizes for
        // the periodic telemetry snapshot. Wire-byte counters
        // (`cumulative_bytes_sent`, per-peer `bytes_sent`) are updated at the
        // socket layer in `record_packet_sent` and intentionally not touched
        // here.
        self.bytes_sent
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                Some(v.saturating_add(stats.bytes_transferred))
            })
            .ok();
        self.total_transfer_time_ms
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                Some(v.saturating_add(stats.elapsed.as_millis() as u64))
            })
            .ok();

        // Update throughput peak
        let throughput = stats.avg_throughput_bps();
        self.peak_throughput_bps
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                if throughput > current {
                    Some(throughput)
                } else {
                    None
                }
            })
            .ok();

        // Update cwnd stats. A controller without a bounded window reports
        // `None`; recording an effectively-infinite window would make
        // the snapshot's avg/peak/min cwnd a sentinel rather than a value.
        if let Some(final_cwnd) = stats.final_cwnd_bytes {
            self.record_cwnd_sample(final_cwnd);
        }
        if let Some(peak_cwnd) = stats.peak_cwnd_bytes {
            self.peak_cwnd_bytes.fetch_max(peak_cwnd, Ordering::Relaxed);
        }

        self.slowdowns_triggered
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                Some(v.saturating_add(stats.slowdowns_triggered))
            })
            .ok();

        // Record RTT sample from base_delay
        let rtt_us = stats.base_delay.as_micros() as u64;
        if rtt_us > 0 {
            self.record_rtt_sample(rtt_us);
        }
    }

    /// Record a failed outbound transfer.
    ///
    /// The failure sibling of [`Self::record_transfer_completed`]. Together the
    /// two count every outbound stream that resolves: `send_stream` /
    /// `pipe_stream` either run to completion (completed) or return early from
    /// one of their error sites (failed), never both.
    ///
    /// Call this once per failed stream, from the OUTBOUND-stream arms of
    /// `PeerConnection::recv` — the place every outbound stream task's result
    /// is observed — or when `PeerConnection::drop` aborts a task still
    /// running. (`recv` also observes `inbound_stream_futures`; those are not
    /// transfers this counter tracks.)
    ///
    /// It mirrors the `emit_transfer_failed` event for every stream whose
    /// result is observed there, but the two are NOT unconditionally 1:1: the
    /// event is emitted inside the stream task, so a task that panics, that
    /// connection teardown aborts, or whose result teardown leaves untaken
    /// diverges. See the call sites in `peer_connection.rs` for these gaps and
    /// for the classification rationale.
    ///
    /// Unlike the success path this records ONLY the counter: a failed transfer
    /// has no meaningful duration, throughput, or payload size to aggregate,
    /// and the bytes it did put on the wire are already counted at the socket
    /// layer by `record_packet_sent`.
    pub fn record_transfer_failed(&self) {
        #[cfg(test)]
        THREAD_TRANSFERS_FAILED.with(|c| c.set(c.get() + 1));
        self.cumulative_transfers_failed
            .fetch_add(1, Ordering::Relaxed);
        // Saturating, matching `record_transfer_completed` — a pinned u32::MAX
        // is a better failure mode than wrapping to 0 and reporting a healthy
        // node.
        self.transfers_failed
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                Some(v.saturating_add(1))
            })
            .ok();
    }

    /// Record the start of an outbound NAT traversal attempt to `remote`
    /// (`remote` is never exported; tests use it to find their own attempt).
    pub(crate) fn record_nat_traversal_attempt(
        &self,
        remote: SocketAddr,
        origin: NatAttemptOrigin,
    ) {
        #[cfg(test)]
        push_test_log(&self.nat_detail.attempts_by_remote, (remote, origin));
        #[cfg(not(test))]
        let _ = remote;
        self.cumulative_nat_attempts.fetch_add(1, Ordering::Relaxed);
        self.nat_traversal_attempts.fetch_add(1, Ordering::Relaxed);
        self.nat_attempts_by_origin[origin as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Record a NAT traversal attempt to `remote` that established a
    /// connection (`remote` is never exported).
    pub(crate) fn record_nat_traversal_established(
        &self,
        remote: SocketAddr,
        origin: NatAttemptOrigin,
    ) {
        #[cfg(test)]
        push_test_log(&self.nat_detail.established_by_remote, (remote, origin));
        #[cfg(not(test))]
        let _ = remote;
        self.cumulative_nat_established
            .fetch_add(1, Ordering::Relaxed);
        self.nat_traversal_established
            .fetch_add(1, Ordering::Relaxed);
        self.nat_established_by_origin[origin as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Record an intro packet from `remote` that a non-gateway dropped as
    /// unknown (`remote` is never exported).
    pub(crate) fn record_stray_intro(&self, remote: SocketAddr, kind: StrayIntro) {
        #[cfg(test)]
        push_test_log(&self.nat_detail.stray_intros_by_remote, (remote, kind));
        #[cfg(not(test))]
        let _ = remote;
        self.stray_intros[kind as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Record one inbound datagram from `remote` and how the demultiplexer
    /// classified it (`remote` is never exported).
    pub(crate) fn record_demux(&self, remote: SocketAddr, class: DemuxClass) {
        #[cfg(test)]
        if let Some(mut watched) = self.nat_detail.demux_watched.get_mut(&remote) {
            watched.push(class);
        }
        #[cfg(not(test))]
        let _ = remote;
        self.demux_packets[class as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Record what the demultiplexer did with one QUIC-class datagram.
    pub(crate) fn record_quic_ingress(&self, outcome: QuicIngressOutcome) {
        self.quic_ingress[outcome as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Record one datagram charged to the node-wide egress cap, how it was
    /// paced, its size and how long it waited (microseconds).
    pub(crate) fn record_egress(&self, decision: EgressDecision, bytes: u64, wait_us: u64) {
        let e = &self.egress;
        e.packets[decision as usize].fetch_add(1, Ordering::Relaxed);
        e.bytes.fetch_add(bytes, Ordering::Relaxed);
        if wait_us > 0 {
            e.bytes_waited.fetch_add(bytes, Ordering::Relaxed);
            e.wait_us_sum.fetch_add(wait_us, Ordering::Relaxed);
            e.wait_us_max.fetch_max(wait_us, Ordering::Relaxed);
        }
    }

    /// Record a paced gap that reached `egress_cap::LONG_WAIT`.
    pub(crate) fn record_egress_long_wait(&self, cause: WaitCause) {
        self.egress.long_waits[cause as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Record a stream failed at `egress_cap::PACED_WAIT_DEADLINE`.
    pub(crate) fn record_egress_stream_abandoned(&self, cause: WaitCause) {
        self.egress.streams_abandoned[cause as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Record a stream failed at once because its connection reservation
    /// would have reached `egress_cap::PACED_WAIT_DEADLINE`.
    pub(crate) fn record_egress_stream_refused(&self, cause: WaitCause) {
        self.egress.streams_refused[cause as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Record the egress cap's unpaced debt after a charge, in bytes.
    pub(crate) fn record_egress_debt(&self, debt_bytes: u64) {
        self.egress
            .debt_hwm_bytes
            .fetch_max(debt_bytes, Ordering::Relaxed);
    }

    /// Record egress debt forgiven because it exceeded the debt limit.
    pub(crate) fn record_egress_forgiven(&self, bytes: u64) {
        self.egress
            .debt_forgiven_bytes
            .fetch_add(bytes, Ordering::Relaxed);
    }

    /// Record a legacy UDP retransmit the egress cap deferred.
    pub(crate) fn record_egress_retransmit_deferred(&self) {
        self.egress
            .retransmits_deferred
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Record a legacy UDP RTO resend of `bytes` sent uncapped after its
    /// deferral limit.
    pub(crate) fn record_egress_retransmit_uncapped(&self, bytes: u64) {
        self.egress
            .retransmits_uncapped
            .fetch_add(1, Ordering::Relaxed);
        self.egress
            .retransmits_uncapped_bytes
            .fetch_add(bytes, Ordering::Relaxed);
    }

    /// Record a legacy UDP tail-loss probe skipped for want of egress cap.
    pub(crate) fn record_egress_probe_skipped(&self) {
        self.egress.probes_skipped.fetch_add(1, Ordering::Relaxed);
    }

    /// Record `n` recent traversal failures the listener forgot early
    /// because its table was full.
    pub(crate) fn record_stray_intro_failures_evicted(&self, n: u32) {
        if n > 0 {
            self.stray_intro_failures_evicted
                .fetch_add(n, Ordering::Relaxed);
        }
    }

    /// Record how long a CONNECT joiner held `acceptor` before dialling it
    /// (`acceptor` is never exported).
    pub(crate) fn record_dial_queue_wait(&self, acceptor: SocketAddr, wait: std::time::Duration) {
        let bucket = DialQueueWait::bucket(wait);
        #[cfg(test)]
        push_test_log(
            &self.nat_detail.dial_queue_waits_by_remote,
            (acceptor, bucket),
        );
        #[cfg(not(test))]
        let _ = acceptor;
        self.dial_queue_wait[bucket as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Record a NAT traversal attempt that failed for a non-version reason
    /// (unreachable / symmetric-NAT / generic transport error).
    pub fn record_nat_traversal_failed_error(&self) {
        self.cumulative_nat_failed_error
            .fetch_add(1, Ordering::Relaxed);
        self.nat_traversal_failed_error
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Record a NAT traversal attempt that failed due to a protocol version
    /// mismatch.
    pub fn record_nat_traversal_failed_version(&self) {
        self.cumulative_nat_failed_version
            .fetch_add(1, Ordering::Relaxed);
        self.nat_traversal_failed_version
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Record a cwnd sample (called periodically or on transfer completion).
    pub(crate) fn record_cwnd_sample(&self, cwnd_bytes: u32) {
        crate::tracing::otel::record_cwnd(cwnd_bytes as u64);
        self.cwnd_sum
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                Some(v.saturating_add(cwnd_bytes as u64))
            })
            .ok();
        self.cwnd_samples
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                Some(v.saturating_add(1))
            })
            .ok();

        // Update min
        self.min_cwnd_bytes
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                if cwnd_bytes < current {
                    Some(cwnd_bytes)
                } else {
                    None
                }
            })
            .ok();
    }

    /// Record an RTT sample in microseconds.
    ///
    /// Called both from [`Self::record_transfer_completed`] (LEDBAT
    /// `base_delay` at stream completion) and from the ping/pong keep-alive
    /// cycle in `peer_connection.rs` (round-trip of a keep-alive Ping). The
    /// keep-alive path is what keeps RTT statistics populated for quiet,
    /// long-lived connections that rarely complete a stream transfer (#4000).
    pub(crate) fn record_rtt_sample(&self, rtt_us: u64) {
        crate::tracing::otel::record_rtt_ms(rtt_us as f64 / 1000.0);
        self.rtt_sum_us
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                Some(v.saturating_add(rtt_us))
            })
            .ok();
        self.rtt_samples
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                Some(v.saturating_add(1))
            })
            .ok();

        // Update min
        self.min_rtt_us
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                if rtt_us < current { Some(rtt_us) } else { None }
            })
            .ok();

        // Update max
        self.max_rtt_us
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                if rtt_us > current { Some(rtt_us) } else { None }
            })
            .ok();
    }

    /// Read cumulative bytes uploaded without resetting counters.
    ///
    /// Used by the local dashboard to display lifetime transfer stats
    /// without interfering with the periodic telemetry snapshots.
    pub fn cumulative_bytes_sent(&self) -> u64 {
        self.cumulative_bytes_sent.load(Ordering::Relaxed)
    }

    /// Current period count of fully acknowledged transfers (tests only).
    #[cfg(test)]
    pub(crate) fn transfers_acked_count(&self) -> u32 {
        self.transfers_acked.load(Ordering::Relaxed)
    }

    /// Record a completed inbound stream transfer.
    ///
    /// Aggregates stream-payload bytes into the per-snapshot `bytes_received`
    /// counter, which pairs with `transfers_completed` for periodic telemetry.
    /// Wire-byte counters (`cumulative_bytes_received`, per-peer
    /// `bytes_received`) are owned by [`Self::record_packet_received`] at the
    /// socket layer.
    pub fn record_inbound_completed(&self, bytes: u64) {
        self.bytes_received.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Record an outbound UDP packet at the socket layer.
    ///
    /// Updates the cumulative dashboard counter and the per-peer counter so
    /// keep-alives, ACKs, and other small control messages all show up on the
    /// local dashboard, not just large stream transfers.
    ///
    /// Outbound is metered at the socket layer because send targets are
    /// controlled by us — there is no spoof vector — and we want to surface
    /// every byte we put on the wire (including NAT-traversal probes that
    /// never produce a stream).
    ///
    /// `remote_addr` should be the canonical (un-mapped) form used elsewhere in
    /// the system (the same form `recv_from` returns after
    /// `normalize_mapped_addr`); `record_per_peer` also normalizes IPv4-mapped
    /// IPv6 addresses defensively so mapped callers cannot create duplicate
    /// per-peer entries.
    pub fn record_packet_sent(&self, remote_addr: SocketAddr, bytes: u64) {
        self.cumulative_bytes_sent
            .fetch_add(bytes, Ordering::Relaxed);
        self.cumulative_packets_sent.fetch_add(1, Ordering::Relaxed);
        self.loss.packets_sent.fetch_add(1, Ordering::Relaxed);
        self.record_per_peer(remote_addr, bytes, |s| &s.bytes_sent);
    }

    /// Record an inbound UDP packet that has passed authentication.
    ///
    /// MUST only be called for packets that have been successfully decrypted:
    /// against a symmetric session key (the call site in
    /// [`crate::transport::peer_connection::PeerConnection::recv`], and the
    /// handshake completion ACKs in `connection_handler`), or, on the
    /// peer-restart path in `recv`, as an intro packet with our static key. Calling
    /// this on raw `recv_from` output would let an attacker inflate the
    /// dashboard by spoofing UDP packets from many source IPs (#3999).
    ///
    /// See [`Self::record_packet_sent`] for the canonical-address contract on
    /// `remote_addr`.
    pub fn record_packet_received(&self, remote_addr: SocketAddr, bytes: u64) {
        self.cumulative_bytes_received
            .fetch_add(bytes, Ordering::Relaxed);
        self.cumulative_packets_received
            .fetch_add(1, Ordering::Relaxed);
        self.record_per_peer(remote_addr, bytes, |s| &s.bytes_received);
    }

    /// Record authenticated inbound QUIC stream payload bytes of one connection.
    ///
    /// QUIC packets are decrypted inside quinn and never reach
    /// [`Self::record_packet_received`], so without this the download counters
    /// miss every QUIC byte while [`Self::record_packet_sent`] counts QUIC
    /// sends at the socket. `bytes` must come from data quinn returned after
    /// authenticating it (stream reads), never from quinn's `udp_rx`, which
    /// counts before decryption (#3999). `remote_addr` is `None` for a
    /// connection that has ended: only the cumulative counter moves, so the
    /// per-peer table does not regrow an entry for a peer that is gone. Skips
    /// zero so an idle path does not churn the per-peer LRU. The packet count
    /// is not moved: quinn exposes no authenticated packet count.
    pub(crate) fn record_quic_received(&self, remote_addr: Option<SocketAddr>, bytes: u64) {
        if bytes == 0 {
            return;
        }
        self.cumulative_bytes_received
            .fetch_add(bytes, Ordering::Relaxed);
        if let Some(addr) = remote_addr {
            self.record_per_peer(addr, bytes, |s| &s.bytes_received);
        }
    }

    /// Read cumulative bytes downloaded without resetting counters.
    pub fn cumulative_bytes_received(&self) -> u64 {
        self.cumulative_bytes_received.load(Ordering::Relaxed)
    }

    /// Read cumulative packets sent/received without resetting counters.
    pub(crate) fn cumulative_packets(&self) -> (u64, u64) {
        (
            self.cumulative_packets_sent.load(Ordering::Relaxed),
            self.cumulative_packets_received.load(Ordering::Relaxed),
        )
    }

    /// Cumulative stream transfers `(completed, failed)`, never reset — the
    /// monotonic twin of the period counters `take_snapshot` consumes.
    pub(crate) fn cumulative_transfers(&self) -> (u64, u64) {
        (
            self.cumulative_transfers_completed.load(Ordering::Relaxed),
            self.cumulative_transfers_failed.load(Ordering::Relaxed),
        )
    }

    /// Record an inbound stream refused or evicted.
    pub(crate) fn record_inbound_stream_outcome(&self, outcome: InboundStreamOutcome) {
        self.cumulative_inbound_stream_outcomes[outcome as usize].fetch_add(1, Ordering::Relaxed);
        self.inbound_stream_outcomes[outcome as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Cumulative inbound stream outcomes (refusals and evictions), never
    /// reset, one entry per [`InboundStreamOutcome`] in declaration order.
    pub(crate) fn cumulative_inbound_stream_outcomes(
        &self,
    ) -> [(InboundStreamOutcome, u64); InboundStreamOutcome::COUNT] {
        InboundStreamOutcome::ALL.map(|outcome| {
            (
                outcome,
                self.cumulative_inbound_stream_outcomes[outcome as usize].load(Ordering::Relaxed),
            )
        })
    }

    /// Cumulative NAT traversal outcomes, never reset, in the order
    /// `(attempt, established, failed_error, failed_version)`.
    pub(crate) fn cumulative_nat_traversal(&self) -> (u64, u64, u64, u64) {
        (
            self.cumulative_nat_attempts.load(Ordering::Relaxed),
            self.cumulative_nat_established.load(Ordering::Relaxed),
            self.cumulative_nat_failed_error.load(Ordering::Relaxed),
            self.cumulative_nat_failed_version.load(Ordering::Relaxed),
        )
    }

    /// Record per-peer bytes for the given direction.
    ///
    /// Bounded to [`MAX_TRACKED_PEERS`] entries with LRU eviction: when the
    /// table is full, the [`PEER_EVICTION_BATCH`] entries whose
    /// `last_seen_tick` is smallest are removed before the new entry is
    /// inserted. This keeps the dashboard's
    /// per-peer view current as peers come and go without unbounded growth,
    /// and combined with the post-authentication call site in
    /// [`Self::record_packet_received`] closes the spoof inflation vector
    /// described in #3999.
    fn record_per_peer(
        &self,
        addr: SocketAddr,
        bytes: u64,
        field: impl Fn(&PeerTransferStats) -> &AtomicU64,
    ) {
        let addr = super::normalize_mapped_addr(addr);
        let tick = self.per_peer_tick.fetch_add(1, Ordering::Relaxed) + 1;

        if let Some(entry) = self.per_peer_stats.get(&addr) {
            field(&entry).fetch_add(bytes, Ordering::Relaxed);
            entry.last_seen_tick.store(tick, Ordering::Relaxed);
            return;
        }

        // Slow path: take a shared read lock on `peer_lifecycle` so concurrent
        // slow-path callers do not serialize against each other while still
        // synchronizing atomically against `end_peer_session` (which takes a
        // write lock before inserting into `closed` and removing from
        // `per_peer_stats`). Concurrent inserts under the read lock may
        // transiently overshoot `MAX_TRACKED_PEERS` by a small burst, which
        // the next insert's eviction drains.
        let lifecycle = self.peer_lifecycle.read();
        if lifecycle.is_closed(&addr) {
            return;
        }
        // Re-check after acquiring the lifecycle lock in case another writer
        // inserted concurrently while we waited.
        if let Some(entry) = self.per_peer_stats.get(&addr) {
            field(&entry).fetch_add(bytes, Ordering::Relaxed);
            entry.last_seen_tick.store(tick, Ordering::Relaxed);
            return;
        }
        if self.per_peer_stats.len() >= MAX_TRACKED_PEERS {
            self.evict_oldest_peers();
        }
        let entry = self.per_peer_stats.entry(addr).or_default();
        field(&entry).fetch_add(bytes, Ordering::Relaxed);
        entry.last_seen_tick.store(tick, Ordering::Relaxed);
    }

    /// Remove the [`PEER_EVICTION_BATCH`] per-peer entries whose
    /// `last_seen_tick` is smallest, and any overshoot past
    /// [`MAX_TRACKED_PEERS`]. Does nothing if another thread made room first.
    ///
    /// Copies `(tick, addr)` out first, so no shard guard is held while
    /// entries are removed. An entry updated since the copy is no longer among
    /// the oldest and is kept.
    fn evict_oldest_peers(&self) {
        let _evicting = self.per_peer_eviction.lock();
        let Some(overshoot) = self.per_peer_stats.len().checked_sub(MAX_TRACKED_PEERS) else {
            return;
        };
        let count = overshoot + PEER_EVICTION_BATCH;
        let passes = self
            .per_peer_eviction_passes
            .fetch_add(1, Ordering::Relaxed)
            + 1;
        // At the 1st, 2nd, 4th, 8th... pass: visible, and never a flood.
        if passes.is_power_of_two() {
            tracing::info!(
                max_tracked_peers = MAX_TRACKED_PEERS,
                passes,
                "Per-peer transfer stats table is full; evicting the least recently active \
                 peers, whose byte counts restart from zero"
            );
        }
        let mut entries: Vec<(u64, SocketAddr)> = self
            .per_peer_stats
            .iter()
            .map(|entry| {
                (
                    entry.value().last_seen_tick.load(Ordering::Relaxed),
                    *entry.key(),
                )
            })
            .collect();
        if count < entries.len() {
            entries.select_nth_unstable(count);
            entries.truncate(count);
        }
        for (tick, addr) in entries {
            self.per_peer_stats.remove_if(&addr, |_, stats| {
                stats.last_seen_tick.load(Ordering::Relaxed) == tick
            });
        }
    }

    /// Begin tracking a transport session or connection for `addr`.
    ///
    /// Returns an RAII guard that removes `addr` from `per_peer_stats` and
    /// fences it against late in-flight updates when the last active guard for
    /// `addr` drops.
    pub(crate) fn track_peer(&'static self, addr: SocketAddr) -> PeerStatsGuard {
        PeerStatsGuard::new(self, addr)
    }

    /// Begin a per-peer stats session for `addr`.
    ///
    /// Clears any post-teardown fence so a reconnected peer records traffic
    /// normally, and drops any stale `per_peer_stats` entry when transitioning
    /// from 0 to 1 active sessions so a reconnect always starts fresh.
    pub(crate) fn begin_peer_session(&self, addr: SocketAddr) {
        let addr = super::normalize_mapped_addr(addr);
        let mut lifecycle = self.peer_lifecycle.write();
        if lifecycle.begin(addr) {
            self.per_peer_stats.remove(&addr);
        }
    }

    /// End one per-peer stats session for `addr`.
    ///
    /// When the last active session for `addr` ends, removes its
    /// `per_peer_stats` entry and records `addr` in the bounded closed fence
    /// so late in-flight updates cannot recreate the entry until a new session
    /// begins.
    pub(crate) fn end_peer_session(&self, addr: SocketAddr) {
        let addr = super::normalize_mapped_addr(addr);
        let tick = self.per_peer_tick.fetch_add(1, Ordering::Relaxed) + 1;
        let mut lifecycle = self.peer_lifecycle.write();
        if lifecycle.end(addr, tick) {
            self.per_peer_stats.remove(&addr);
        }
    }

    /// Remove a peer's per-peer stats.
    ///
    /// Called when the connection to `addr` is torn down or replaced so the
    /// slot becomes available immediately and a replacement starts fresh,
    /// instead of relying on LRU eviction to clean up stale entries.
    pub fn remove_peer(&self, addr: SocketAddr) {
        let addr = super::normalize_mapped_addr(addr);
        let _lifecycle = self.peer_lifecycle.write();
        self.per_peer_stats.remove(&addr);
    }

    /// Read (and, when `reset`, consume) the period counters added for the
    /// transport-redesign baseline. Swapped as a group; like the rest of the
    /// snapshot this is not atomic across fields, which is fine for telemetry.
    fn period_extras(&self, reset: bool) -> SnapshotExtras {
        let get64 = |a: &AtomicU64| {
            if reset {
                a.swap(0, Ordering::Relaxed)
            } else {
                a.load(Ordering::Relaxed)
            }
        };
        let get32 = |a: &AtomicU32| {
            if reset {
                a.swap(0, Ordering::Relaxed)
            } else {
                a.load(Ordering::Relaxed)
            }
        };
        let l = &self.loss;
        let d = &self.nat_detail;
        // Sum before count, mirroring `record_transfer_acked` (count last),
        // so a concurrent record never yields a count with no sum.
        let ack_sum = get64(&self.transfer_ack_time_sum_ms);
        let ack_max = get64(&self.transfer_ack_time_max_ms);
        let acked = get32(&self.transfers_acked);
        let attempts = &self.nat_attempts_by_origin;
        let established = &self.nat_established_by_origin;
        let stray = &self.stray_intros;
        let wait = &self.dial_queue_wait;
        let demux = &self.demux_packets;
        let quic = &self.quic_ingress;
        let egress = &self.egress;
        let identity = &self.conn_identity;
        // On reset a new period starts: under the lock, so the drained
        // counts are exactly the old period's (see
        // `record_inbound_concurrency`). Each connection's next sample then
        // resets its peak and is counted again.
        let concurrency = {
            let mut counts = self.inbound_concurrency.lock();
            if reset {
                self.inbound_concurrency_epoch
                    .fetch_add(1, Ordering::Relaxed);
                std::mem::take(&mut *counts)
            } else {
                *counts
            }
        };
        // Indexed by position in INBOUND_CONCURRENCY_THRESHOLDS; the const
        // assertion next to that list pins the order these fields assume.
        let concurrency_ge = concurrency.conns_ge;
        let (establish_p50, establish_p90) = {
            let mut samples = self.quic_establish_ms.lock();
            let mut sorted = if reset {
                std::mem::take(&mut *samples)
            } else {
                samples.clone()
            };
            sorted.sort_unstable();
            (percentile(&sorted, 50), percentile(&sorted, 90))
        };
        SnapshotExtras {
            packets_sent: get64(&l.packets_sent),
            packets_retransmitted: get64(&l.packets_retransmitted),
            bytes_retransmitted: get64(&l.bytes_retransmitted),
            packets_abandoned: get64(&l.packets_abandoned),
            rto_expiries: get64(&l.rto_expiries),
            tlp_probes: get64(&l.tlp_probes),
            standalone_ack_packets: get64(&l.standalone_ack_packets),
            standalone_ack_bytes: get64(&l.standalone_ack_bytes),
            nat_fail_no_response: get32(&d.no_response),
            nat_fail_undecryptable: get32(&d.undecryptable),
            nat_fail_version_incompatible: get32(&d.version_incompatible),
            nat_fail_incomplete: get32(&d.incomplete),
            nat_fail_send_error: get32(&d.send_error),
            nat_fail_other: get32(&d.other),
            observed_addr_reports: get32(&d.observed_addr_reports),
            observed_addr_port_changes: get32(&d.observed_addr_port_changes),
            observed_addr_ip_changes: get32(&d.observed_addr_ip_changes),
            transfers_acked: acked,
            avg_transfer_ack_time_ms: (acked > 0).then(|| ack_sum / acked as u64),
            max_transfer_ack_time_ms: (acked > 0).then_some(ack_max),
            inbound_queue_depth_hwm: get32(&self.inbound_queue_depth_hwm),
            inbound_queue_drops: get64(&self.inbound_queue_drops),
            gw_intro_bucket_drops: get64(&self.gw_intro_bucket_drops),
            gw_intro_demotion_denials: get64(&self.gw_intro_demotion_denials),
            gw_handshake_evictions: get64(&self.gw_handshake_evictions),
            gw_ramp_window_full_refusals: get64(&self.gw_ramp_window_full_refusals),
            gw_ramp_group_share_refusals: get64(&self.gw_ramp_group_share_refusals),
            gw_ramp_refusals_after_decrypt: get64(&self.gw_ramp_refusals_after_decrypt),
            gw_intro_no_session_key: get64(&self.gw_intro_no_session_key),
            upgrade_control_received: get64(&self.upgrade_control_received),
            upgrade_decline_suppressed: get64(&self.upgrade_decline_suppressed),
            handshake_unauthenticated_dropped: get64(&self.handshake_unauthenticated_dropped),
            quic_endpoint_down: get64(&self.quic_endpoint_down),
            quic_adapter_panicked: get64(&self.quic_adapter_panicked),
            quic_breaker_trips: get64(&self.quic_breaker_trips),
            quic_send_refused: get64(&self.quic_send_refused),
            quic_breaker_suppressed: self.quic_breaker_suppressed.load(Ordering::Relaxed),
            quic_endpoint: self.quic_endpoint_state().label().to_string(),
            connect_native_offered_zero: get64(&self.connect_native_offered_zero),
            connect_native_offered_nonzero: get64(&self.connect_native_offered_nonzero),
            connect_native_decided_native: get64(&self.connect_native_decided_native),
            connect_native_decided_udp: get64(&self.connect_native_decided_udp),
            connect_native_decision_without_offer: get64(
                &self.connect_native_decision_without_offer,
            ),
            connect_native_decision_native_unsupported: get64(
                &self.connect_native_decision_native_unsupported,
            ),
            connect_native_decision_over_cap: get64(&self.connect_native_decision_over_cap),
            connect_native_demotions: 0,
            connect_native_acceptor_demotions: 0,
            connect_native_admission_refused: get64(&self.connect_native_admission_refused),
            connect_native_setup_declined: get64(&self.connect_native_setup_declined),
            connect_native_refused_decided_udp: get64(&self.connect_native_refused_decided_udp),
            connect_native_admission_control_dropped: get64(
                &self.connect_native_admission_control_dropped,
            ),
            connect_native_rescued_by_udp_joiner: get64(&self.connect_native_rescued_by_udp_joiner),
            connect_native_rescued_by_udp_acceptor: get64(
                &self.connect_native_rescued_by_udp_acceptor,
            ),
            connect_native_fallback_connected_joiner: get64(
                &self.connect_native_fallback_connected_joiner,
            ),
            connect_native_fallback_connected_acceptor: get64(
                &self.connect_native_fallback_connected_acceptor,
            ),
            connect_native_both_dials_connected_udp_first: get64(
                &self.connect_native_both_dials_connected_udp_first,
            ),
            connect_native_both_dials_connected_native_first: get64(
                &self.connect_native_both_dials_connected_native_first,
            ),
            connect_native_survivor_swapped: get64(&self.connect_native_survivor_swapped),
            connect_native_survivor_udp_dropped: get64(&self.connect_native_survivor_udp_dropped),
            connect_native_punch_allowance_used: get64(&self.connect_native_punch_allowance_used),
            connect_native_punch_allowance_exhausted_peer: get64(
                &self.connect_native_punch_allowance_exhausted_peer,
            ),
            connect_native_punch_allowance_exhausted_node: get64(
                &self.connect_native_punch_allowance_exhausted_node,
            ),
            connect_native_punch_refused_proven: get64(&self.connect_native_punch_refused_proven),
            connect_native_punch_refused_unproven: get64(
                &self.connect_native_punch_refused_unproven,
            ),
            connect_native_offer_level: self.connect_native_offer_level.load(Ordering::Relaxed),
            connect_native_offer_percent: self.connect_native_offer_percent.load(Ordering::Relaxed),
            connect_native_offer_ready: self.connect_native_offer_ready.load(Ordering::Relaxed),
            quic_close_sent_node_dropped_peer: get64(
                &self.quic_close_sent[QuicCloseCode::NodeDroppedPeer as usize],
            ),
            quic_close_sent_downgrade: get64(
                &self.quic_close_sent[QuicCloseCode::Downgrade as usize],
            ),
            quic_close_sent_identity_mismatch: get64(
                &self.quic_close_sent[QuicCloseCode::IdentityMismatch as usize],
            ),
            quic_close_sent_send_abort_limit: get64(
                &self.quic_close_sent[QuicCloseCode::SendAbortLimit as usize],
            ),
            quic_close_sent_control_refused: get64(
                &self.quic_close_sent[QuicCloseCode::ControlRefused as usize],
            ),
            quic_close_sent_session_ended: get64(
                &self.quic_close_sent[QuicCloseCode::SessionEnded as usize],
            ),
            quic_close_sent_recycle_for_data: get64(
                &self.quic_close_sent[QuicCloseCode::RecycleForData as usize],
            ),
            quic_close_sent_over_budget: get64(
                &self.quic_close_sent[QuicCloseCode::OverBudget as usize],
            ),
            quic_close_sent_version_incompatible: get64(
                &self.quic_close_sent[QuicCloseCode::VersionIncompatible as usize],
            ),
            quic_close_sent_hello_refused: get64(
                &self.quic_close_sent[QuicCloseCode::HelloRefused as usize],
            ),
            quic_close_received: std::array::from_fn(|i| get64(&self.quic_close_received[i])),
            quic_upgrade: std::array::from_fn(|i| get64(&self.quic_upgrade[i])),
            quic_fallback: std::array::from_fn(|i| get64(&self.quic_fallback[i])),
            quic_churned_fallback: std::array::from_fn(|i| get64(&self.quic_churned_fallback[i])),
            quic_carried_fallback: std::array::from_fn(|i| get64(&self.quic_carried_fallback[i])),
            quic_path_age_at_close: std::array::from_fn(|i| get64(&self.quic_path_age[i])),
            connect_native_setup: std::array::from_fn(|i| get64(&self.connect_native_setup[i])),
            connect_native_setup_joiner: std::array::from_fn(|i| {
                get64(&self.connect_native_setup_joiner[i])
            }),
            connect_native_setup_acceptor: std::array::from_fn(|i| {
                get64(&self.connect_native_setup_acceptor[i])
            }),
            connect_arm: std::array::from_fn(|i| get64(&self.connect_arm[i])),
            quic_gateway_admission: std::array::from_fn(|i| get64(&self.quic_gateway_admission[i])),
            connect_evaluator: std::array::from_fn(|i| get64(&self.connect_evaluator[i])),
            gateway_native_join: std::array::from_fn(|i| get64(&self.gateway_native_join[i])),
            gateway_native_join_failure: std::array::from_fn(|i| {
                get64(&self.gateway_native_join_failure[i])
            }),
            gateway_native_join_time: std::array::from_fn(|i| {
                get64(&self.gateway_native_join_time[i])
            }),
            quic_establish_ms_p50: establish_p50,
            quic_establish_ms_p90: establish_p90,
            quic_establish_samples: get64(&self.quic_establish_samples),
            quic_paths_offered_or_dialing: self
                .quic_paths_offered_or_dialing
                .load(Ordering::Relaxed),
            quic_paths_active: self.quic_paths_active.load(Ordering::Relaxed),
            quic_flow_control_window_bytes: self
                .quic_flow_control_window_bytes
                .load(Ordering::Relaxed),
            quic_data: self.quic_data.snapshot(reset),
            quic_close_sent_peer_not_acknowledging: get64(
                &self.quic_close_sent[QuicCloseCode::PeerNotAcknowledging as usize],
            ),
            nat_fail_samples: if reset {
                std::mem::take(&mut *d.samples.lock())
            } else {
                d.samples.lock().clone()
            },
            nat_fail_samples_dropped: get32(&d.samples_dropped),
            inbound_stream_refused_invalid_length: get32(
                &self.inbound_stream_outcomes[InboundStreamOutcome::RefusedInvalidLength as usize],
            ),
            inbound_stream_refused_connection_bytes: get32(
                &self.inbound_stream_outcomes
                    [InboundStreamOutcome::RefusedConnectionBytes as usize],
            ),
            inbound_stream_refused_connection_streams: get32(
                &self.inbound_stream_outcomes
                    [InboundStreamOutcome::RefusedConnectionStreams as usize],
            ),
            inbound_stream_closed_too_many_refusals: get32(
                &self.inbound_stream_outcomes[InboundStreamOutcome::ClosedTooManyRefusals as usize],
            ),
            inbound_stream_evicted_idle: get32(
                &self.inbound_stream_outcomes[InboundStreamOutcome::EvictedIdle as usize],
            ),
            inbound_stream_evicted_age: get32(
                &self.inbound_stream_outcomes[InboundStreamOutcome::EvictedAge as usize],
            ),
            inbound_stream_stream_id_on_both_paths: get32(
                &self.inbound_stream_outcomes[InboundStreamOutcome::StreamIdOnBothPaths as usize],
            ),
            inbound_stream_complete_charge_past_age: get32(
                &self.inbound_stream_outcomes[InboundStreamOutcome::CompleteChargePastAge as usize],
            ),
            inbound_stream_evicted_below_rate: get32(
                &self.inbound_stream_outcomes[InboundStreamOutcome::EvictedBelowRate as usize],
            ),
            nat_attempts_connect_joiner: get32(&attempts[NatAttemptOrigin::ConnectJoiner as usize]),
            nat_attempts_connect_acceptor: get32(
                &attempts[NatAttemptOrigin::ConnectAcceptor as usize],
            ),
            nat_attempts_gateway: get32(&attempts[NatAttemptOrigin::Gateway as usize]),
            nat_attempts_ring_peer_no_transport: get32(
                &attempts[NatAttemptOrigin::RingPeerNoTransport as usize],
            ),
            nat_established_connect_joiner: get32(
                &established[NatAttemptOrigin::ConnectJoiner as usize],
            ),
            nat_established_connect_acceptor: get32(
                &established[NatAttemptOrigin::ConnectAcceptor as usize],
            ),
            nat_established_gateway: get32(&established[NatAttemptOrigin::Gateway as usize]),
            nat_established_ring_peer_no_transport: get32(
                &established[NatAttemptOrigin::RingPeerNoTransport as usize],
            ),
            stray_intro_after_deadline: get32(&stray[StrayIntro::AfterDeadline as usize]),
            stray_intro_same_ip_other_port: get32(&stray[StrayIntro::SameIpOtherPort as usize]),
            stray_intro_other: get32(&stray[StrayIntro::Other as usize]),
            stray_intro_failures_evicted: get32(&self.stray_intro_failures_evicted),
            dial_queue_wait_lt_100ms: get32(&wait[DialQueueWait::Lt100Ms as usize]),
            dial_queue_wait_lt_1s: get32(&wait[DialQueueWait::Lt1S as usize]),
            dial_queue_wait_lt_3s: get32(&wait[DialQueueWait::Lt3S as usize]),
            dial_queue_wait_ge_3s: get32(&wait[DialQueueWait::Ge3S as usize]),
            demux_legacy: get64(&demux[DemuxClass::Legacy as usize]),
            demux_quic: get64(&demux[DemuxClass::Quic as usize]),
            demux_other: get64(&demux[DemuxClass::Other as usize]),
            quic_ingress_forwarded: get64(&quic[QuicIngressOutcome::Forwarded as usize]),
            quic_ingress_not_allowed: get64(&quic[QuicIngressOutcome::NotAllowed as usize]),
            quic_ingress_queue_full: get64(&quic[QuicIngressOutcome::QueueFull as usize]),
            quic_ingress_source_full: get64(&quic[QuicIngressOutcome::SourceFull as usize]),
            quic_ingress_no_ingress: get64(&quic[QuicIngressOutcome::NoIngress as usize]),
            quic_ingress_reserve_full: get64(&quic[QuicIngressOutcome::ReserveFull as usize]),
            egress_immediate: get64(&egress.packets[EgressDecision::Immediate as usize]),
            egress_waited: get64(&egress.packets[EgressDecision::Waited as usize]),
            egress_unpaced: get64(&egress.packets[EgressDecision::Unpaced as usize]),
            egress_bytes: get64(&egress.bytes),
            egress_bytes_waited: get64(&egress.bytes_waited),
            egress_wait_us_sum: get64(&egress.wait_us_sum),
            egress_wait_us_max: get64(&egress.wait_us_max),
            egress_long_waits_cap: get64(&egress.long_waits[WaitCause::Cap as usize]),
            egress_long_waits_connection: get64(&egress.long_waits[WaitCause::Connection as usize]),
            egress_long_waits_other: get64(&egress.long_waits[WaitCause::Other as usize]),
            egress_streams_abandoned_cap: get64(&egress.streams_abandoned[WaitCause::Cap as usize]),
            egress_streams_abandoned_connection: get64(
                &egress.streams_abandoned[WaitCause::Connection as usize],
            ),
            egress_streams_abandoned_other: get64(
                &egress.streams_abandoned[WaitCause::Other as usize],
            ),
            egress_streams_refused_cap: get64(&egress.streams_refused[WaitCause::Cap as usize]),
            egress_streams_refused_connection: get64(
                &egress.streams_refused[WaitCause::Connection as usize],
            ),
            egress_streams_refused_other: get64(&egress.streams_refused[WaitCause::Other as usize]),
            egress_debt_hwm_bytes: get64(&egress.debt_hwm_bytes),
            egress_debt_forgiven_bytes: get64(&egress.debt_forgiven_bytes),
            egress_retransmits_deferred: get64(&egress.retransmits_deferred),
            egress_retransmits_uncapped: get64(&egress.retransmits_uncapped),
            egress_retransmits_uncapped_bytes: get64(&egress.retransmits_uncapped_bytes),
            egress_probes_skipped: get64(&egress.probes_skipped),
            conn_identity_set_dialed: get32(&identity[ConnIdentity::SetDialed as usize]),
            conn_identity_set_proven: get32(&identity[ConnIdentity::SetProven as usize]),
            conn_identity_expected_inbound_bound: get32(
                &identity[ConnIdentity::ExpectedInboundBound as usize],
            ),
            conn_identity_expected_inbound_unbound: get32(
                &identity[ConnIdentity::ExpectedInboundUnbound as usize],
            ),
            conn_identity_set_connect_request: get32(
                &identity[ConnIdentity::SetConnectRequest as usize],
            ),
            conn_identity_same_connect_request: get32(
                &identity[ConnIdentity::SameConnectRequest as usize],
            ),
            conn_identity_changed_connect_request: get32(
                &identity[ConnIdentity::ChangedConnectRequest as usize],
            ),
            conn_identity_connect_request_known_addr: get32(
                &identity[ConnIdentity::ConnectRequestKnownAddr as usize],
            ),
            conn_identity_set_connect_peer: get32(&identity[ConnIdentity::SetConnectPeer as usize]),
            conn_identity_same_connect_peer: get32(
                &identity[ConnIdentity::SameConnectPeer as usize],
            ),
            conn_identity_changed_connect_peer: get32(
                &identity[ConnIdentity::ChangedConnectPeer as usize],
            ),
            conn_identity_changed_ring_promotion: get32(
                &identity[ConnIdentity::ChangedRingPromotion as usize],
            ),
            conn_identity_claim_held: get32(&identity[ConnIdentity::ClaimHeld as usize]),
            conn_identity_pending_claim_bound: get32(
                &identity[ConnIdentity::PendingClaimBound as usize],
            ),
            conn_identity_quiet_holder_replaced: get32(
                &identity[ConnIdentity::QuietHolderReplaced as usize],
            ),
            conn_identity_claim_held_long: get32(&identity[ConnIdentity::ClaimHeldLong as usize]),
            conn_identity_own_key: get32(&identity[ConnIdentity::OwnKey as usize]),
            conn_identity_duplicate_key: get32(&identity[ConnIdentity::DuplicateKey as usize]),
            conn_identity_teardown_key_elsewhere: get32(
                &identity[ConnIdentity::TeardownKeyElsewhere as usize],
            ),
            conn_identity_teardown_unidentified: get32(
                &identity[ConnIdentity::TeardownUnidentified as usize],
            ),
            conn_identity_teardown_key_unmapped: get32(
                &identity[ConnIdentity::TeardownKeyUnmapped as usize],
            ),
            conn_identity_promotion_key_mismatch: get32(
                &identity[ConnIdentity::PromotionKeyMismatch as usize],
            ),
            conn_identity_transport_key_set: get32(
                &identity[ConnIdentity::TransportKeySet as usize],
            ),
            conn_identity_transport_key_same: get32(
                &identity[ConnIdentity::TransportKeySame as usize],
            ),
            conn_identity_transport_key_refused: get32(
                &identity[ConnIdentity::TransportKeyRefused as usize],
            ),
            conn_identity_transport_key_sent: get32(
                &identity[ConnIdentity::TransportKeySent as usize],
            ),
            conn_identity_transport_key_undelivered: get32(
                &identity[ConnIdentity::TransportKeyUndelivered as usize],
            ),
            inbound_concurrency_conns_sampled: concurrency.conns_sampled,
            inbound_concurrency_conns_ge_8: concurrency_ge[0],
            inbound_concurrency_conns_ge_16: concurrency_ge[1],
            inbound_concurrency_conns_ge_32: concurrency_ge[2],
            inbound_concurrency_conns_ge_64: concurrency_ge[3],
            inbound_concurrency_conns_ge_128: concurrency_ge[4],
            inbound_concurrency_conns_ge_256: concurrency_ge[5],
            inbound_concurrency_max: concurrency.max,
        }
    }

    /// How long the period counters in [`Self::read_snapshot`] have been
    /// accumulating since they were last reset. `None` means never reset, so
    /// they cover the whole time since the node started: only the telemetry
    /// worker resets them, and telemetry is off by default.
    ///
    /// Read this BEFORE the counters. A reset between the two reads then pairs
    /// new counters with the older, longer period, which is still true of them.
    pub fn period_age(&self) -> Option<std::time::Duration> {
        self.period_reset_at.lock().map(|at| at.elapsed())
    }

    /// Record that the period counters have just been reset.
    pub(crate) fn mark_period_reset(&self) {
        *self.period_reset_at.lock() = Some(tokio::time::Instant::now());
    }

    /// Read-only snapshot for the local dashboard. Does NOT reset counters
    /// (unlike `take_snapshot` which is consumed by the telemetry worker).
    ///
    /// **Telemetry interaction**: `transfers_completed`, `transfers_failed`,
    /// `peak_throughput_bps`, `avg_cwnd_bytes`, `avg_rtt_us`, and
    /// `slowdowns_triggered` are period accumulators that `take_snapshot`
    /// resets every `transport_snapshot_interval_secs` (default 30s; longer
    /// when a slow collector delays the worker, see `take_snapshot`).  Between
    /// resets these reflect recent activity; the dashboard sees the current
    /// window, not a lifetime aggregate. With telemetry off (the default)
    /// nothing calls `take_snapshot`, so they do cover the node's lifetime:
    /// [`Self::period_age`] tells the two cases apart.
    /// `cumulative_bytes_sent/received` are never reset and reflect totals.
    pub fn read_snapshot(&self) -> TransportSnapshot {
        let transfers_completed = self.transfers_completed.load(Ordering::Relaxed);
        let transfers_failed = self.transfers_failed.load(Ordering::Relaxed);
        let total_transfer_time_ms = self.total_transfer_time_ms.load(Ordering::Relaxed);
        let peak_throughput_bps = self.peak_throughput_bps.load(Ordering::Relaxed);
        let peak_cwnd_bytes = self.peak_cwnd_bytes.load(Ordering::Relaxed);
        let min_cwnd_bytes = self.min_cwnd_bytes.load(Ordering::Relaxed);
        let cwnd_sum = self.cwnd_sum.load(Ordering::Relaxed);
        let cwnd_samples = self.cwnd_samples.load(Ordering::Relaxed);
        let slowdowns_triggered = self.slowdowns_triggered.load(Ordering::Relaxed);
        let nat_traversal_attempts = self.nat_traversal_attempts.load(Ordering::Relaxed);
        let nat_traversal_established = self.nat_traversal_established.load(Ordering::Relaxed);
        let nat_traversal_failed_error = self.nat_traversal_failed_error.load(Ordering::Relaxed);
        let nat_traversal_failed_version =
            self.nat_traversal_failed_version.load(Ordering::Relaxed);
        let min_rtt_us = self.min_rtt_us.load(Ordering::Relaxed);
        let max_rtt_us = self.max_rtt_us.load(Ordering::Relaxed);
        let rtt_sum_us = self.rtt_sum_us.load(Ordering::Relaxed);
        let rtt_samples = self.rtt_samples.load(Ordering::Relaxed);

        let avg_cwnd_bytes = (cwnd_samples > 0).then(|| (cwnd_sum / cwnd_samples as u64) as u32);
        let avg_transfer_time_ms = if transfers_completed > 0 {
            total_transfer_time_ms / transfers_completed as u64
        } else {
            0
        };
        let avg_rtt_us = if rtt_samples > 0 {
            rtt_sum_us / rtt_samples as u64
        } else {
            0
        };
        let extras = self.period_extras(false);
        let conn_rtt = super::rolling_rtt_stats::live_connection_rtt_distribution();

        TransportSnapshot {
            transfers_completed,
            transfers_failed,
            // Delta fields not applicable to non-resetting reads —
            // `take_snapshot` computes these from period accumulators,
            // but a read-only snapshot has no meaningful interval.
            bytes_sent: 0,
            bytes_received: 0,
            avg_transfer_time_ms,
            peak_throughput_bps,
            avg_cwnd_bytes,
            peak_cwnd_bytes,
            min_cwnd_bytes: if min_cwnd_bytes == u32::MAX {
                0
            } else {
                min_cwnd_bytes
            },
            slowdowns_triggered,
            nat_traversal_attempts,
            nat_traversal_established,
            nat_traversal_failed_error,
            nat_traversal_failed_version,
            avg_rtt_us,
            min_rtt_us: if min_rtt_us == u64::MAX {
                0
            } else {
                min_rtt_us
            },
            max_rtt_us,
            ..Default::default()
        }
        .with_extras(conn_rtt.into(), extras)
    }

    /// Snapshot per-peer transfer stats: `(addr, bytes_sent, bytes_received)`.
    pub fn per_peer_snapshot(&self) -> Vec<(SocketAddr, u64, u64)> {
        self.per_peer_stats
            .iter()
            .map(|entry| {
                let addr = *entry.key();
                let sent = entry.value().bytes_sent.load(Ordering::Relaxed);
                let recv = entry.value().bytes_received.load(Ordering::Relaxed);
                (addr, sent, recv)
            })
            .collect()
    }

    /// Take a snapshot and reset all counters.
    ///
    /// Returns `None` if there was no activity during the period.
    ///
    /// The period is the time since the previous call, which is NOT always
    /// `transport_snapshot_interval_secs`. The telemetry worker's snapshot
    /// interval uses `MissedTickBehavior::Delay` (#6001), and the same loop
    /// awaits `flush()`, which can block on an HTTP send for up to its 30 s
    /// timeout. A slow collector therefore stretches a window, and it is
    /// never made up by a catch-up tick.
    pub fn take_snapshot(&self) -> Option<TransportSnapshot> {
        // Read and reset counters
        let transfers_completed = self.transfers_completed.swap(0, Ordering::Relaxed);
        let transfers_failed = self.transfers_failed.swap(0, Ordering::Relaxed);
        // NAT hole-punch counters mirror transfers_*: swapped-to-reset at the
        // top and treated as activity inputs to the snapshot gate below.
        let nat_traversal_attempts = self.nat_traversal_attempts.swap(0, Ordering::Relaxed);
        let nat_traversal_established = self.nat_traversal_established.swap(0, Ordering::Relaxed);
        let nat_traversal_failed_error = self.nat_traversal_failed_error.swap(0, Ordering::Relaxed);
        let nat_traversal_failed_version =
            self.nat_traversal_failed_version.swap(0, Ordering::Relaxed);
        // RTT samples count as activity in their own right: quiet connections
        // that only exchange keep-alive ping/pong traffic record RTT samples
        // but complete no transfers (#4000). Gating snapshot emission solely on
        // transfers would discard those samples, so the telemetry worker would
        // never see RTT data for a quiet node — the exact under-counting this is
        // meant to fix.
        //
        // The activity check `load`s the count (peek, no reset) instead of
        // swapping it, so the count is consumed in exactly one place — grouped
        // with the RTT accumulator swaps below. Resetting the count up here
        // separately would create a window where a concurrent
        // `record_rtt_sample` has its sum/min/max consumed by this snapshot
        // while its count carries into the next, producing a bogus
        // avg/min/max = 0 next tick.
        let rtt_samples_pending = self.rtt_samples.load(Ordering::Relaxed);

        // NAT traversal attempts/outcomes count as activity in their own
        // right: a period whose only event is a NAT hole-punch (e.g. a failed
        // traversal on a bootstrapping node with no other connections, hence no
        // RTT keep-alive samples) must still emit a snapshot — otherwise the NAT
        // visibility counters would be silently dropped, the exact
        // under-counting this feature exists to fix. The counters were already
        // swap-consumed above, so this is a pure gate check on the swapped values.
        let nat_activity = nat_traversal_attempts != 0
            || nat_traversal_established != 0
            || nat_traversal_failed_error != 0
            || nat_traversal_failed_version != 0;

        // The redesign-baseline counters are consumed here, before the gate,
        // like the NAT counters above: any packet sent, loss event, NAT
        // failure detail, acked transfer or queue drop is activity in its own
        // right, and a period with only those must still produce a snapshot.
        let extras = self.period_extras(true);

        // No activity = no snapshot
        if transfers_completed == 0
            && transfers_failed == 0
            && rtt_samples_pending == 0
            && !nat_activity
            && !extras.has_activity()
        {
            // Still reset other counters to prevent stale data. The RTT
            // accumulators (`rtt_samples`, `rtt_sum_us`, `min_rtt_us`,
            // `max_rtt_us`) are deliberately left untouched: they are only ever
            // advanced together by `record_rtt_sample`, so in the genuine
            // no-activity case they already hold their identity values, and
            // leaving them keeps the count and accumulators mutually consistent
            // if a sample lands concurrently with this reset.
            self.bytes_sent.store(0, Ordering::Relaxed);
            self.bytes_received.store(0, Ordering::Relaxed);
            self.total_transfer_time_ms.store(0, Ordering::Relaxed);
            self.peak_throughput_bps.store(0, Ordering::Relaxed);
            self.peak_cwnd_bytes.store(0, Ordering::Relaxed);
            self.min_cwnd_bytes.store(u32::MAX, Ordering::Relaxed);
            self.cwnd_sum.store(0, Ordering::Relaxed);
            self.cwnd_samples.store(0, Ordering::Relaxed);
            self.slowdowns_triggered.store(0, Ordering::Relaxed);
            self.mark_period_reset();
            return None;
        }

        let bytes_sent = self.bytes_sent.swap(0, Ordering::Relaxed);
        let bytes_received = self.bytes_received.swap(0, Ordering::Relaxed);
        let total_transfer_time_ms = self.total_transfer_time_ms.swap(0, Ordering::Relaxed);
        let peak_throughput_bps = self.peak_throughput_bps.swap(0, Ordering::Relaxed);
        let peak_cwnd_bytes = self.peak_cwnd_bytes.swap(0, Ordering::Relaxed);
        let min_cwnd_bytes = self.min_cwnd_bytes.swap(u32::MAX, Ordering::Relaxed);
        let cwnd_sum = self.cwnd_sum.swap(0, Ordering::Relaxed);
        let cwnd_samples = self.cwnd_samples.swap(0, Ordering::Relaxed);
        let slowdowns_triggered = self.slowdowns_triggered.swap(0, Ordering::Relaxed);
        // Swap the RTT accumulators and the sample count together so the count
        // is consumed in lockstep with the sum/min/max it summarizes. Order
        // mirrors `record_rtt_sample` (sum, then count) to minimize the chance
        // of a concurrent sample being split across two snapshots.
        let rtt_sum_us = self.rtt_sum_us.swap(0, Ordering::Relaxed);
        let rtt_samples = self.rtt_samples.swap(0, Ordering::Relaxed);
        let min_rtt_us = self.min_rtt_us.swap(u64::MAX, Ordering::Relaxed);
        let max_rtt_us = self.max_rtt_us.swap(0, Ordering::Relaxed);
        // After the swaps, for the reason given on `period_age`.
        self.mark_period_reset();

        // Compute averages. `None` (JSON null) when no bounded cwnd was
        // sampled, e.g. every transfer ran under FixedRate.
        let avg_cwnd_bytes = (cwnd_samples > 0).then(|| (cwnd_sum / cwnd_samples as u64) as u32);

        let avg_transfer_time_ms = if transfers_completed > 0 {
            total_transfer_time_ms / transfers_completed as u64
        } else {
            0
        };

        let avg_rtt_us = if rtt_samples > 0 {
            rtt_sum_us / rtt_samples as u64
        } else {
            0
        };

        Some(
            TransportSnapshot {
                transfers_completed,
                transfers_failed,
                bytes_sent,
                bytes_received,
                avg_transfer_time_ms,
                peak_throughput_bps,
                avg_cwnd_bytes,
                peak_cwnd_bytes,
                min_cwnd_bytes: if min_cwnd_bytes == u32::MAX {
                    0
                } else {
                    min_cwnd_bytes
                },
                slowdowns_triggered,
                nat_traversal_attempts,
                nat_traversal_established,
                nat_traversal_failed_error,
                nat_traversal_failed_version,
                avg_rtt_us,
                min_rtt_us: if min_rtt_us == u64::MAX {
                    0
                } else {
                    min_rtt_us
                },
                max_rtt_us,
                ..Default::default()
            }
            .with_extras(
                super::rolling_rtt_stats::live_connection_rtt_distribution().into(),
                extras,
            ),
        )
    }
}

/// The node's QUIC endpoint state for telemetry: whether it is up, and if
/// not, why. The telemetry gate for removing the UDP transport counts nodes
/// whose endpoint is up, not nodes on a release that has one (#5940).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum QuicEndpointState {
    /// Not decided yet: the node has not reached the point where it builds
    /// the endpoint (or it is not a node, as in many tests).
    Unknown = 0,
    /// The endpoint was built and its driver runs.
    Up = 1,
    /// `transport-quic` is set to `off`, or to a value this binary does not
    /// know.
    OffConfig = 2,
    /// `transport-quic` is unset and this build's default is off. No build
    /// has an off default today (it is `prefer` on every platform), so a
    /// node reports this only if a later build restores one.
    OffPlatform = 3,
    /// The build aborts on panic, which the QUIC transport refuses.
    OffAbort = 4,
    /// The endpoint could not be built (socket or configuration error).
    OffBind = 5,
    /// The crash-loop breaker keeps QUIC off for this run.
    OffBreaker = 6,
    /// The endpoint died while the node held it: its driver ended, or its
    /// socket adapter caught a panic (`quic::liveness`). Final, unless the
    /// node rebuilds its endpoint (`quic::rebuild`, dark until the UDP
    /// removal), which records `Up` again.
    Died = 7,
}

impl QuicEndpointState {
    const ALL: [Self; 8] = [
        Self::Unknown,
        Self::Up,
        Self::OffConfig,
        Self::OffPlatform,
        Self::OffAbort,
        Self::OffBind,
        Self::OffBreaker,
        Self::Died,
    ];

    /// The value uploaded in `quic_endpoint`.
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Up => "up",
            Self::OffConfig => "off_config",
            Self::OffPlatform => "off_platform",
            Self::OffAbort => "off_abort",
            Self::OffBind => "off_bind",
            Self::OffBreaker => "off_breaker",
            Self::Died => "died",
        }
    }

    fn from_u8(value: u8) -> Self {
        Self::ALL
            .into_iter()
            .find(|state| *state as u8 == value)
            .unwrap_or(Self::Unknown)
    }
}

/// Periodic transport metrics snapshot.
///
/// Emitted every N seconds to provide aggregate transport layer statistics
/// without flooding the telemetry server with per-transfer events.
///
/// # Sentinel Values
///
/// - `min_cwnd_bytes`: 0 indicates no cwnd samples were recorded
/// - `min_rtt_us`: 0 indicates no RTT samples were recorded
/// - Other fields: 0 is a valid value indicating no activity for that metric
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
#[cfg_attr(test, derive(arbitrary::Arbitrary))]
pub struct TransportSnapshot {
    /// Number of stream transfers completed successfully.
    pub transfers_completed: u32,
    /// Number of stream transfers that failed.
    pub transfers_failed: u32,
    /// Total bytes sent during the period.
    pub bytes_sent: u64,
    /// Total bytes received during the period.
    pub bytes_received: u64,
    /// Average transfer time in milliseconds (0 if no transfers).
    pub avg_transfer_time_ms: u64,
    /// Peak throughput observed (bytes per second).
    pub peak_throughput_bps: u64,
    /// Average congestion window size in bytes. `None` (JSON null) if no
    /// bounded cwnd was sampled. FixedRate reports its flight-size ceiling
    /// (or a loss pause's lower window).
    ///
    /// Type change: this was a `u32` that read `0` (or, under FixedRate,
    /// a `u32::MAX`-derived sentinel) with no samples. A typed consumer must
    /// now accept null.
    pub avg_cwnd_bytes: Option<u32>,
    /// Peak congestion window size (bytes).
    pub peak_cwnd_bytes: u32,
    /// Minimum congestion window size in bytes (0 if no samples recorded).
    pub min_cwnd_bytes: u32,
    /// Number of LEDBAT slowdowns triggered.
    pub slowdowns_triggered: u32,
    /// Outbound NAT traversal attempts started during the period.
    pub nat_traversal_attempts: u32,
    /// NAT traversal attempts that established a connection during the period.
    pub nat_traversal_established: u32,
    /// NAT traversal attempts that failed for a non-version reason during the
    /// period (unreachable / symmetric-NAT / generic transport error).
    pub nat_traversal_failed_error: u32,
    /// NAT traversal attempts that failed due to a protocol version mismatch
    /// during the period.
    pub nat_traversal_failed_version: u32,
    /// Average RTT in microseconds (0 if no samples).
    pub avg_rtt_us: u64,
    /// Minimum RTT in microseconds (0 if no samples recorded).
    pub min_rtt_us: u64,
    /// Maximum RTT in microseconds.
    pub max_rtt_us: u64,
    // ---- Per-connection RTT distribution across live connections at
    // snapshot time: one value per connection, not per sample. SRTT is the
    // connection's RFC 6298 estimate from data-ACK samples (the sent-packet
    // tracker's SRTT); a connection that has only exchanged keep-alives
    // contributes an SRTT smoothed the same way from its ping/pong samples.
    // Minimum RTT covers both sample sources. `None` (JSON null) when no live
    // connection has a sample.
    /// Live connections with at least one RTT sample.
    pub conn_rtt_connections: u32,
    pub conn_srtt_p50_us: Option<u64>,
    pub conn_srtt_p90_us: Option<u64>,
    pub conn_srtt_max_us: Option<u64>,
    pub conn_min_rtt_p50_us: Option<u64>,
    pub conn_min_rtt_p90_us: Option<u64>,
    pub conn_min_rtt_max_us: Option<u64>,
    // ---- Period counters added to baseline the transport redesign. All
    // are reset by `take_snapshot`.
    /// UDP datagrams handed to the socket (all traffic).
    pub packets_sent: u64,
    /// Retransmissions (RTO resends + TLP probes) handed to the socket on
    /// legacy UDP established connections.
    pub packets_retransmitted: u64,
    /// On-wire datagram bytes for legacy UDP established-connection
    /// retransmissions (QUIC declared loss is reported in `quic_lost_bytes`).
    pub bytes_retransmitted: u64,
    /// Packets abandoned after the maximum number of retransmissions.
    pub packets_abandoned: u64,
    /// Per-packet retransmission-timeout expiries.
    pub rto_expiries: u64,
    /// Tail-loss probes fired.
    pub tlp_probes: u64,
    /// Standalone ack-only `NoOp` packets sent, and their on-wire bytes.
    pub standalone_ack_packets: u64,
    pub standalone_ack_bytes: u64,
    /// Failed outbound NAT traversals by cause. Together these sum to
    /// `nat_traversal_failed_error + nat_traversal_failed_version`, but the
    /// split differs: an incompatible version seen in the remote's intro is
    /// `nat_fail_version_incompatible` here and `failed_error` there.
    pub nat_fail_no_response: u32,
    pub nat_fail_undecryptable: u32,
    pub nat_fail_version_incompatible: u32,
    pub nat_fail_incomplete: u32,
    pub nat_fail_send_error: u32,
    pub nat_fail_other: u32,
    /// Reports of our external address received from remotes (each
    /// handshake ack that carries it), and how many differed from the latest
    /// report by a DIFFERENT reporter in the same address family, in port
    /// only (endpoint-dependent NAT mapping signal) or in IP.
    pub observed_addr_reports: u32,
    pub observed_addr_port_changes: u32,
    pub observed_addr_ip_changes: u32,
    /// Outbound stream transfers whose every fragment was acknowledged.
    /// At most 64 streams per connection are timed at once; on a connection
    /// with more concurrent streams the excess is not counted, which biases
    /// the timing toward less loaded connections.
    pub transfers_acked: u32,
    /// Mean / max time from stream start to the final ACK, in ms. Compare
    /// `avg_transfer_time_ms`, which stops at socket hand-off of the last
    /// fragment. `None` if no transfer was fully acknowledged.
    pub avg_transfer_ack_time_ms: Option<u64>,
    pub max_transfer_ack_time_ms: Option<u64>,
    /// High-water mark of any listener-to-connection inbound packet channel.
    pub inbound_queue_depth_hwm: u32,
    /// Inbound packets the listener dropped because that channel was full.
    pub inbound_queue_drops: u64,
    /// Gateway legacy intros dropped undecrypted because the global decrypt bucket was empty.
    pub gw_intro_bucket_drops: u64,
    /// Gateway legacy intros deferred because their sender group was demoted and the decrypt bucket was under half full.
    pub gw_intro_demotion_denials: u64,
    /// Pending gateway handshakes evicted to admit a newer one at the pending limit.
    pub gw_handshake_evictions: u64,
    /// Gateway legacy intros refused undecrypted because the current restart-ramp window had no slot left.
    pub gw_ramp_window_full_refusals: u64,
    /// Gateway legacy intros refused undecrypted because the sender's address group had used its share of the current restart-ramp window.
    pub gw_ramp_group_share_refusals: u64,
    /// Gateway legacy intros decrypted and then refused by the restart ramp's slot take (expected 0: the window-full check runs first).
    pub gw_ramp_refusals_after_decrypt: u64,
    /// Gateway legacy intros decrypted and admitted by the ramp but dropped because no session key could be drawn.
    pub gw_intro_no_session_key: u64,
    /// QUIC upgrade control messages received (#5940 e1).
    pub upgrade_control_received: u64,
    /// `Decline` replies to upgrade offers held back by the per-connection gate.
    pub upgrade_decline_suppressed: u64,
    /// Handshake-completion packets (hole-punch, or the ack wait of a
    /// gateway or of a peer accepting a restarted peer) dropped because they
    /// were not encrypted under the attempt's inbound session key (per
    /// packet).
    pub handshake_unauthenticated_dropped: u64,
    /// Times the QUIC endpoint went down while the node held it; the node
    /// then runs with QUIC off (#5940 e4).
    pub quic_endpoint_down: u64,
    /// QUIC endpoints whose socket adapter caught a panic (at most one per
    /// endpoint); each turns that endpoint off unless the node had already
    /// released it (#5940). Not counted: a panic in a path's receive task.
    pub quic_adapter_panicked: u64,
    /// Times the QUIC crash-loop breaker tripped, so this run started with
    /// QUIC off (#5940): on a peer (two while UDP exists) and a gateway on
    /// Windows or with no boot identity (three), runs in a row ended within ten
    /// minutes after a panic in QUIC code; on a gateway on Linux or macOS a run
    /// with QUIC enabled ended
    /// abnormally. The `quic_breaker_start` event says which rule decided.
    pub quic_breaker_trips: u64,
    /// Sends the QUIC socket refused with `WouldBlock` (egress cap or full
    /// socket buffer). Chiefly datagrams quinn's endpoint made on its own,
    /// such as a Retry, which it drops without retrying.
    pub quic_send_refused: u64,
    /// Whether the crash-loop breaker keeps QUIC off in this process.
    pub quic_breaker_suppressed: bool,
    /// The QUIC endpoint's state ([`QuicEndpointState::label`]): `up`, or why
    /// there is no endpoint. A state, never reset, and not activity.
    pub quic_endpoint: String,
    /// QUIC-native connect offers built as joiner, at percent 0 and above 0
    /// (#5940).
    pub connect_native_offered_zero: u64,
    pub connect_native_offered_nonzero: u64,
    /// QUIC-native decisions made as acceptor for an offered request.
    pub connect_native_decided_native: u64,
    pub connect_native_decided_udp: u64,
    /// `Native` decisions received as joiner that failed the attempt: to a
    /// request with no offer (or percent 0), and to a real offer when it can
    /// no longer dial native.
    pub connect_native_decision_without_offer: u64,
    pub connect_native_decision_native_unsupported: u64,
    /// `Native` responses dropped past the per-CONNECT cap on refused
    /// acceptors.
    pub connect_native_decision_over_cap: u64,
    /// Retired: always 0. Native-connect demotion was removed; the key stays
    /// because the snapshot JSON is additive and older nodes still report it.
    pub connect_native_demotions: u64,
    /// Retired: always 0, as [`Self::connect_native_demotions`].
    pub connect_native_acceptor_demotions: u64,
    /// Native setups not admitted as acceptor.
    pub connect_native_admission_refused: u64,
    /// Declines of a joiner as acceptor, without UDP, for a native setup that
    /// could not be admitted (#6615). Always 0 while UDP exists.
    pub connect_native_setup_declined: u64,
    /// Native setups not admitted as acceptor that were decided UDP (#6615).
    pub connect_native_refused_decided_udp: u64,
    /// Control pairs left out of the arms for lack of setup room.
    pub connect_native_admission_control_dropped: u64,
    /// UDP dials that connected after a native setup that failed on the
    /// path, as joiner and as acceptor (R5's rescue).
    pub connect_native_rescued_by_udp_joiner: u64,
    pub connect_native_rescued_by_udp_acceptor: u64,
    /// UDP dials that connected after ANY failed native setup: the joins
    /// phase D would lose. Each side counts the UDP dial of its own that
    /// connected, so phase D's gate reads the SUM of the joiner and acceptor
    /// fields; neither alone is the figure (whichever side's dial makes the
    /// connection first counts it, and the other side's does not).
    pub connect_native_fallback_connected_joiner: u64,
    pub connect_native_fallback_connected_acceptor: u64,
    /// A native dial and the UDP dial beside it both connected, UDP first or
    /// native first; the native connection was kept.
    pub connect_native_both_dials_connected_udp_first: u64,
    pub connect_native_both_dials_connected_native_first: u64,
    /// Survivor-rule decisions: a native connection swapped in for a UDP one,
    /// or a UDP connection dropped because a native one holds the peer.
    pub connect_native_survivor_swapped: u64,
    pub connect_native_survivor_udp_dropped: u64,
    /// Punch allowance use: setups charged to it, setups that found it spent,
    /// and setups refused after that.
    pub connect_native_punch_allowance_used: u64,
    pub connect_native_punch_allowance_exhausted_peer: u64,
    pub connect_native_punch_allowance_exhausted_node: u64,
    pub connect_native_punch_refused_proven: u64,
    pub connect_native_punch_refused_unproven: u64,
    /// The last offer built: level, percent, and whether the node could dial
    /// native. States, never reset, and not activity.
    pub connect_native_offer_level: u8,
    pub connect_native_offer_percent: u8,
    pub connect_native_offer_ready: bool,
    /// QUIC connections this node closed, by close code
    /// ([`QuicCloseCode`]).
    pub quic_close_sent_node_dropped_peer: u64,
    pub quic_close_sent_downgrade: u64,
    pub quic_close_sent_identity_mismatch: u64,
    pub quic_close_sent_send_abort_limit: u64,
    pub quic_close_sent_peer_not_acknowledging: u64,
    pub quic_close_sent_control_refused: u64,
    pub quic_close_sent_session_ended: u64,
    pub quic_close_sent_recycle_for_data: u64,
    /// QUIC connections this node closed with `over_budget`.
    pub quic_close_sent_over_budget: u64,
    /// Native QUIC connections this node closed with `version_incompatible`.
    pub quic_close_sent_version_incompatible: u64,
    /// Native QUIC connections this node closed with `hello_refused`.
    pub quic_close_sent_hello_refused: u64,
    /// QUIC connections closed by the peer's application close, by
    /// [`QuicCloseCode`] in order; the last slot is a code this node does not
    /// know (`quic_close_received_<label>`, `..._unknown_code`).
    pub quic_close_received: [u64; QuicCloseCode::COUNT + 1],
    /// Upgrade decisions by [`QuicUpgradeOutcome`] (`quic_upgrade_<label>`).
    pub quic_upgrade: [u64; QuicUpgradeOutcome::COUNT],
    /// Path fallbacks by [`QuicFallback`] (`quic_fallback_<label>`).
    pub quic_fallback: [u64; QuicFallback::COUNT],
    /// Fallbacks the UDP session's end followed within
    /// `FALLBACK_CHURN_WINDOW` (150 s), by the label of the fallback
    /// (`quic_churned_fallback_<label>`). Counted at the session's end, so in
    /// a later snapshot than the fallback when the end comes after the
    /// period closes: subtract it from `quic_fallback` only over windows much
    /// longer than 150 s. The rule docs ("Upgrade telemetry") give the gate
    /// formula.
    pub quic_churned_fallback: [u64; QuicFallback::COUNT],
    /// The fallbacks of paths that carried data when they ended, by label
    /// (`quic_carried_fallback_<label>`): a subset of `quic_fallback`, counted
    /// by the same decision. Defaulted, so JSON from before it decodes; the
    /// bincode event log is positional and skips older records once, with a
    /// WARN (see `upload_json`).
    #[serde(default)]
    pub quic_carried_fallback: [u64; QuicFallback::COUNT],
    /// Active paths that ended, by [`QuicPathAge`]
    /// (`quic_path_age_at_close_<label>`).
    pub quic_path_age_at_close: [u64; QuicPathAge::COUNT],
    /// QUIC-native setups, by [`NativeSetupOutcome`]
    /// (`connect_native_setup_<label>`).
    pub connect_native_setup: [u64; NativeSetupOutcome::COUNT],
    /// The same for a CONNECT's joiner and acceptor
    /// (`connect_native_setup_{joiner,acceptor}_<label>`).
    pub connect_native_setup_joiner: [u64; NativeSetupOutcome::COUNT],
    pub connect_native_setup_acceptor: [u64; NativeSetupOutcome::COUNT],
    /// CONNECT dials by arm and side, by [`ConnectArmCounter`]
    /// (`connect_arm_<label>`).
    pub connect_arm: [u64; ConnectArmCounter::COUNT],
    /// Gateway admission of native joins, by [`GatewayAdmission`]
    /// (`quic_gateway_admission_<label>`).
    pub quic_gateway_admission: [u64; GatewayAdmission::COUNT],
    /// Connection evaluator events, by [`EvaluatorEvent`]
    /// (`connect_evaluator_<label>`).
    #[serde(default)]
    pub connect_evaluator: [u64; EvaluatorEvent::COUNT],
    /// Native gateway joins, by [`GatewayNativeJoin`]
    /// (`gateway_native_join_<label>`).
    #[serde(default)]
    pub gateway_native_join: [u64; GatewayNativeJoin::COUNT],
    /// Why native gateway joins gave no connection, by [`NativeSetupOutcome`]
    /// (`gateway_native_join_failure_<label>`).
    #[serde(default)]
    pub gateway_native_join_failure: [u64; NativeSetupOutcome::COUNT],
    /// How long joins to gateways marked native took, by
    /// [`GatewayNativeJoinTime`] (`gateway_native_join_time_<label>`).
    #[serde(default)]
    pub gateway_native_join_time: [u64; GatewayNativeJoinTime::COUNT],
    /// Median and p90 of this period's establish latencies, in ms (the
    /// first `QUIC_ESTABLISH_SAMPLES_MAX` of them), and how many there were.
    /// Both roles are mixed: a server times from its Offer to `ReadyAck`, a
    /// client from its Accept to `Ready`, so the two measure different spans.
    /// Past the cap, which samples are kept depends on arrival order.
    pub quic_establish_ms_p50: Option<u64>,
    pub quic_establish_ms_p90: Option<u64>,
    pub quic_establish_samples: u64,
    /// Gauges (never reset): paths with a live attempt not yet active, and
    /// paths active on this node's evidence. Zero outside shadow mode.
    pub quic_paths_offered_or_dialing: u64,
    pub quic_paths_active: u64,
    /// The flow-control window of this node's QUIC connections, per
    /// connection and direction (0 without an endpoint). A state, not reset,
    /// and not activity by itself. Field data by window size shows whether
    /// low-memory nodes, whose window is the 128 KiB floor, are slower on QUIC
    /// than on UDP over long paths.
    pub quic_flow_control_window_bytes: u64,
    /// What QUIC paths' data sends and receives did (`metrics::quic_data`).
    /// Uploaded flat, a key per non-zero count ([`QuicDataSnapshot::keys`]).
    pub quic_data: QuicDataSnapshot,
    /// Per-attempt records of the FIRST 8 failed outbound NAT traversals in
    /// the period (not a representative sample of a busy period);
    /// `nat_fail_samples_dropped` counts the rest. Read with the same
    /// period's `observed_addr_port_changes` to relate failures to an
    /// endpoint-dependent NAT mapping. Samples and counters are reset
    /// separately, so a failure racing the snapshot can land its counter and
    /// its sample in adjacent periods. Adding this `Vec` changes the bincode
    /// layout of the local event log again (older records are skipped).
    pub nat_fail_samples: Vec<NatFailureSample>,
    pub nat_fail_samples_dropped: u32,
    /// Inbound streams refused or evicted during the period, by reason
    /// (see [`InboundStreamOutcome`]; the field suffix is its label). Counts
    /// only, no addresses. The never-reset twin feeds the OTel metric.
    /// `inbound_stream_complete_charge_past_age` is neither a refusal nor an
    /// eviction: complete streams a consumer still held past their age limit.
    pub inbound_stream_refused_invalid_length: u32,
    pub inbound_stream_refused_connection_bytes: u32,
    pub inbound_stream_refused_connection_streams: u32,
    pub inbound_stream_closed_too_many_refusals: u32,
    pub inbound_stream_evicted_idle: u32,
    pub inbound_stream_evicted_age: u32,
    pub inbound_stream_stream_id_on_both_paths: u32,
    pub inbound_stream_complete_charge_past_age: u32,
    pub inbound_stream_evicted_below_rate: u32,
    /// Outbound NAT traversals started during the period, by
    /// [`NatAttemptOrigin`] (the field suffix is its label). They sum to
    /// `nat_traversal_attempts`, up to a snapshot race.
    pub nat_attempts_connect_joiner: u32,
    pub nat_attempts_connect_acceptor: u32,
    pub nat_attempts_gateway: u32,
    pub nat_attempts_ring_peer_no_transport: u32,
    /// Outbound NAT traversals established during the period, by origin.
    /// They sum to `nat_traversal_established`, up to a snapshot race.
    pub nat_established_connect_joiner: u32,
    pub nat_established_connect_acceptor: u32,
    pub nat_established_gateway: u32,
    pub nat_established_ring_peer_no_transport: u32,
    /// Intro packets a non-gateway dropped during the period because no
    /// connection or traversal exists for their exact address, by
    /// [`StrayIntro`]. Counts only, no addresses.
    pub stray_intro_after_deadline: u32,
    pub stray_intro_same_ip_other_port: u32,
    pub stray_intro_other: u32,
    /// Recent traversal failures the listener forgot before the 10 s window
    /// because its table (256 entries) was full; a later intro from one of
    /// them is counted as another kind. Non-zero means the
    /// `stray_intro_*` split under-counts `after_deadline`.
    pub stray_intro_failures_evicted: u32,
    /// CONNECT joiner acceptor dials during the period by how long the
    /// acceptor waited in the joiner's dial queue, by [`DialQueueWait`].
    pub dial_queue_wait_lt_100ms: u32,
    pub dial_queue_wait_lt_1s: u32,
    pub dial_queue_wait_lt_3s: u32,
    pub dial_queue_wait_ge_3s: u32,
    /// Inbound datagrams during the period by how the demultiplexer
    /// classified their first byte, by [`DemuxClass`]. Quic and other
    /// datagrams are dropped; legacy ones are passed on.
    pub demux_legacy: u64,
    pub demux_quic: u64,
    pub demux_other: u64,
    /// QUIC-class datagrams during the period by what the demultiplexer did
    /// with them, by [`QuicIngressOutcome`]. They sum to `demux_quic`, up to a snapshot race.
    pub quic_ingress_forwarded: u64,
    pub quic_ingress_not_allowed: u64,
    pub quic_ingress_queue_full: u64,
    pub quic_ingress_source_full: u64,
    pub quic_ingress_no_ingress: u64,
    pub quic_ingress_reserve_full: u64,
    /// Datagrams sent during the period by how the node-wide egress cap
    /// paced them, by [`EgressDecision`], with their bytes, the bytes and
    /// total and longest wait (microseconds) of those that waited, the
    /// gaps between one stream's fragments that reached
    /// `egress_cap::LONG_WAIT` (2.5 s) and the streams failed at 5 s, both
    /// by [`WaitCause`], the
    /// largest unpaced debt in bytes, and the unpaced bytes forgiven
    /// (sent, not charged) at the debt limit.
    /// All zero unless `total-bandwidth-limit` is set.
    pub egress_immediate: u64,
    pub egress_waited: u64,
    pub egress_unpaced: u64,
    pub egress_bytes: u64,
    pub egress_bytes_waited: u64,
    pub egress_wait_us_sum: u64,
    pub egress_wait_us_max: u64,
    pub egress_long_waits_cap: u64,
    pub egress_long_waits_connection: u64,
    pub egress_long_waits_other: u64,
    pub egress_streams_abandoned_cap: u64,
    pub egress_streams_abandoned_connection: u64,
    pub egress_streams_abandoned_other: u64,
    pub egress_streams_refused_cap: u64,
    pub egress_streams_refused_connection: u64,
    pub egress_streams_refused_other: u64,
    pub egress_debt_hwm_bytes: u64,
    pub egress_debt_forgiven_bytes: u64,
    pub egress_retransmits_deferred: u64,
    pub egress_retransmits_uncapped: u64,
    pub egress_retransmits_uncapped_bytes: u64,
    pub egress_probes_skipped: u64,
    /// Connection identity decisions during the period, by
    /// [`ConnIdentity`] (the field suffix is its label). Counts only, no
    /// addresses or keys.
    pub conn_identity_set_dialed: u32,
    pub conn_identity_set_proven: u32,
    pub conn_identity_expected_inbound_bound: u32,
    pub conn_identity_expected_inbound_unbound: u32,
    pub conn_identity_set_connect_request: u32,
    pub conn_identity_same_connect_request: u32,
    pub conn_identity_changed_connect_request: u32,
    pub conn_identity_connect_request_known_addr: u32,
    pub conn_identity_set_connect_peer: u32,
    pub conn_identity_same_connect_peer: u32,
    pub conn_identity_changed_connect_peer: u32,
    pub conn_identity_changed_ring_promotion: u32,
    pub conn_identity_claim_held: u32,
    pub conn_identity_pending_claim_bound: u32,
    pub conn_identity_quiet_holder_replaced: u32,
    pub conn_identity_claim_held_long: u32,
    pub conn_identity_own_key: u32,
    pub conn_identity_duplicate_key: u32,
    pub conn_identity_teardown_key_elsewhere: u32,
    pub conn_identity_teardown_unidentified: u32,
    pub conn_identity_teardown_key_unmapped: u32,
    pub conn_identity_promotion_key_mismatch: u32,
    pub conn_identity_transport_key_set: u32,
    pub conn_identity_transport_key_same: u32,
    pub conn_identity_transport_key_refused: u32,
    pub conn_identity_transport_key_sent: u32,
    pub conn_identity_transport_key_undelivered: u32,
    /// Inbound concurrency per connection during the period (one snapshot
    /// window, `transport_snapshot_interval_secs`, default 30 s): an
    /// estimate, at each inbound short message or admitted stream, of the
    /// inbound QUIC streams the connection would hold open (open inbound
    /// streams, plus short messages that arrived within one smoothed RTT +
    /// 25 ms, plus packets still queued for the connection; see
    /// `peer_connection::inbound_concurrency`). Of the connections sampled
    /// in the window (`inbound_concurrency_conns_sampled`), how
    /// many had a peak of at least T (`inbound_concurrency_conns_ge_<T>`,
    /// cumulative), and the largest estimate on any of them
    /// (`inbound_concurrency_max`). Sent in the uploaded JSON only when
    /// non-zero.
    ///
    /// What it can decide: it is an estimate built to err high, not a
    /// strict upper bound; `peer_connection::inbound_concurrency` lists the
    /// known undercounts. So `ge_T /
    /// conns_sampled` can support LOWERING `quic::config::MAX_UNI_STREAMS`
    /// to T, never raising it; a limit that is too low costs only sender
    /// back-pressure, and QUIC shadow mode (e5a) is expected to confirm
    /// the value on real QUIC before any default changes. It says nothing
    /// about the memory a peer opening streams on purpose can hold;
    /// bounding that is the per-path ceiling's job.
    /// `inbound_concurrency_max` is diagnostic only: one peer can drive it
    /// to the cap with a burst or an inflated RTT. `conns_sampled` counts
    /// only connections that received a short message or had a stream
    /// admitted in the window, not every open connection. Packets a
    /// handshake buffered share one arrival stamp, which raises the
    /// estimate for a new connection.
    pub inbound_concurrency_conns_sampled: u32,
    pub inbound_concurrency_conns_ge_8: u32,
    pub inbound_concurrency_conns_ge_16: u32,
    pub inbound_concurrency_conns_ge_32: u32,
    pub inbound_concurrency_conns_ge_64: u32,
    pub inbound_concurrency_conns_ge_128: u32,
    pub inbound_concurrency_conns_ge_256: u32,
    pub inbound_concurrency_max: u32,
}

/// Per-connection RTT distribution fields of [`TransportSnapshot`]; see the
/// field docs there.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct ConnRttSnapshot {
    /// Live connections with at least one RTT sample.
    pub conn_rtt_connections: u32,
    pub conn_srtt_p50_us: Option<u64>,
    pub conn_srtt_p90_us: Option<u64>,
    pub conn_srtt_max_us: Option<u64>,
    pub conn_min_rtt_p50_us: Option<u64>,
    pub conn_min_rtt_p90_us: Option<u64>,
    pub conn_min_rtt_max_us: Option<u64>,
}

impl TransportSnapshot {
    /// The field carrying a connection identity kind's period count.
    /// Exhaustive on purpose: a new `ConnIdentity` fails to compile here
    /// until it has a field.
    pub(crate) fn conn_identity(&self, kind: ConnIdentity) -> u32 {
        match kind {
            ConnIdentity::SetDialed => self.conn_identity_set_dialed,
            ConnIdentity::SetProven => self.conn_identity_set_proven,
            ConnIdentity::ExpectedInboundBound => self.conn_identity_expected_inbound_bound,
            ConnIdentity::ExpectedInboundUnbound => self.conn_identity_expected_inbound_unbound,
            ConnIdentity::SetConnectRequest => self.conn_identity_set_connect_request,
            ConnIdentity::SameConnectRequest => self.conn_identity_same_connect_request,
            ConnIdentity::ChangedConnectRequest => self.conn_identity_changed_connect_request,
            ConnIdentity::ConnectRequestKnownAddr => self.conn_identity_connect_request_known_addr,
            ConnIdentity::SetConnectPeer => self.conn_identity_set_connect_peer,
            ConnIdentity::SameConnectPeer => self.conn_identity_same_connect_peer,
            ConnIdentity::ChangedConnectPeer => self.conn_identity_changed_connect_peer,
            ConnIdentity::ChangedRingPromotion => self.conn_identity_changed_ring_promotion,
            ConnIdentity::ClaimHeld => self.conn_identity_claim_held,
            ConnIdentity::PendingClaimBound => self.conn_identity_pending_claim_bound,
            ConnIdentity::QuietHolderReplaced => self.conn_identity_quiet_holder_replaced,
            ConnIdentity::ClaimHeldLong => self.conn_identity_claim_held_long,
            ConnIdentity::OwnKey => self.conn_identity_own_key,
            ConnIdentity::DuplicateKey => self.conn_identity_duplicate_key,
            ConnIdentity::TeardownKeyElsewhere => self.conn_identity_teardown_key_elsewhere,
            ConnIdentity::TeardownUnidentified => self.conn_identity_teardown_unidentified,
            ConnIdentity::TeardownKeyUnmapped => self.conn_identity_teardown_key_unmapped,
            ConnIdentity::PromotionKeyMismatch => self.conn_identity_promotion_key_mismatch,
            ConnIdentity::TransportKeySet => self.conn_identity_transport_key_set,
            ConnIdentity::TransportKeySame => self.conn_identity_transport_key_same,
            ConnIdentity::TransportKeyRefused => self.conn_identity_transport_key_refused,
            ConnIdentity::TransportKeySent => self.conn_identity_transport_key_sent,
            ConnIdentity::TransportKeyUndelivered => self.conn_identity_transport_key_undelivered,
        }
    }

    /// The `conn_identity_<label>` JSON keys and counts of the kinds with a
    /// non-zero period count. They are zero on almost every node in almost
    /// every period, so the uploaded JSON carries only these.
    pub(crate) fn nonzero_conn_identity(&self) -> impl Iterator<Item = (String, u32)> + '_ {
        ConnIdentity::ALL.into_iter().filter_map(|kind| {
            let count = self.conn_identity(kind);
            (count != 0).then(|| (format!("conn_identity_{}", kind.label()), count))
        })
    }

    /// The `inbound_concurrency_*` JSON keys and values, in field order.
    fn inbound_concurrency_fields(&self) -> [(&'static str, u32); 8] {
        [
            (
                "inbound_concurrency_conns_sampled",
                self.inbound_concurrency_conns_sampled,
            ),
            (
                "inbound_concurrency_conns_ge_8",
                self.inbound_concurrency_conns_ge_8,
            ),
            (
                "inbound_concurrency_conns_ge_16",
                self.inbound_concurrency_conns_ge_16,
            ),
            (
                "inbound_concurrency_conns_ge_32",
                self.inbound_concurrency_conns_ge_32,
            ),
            (
                "inbound_concurrency_conns_ge_64",
                self.inbound_concurrency_conns_ge_64,
            ),
            (
                "inbound_concurrency_conns_ge_128",
                self.inbound_concurrency_conns_ge_128,
            ),
            (
                "inbound_concurrency_conns_ge_256",
                self.inbound_concurrency_conns_ge_256,
            ),
            ("inbound_concurrency_max", self.inbound_concurrency_max),
        ]
    }

    /// The `inbound_concurrency_*` JSON keys and values that are non-zero.
    /// A node that received nothing in the period has none, so its
    /// uploaded JSON carries only these.
    pub(crate) fn nonzero_inbound_concurrency(
        &self,
    ) -> impl Iterator<Item = (&'static str, u32)> + use<> {
        self.inbound_concurrency_fields()
            .into_iter()
            .filter(|&(_, value)| value != 0)
    }

    /// The JSON uploaded for this snapshot: its serde form with only the
    /// non-zero `conn_identity_*` and `inbound_concurrency_*` keys. Only
    /// the uploaded JSON is sparse: the struct's serde, and so its bincode
    /// form in the local event log, still carries every field, zero or not.
    /// Adding fields changes that bincode layout: the event log reader
    /// (`tracing::aof::LogFile::read_all_events`) decodes each record on its
    /// own, so a transport snapshot written by an older release fails to
    /// decode, is logged at WARN and dropped, and the other records are
    /// still read.
    pub(crate) fn upload_json(&self) -> serde_json::Result<serde_json::Value> {
        let mut json = serde_json::to_value(self)?;
        if let Some(map) = json.as_object_mut() {
            map.retain(|key, _| {
                !key.starts_with("conn_identity_")
                    && !key.starts_with("inbound_concurrency_")
                    && key != "quic_data"
            });
            for (key, count) in self.quic_data.upload_keys() {
                map.insert(key, serde_json::json!(count));
            }
            for (key, count) in self.nonzero_conn_identity() {
                map.insert(key, serde_json::json!(count));
            }
            for (key, value) in self.nonzero_inbound_concurrency() {
                map.insert(key.to_string(), serde_json::json!(value));
            }
        }
        Ok(json)
    }

    /// Copy the per-connection RTT distribution and the redesign-baseline
    /// period counters into this snapshot.
    fn with_extras(mut self, conn_rtt: ConnRttSnapshot, extras: SnapshotExtras) -> Self {
        let ConnRttSnapshot {
            conn_rtt_connections,
            conn_srtt_p50_us,
            conn_srtt_p90_us,
            conn_srtt_max_us,
            conn_min_rtt_p50_us,
            conn_min_rtt_p90_us,
            conn_min_rtt_max_us,
        } = conn_rtt;
        let SnapshotExtras {
            packets_sent,
            packets_retransmitted,
            bytes_retransmitted,
            packets_abandoned,
            rto_expiries,
            tlp_probes,
            standalone_ack_packets,
            standalone_ack_bytes,
            nat_fail_no_response,
            nat_fail_undecryptable,
            nat_fail_version_incompatible,
            nat_fail_incomplete,
            nat_fail_send_error,
            nat_fail_other,
            observed_addr_reports,
            observed_addr_port_changes,
            observed_addr_ip_changes,
            transfers_acked,
            avg_transfer_ack_time_ms,
            max_transfer_ack_time_ms,
            inbound_queue_depth_hwm,
            inbound_queue_drops,
            gw_intro_bucket_drops,
            gw_intro_demotion_denials,
            gw_handshake_evictions,
            gw_ramp_window_full_refusals,
            gw_ramp_group_share_refusals,
            gw_ramp_refusals_after_decrypt,
            gw_intro_no_session_key,
            upgrade_control_received,
            upgrade_decline_suppressed,
            handshake_unauthenticated_dropped,
            quic_endpoint_down,
            quic_adapter_panicked,
            quic_breaker_trips,
            quic_send_refused,
            quic_breaker_suppressed,
            quic_endpoint,
            connect_native_offered_zero,
            connect_native_offered_nonzero,
            connect_native_decided_native,
            connect_native_decided_udp,
            connect_native_decision_without_offer,
            connect_native_decision_native_unsupported,
            connect_native_decision_over_cap,
            connect_native_demotions,
            connect_native_acceptor_demotions,
            connect_native_admission_refused,
            connect_native_setup_declined,
            connect_native_refused_decided_udp,
            connect_native_admission_control_dropped,
            connect_native_rescued_by_udp_joiner,
            connect_native_rescued_by_udp_acceptor,
            connect_native_fallback_connected_joiner,
            connect_native_fallback_connected_acceptor,
            connect_native_both_dials_connected_udp_first,
            connect_native_both_dials_connected_native_first,
            connect_native_survivor_swapped,
            connect_native_survivor_udp_dropped,
            connect_native_punch_allowance_used,
            connect_native_punch_allowance_exhausted_peer,
            connect_native_punch_allowance_exhausted_node,
            connect_native_punch_refused_proven,
            connect_native_punch_refused_unproven,
            connect_native_offer_level,
            connect_native_offer_percent,
            connect_native_offer_ready,
            quic_close_sent_node_dropped_peer,
            quic_close_sent_downgrade,
            quic_close_sent_identity_mismatch,
            quic_close_sent_send_abort_limit,
            quic_close_sent_peer_not_acknowledging,
            quic_close_sent_control_refused,
            quic_close_sent_session_ended,
            quic_close_sent_recycle_for_data,
            quic_close_sent_over_budget,
            quic_close_sent_version_incompatible,
            quic_close_sent_hello_refused,
            quic_close_received,
            quic_upgrade,
            quic_fallback,
            quic_churned_fallback,
            quic_carried_fallback,
            quic_path_age_at_close,
            connect_native_setup,
            connect_native_setup_joiner,
            connect_native_setup_acceptor,
            connect_arm,
            quic_gateway_admission,
            connect_evaluator,
            gateway_native_join,
            gateway_native_join_failure,
            gateway_native_join_time,
            quic_establish_ms_p50,
            quic_establish_ms_p90,
            quic_establish_samples,
            quic_paths_offered_or_dialing,
            quic_paths_active,
            quic_flow_control_window_bytes,
            quic_data,
            nat_fail_samples,
            nat_fail_samples_dropped,
            inbound_stream_refused_invalid_length,
            inbound_stream_refused_connection_bytes,
            inbound_stream_refused_connection_streams,
            inbound_stream_closed_too_many_refusals,
            inbound_stream_evicted_idle,
            inbound_stream_evicted_age,
            inbound_stream_stream_id_on_both_paths,
            inbound_stream_complete_charge_past_age,
            inbound_stream_evicted_below_rate,
            nat_attempts_connect_joiner,
            nat_attempts_connect_acceptor,
            nat_attempts_gateway,
            nat_attempts_ring_peer_no_transport,
            nat_established_connect_joiner,
            nat_established_connect_acceptor,
            nat_established_gateway,
            nat_established_ring_peer_no_transport,
            stray_intro_after_deadline,
            stray_intro_same_ip_other_port,
            stray_intro_other,
            stray_intro_failures_evicted,
            dial_queue_wait_lt_100ms,
            dial_queue_wait_lt_1s,
            dial_queue_wait_lt_3s,
            dial_queue_wait_ge_3s,
            demux_legacy,
            demux_quic,
            demux_other,
            quic_ingress_forwarded,
            quic_ingress_not_allowed,
            quic_ingress_queue_full,
            quic_ingress_source_full,
            quic_ingress_no_ingress,
            quic_ingress_reserve_full,
            egress_immediate,
            egress_waited,
            egress_unpaced,
            egress_bytes,
            egress_bytes_waited,
            egress_wait_us_sum,
            egress_wait_us_max,
            egress_long_waits_cap,
            egress_long_waits_connection,
            egress_long_waits_other,
            egress_streams_abandoned_cap,
            egress_streams_abandoned_connection,
            egress_streams_abandoned_other,
            egress_streams_refused_cap,
            egress_streams_refused_connection,
            egress_streams_refused_other,
            egress_debt_hwm_bytes,
            egress_debt_forgiven_bytes,
            egress_retransmits_deferred,
            egress_retransmits_uncapped,
            egress_retransmits_uncapped_bytes,
            egress_probes_skipped,
            conn_identity_set_dialed,
            conn_identity_set_proven,
            conn_identity_expected_inbound_bound,
            conn_identity_expected_inbound_unbound,
            conn_identity_set_connect_request,
            conn_identity_same_connect_request,
            conn_identity_changed_connect_request,
            conn_identity_connect_request_known_addr,
            conn_identity_set_connect_peer,
            conn_identity_same_connect_peer,
            conn_identity_changed_connect_peer,
            conn_identity_changed_ring_promotion,
            conn_identity_claim_held,
            conn_identity_pending_claim_bound,
            conn_identity_quiet_holder_replaced,
            conn_identity_claim_held_long,
            conn_identity_own_key,
            conn_identity_duplicate_key,
            conn_identity_teardown_key_elsewhere,
            conn_identity_teardown_unidentified,
            conn_identity_teardown_key_unmapped,
            conn_identity_promotion_key_mismatch,
            conn_identity_transport_key_set,
            conn_identity_transport_key_same,
            conn_identity_transport_key_refused,
            conn_identity_transport_key_sent,
            conn_identity_transport_key_undelivered,
            inbound_concurrency_conns_sampled,
            inbound_concurrency_conns_ge_8,
            inbound_concurrency_conns_ge_16,
            inbound_concurrency_conns_ge_32,
            inbound_concurrency_conns_ge_64,
            inbound_concurrency_conns_ge_128,
            inbound_concurrency_conns_ge_256,
            inbound_concurrency_max,
        } = extras;
        self.conn_rtt_connections = conn_rtt_connections;
        self.conn_srtt_p50_us = conn_srtt_p50_us;
        self.conn_srtt_p90_us = conn_srtt_p90_us;
        self.conn_srtt_max_us = conn_srtt_max_us;
        self.conn_min_rtt_p50_us = conn_min_rtt_p50_us;
        self.conn_min_rtt_p90_us = conn_min_rtt_p90_us;
        self.conn_min_rtt_max_us = conn_min_rtt_max_us;
        self.packets_sent = packets_sent;
        self.packets_retransmitted = packets_retransmitted;
        self.bytes_retransmitted = bytes_retransmitted;
        self.packets_abandoned = packets_abandoned;
        self.rto_expiries = rto_expiries;
        self.tlp_probes = tlp_probes;
        self.standalone_ack_packets = standalone_ack_packets;
        self.standalone_ack_bytes = standalone_ack_bytes;
        self.nat_fail_no_response = nat_fail_no_response;
        self.nat_fail_undecryptable = nat_fail_undecryptable;
        self.nat_fail_version_incompatible = nat_fail_version_incompatible;
        self.nat_fail_incomplete = nat_fail_incomplete;
        self.nat_fail_send_error = nat_fail_send_error;
        self.nat_fail_other = nat_fail_other;
        self.observed_addr_reports = observed_addr_reports;
        self.observed_addr_port_changes = observed_addr_port_changes;
        self.observed_addr_ip_changes = observed_addr_ip_changes;
        self.transfers_acked = transfers_acked;
        self.avg_transfer_ack_time_ms = avg_transfer_ack_time_ms;
        self.max_transfer_ack_time_ms = max_transfer_ack_time_ms;
        self.inbound_queue_depth_hwm = inbound_queue_depth_hwm;
        self.inbound_queue_drops = inbound_queue_drops;
        self.gw_intro_bucket_drops = gw_intro_bucket_drops;
        self.gw_intro_demotion_denials = gw_intro_demotion_denials;
        self.gw_handshake_evictions = gw_handshake_evictions;
        self.gw_ramp_window_full_refusals = gw_ramp_window_full_refusals;
        self.gw_ramp_group_share_refusals = gw_ramp_group_share_refusals;
        self.gw_ramp_refusals_after_decrypt = gw_ramp_refusals_after_decrypt;
        self.gw_intro_no_session_key = gw_intro_no_session_key;
        self.upgrade_control_received = upgrade_control_received;
        self.upgrade_decline_suppressed = upgrade_decline_suppressed;
        self.handshake_unauthenticated_dropped = handshake_unauthenticated_dropped;
        self.quic_endpoint_down = quic_endpoint_down;
        self.quic_adapter_panicked = quic_adapter_panicked;
        self.quic_breaker_trips = quic_breaker_trips;
        self.quic_send_refused = quic_send_refused;
        self.quic_breaker_suppressed = quic_breaker_suppressed;
        self.quic_endpoint = quic_endpoint;
        self.connect_native_offered_zero = connect_native_offered_zero;
        self.connect_native_offered_nonzero = connect_native_offered_nonzero;
        self.connect_native_decided_native = connect_native_decided_native;
        self.connect_native_decided_udp = connect_native_decided_udp;
        self.connect_native_decision_without_offer = connect_native_decision_without_offer;
        self.connect_native_decision_native_unsupported =
            connect_native_decision_native_unsupported;
        self.connect_native_decision_over_cap = connect_native_decision_over_cap;
        self.connect_native_demotions = connect_native_demotions;
        self.connect_native_acceptor_demotions = connect_native_acceptor_demotions;
        self.connect_native_admission_refused = connect_native_admission_refused;
        self.connect_native_setup_declined = connect_native_setup_declined;
        self.connect_native_refused_decided_udp = connect_native_refused_decided_udp;
        self.connect_native_admission_control_dropped = connect_native_admission_control_dropped;
        self.connect_native_rescued_by_udp_joiner = connect_native_rescued_by_udp_joiner;
        self.connect_native_rescued_by_udp_acceptor = connect_native_rescued_by_udp_acceptor;
        self.connect_native_fallback_connected_joiner = connect_native_fallback_connected_joiner;
        self.connect_native_fallback_connected_acceptor =
            connect_native_fallback_connected_acceptor;
        self.connect_native_both_dials_connected_udp_first =
            connect_native_both_dials_connected_udp_first;
        self.connect_native_both_dials_connected_native_first =
            connect_native_both_dials_connected_native_first;
        self.connect_native_survivor_swapped = connect_native_survivor_swapped;
        self.connect_native_survivor_udp_dropped = connect_native_survivor_udp_dropped;
        self.connect_native_punch_allowance_used = connect_native_punch_allowance_used;
        self.connect_native_punch_allowance_exhausted_peer =
            connect_native_punch_allowance_exhausted_peer;
        self.connect_native_punch_allowance_exhausted_node =
            connect_native_punch_allowance_exhausted_node;
        self.connect_native_punch_refused_proven = connect_native_punch_refused_proven;
        self.connect_native_punch_refused_unproven = connect_native_punch_refused_unproven;
        self.connect_native_offer_level = connect_native_offer_level;
        self.connect_native_offer_percent = connect_native_offer_percent;
        self.connect_native_offer_ready = connect_native_offer_ready;
        self.quic_close_sent_node_dropped_peer = quic_close_sent_node_dropped_peer;
        self.quic_close_sent_downgrade = quic_close_sent_downgrade;
        self.quic_close_sent_identity_mismatch = quic_close_sent_identity_mismatch;
        self.quic_close_sent_send_abort_limit = quic_close_sent_send_abort_limit;
        self.quic_close_sent_peer_not_acknowledging = quic_close_sent_peer_not_acknowledging;
        self.quic_close_sent_control_refused = quic_close_sent_control_refused;
        self.quic_close_sent_session_ended = quic_close_sent_session_ended;
        self.quic_close_sent_recycle_for_data = quic_close_sent_recycle_for_data;
        self.quic_close_sent_over_budget = quic_close_sent_over_budget;
        self.quic_close_sent_version_incompatible = quic_close_sent_version_incompatible;
        self.quic_close_sent_hello_refused = quic_close_sent_hello_refused;
        self.quic_close_received = quic_close_received;
        self.quic_upgrade = quic_upgrade;
        self.quic_fallback = quic_fallback;
        self.quic_churned_fallback = quic_churned_fallback;
        self.quic_carried_fallback = quic_carried_fallback;
        self.quic_path_age_at_close = quic_path_age_at_close;
        self.connect_native_setup = connect_native_setup;
        self.connect_native_setup_joiner = connect_native_setup_joiner;
        self.connect_native_setup_acceptor = connect_native_setup_acceptor;
        self.connect_arm = connect_arm;
        self.quic_gateway_admission = quic_gateway_admission;
        self.connect_evaluator = connect_evaluator;
        self.gateway_native_join = gateway_native_join;
        self.gateway_native_join_failure = gateway_native_join_failure;
        self.gateway_native_join_time = gateway_native_join_time;
        self.quic_establish_ms_p50 = quic_establish_ms_p50;
        self.quic_establish_ms_p90 = quic_establish_ms_p90;
        self.quic_establish_samples = quic_establish_samples;
        self.quic_paths_offered_or_dialing = quic_paths_offered_or_dialing;
        self.quic_paths_active = quic_paths_active;
        self.quic_flow_control_window_bytes = quic_flow_control_window_bytes;
        self.quic_data = quic_data;
        self.nat_fail_samples = nat_fail_samples;
        self.nat_fail_samples_dropped = nat_fail_samples_dropped;
        self.inbound_stream_refused_invalid_length = inbound_stream_refused_invalid_length;
        self.inbound_stream_refused_connection_bytes = inbound_stream_refused_connection_bytes;
        self.inbound_stream_refused_connection_streams = inbound_stream_refused_connection_streams;
        self.inbound_stream_closed_too_many_refusals = inbound_stream_closed_too_many_refusals;
        self.inbound_stream_evicted_idle = inbound_stream_evicted_idle;
        self.inbound_stream_evicted_age = inbound_stream_evicted_age;
        self.inbound_stream_stream_id_on_both_paths = inbound_stream_stream_id_on_both_paths;
        self.inbound_stream_complete_charge_past_age = inbound_stream_complete_charge_past_age;
        self.inbound_stream_evicted_below_rate = inbound_stream_evicted_below_rate;
        self.nat_attempts_connect_joiner = nat_attempts_connect_joiner;
        self.nat_attempts_connect_acceptor = nat_attempts_connect_acceptor;
        self.nat_attempts_gateway = nat_attempts_gateway;
        self.nat_attempts_ring_peer_no_transport = nat_attempts_ring_peer_no_transport;
        self.nat_established_connect_joiner = nat_established_connect_joiner;
        self.nat_established_connect_acceptor = nat_established_connect_acceptor;
        self.nat_established_gateway = nat_established_gateway;
        self.nat_established_ring_peer_no_transport = nat_established_ring_peer_no_transport;
        self.stray_intro_after_deadline = stray_intro_after_deadline;
        self.stray_intro_same_ip_other_port = stray_intro_same_ip_other_port;
        self.stray_intro_other = stray_intro_other;
        self.stray_intro_failures_evicted = stray_intro_failures_evicted;
        self.dial_queue_wait_lt_100ms = dial_queue_wait_lt_100ms;
        self.dial_queue_wait_lt_1s = dial_queue_wait_lt_1s;
        self.dial_queue_wait_lt_3s = dial_queue_wait_lt_3s;
        self.dial_queue_wait_ge_3s = dial_queue_wait_ge_3s;
        self.demux_legacy = demux_legacy;
        self.demux_quic = demux_quic;
        self.demux_other = demux_other;
        self.quic_ingress_forwarded = quic_ingress_forwarded;
        self.quic_ingress_not_allowed = quic_ingress_not_allowed;
        self.quic_ingress_queue_full = quic_ingress_queue_full;
        self.quic_ingress_source_full = quic_ingress_source_full;
        self.quic_ingress_no_ingress = quic_ingress_no_ingress;
        self.quic_ingress_reserve_full = quic_ingress_reserve_full;
        self.egress_immediate = egress_immediate;
        self.egress_waited = egress_waited;
        self.egress_unpaced = egress_unpaced;
        self.egress_bytes = egress_bytes;
        self.egress_bytes_waited = egress_bytes_waited;
        self.egress_wait_us_sum = egress_wait_us_sum;
        self.egress_wait_us_max = egress_wait_us_max;
        self.egress_long_waits_cap = egress_long_waits_cap;
        self.egress_long_waits_connection = egress_long_waits_connection;
        self.egress_long_waits_other = egress_long_waits_other;
        self.egress_streams_abandoned_cap = egress_streams_abandoned_cap;
        self.egress_streams_abandoned_connection = egress_streams_abandoned_connection;
        self.egress_streams_abandoned_other = egress_streams_abandoned_other;
        self.egress_streams_refused_cap = egress_streams_refused_cap;
        self.egress_streams_refused_connection = egress_streams_refused_connection;
        self.egress_streams_refused_other = egress_streams_refused_other;
        self.egress_debt_hwm_bytes = egress_debt_hwm_bytes;
        self.egress_debt_forgiven_bytes = egress_debt_forgiven_bytes;
        self.egress_retransmits_deferred = egress_retransmits_deferred;
        self.egress_retransmits_uncapped = egress_retransmits_uncapped;
        self.egress_retransmits_uncapped_bytes = egress_retransmits_uncapped_bytes;
        self.egress_probes_skipped = egress_probes_skipped;
        self.conn_identity_set_dialed = conn_identity_set_dialed;
        self.conn_identity_set_proven = conn_identity_set_proven;
        self.conn_identity_expected_inbound_bound = conn_identity_expected_inbound_bound;
        self.conn_identity_expected_inbound_unbound = conn_identity_expected_inbound_unbound;
        self.conn_identity_set_connect_request = conn_identity_set_connect_request;
        self.conn_identity_same_connect_request = conn_identity_same_connect_request;
        self.conn_identity_changed_connect_request = conn_identity_changed_connect_request;
        self.conn_identity_connect_request_known_addr = conn_identity_connect_request_known_addr;
        self.conn_identity_set_connect_peer = conn_identity_set_connect_peer;
        self.conn_identity_same_connect_peer = conn_identity_same_connect_peer;
        self.conn_identity_changed_connect_peer = conn_identity_changed_connect_peer;
        self.conn_identity_changed_ring_promotion = conn_identity_changed_ring_promotion;
        self.conn_identity_claim_held = conn_identity_claim_held;
        self.conn_identity_pending_claim_bound = conn_identity_pending_claim_bound;
        self.conn_identity_quiet_holder_replaced = conn_identity_quiet_holder_replaced;
        self.conn_identity_claim_held_long = conn_identity_claim_held_long;
        self.conn_identity_own_key = conn_identity_own_key;
        self.conn_identity_duplicate_key = conn_identity_duplicate_key;
        self.conn_identity_teardown_key_elsewhere = conn_identity_teardown_key_elsewhere;
        self.conn_identity_teardown_unidentified = conn_identity_teardown_unidentified;
        self.conn_identity_teardown_key_unmapped = conn_identity_teardown_key_unmapped;
        self.conn_identity_promotion_key_mismatch = conn_identity_promotion_key_mismatch;
        self.conn_identity_transport_key_set = conn_identity_transport_key_set;
        self.conn_identity_transport_key_same = conn_identity_transport_key_same;
        self.conn_identity_transport_key_refused = conn_identity_transport_key_refused;
        self.conn_identity_transport_key_sent = conn_identity_transport_key_sent;
        self.conn_identity_transport_key_undelivered = conn_identity_transport_key_undelivered;
        self.inbound_concurrency_conns_sampled = inbound_concurrency_conns_sampled;
        self.inbound_concurrency_conns_ge_8 = inbound_concurrency_conns_ge_8;
        self.inbound_concurrency_conns_ge_16 = inbound_concurrency_conns_ge_16;
        self.inbound_concurrency_conns_ge_32 = inbound_concurrency_conns_ge_32;
        self.inbound_concurrency_conns_ge_64 = inbound_concurrency_conns_ge_64;
        self.inbound_concurrency_conns_ge_128 = inbound_concurrency_conns_ge_128;
        self.inbound_concurrency_conns_ge_256 = inbound_concurrency_conns_ge_256;
        self.inbound_concurrency_max = inbound_concurrency_max;
        self
    }
}

impl From<ConnRttDistribution> for ConnRttSnapshot {
    fn from(d: ConnRttDistribution) -> Self {
        Self {
            conn_rtt_connections: d.connections,
            conn_srtt_p50_us: d.srtt_p50_us,
            conn_srtt_p90_us: d.srtt_p90_us,
            conn_srtt_max_us: d.srtt_max_us,
            conn_min_rtt_p50_us: d.min_rtt_p50_us,
            conn_min_rtt_p90_us: d.min_rtt_p90_us,
            conn_min_rtt_max_us: d.min_rtt_max_us,
        }
    }
}

/// Period counters of [`TransportSnapshot`] added to baseline the transport
/// redesign; see the field docs there.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct SnapshotExtras {
    /// UDP datagrams handed to the socket (all traffic).
    pub packets_sent: u64,
    /// Retransmissions (RTO resends + TLP probes) handed to the socket on
    /// legacy UDP established connections.
    pub packets_retransmitted: u64,
    /// On-wire datagram bytes for legacy UDP established-connection
    /// retransmissions (QUIC declared loss is reported in `quic_lost_bytes`).
    pub bytes_retransmitted: u64,
    /// Packets abandoned after the maximum number of retransmissions.
    pub packets_abandoned: u64,
    /// Per-packet retransmission-timeout expiries.
    pub rto_expiries: u64,
    /// Tail-loss probes fired.
    pub tlp_probes: u64,
    /// Standalone ack-only `NoOp` packets sent, and their on-wire bytes.
    pub standalone_ack_packets: u64,
    pub standalone_ack_bytes: u64,
    /// Failed outbound NAT traversals by cause. Together these sum to
    /// `nat_traversal_failed_error + nat_traversal_failed_version`, but the
    /// split differs: an incompatible version seen in the remote's intro is
    /// `nat_fail_version_incompatible` here and `failed_error` there.
    pub nat_fail_no_response: u32,
    pub nat_fail_undecryptable: u32,
    pub nat_fail_version_incompatible: u32,
    pub nat_fail_incomplete: u32,
    pub nat_fail_send_error: u32,
    pub nat_fail_other: u32,
    /// Reports of our external address received from remotes (each
    /// handshake ack that carries it), and how many differed from the latest
    /// report by a DIFFERENT reporter in the same address family, in port
    /// only (endpoint-dependent NAT mapping signal) or in IP.
    pub observed_addr_reports: u32,
    pub observed_addr_port_changes: u32,
    pub observed_addr_ip_changes: u32,
    /// Outbound stream transfers whose every fragment was acknowledged.
    /// At most 64 streams per connection are timed at once; on a connection
    /// with more concurrent streams the excess is not counted, which biases
    /// the timing toward less loaded connections.
    pub transfers_acked: u32,
    /// Mean / max time from stream start to the final ACK, in ms. Compare
    /// `avg_transfer_time_ms`, which stops at socket hand-off of the last
    /// fragment. `None` if no transfer was fully acknowledged.
    pub avg_transfer_ack_time_ms: Option<u64>,
    pub max_transfer_ack_time_ms: Option<u64>,
    /// High-water mark of any listener-to-connection inbound packet channel.
    pub inbound_queue_depth_hwm: u32,
    /// Inbound packets the listener dropped because that channel was full.
    pub inbound_queue_drops: u64,
    /// Gateway legacy intros dropped undecrypted because the global decrypt bucket was empty.
    pub gw_intro_bucket_drops: u64,
    /// Gateway legacy intros deferred because their sender group was demoted and the decrypt bucket was under half full.
    pub gw_intro_demotion_denials: u64,
    /// Pending gateway handshakes evicted to admit a newer one at the pending limit.
    pub gw_handshake_evictions: u64,
    /// Gateway legacy intros refused undecrypted because the current restart-ramp window had no slot left.
    pub gw_ramp_window_full_refusals: u64,
    /// Gateway legacy intros refused undecrypted because the sender's address group had used its share of the current restart-ramp window.
    pub gw_ramp_group_share_refusals: u64,
    /// Gateway legacy intros decrypted and then refused by the restart ramp's slot take (expected 0: the window-full check runs first).
    pub gw_ramp_refusals_after_decrypt: u64,
    /// Gateway legacy intros decrypted and admitted by the ramp but dropped because no session key could be drawn.
    pub gw_intro_no_session_key: u64,
    /// QUIC upgrade control messages received (#5940 e1).
    pub upgrade_control_received: u64,
    /// `Decline` replies to upgrade offers held back by the per-connection gate.
    pub upgrade_decline_suppressed: u64,
    /// Handshake-completion packets (hole-punch, or the ack wait of a
    /// gateway or of a peer accepting a restarted peer) dropped because they
    /// were not encrypted under the attempt's inbound session key (per
    /// packet).
    pub handshake_unauthenticated_dropped: u64,
    /// Times the QUIC endpoint went down while the node held it; the node
    /// then runs with QUIC off (#5940 e4).
    pub quic_endpoint_down: u64,
    /// QUIC endpoints whose socket adapter caught a panic (at most one per
    /// endpoint); each turns that endpoint off unless the node had already
    /// released it (#5940). Not counted: a panic in a path's receive task.
    pub quic_adapter_panicked: u64,
    /// Times the QUIC crash-loop breaker tripped, so this run started with
    /// QUIC off (#5940): on a peer (two while UDP exists) and a gateway on
    /// Windows or with no boot identity (three), runs in a row ended within ten
    /// minutes after a panic in QUIC code; on a gateway on Linux or macOS a run
    /// with QUIC enabled ended
    /// abnormally. The `quic_breaker_start` event says which rule decided.
    pub quic_breaker_trips: u64,
    /// Sends the QUIC socket refused with `WouldBlock` (egress cap or full
    /// socket buffer). Chiefly datagrams quinn's endpoint made on its own,
    /// such as a Retry, which it drops without retrying.
    pub quic_send_refused: u64,
    /// Whether the crash-loop breaker keeps QUIC off in this process.
    pub quic_breaker_suppressed: bool,
    /// The QUIC endpoint's state ([`QuicEndpointState::label`]): `up`, or why
    /// there is no endpoint. A state, never reset, and not activity.
    pub quic_endpoint: String,
    /// QUIC-native connect offers built as joiner, at percent 0 and above 0
    /// (#5940).
    pub connect_native_offered_zero: u64,
    pub connect_native_offered_nonzero: u64,
    /// QUIC-native decisions made as acceptor for an offered request.
    pub connect_native_decided_native: u64,
    pub connect_native_decided_udp: u64,
    /// `Native` decisions received as joiner that failed the attempt: to a
    /// request with no offer (or percent 0), and to a real offer when it can
    /// no longer dial native.
    pub connect_native_decision_without_offer: u64,
    pub connect_native_decision_native_unsupported: u64,
    /// `Native` responses dropped past the per-CONNECT cap on refused
    /// acceptors.
    pub connect_native_decision_over_cap: u64,
    /// Retired: always 0. Native-connect demotion was removed; the key stays
    /// because the snapshot JSON is additive and older nodes still report it.
    pub connect_native_demotions: u64,
    /// Retired: always 0, as [`Self::connect_native_demotions`].
    pub connect_native_acceptor_demotions: u64,
    /// Native setups not admitted as acceptor.
    pub connect_native_admission_refused: u64,
    /// Declines of a joiner as acceptor, without UDP, for a native setup that
    /// could not be admitted (#6615). Always 0 while UDP exists.
    pub connect_native_setup_declined: u64,
    /// Native setups not admitted as acceptor that were decided UDP (#6615).
    pub connect_native_refused_decided_udp: u64,
    /// Control pairs left out of the arms for lack of setup room.
    pub connect_native_admission_control_dropped: u64,
    /// UDP dials that connected after a native setup that failed on the
    /// path, as joiner and as acceptor (R5's rescue).
    pub connect_native_rescued_by_udp_joiner: u64,
    pub connect_native_rescued_by_udp_acceptor: u64,
    /// UDP dials that connected after ANY failed native setup: the joins
    /// phase D would lose. Each side counts the UDP dial of its own that
    /// connected, so phase D's gate reads the SUM of the joiner and acceptor
    /// fields; neither alone is the figure (whichever side's dial makes the
    /// connection first counts it, and the other side's does not).
    pub connect_native_fallback_connected_joiner: u64,
    pub connect_native_fallback_connected_acceptor: u64,
    /// A native dial and the UDP dial beside it both connected, UDP first or
    /// native first; the native connection was kept.
    pub connect_native_both_dials_connected_udp_first: u64,
    pub connect_native_both_dials_connected_native_first: u64,
    /// Survivor-rule decisions: a native connection swapped in for a UDP one,
    /// or a UDP connection dropped because a native one holds the peer.
    pub connect_native_survivor_swapped: u64,
    pub connect_native_survivor_udp_dropped: u64,
    /// Punch allowance use: setups charged to it, setups that found it spent,
    /// and setups refused after that.
    pub connect_native_punch_allowance_used: u64,
    pub connect_native_punch_allowance_exhausted_peer: u64,
    pub connect_native_punch_allowance_exhausted_node: u64,
    pub connect_native_punch_refused_proven: u64,
    pub connect_native_punch_refused_unproven: u64,
    /// The last offer built: level, percent, and whether the node could dial
    /// native. States, never reset, and not activity.
    pub connect_native_offer_level: u8,
    pub connect_native_offer_percent: u8,
    pub connect_native_offer_ready: bool,
    /// QUIC connections this node closed, by close code
    /// ([`QuicCloseCode`]).
    pub quic_close_sent_node_dropped_peer: u64,
    pub quic_close_sent_downgrade: u64,
    pub quic_close_sent_identity_mismatch: u64,
    pub quic_close_sent_send_abort_limit: u64,
    pub quic_close_sent_peer_not_acknowledging: u64,
    pub quic_close_sent_control_refused: u64,
    pub quic_close_sent_session_ended: u64,
    pub quic_close_sent_recycle_for_data: u64,
    /// QUIC connections this node closed with `over_budget`.
    pub quic_close_sent_over_budget: u64,
    /// Native QUIC connections this node closed with `version_incompatible`.
    pub quic_close_sent_version_incompatible: u64,
    /// Native QUIC connections this node closed with `hello_refused`.
    pub quic_close_sent_hello_refused: u64,
    /// QUIC connections closed by the peer's application close, by
    /// [`QuicCloseCode`] in order; the last slot is a code this node does not
    /// know (`quic_close_received_<label>`, `..._unknown_code`).
    pub quic_close_received: [u64; QuicCloseCode::COUNT + 1],
    /// Upgrade decisions by [`QuicUpgradeOutcome`] (`quic_upgrade_<label>`).
    pub quic_upgrade: [u64; QuicUpgradeOutcome::COUNT],
    /// Path fallbacks by [`QuicFallback`] (`quic_fallback_<label>`).
    pub quic_fallback: [u64; QuicFallback::COUNT],
    /// Fallbacks the UDP session's end followed within
    /// `FALLBACK_CHURN_WINDOW` (150 s), by the label of the fallback
    /// (`quic_churned_fallback_<label>`). Counted at the session's end, so in
    /// a later snapshot than the fallback when the end comes after the
    /// period closes: subtract it from `quic_fallback` only over windows much
    /// longer than 150 s. The rule docs ("Upgrade telemetry") give the gate
    /// formula.
    pub quic_churned_fallback: [u64; QuicFallback::COUNT],
    /// The fallbacks of paths that carried data when they ended, by label
    /// (`quic_carried_fallback_<label>`): a subset of `quic_fallback`, counted
    /// by the same decision.
    pub quic_carried_fallback: [u64; QuicFallback::COUNT],
    /// Active paths that ended, by [`QuicPathAge`]
    /// (`quic_path_age_at_close_<label>`).
    pub quic_path_age_at_close: [u64; QuicPathAge::COUNT],
    /// QUIC-native setups, by [`NativeSetupOutcome`]
    /// (`connect_native_setup_<label>`).
    pub connect_native_setup: [u64; NativeSetupOutcome::COUNT],
    /// The same for a CONNECT's joiner and acceptor
    /// (`connect_native_setup_{joiner,acceptor}_<label>`).
    pub connect_native_setup_joiner: [u64; NativeSetupOutcome::COUNT],
    pub connect_native_setup_acceptor: [u64; NativeSetupOutcome::COUNT],
    /// CONNECT dials by arm and side, by [`ConnectArmCounter`]
    /// (`connect_arm_<label>`).
    pub connect_arm: [u64; ConnectArmCounter::COUNT],
    /// Gateway admission of native joins, by [`GatewayAdmission`]
    /// (`quic_gateway_admission_<label>`).
    pub quic_gateway_admission: [u64; GatewayAdmission::COUNT],
    /// Connection evaluator events, by [`EvaluatorEvent`]
    /// (`connect_evaluator_<label>`).
    pub connect_evaluator: [u64; EvaluatorEvent::COUNT],
    /// Native gateway joins, by [`GatewayNativeJoin`]
    /// (`gateway_native_join_<label>`).
    pub gateway_native_join: [u64; GatewayNativeJoin::COUNT],
    /// Why native gateway joins gave no connection, by [`NativeSetupOutcome`]
    /// (`gateway_native_join_failure_<label>`).
    pub gateway_native_join_failure: [u64; NativeSetupOutcome::COUNT],
    /// How long joins to gateways marked native took, by
    /// [`GatewayNativeJoinTime`] (`gateway_native_join_time_<label>`).
    pub gateway_native_join_time: [u64; GatewayNativeJoinTime::COUNT],
    /// Median and p90 of this period's establish latencies, in ms (the
    /// first `QUIC_ESTABLISH_SAMPLES_MAX` of them), and how many there were.
    /// Both roles are mixed: a server times from its Offer to `ReadyAck`, a
    /// client from its Accept to `Ready`, so the two measure different spans.
    /// Past the cap, which samples are kept depends on arrival order.
    pub quic_establish_ms_p50: Option<u64>,
    pub quic_establish_ms_p90: Option<u64>,
    pub quic_establish_samples: u64,
    /// Gauges (never reset): paths with a live attempt not yet active, and
    /// paths active on this node's evidence. Zero outside shadow mode.
    pub quic_paths_offered_or_dialing: u64,
    pub quic_paths_active: u64,
    /// The flow-control window of this node's QUIC connections, per
    /// connection and direction (0 without an endpoint). A state, not reset,
    /// and not activity by itself. Field data by window size shows whether
    /// low-memory nodes, whose window is the 128 KiB floor, are slower on QUIC
    /// than on UDP over long paths.
    pub quic_flow_control_window_bytes: u64,
    /// What QUIC paths' data sends and receives did (`metrics::quic_data`).
    /// Uploaded flat, a key per non-zero count ([`QuicDataSnapshot::keys`]).
    pub quic_data: QuicDataSnapshot,
    /// Per-attempt records of the FIRST 8 failed outbound NAT traversals in
    /// the period (not a representative sample of a busy period);
    /// `nat_fail_samples_dropped` counts the rest. Read with the same
    /// period's `observed_addr_port_changes` to relate failures to an
    /// endpoint-dependent NAT mapping. Samples and counters are reset
    /// separately, so a failure racing the snapshot can land its counter and
    /// its sample in adjacent periods. Adding this `Vec` changes the bincode
    /// layout of the local event log again (older records are skipped).
    pub nat_fail_samples: Vec<NatFailureSample>,
    pub nat_fail_samples_dropped: u32,
    /// Inbound streams refused or evicted during the period, by reason
    /// (see [`InboundStreamOutcome`]; the field suffix is its label). Counts
    /// only, no addresses. The never-reset twin feeds the OTel metric.
    /// `inbound_stream_complete_charge_past_age` is neither a refusal nor an
    /// eviction: complete streams a consumer still held past their age limit.
    pub inbound_stream_refused_invalid_length: u32,
    pub inbound_stream_refused_connection_bytes: u32,
    pub inbound_stream_refused_connection_streams: u32,
    pub inbound_stream_closed_too_many_refusals: u32,
    pub inbound_stream_evicted_idle: u32,
    pub inbound_stream_evicted_age: u32,
    pub inbound_stream_stream_id_on_both_paths: u32,
    pub inbound_stream_complete_charge_past_age: u32,
    pub inbound_stream_evicted_below_rate: u32,
    /// Outbound NAT traversals started during the period, by
    /// [`NatAttemptOrigin`] (the field suffix is its label). They sum to
    /// `nat_traversal_attempts`, up to a snapshot race.
    pub nat_attempts_connect_joiner: u32,
    pub nat_attempts_connect_acceptor: u32,
    pub nat_attempts_gateway: u32,
    pub nat_attempts_ring_peer_no_transport: u32,
    /// Outbound NAT traversals established during the period, by origin.
    /// They sum to `nat_traversal_established`, up to a snapshot race.
    pub nat_established_connect_joiner: u32,
    pub nat_established_connect_acceptor: u32,
    pub nat_established_gateway: u32,
    pub nat_established_ring_peer_no_transport: u32,
    /// Intro packets a non-gateway dropped during the period because no
    /// connection or traversal exists for their exact address, by
    /// [`StrayIntro`]. Counts only, no addresses.
    pub stray_intro_after_deadline: u32,
    pub stray_intro_same_ip_other_port: u32,
    pub stray_intro_other: u32,
    /// Recent traversal failures the listener forgot before the 10 s window
    /// because its table (256 entries) was full; a later intro from one of
    /// them is counted as another kind. Non-zero means the
    /// `stray_intro_*` split under-counts `after_deadline`.
    pub stray_intro_failures_evicted: u32,
    /// CONNECT joiner acceptor dials during the period by how long the
    /// acceptor waited in the joiner's dial queue, by [`DialQueueWait`].
    pub dial_queue_wait_lt_100ms: u32,
    pub dial_queue_wait_lt_1s: u32,
    pub dial_queue_wait_lt_3s: u32,
    pub dial_queue_wait_ge_3s: u32,
    /// Inbound datagrams during the period by how the demultiplexer
    /// classified their first byte, by [`DemuxClass`]. Quic and other
    /// datagrams are dropped; legacy ones are passed on.
    pub demux_legacy: u64,
    pub demux_quic: u64,
    pub demux_other: u64,
    /// QUIC-class datagrams during the period by what the demultiplexer did
    /// with them, by [`QuicIngressOutcome`]. They sum to `demux_quic`, up to a snapshot race.
    pub quic_ingress_forwarded: u64,
    pub quic_ingress_not_allowed: u64,
    pub quic_ingress_queue_full: u64,
    pub quic_ingress_source_full: u64,
    pub quic_ingress_no_ingress: u64,
    pub quic_ingress_reserve_full: u64,
    /// Datagrams sent during the period by how the node-wide egress cap
    /// paced them, by [`EgressDecision`], with their bytes, the bytes and
    /// total and longest wait (microseconds) of those that waited, the
    /// gaps between one stream's fragments that reached
    /// `egress_cap::LONG_WAIT` (2.5 s) and the streams failed at 5 s, both
    /// by [`WaitCause`], the
    /// largest unpaced debt in bytes, and the unpaced bytes forgiven
    /// (sent, not charged) at the debt limit.
    /// All zero unless `total-bandwidth-limit` is set.
    pub egress_immediate: u64,
    pub egress_waited: u64,
    pub egress_unpaced: u64,
    pub egress_bytes: u64,
    pub egress_bytes_waited: u64,
    pub egress_wait_us_sum: u64,
    pub egress_wait_us_max: u64,
    pub egress_long_waits_cap: u64,
    pub egress_long_waits_connection: u64,
    pub egress_long_waits_other: u64,
    pub egress_streams_abandoned_cap: u64,
    pub egress_streams_abandoned_connection: u64,
    pub egress_streams_abandoned_other: u64,
    pub egress_streams_refused_cap: u64,
    pub egress_streams_refused_connection: u64,
    pub egress_streams_refused_other: u64,
    pub egress_debt_hwm_bytes: u64,
    pub egress_debt_forgiven_bytes: u64,
    pub egress_retransmits_deferred: u64,
    pub egress_retransmits_uncapped: u64,
    pub egress_retransmits_uncapped_bytes: u64,
    pub egress_probes_skipped: u64,
    /// Connection identity decisions during the period, by
    /// [`ConnIdentity`] (the field suffix is its label). Counts only, no
    /// addresses or keys.
    pub conn_identity_set_dialed: u32,
    pub conn_identity_set_proven: u32,
    pub conn_identity_expected_inbound_bound: u32,
    pub conn_identity_expected_inbound_unbound: u32,
    pub conn_identity_set_connect_request: u32,
    pub conn_identity_same_connect_request: u32,
    pub conn_identity_changed_connect_request: u32,
    pub conn_identity_connect_request_known_addr: u32,
    pub conn_identity_set_connect_peer: u32,
    pub conn_identity_same_connect_peer: u32,
    pub conn_identity_changed_connect_peer: u32,
    pub conn_identity_changed_ring_promotion: u32,
    pub conn_identity_claim_held: u32,
    pub conn_identity_pending_claim_bound: u32,
    pub conn_identity_quiet_holder_replaced: u32,
    pub conn_identity_claim_held_long: u32,
    pub conn_identity_own_key: u32,
    pub conn_identity_duplicate_key: u32,
    pub conn_identity_teardown_key_elsewhere: u32,
    pub conn_identity_teardown_unidentified: u32,
    pub conn_identity_teardown_key_unmapped: u32,
    pub conn_identity_promotion_key_mismatch: u32,
    pub conn_identity_transport_key_set: u32,
    pub conn_identity_transport_key_same: u32,
    pub conn_identity_transport_key_refused: u32,
    pub conn_identity_transport_key_sent: u32,
    pub conn_identity_transport_key_undelivered: u32,
    /// Inbound concurrency per connection during the period; see the
    /// `inbound_concurrency_*` fields of [`TransportSnapshot`].
    pub inbound_concurrency_conns_sampled: u32,
    pub inbound_concurrency_conns_ge_8: u32,
    pub inbound_concurrency_conns_ge_16: u32,
    pub inbound_concurrency_conns_ge_32: u32,
    pub inbound_concurrency_conns_ge_64: u32,
    pub inbound_concurrency_conns_ge_128: u32,
    pub inbound_concurrency_conns_ge_256: u32,
    pub inbound_concurrency_max: u32,
}

impl SnapshotExtras {
    fn has_activity(&self) -> bool {
        // `inbound_queue_depth_hwm` alone is not activity: any delivered
        // packet sets it, and `packets_sent` already covers a live node.
        self.packets_sent != 0
            || self.packets_retransmitted != 0
            || self.bytes_retransmitted != 0
            || self.packets_abandoned != 0
            || self.rto_expiries != 0
            || self.tlp_probes != 0
            || self.standalone_ack_packets != 0
            || self.nat_fail_no_response != 0
            || self.nat_fail_undecryptable != 0
            || self.nat_fail_version_incompatible != 0
            || self.nat_fail_incomplete != 0
            || self.nat_fail_send_error != 0
            || self.nat_fail_other != 0
            || self.observed_addr_reports != 0
            || self.transfers_acked != 0
            || self.inbound_queue_drops != 0
            || self.gw_intro_bucket_drops != 0
            || self.gw_intro_demotion_denials != 0
            || self.gw_handshake_evictions != 0
            || self.gw_ramp_window_full_refusals != 0
            || self.gw_ramp_group_share_refusals != 0
            || self.gw_ramp_refusals_after_decrypt != 0
            || self.gw_intro_no_session_key != 0
            || self.upgrade_control_received != 0
            || self.upgrade_decline_suppressed != 0
            || self.handshake_unauthenticated_dropped != 0
            || self.quic_endpoint_down != 0
            || self.quic_adapter_panicked != 0
            || self.quic_breaker_trips != 0
            || self.quic_send_refused != 0
            || self.connect_native_offered_zero != 0
            || self.connect_native_offered_nonzero != 0
            || self.connect_native_decided_native != 0
            || self.connect_native_decided_udp != 0
            || self.connect_native_decision_without_offer != 0
            || self.connect_native_decision_native_unsupported != 0
            || self.connect_native_decision_over_cap != 0
            || self.connect_native_admission_refused != 0
            || self.connect_native_setup_declined != 0
            || self.connect_native_refused_decided_udp != 0
            || self.connect_native_admission_control_dropped != 0
            || self.connect_native_rescued_by_udp_joiner != 0
            || self.connect_native_rescued_by_udp_acceptor != 0
            || self.connect_native_fallback_connected_joiner != 0
            || self.connect_native_fallback_connected_acceptor != 0
            || self.connect_native_both_dials_connected_udp_first != 0
            || self.connect_native_both_dials_connected_native_first != 0
            || self.connect_native_survivor_swapped != 0
            || self.connect_native_survivor_udp_dropped != 0
            || self.connect_native_punch_allowance_used != 0
            || self.connect_native_punch_allowance_exhausted_peer != 0
            || self.connect_native_punch_allowance_exhausted_node != 0
            || self.connect_native_punch_refused_proven != 0
            || self.connect_native_punch_refused_unproven != 0
            || self.quic_close_sent_node_dropped_peer != 0
            || self.quic_close_sent_downgrade != 0
            || self.quic_close_sent_identity_mismatch != 0
            || self.quic_close_sent_send_abort_limit != 0
            || self.quic_close_sent_peer_not_acknowledging != 0
            || self.quic_close_sent_control_refused != 0
            || self.quic_close_sent_session_ended != 0
            || self.quic_close_sent_recycle_for_data != 0
            || self.quic_close_sent_over_budget != 0
            || self.quic_close_sent_version_incompatible != 0
            || self.quic_close_sent_hello_refused != 0
            || self.quic_close_received.iter().any(|n| *n != 0)
            || self.quic_upgrade.iter().any(|n| *n != 0)
            || self.quic_fallback.iter().any(|n| *n != 0)
            || self
                .quic_churned_fallback
                .iter()
                .any(|n| *n != 0)
            || self
                .quic_carried_fallback
                .iter()
                .any(|n| *n != 0)
            || self.quic_path_age_at_close.iter().any(|n| *n != 0)
            || self.connect_native_setup.iter().any(|n| *n != 0)
            || self.connect_native_setup_joiner.iter().any(|n| *n != 0)
            || self.connect_native_setup_acceptor.iter().any(|n| *n != 0)
            || self.connect_arm.iter().any(|n| *n != 0)
            || self.quic_gateway_admission.iter().any(|n| *n != 0)
            || self.connect_evaluator.iter().any(|n| *n != 0)
            || self.gateway_native_join.iter().any(|n| *n != 0)
            || self.gateway_native_join_failure.iter().any(|n| *n != 0)
            || self.gateway_native_join_time.iter().any(|n| *n != 0)
            || self.quic_establish_samples != 0
            || self.quic_paths_offered_or_dialing != 0
            || self.quic_paths_active != 0
            || self.quic_data.has_activity()
            || !self.nat_fail_samples.is_empty()
            || self.inbound_stream_refused_invalid_length != 0
            || self.inbound_stream_refused_connection_bytes != 0
            || self.inbound_stream_refused_connection_streams != 0
            || self.inbound_stream_closed_too_many_refusals != 0
            || self.inbound_stream_evicted_idle != 0
            || self.inbound_stream_evicted_age != 0
            || self.inbound_stream_stream_id_on_both_paths != 0
            || self.inbound_stream_complete_charge_past_age != 0
            || self.inbound_stream_evicted_below_rate != 0
            || self.nat_attempts_connect_joiner != 0
            || self.nat_attempts_connect_acceptor != 0
            || self.nat_attempts_gateway != 0
            || self.nat_attempts_ring_peer_no_transport != 0
            || self.nat_established_connect_joiner != 0
            || self.nat_established_connect_acceptor != 0
            || self.nat_established_gateway != 0
            || self.nat_established_ring_peer_no_transport != 0
            || self.stray_intro_after_deadline != 0
            || self.stray_intro_same_ip_other_port != 0
            || self.stray_intro_other != 0
            || self.stray_intro_failures_evicted != 0
            || self.dial_queue_wait_lt_100ms != 0
            || self.dial_queue_wait_lt_1s != 0
            || self.dial_queue_wait_lt_3s != 0
            || self.dial_queue_wait_ge_3s != 0
            || self.demux_legacy != 0
            || self.demux_quic != 0
            || self.demux_other != 0
            || self.quic_ingress_forwarded != 0
            || self.quic_ingress_not_allowed != 0
            || self.quic_ingress_queue_full != 0
            || self.quic_ingress_source_full != 0
            || self.quic_ingress_no_ingress != 0
            || self.quic_ingress_reserve_full != 0
            // The debt high-water mark alone is not activity: it is only set
            // by a charge, which also counts a packet.
            || self.egress_immediate != 0
            || self.egress_waited != 0
            || self.egress_unpaced != 0
            || self.egress_long_waits_cap != 0
            || self.egress_long_waits_connection != 0
            || self.egress_long_waits_other != 0
            || self.egress_streams_abandoned_cap != 0
            || self.egress_streams_abandoned_connection != 0
            || self.egress_streams_abandoned_other != 0
            || self.egress_streams_refused_cap != 0
            || self.egress_streams_refused_connection != 0
            || self.egress_streams_refused_other != 0
            || self.egress_debt_forgiven_bytes != 0
            || self.egress_retransmits_deferred != 0
            || self.egress_retransmits_uncapped != 0
            || self.egress_retransmits_uncapped_bytes != 0
            || self.egress_probes_skipped != 0
            || self.conn_identity_set_dialed != 0
            || self.conn_identity_set_proven != 0
            || self.conn_identity_expected_inbound_bound != 0
            || self.conn_identity_expected_inbound_unbound != 0
            || self.conn_identity_set_connect_request != 0
            || self.conn_identity_same_connect_request != 0
            || self.conn_identity_changed_connect_request != 0
            || self.conn_identity_connect_request_known_addr != 0
            || self.conn_identity_set_connect_peer != 0
            || self.conn_identity_same_connect_peer != 0
            || self.conn_identity_changed_connect_peer != 0
            || self.conn_identity_changed_ring_promotion != 0
            || self.conn_identity_claim_held != 0
            || self.conn_identity_pending_claim_bound != 0
            || self.conn_identity_quiet_holder_replaced != 0
            || self.conn_identity_claim_held_long != 0
            || self.conn_identity_own_key != 0
            || self.conn_identity_duplicate_key != 0
            || self.conn_identity_teardown_key_elsewhere != 0
            || self.conn_identity_teardown_unidentified != 0
            || self.conn_identity_teardown_key_unmapped != 0
            || self.conn_identity_promotion_key_mismatch != 0
            || self.conn_identity_transport_key_set != 0
            || self.conn_identity_transport_key_same != 0
            || self.conn_identity_transport_key_refused != 0
            || self.conn_identity_transport_key_sent != 0
            || self.conn_identity_transport_key_undelivered != 0
            // The thresholds and the maximum are set only with a sampled
            // connection in the same period (`record_inbound_concurrency`
            // updates them under one lock), so `conns_sampled` alone decides.
            || self.inbound_concurrency_conns_sampled != 0
    }
}

/// Channel capacity for transfer events.
/// Using a bounded channel to prevent memory issues if telemetry is slow.
const TRANSFER_EVENT_CHANNEL_CAPACITY: usize = 1000;

/// Global sender for transfer events.
/// This is set once during telemetry initialization.
static TRANSFER_EVENT_SENDER: LazyLock<parking_lot::RwLock<Option<mpsc::Sender<TransferEvent>>>> =
    LazyLock::new(|| parking_lot::RwLock::new(None));

/// Initialize the transfer event channel.
/// Returns a receiver that the TelemetryWorker should poll.
/// Should be called once during telemetry initialization. A second call
/// replaces the global sender, which closes the previous receiver: that
/// worker then stops receiving transfer events (it disables the arm rather
/// than spinning, #6792) and only the newest one gets them.
pub fn init_transfer_event_channel() -> mpsc::Receiver<TransferEvent> {
    let (tx, rx) = mpsc::channel(TRANSFER_EVENT_CHANNEL_CAPACITY);
    *TRANSFER_EVENT_SENDER.write() = Some(tx);
    rx
}

/// Emit a transfer started event.
///
/// The central OTLP collector drops `transfer_started` unconditionally
/// (`filter/drop_transfer_started`, ~9.5% of raw telemetry volume) because
/// `transfer_completed` and `transfer_failed` already carry the outcome, byte
/// count, and duration. In production builds this is a no-op so `Started`
/// events do not serialize timestamps or contend for `TRANSFER_EVENT_SENDER`
/// against `Completed`/`Failed` during collector flushes. In `#[cfg(test)]`
/// builds the per-thread test log still records the event for transport tests.
pub fn emit_transfer_started(
    stream_id: u64,
    peer_addr: SocketAddr,
    expected_bytes: u64,
    direction: TransferDirection,
    transport: TransferTransport,
) {
    #[cfg(test)]
    note_transfer_event(stream_id, "transfer_started", transport);
    let _ = (stream_id, peer_addr, expected_bytes, direction, transport);
}

// Test-only: the transfer events emitted on this thread, as (stream id, event,
// transport), so a test finds its own: events are recorded per thread and
// transfers run on the test's thread (a current-thread runtime), so another
// test's events never land here. Kept apart from the QUIC event log, which every
// transfer would otherwise crowd.
#[cfg(test)]
thread_local! {
    static TRANSFER_TEST_LOG: std::cell::RefCell<Vec<(u64, &'static str, TransferTransport)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Test-only: the path figures a completed transfer reported.
#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CompletedFigures {
    pub(crate) final_cwnd_bytes: Option<u32>,
    pub(crate) final_srtt_ms: Option<u32>,
    pub(crate) min_rtt_ms: Option<u32>,
    pub(crate) lost_packets: Option<u64>,
    pub(crate) sent_packets: Option<u64>,
    pub(crate) quic: Option<Box<crate::tracing::QuicTransferDetail>>,
    pub(crate) direction: TransferDirection,
}

#[cfg(test)]
thread_local! {
    static COMPLETED_TEST_LOG: std::cell::RefCell<Vec<(u64, CompletedFigures)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Test-only: the figures of `stream_id`'s completed transfer events emitted
/// on this thread, in order.
#[cfg(test)]
pub(crate) fn completed_figures_of(stream_id: u64) -> Vec<CompletedFigures> {
    COMPLETED_TEST_LOG.with(|log| {
        log.borrow()
            .iter()
            .filter(|(id, _)| *id == stream_id)
            .map(|(_, figures)| figures.clone())
            .collect()
    })
}

#[cfg(test)]
fn note_transfer_event(stream_id: u64, event: &'static str, transport: TransferTransport) {
    TRANSFER_TEST_LOG.with(|log| log.borrow_mut().push((stream_id, event, transport)));
}

/// Test-only: the transfer events of `stream_id` emitted on this thread, in
/// order.
#[cfg(test)]
pub(crate) fn transfer_events_of(stream_id: u64) -> Vec<(&'static str, TransferTransport)> {
    TRANSFER_TEST_LOG.with(|log| {
        log.borrow()
            .iter()
            .filter(|(id, _, _)| *id == stream_id)
            .map(|(_, event, transport)| (*event, *transport))
            .collect()
    })
}

/// Emit a transfer completed event.
/// Returns immediately if telemetry is not enabled (sender not initialized).
#[allow(clippy::too_many_arguments)]
pub fn emit_transfer_completed(
    stream_id: u64,
    peer_addr: SocketAddr,
    bytes_transferred: u64,
    elapsed_ms: u64,
    avg_throughput_bps: u64,
    peak_cwnd_bytes: Option<u32>,
    final_cwnd_bytes: Option<u32>,
    slowdowns_triggered: Option<u32>,
    final_srtt_ms: Option<u32>,
    final_ssthresh_bytes: Option<u32>,
    min_ssthresh_floor_bytes: Option<u32>,
    total_timeouts: Option<u32>,
    min_rtt_ms: Option<u32>,
    peak_flightsize_bytes: Option<u32>,
    lost_packets: Option<u64>,
    sent_packets: Option<u64>,
    quic: Option<Box<crate::tracing::QuicTransferDetail>>,
    direction: TransferDirection,
    transport: TransferTransport,
) {
    #[cfg(test)]
    note_transfer_event(stream_id, "transfer_completed", transport);
    #[cfg(test)]
    COMPLETED_TEST_LOG.with(|log| {
        log.borrow_mut().push((
            stream_id,
            CompletedFigures {
                final_cwnd_bytes,
                final_srtt_ms,
                min_rtt_ms,
                lost_packets,
                sent_packets,
                quic: quic.clone(),
                direction,
            },
        ))
    });
    let sender_guard = TRANSFER_EVENT_SENDER.read();
    if let Some(sender) = sender_guard.as_ref() {
        let event = TransferEvent::Completed {
            stream_id,
            peer_addr,
            bytes_transferred,
            elapsed_ms,
            avg_throughput_bps,
            peak_cwnd_bytes,
            final_cwnd_bytes,
            slowdowns_triggered,
            final_srtt_ms,
            final_ssthresh_bytes,
            min_ssthresh_floor_bytes,
            total_timeouts,
            min_rtt_ms,
            peak_flightsize_bytes,
            lost_packets,
            sent_packets,
            quic,
            direction,
            transport,
            timestamp: crate::tracing::telemetry::current_timestamp_ms(),
        };
        // Fire-and-forget: try_send avoids blocking the transport layer; channel full means telemetry drops
        #[allow(clippy::let_underscore_must_use)]
        let _ = sender.try_send(event);
    }
}

/// Emit a transfer failed event.
/// Returns immediately if telemetry is not enabled (sender not initialized).
pub fn emit_transfer_failed(
    stream_id: u64,
    peer_addr: SocketAddr,
    bytes_transferred: u64,
    reason: String,
    elapsed_ms: u64,
    direction: TransferDirection,
    transport: TransferTransport,
) {
    emit_transfer_failed_with_detail(
        stream_id,
        peer_addr,
        bytes_transferred,
        reason,
        elapsed_ms,
        direction,
        transport,
        None,
        None,
        false,
        None,
    );
}

/// Test-only: what a failed transfer reported.
#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FailedReport {
    pub(crate) bytes_transferred: u64,
    pub(crate) reason: String,
    pub(crate) lost_packets: Option<u64>,
    pub(crate) sent_packets: Option<u64>,
    pub(crate) fell_back_to_udp: bool,
    pub(crate) quic: Option<Box<crate::tracing::QuicTransferDetail>>,
    pub(crate) direction: TransferDirection,
}

#[cfg(test)]
thread_local! {
    static FAILED_TEST_LOG: std::cell::RefCell<Vec<(u64, FailedReport)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Test-only: the failed transfer events of `stream_id` emitted on this
/// thread, in order.
#[cfg(test)]
pub(crate) fn failed_reports_of(stream_id: u64) -> Vec<FailedReport> {
    FAILED_TEST_LOG.with(|log| {
        log.borrow()
            .iter()
            .filter(|(id, _)| *id == stream_id)
            .map(|(_, report)| report.clone())
            .collect()
    })
}

/// [`emit_transfer_failed`] for a QUIC transfer: a send's packets lost and
/// sent over the transfer, and the detail of one at or above
/// `QuicTransferDetail::MIN_BYTES` (`quic`).
#[allow(clippy::too_many_arguments)]
pub fn emit_transfer_failed_with_detail(
    stream_id: u64,
    peer_addr: SocketAddr,
    bytes_transferred: u64,
    reason: String,
    elapsed_ms: u64,
    direction: TransferDirection,
    transport: TransferTransport,
    lost_packets: Option<u64>,
    sent_packets: Option<u64>,
    fell_back_to_udp: bool,
    quic: Option<Box<crate::tracing::QuicTransferDetail>>,
) {
    #[cfg(test)]
    note_transfer_event(stream_id, "transfer_failed", transport);
    #[cfg(test)]
    FAILED_TEST_LOG.with(|log| {
        log.borrow_mut().push((
            stream_id,
            FailedReport {
                bytes_transferred,
                reason: reason.clone(),
                lost_packets,
                sent_packets,
                fell_back_to_udp,
                quic: quic.clone(),
                direction,
            },
        ))
    });
    let sender_guard = TRANSFER_EVENT_SENDER.read();
    if let Some(sender) = sender_guard.as_ref() {
        let event = TransferEvent::Failed {
            stream_id,
            peer_addr,
            bytes_transferred,
            reason,
            elapsed_ms,
            direction,
            transport,
            lost_packets,
            sent_packets,
            fell_back_to_udp,
            quic,
            timestamp: crate::tracing::telemetry::current_timestamp_ms(),
        };
        // Fire-and-forget: try_send avoids blocking the transport layer; channel full means telemetry drops
        #[allow(clippy::let_underscore_must_use)]
        let _ = sender.try_send(event);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// A remote for unit tests that record per-remote counters.
    const TEST_REMOTE: SocketAddr = SocketAddr::V4(std::net::SocketAddrV4::new(
        std::net::Ipv4Addr::new(192, 0, 2, 99),
        9,
    ));

    /// `cumulative_inbound_stream_outcomes` indexes its counters by
    /// `outcome as usize`, which is only sound while `ALL` lists the
    /// outcomes in declaration order, and labels are distinct.
    #[test]
    fn inbound_stream_outcomes_are_listed_in_declaration_order() {
        for (i, outcome) in InboundStreamOutcome::ALL.iter().enumerate() {
            assert_eq!(*outcome as usize, i, "{outcome:?}");
        }
        let mut labels: Vec<_> = InboundStreamOutcome::ALL
            .iter()
            .map(|o| o.label())
            .collect();
        labels.sort_unstable();
        labels.dedup();
        assert_eq!(labels.len(), InboundStreamOutcome::COUNT);
    }

    #[test]
    fn test_empty_snapshot_returns_none() {
        let metrics = TransportMetrics::new();
        assert!(metrics.take_snapshot().is_none());
    }

    #[test]
    fn test_snapshot_after_transfer() {
        let metrics = TransportMetrics::new();

        let stats = crate::transport::TransferStats {
            stream_id: 1,
            remote_addr: "127.0.0.1:8080".parse().unwrap(),
            bytes_transferred: 1024,
            elapsed: Duration::from_millis(100),
            peak_cwnd_bytes: Some(50000),
            final_cwnd_bytes: Some(40000),
            slowdowns_triggered: 1,
            base_delay: Duration::from_millis(10),
            final_ssthresh_bytes: 100000,
            min_ssthresh_floor_bytes: 5696,
            total_timeouts: 0,
            final_flightsize: 0,
            configured_rate: 0,
        };

        metrics.record_transfer_completed(&stats);

        let snapshot = metrics.take_snapshot().expect("should have snapshot");
        assert_eq!(snapshot.transfers_completed, 1);
        assert_eq!(snapshot.bytes_sent, 1024);
        assert_eq!(snapshot.peak_cwnd_bytes, 50000);
        assert_eq!(snapshot.slowdowns_triggered, 1);
    }

    /// Regression test for #4000: a quiet connection that records RTT samples
    /// from the ping/pong keep-alive cycle but completes no transfers must
    /// still produce a telemetry snapshot. Without counting RTT samples as
    /// activity, `take_snapshot` would early-return `None` and reset the RTT
    /// counters, silently discarding exactly the quiet-connection RTT data the
    /// keep-alive sampling path is meant to surface.
    #[test]
    fn test_snapshot_emitted_for_rtt_only_activity() {
        let metrics = TransportMetrics::new();

        // No transfers — only a keep-alive RTT sample, as a quiet connection
        // would produce.
        metrics.record_rtt_sample(42_000);

        let snapshot = metrics
            .take_snapshot()
            .expect("RTT-only activity must still produce a snapshot");
        assert_eq!(snapshot.transfers_completed, 0);
        assert_eq!(snapshot.transfers_failed, 0);
        assert_eq!(snapshot.avg_rtt_us, 42_000);
        assert_eq!(snapshot.min_rtt_us, 42_000);
        assert_eq!(snapshot.max_rtt_us, 42_000);

        // Counters reset: a subsequent snapshot with no new activity is None.
        assert!(metrics.take_snapshot().is_none());
    }

    /// NAT hole-punch counters are period accumulators that also count as
    /// snapshot activity: a period whose only event is a NAT traversal (e.g. a
    /// failed hole-punch on a bootstrapping node with no transfers and no RTT
    /// keep-alive samples) must still emit a snapshot, otherwise the NAT
    /// visibility counters would be silently dropped by the no-activity gate.
    #[test]
    fn test_snapshot_emitted_for_nat_only_activity() {
        let metrics = TransportMetrics::new();

        metrics.record_nat_traversal_attempt(TEST_REMOTE, NatAttemptOrigin::Gateway);
        metrics.record_nat_traversal_established(TEST_REMOTE, NatAttemptOrigin::Gateway);
        metrics.record_nat_traversal_failed_error();
        metrics.record_nat_traversal_failed_version();

        let snapshot = metrics
            .take_snapshot()
            .expect("NAT-only activity must still produce a snapshot");
        assert_eq!(snapshot.transfers_completed, 0);
        assert_eq!(snapshot.transfers_failed, 0);
        assert_eq!(snapshot.nat_traversal_attempts, 1);
        assert_eq!(snapshot.nat_traversal_established, 1);
        assert_eq!(snapshot.nat_traversal_failed_error, 1);
        assert_eq!(snapshot.nat_traversal_failed_version, 1);

        // Counters reset after the snapshot: a subsequent snapshot with no new
        // activity is None.
        assert!(metrics.take_snapshot().is_none());
    }

    /// Failed transfers count as snapshot activity in their own right: a period
    /// whose ONLY activity is failures (a sick node whose every transfer dies,
    /// with no completions and no RTT keep-alive samples) must still emit a
    /// snapshot, otherwise `take_snapshot` returns `None`, the telemetry worker
    /// uploads nothing, and the fail counter reads a permanent 0 — exactly the
    /// #4827 symptom this fix exists to surface.
    ///
    /// The `&& transfers_failed == 0` conjunct in the no-activity gate was DEAD
    /// until #4827 gave the counter a writer, so this is its first coverage.
    /// Sibling pins: `test_snapshot_emitted_for_rtt_only_activity` (#4000) and
    /// `test_snapshot_emitted_for_nat_only_activity`.
    ///
    /// Also the only coverage that a failure reaches `take_snapshot` at all —
    /// the value telemetry actually uploads, distinct from the `read_snapshot`
    /// the `peer_connection` wiring tests read.
    #[test]
    fn test_snapshot_emitted_for_failed_transfers_only() {
        let metrics = TransportMetrics::new();

        // No completions, no RTT samples, no NAT activity — only failures.
        metrics.record_transfer_failed();
        metrics.record_transfer_failed();
        metrics.record_transfer_failed();

        let snapshot = metrics
            .take_snapshot()
            .expect("failure-only activity must still produce a snapshot");
        assert_eq!(snapshot.transfers_failed, 3);
        assert_eq!(snapshot.transfers_completed, 0);
        // No completion means no measured duration: the average is the sentinel
        // 0, not a real timing. `cards.rs` must not render it as one.
        assert_eq!(snapshot.avg_transfer_time_ms, 0);

        // Counters reset after the snapshot: a subsequent snapshot with no new
        // activity is None. Without the reset a single failure would re-emit a
        // stale snapshot every period forever.
        assert!(metrics.take_snapshot().is_none());
    }

    /// `read_snapshot` (non-resetting dashboard read) reflects the NAT counters
    /// without consuming them, so a following `take_snapshot` still sees them.
    #[test]
    fn read_snapshot_reflects_nat_counters() {
        let metrics = TransportMetrics::new();
        metrics.record_nat_traversal_attempt(TEST_REMOTE, NatAttemptOrigin::Gateway);
        metrics.record_nat_traversal_attempt(TEST_REMOTE, NatAttemptOrigin::Gateway);
        metrics.record_nat_traversal_failed_version();

        let snap = metrics.read_snapshot();
        assert_eq!(snap.nat_traversal_attempts, 2);
        assert_eq!(snap.nat_traversal_failed_version, 1);
        assert_eq!(snap.nat_traversal_established, 0);
        assert_eq!(snap.nat_traversal_failed_error, 0);

        // read_snapshot must NOT reset — take_snapshot still sees the counts.
        let taken = metrics
            .take_snapshot()
            .expect("counts still present after a non-resetting read");
        assert_eq!(taken.nat_traversal_attempts, 2);
    }

    #[test]
    fn test_snapshot_resets_counters() {
        let metrics = TransportMetrics::new();

        let stats = crate::transport::TransferStats {
            stream_id: 1,
            remote_addr: "127.0.0.1:8080".parse().unwrap(),
            bytes_transferred: 1024,
            elapsed: Duration::from_millis(100),
            peak_cwnd_bytes: Some(50000),
            final_cwnd_bytes: Some(40000),
            slowdowns_triggered: 1,
            base_delay: Duration::from_millis(10),
            final_ssthresh_bytes: 100000,
            min_ssthresh_floor_bytes: 5696,
            total_timeouts: 0,
            final_flightsize: 0,
            configured_rate: 0,
        };

        metrics.record_transfer_completed(&stats);
        let _ = metrics.take_snapshot();

        // Second snapshot should be None (no new activity)
        assert!(metrics.take_snapshot().is_none());
    }

    #[test]
    fn test_multiple_transfers_aggregate() {
        let metrics = TransportMetrics::new();

        for i in 0..5 {
            let stats = crate::transport::TransferStats {
                stream_id: i,
                remote_addr: "127.0.0.1:8080".parse().unwrap(),
                bytes_transferred: 1000,
                elapsed: Duration::from_millis(100),
                peak_cwnd_bytes: Some(40000 + (i as u32 * 1000)),
                final_cwnd_bytes: Some(35000),
                slowdowns_triggered: 1,
                base_delay: Duration::from_millis(10),
                final_ssthresh_bytes: 100000,
                min_ssthresh_floor_bytes: 5696,
                total_timeouts: 0,
                final_flightsize: 0,
                configured_rate: 0,
            };
            metrics.record_transfer_completed(&stats);
        }

        let snapshot = metrics.take_snapshot().expect("should have snapshot");
        assert_eq!(snapshot.transfers_completed, 5);
        assert_eq!(snapshot.bytes_sent, 5000);
        assert_eq!(snapshot.peak_cwnd_bytes, 44000); // Max of all peaks
        assert_eq!(snapshot.slowdowns_triggered, 5);
    }

    #[test]
    fn test_inbound_completed_updates_only_snapshot_bytes() {
        // record_inbound_completed must NOT touch the cumulative or per-peer
        // wire-byte counters — those are owned by record_packet_received and
        // updated at the socket layer. This test pins that contract so the
        // double-counting bug (counted both at socket layer and at stream
        // completion) cannot regress.
        let metrics = TransportMetrics::new();

        metrics.record_inbound_completed(2048);
        metrics.record_inbound_completed(1024);

        assert_eq!(
            metrics.cumulative_bytes_received(),
            0,
            "cumulative is wire-byte only; stream completion must not touch it"
        );
        assert!(
            metrics.per_peer_snapshot().is_empty(),
            "per-peer is wire-byte only; stream completion must not touch it"
        );

        // The snapshot bytes_received field still aggregates transfer payloads
        // alongside transfers_completed for telemetry.
        let stats = crate::transport::TransferStats {
            stream_id: 1,
            remote_addr: "10.0.0.1:5000".parse().unwrap(),
            bytes_transferred: 100,
            elapsed: Duration::from_millis(10),
            peak_cwnd_bytes: Some(1000),
            final_cwnd_bytes: Some(1000),
            slowdowns_triggered: 0,
            base_delay: Duration::from_millis(5),
            final_ssthresh_bytes: 100000,
            min_ssthresh_floor_bytes: 5696,
            total_timeouts: 0,
            final_flightsize: 0,
            configured_rate: 0,
        };
        metrics.record_transfer_completed(&stats);
        let snapshot = metrics.take_snapshot().unwrap();
        assert_eq!(snapshot.bytes_received, 3072);
    }

    /// The cumulative outcome counters must survive `take_snapshot`.
    ///
    /// They exist only to be read as OTel observable COUNTERS, which must be
    /// monotonic. Their period twins are `swap`ped to zero here for the legacy
    /// telemetry worker, so observing those instead would make every metric
    /// sawtooth the moment `telemetry-enabled` is also on — silently, and only
    /// on nodes running both pipelines.
    #[test]
    fn cumulative_outcome_counters_survive_a_snapshot_reset() {
        let metrics = TransportMetrics::new();
        metrics.record_transfer_failed();
        metrics.record_nat_traversal_attempt(TEST_REMOTE, NatAttemptOrigin::Gateway);
        metrics.record_nat_traversal_established(TEST_REMOTE, NatAttemptOrigin::Gateway);
        metrics.record_nat_traversal_failed_error();
        metrics.record_nat_traversal_failed_version();

        assert_eq!(metrics.cumulative_transfers(), (0, 1));
        assert_eq!(metrics.cumulative_nat_traversal(), (1, 1, 1, 1));

        let snapshot = metrics.take_snapshot().expect("activity was recorded");
        assert_eq!(snapshot.transfers_failed, 1, "period counter was consumed");

        assert_eq!(
            metrics.cumulative_transfers(),
            (0, 1),
            "a snapshot must not reset the cumulative counters"
        );
        assert_eq!(metrics.cumulative_nat_traversal(), (1, 1, 1, 1));

        // ...and they keep climbing across the reset boundary.
        metrics.record_transfer_failed();
        metrics.record_nat_traversal_attempt(TEST_REMOTE, NatAttemptOrigin::Gateway);
        assert_eq!(metrics.cumulative_transfers(), (0, 2));
        assert_eq!(metrics.cumulative_nat_traversal(), (2, 1, 1, 1));
    }

    #[test]
    fn test_packet_sent_updates_cumulative_and_per_peer() {
        let metrics = TransportMetrics::new();
        let addr: std::net::SocketAddr = "10.0.0.1:5000".parse().unwrap();

        // Simulate small control packets that never trigger streaming —
        // historically these were invisible to the dashboard. After the fix
        // they must show up.
        metrics.record_packet_sent(addr, 64);
        metrics.record_packet_sent(addr, 200);

        assert_eq!(metrics.cumulative_bytes_sent(), 264);

        let peers = metrics.per_peer_snapshot();
        let peer = peers.iter().find(|(a, _, _)| *a == addr).expect("tracked");
        assert_eq!(peer.1, 264, "per-peer sent must reflect packet bytes");
        assert_eq!(peer.2, 0);
    }

    #[test]
    fn test_packet_received_updates_cumulative_and_per_peer() {
        let metrics = TransportMetrics::new();
        let addr: std::net::SocketAddr = "10.0.0.1:5000".parse().unwrap();

        metrics.record_packet_received(addr, 128);
        metrics.record_packet_received(addr, 256);

        assert_eq!(metrics.cumulative_bytes_received(), 384);

        let peers = metrics.per_peer_snapshot();
        let peer = peers.iter().find(|(a, _, _)| *a == addr).expect("tracked");
        assert_eq!(peer.1, 0);
        assert_eq!(peer.2, 384);
    }

    #[test]
    fn test_packet_metrics_survive_snapshot_reset() {
        let metrics = TransportMetrics::new();
        let addr: std::net::SocketAddr = "10.0.0.1:5000".parse().unwrap();

        metrics.record_packet_sent(addr, 500);
        metrics.record_packet_received(addr, 700);

        // Force a snapshot via a transfer completion.
        let stats = crate::transport::TransferStats {
            stream_id: 1,
            remote_addr: addr,
            bytes_transferred: 100,
            elapsed: Duration::from_millis(10),
            peak_cwnd_bytes: Some(1000),
            final_cwnd_bytes: Some(1000),
            slowdowns_triggered: 0,
            base_delay: Duration::from_millis(5),
            final_ssthresh_bytes: 100000,
            min_ssthresh_floor_bytes: 5696,
            total_timeouts: 0,
            final_flightsize: 0,
            configured_rate: 0,
        };
        metrics.record_transfer_completed(&stats);
        let _ = metrics.take_snapshot();

        // Cumulative + per-peer wire bytes survive the snapshot reset.
        assert_eq!(metrics.cumulative_bytes_sent(), 500);
        assert_eq!(metrics.cumulative_bytes_received(), 700);
        let peers = metrics.per_peer_snapshot();
        let peer = peers.iter().find(|(a, _, _)| *a == addr).expect("tracked");
        assert_eq!(peer.1, 500);
        assert_eq!(peer.2, 700);
    }

    #[test]
    fn test_per_peer_capacity_bound() {
        let metrics = TransportMetrics::new();

        // Fill to capacity
        for i in 0..MAX_TRACKED_PEERS {
            let addr: std::net::SocketAddr = format!("10.0.{}.{}:{}", i / 256, i % 256, 5000 + i)
                .parse()
                .unwrap();
            metrics.record_packet_received(addr, 100);
        }

        assert_eq!(metrics.per_peer_snapshot().len(), MAX_TRACKED_PEERS);

        // Beyond capacity: cumulative still counts AND the new peer is now
        // tracked because LRU evicts the oldest entries: that's the #3999
        // behavior change. Pre-fix the new peer would have been silently
        // dropped from the per-peer view.
        let extra: std::net::SocketAddr = "192.168.1.1:9999".parse().unwrap();
        metrics.record_packet_received(extra, 500);

        assert_eq!(
            metrics.per_peer_snapshot().len(),
            MAX_TRACKED_PEERS - PEER_EVICTION_BATCH + 1
        );
        assert!(
            metrics
                .per_peer_snapshot()
                .iter()
                .any(|(a, _, _)| *a == extra),
            "new peer must be tracked after LRU evicts the oldest entries"
        );

        let total: u64 = (MAX_TRACKED_PEERS as u64 * 100) + 500;
        assert_eq!(metrics.cumulative_bytes_received(), total);
    }

    /// A gateway with more than 256 active peers kept evicting active peers
    /// from the 256-entry table, so their byte counts restarted from zero.
    #[test]
    fn test_per_peer_counts_are_kept_for_a_gateway_with_over_256_active_peers() {
        let metrics = TransportMetrics::new();
        let peers: Vec<std::net::SocketAddr> = (0..1000)
            .map(|i| std::net::SocketAddr::from(([10, 1, (i / 256) as u8, (i % 256) as u8], 5000)))
            .collect();
        for _ in 0..3 {
            for addr in &peers {
                metrics.record_packet_received(*addr, 100);
            }
        }
        for addr in &peers {
            assert_eq!(metrics.peer_bytes(*addr), Some((0, 300)), "{addr}");
        }
    }

    /// Overflowing the table evicts exactly the oldest batch, and the inserts
    /// that fill the freed room evict nothing.
    #[test]
    fn test_per_peer_overflow_evicts_one_batch_then_has_room() {
        let metrics = TransportMetrics::new();
        let addr = |i: usize| {
            std::net::SocketAddr::from(([10, 1, (i / 256) as u8, (i % 256) as u8], 5000))
        };
        for i in 0..MAX_TRACKED_PEERS {
            metrics.record_packet_received(addr(i), 1);
        }
        assert_eq!(metrics.per_peer_eviction_passes.load(Ordering::Relaxed), 0);
        // The first newcomer evicts a batch; the rest only refill the table.
        for i in 0..PEER_EVICTION_BATCH {
            metrics.record_packet_received(addr(MAX_TRACKED_PEERS + i), 1);
            assert_eq!(
                metrics.per_peer_snapshot().len(),
                MAX_TRACKED_PEERS - PEER_EVICTION_BATCH + 1 + i
            );
        }
        assert_eq!(metrics.per_peer_eviction_passes.load(Ordering::Relaxed), 1);
        for i in 0..MAX_TRACKED_PEERS + PEER_EVICTION_BATCH {
            assert_eq!(
                metrics.peer_bytes(addr(i)).is_some(),
                i >= PEER_EVICTION_BATCH,
                "peer {i}"
            );
        }
    }

    /// Newcomers that find the table full at the same moment evict one batch
    /// between them, not one batch each.
    #[test]
    fn test_per_peer_concurrent_overflow_evicts_one_batch() {
        const THREADS: usize = 8;
        const ROUNDS: usize = 20;
        let addr = |i: usize| {
            std::net::SocketAddr::from(([10, 1, (i / 256) as u8, (i % 256) as u8], 5000))
        };
        let metrics = TransportMetrics::new();
        let mut next = 0;
        for round in 1..=ROUNDS {
            while metrics.per_peer_stats.len() < MAX_TRACKED_PEERS {
                metrics.record_packet_received(addr(next), 1);
                next += 1;
            }
            let barrier = std::sync::Barrier::new(THREADS);
            std::thread::scope(|scope| {
                for i in next..next + THREADS {
                    let (metrics, barrier) = (&metrics, &barrier);
                    scope.spawn(move || {
                        barrier.wait();
                        metrics.record_packet_received(addr(i), 1);
                    });
                }
            });
            next += THREADS;
            assert_eq!(
                metrics.per_peer_stats.len(),
                MAX_TRACKED_PEERS - PEER_EVICTION_BATCH + THREADS,
                "round {round}"
            );
            assert_eq!(
                metrics.per_peer_eviction_passes.load(Ordering::Relaxed),
                round as u64
            );
        }
    }

    /// Entries past the cap, which concurrent inserts can leave, go with the
    /// next batch.
    #[test]
    fn test_per_peer_overflow_drains_an_overshoot() {
        let metrics = TransportMetrics::new();
        for i in 0..MAX_TRACKED_PEERS + 10 {
            let addr =
                std::net::SocketAddr::from(([10, 1, (i / 256) as u8, (i % 256) as u8], 5000));
            metrics.per_peer_stats.entry(addr).or_default();
        }
        metrics.record_packet_received("192.168.1.1:9999".parse().unwrap(), 1);
        assert_eq!(
            metrics.per_peer_stats.len(),
            MAX_TRACKED_PEERS - PEER_EVICTION_BATCH + 1
        );
    }

    #[test]
    fn test_per_peer_lru_evicts_oldest() {
        // Fill the table, then record activity on the second-oldest entry to
        // refresh its tick. The first-inserted entry must be the one evicted
        // when a brand-new peer is recorded. This pins the LRU ordering
        // (least-recently-updated, not least-recently-inserted).
        let metrics = TransportMetrics::new();

        let oldest: std::net::SocketAddr = "10.0.0.1:1000".parse().unwrap();
        metrics.record_packet_received(oldest, 1);

        let next_oldest: std::net::SocketAddr = "10.0.0.2:1000".parse().unwrap();
        metrics.record_packet_received(next_oldest, 1);

        // Fill the rest of the table.
        for i in 2..MAX_TRACKED_PEERS {
            let addr: std::net::SocketAddr = format!("10.0.{}.{}:{}", i / 256, i % 256, 5000 + i)
                .parse()
                .unwrap();
            metrics.record_packet_received(addr, 1);
        }
        assert_eq!(metrics.per_peer_snapshot().len(), MAX_TRACKED_PEERS);

        // Refresh `next_oldest` so it is no longer the LRU candidate.
        metrics.record_packet_received(next_oldest, 1);

        // Insert a new peer. LRU eviction should remove `oldest`.
        let newcomer: std::net::SocketAddr = "192.168.7.7:9999".parse().unwrap();
        metrics.record_packet_received(newcomer, 1);

        let peers = metrics.per_peer_snapshot();
        assert_eq!(peers.len(), MAX_TRACKED_PEERS - PEER_EVICTION_BATCH + 1);
        assert!(
            peers.iter().all(|(a, _, _)| *a != oldest),
            "the least-recently-updated entry must be evicted"
        );
        assert!(
            peers.iter().any(|(a, _, _)| *a == next_oldest),
            "the recently-refreshed entry must survive eviction"
        );
        assert!(
            peers.iter().any(|(a, _, _)| *a == newcomer),
            "the new entry must be tracked after eviction"
        );
    }

    #[test]
    fn test_remove_peer_frees_slot() {
        // Disconnecting a peer must immediately free its per-peer slot so
        // the bounded table doesn't accumulate stale entries on long-running
        // gateways.
        let metrics = TransportMetrics::new();

        let addr: std::net::SocketAddr = "10.0.0.5:5000".parse().unwrap();
        metrics.record_packet_received(addr, 100);
        assert_eq!(metrics.per_peer_snapshot().len(), 1);

        metrics.remove_peer(addr);
        assert!(
            metrics.per_peer_snapshot().is_empty(),
            "remove_peer must drop the entry"
        );

        // Cumulative counters are wire-byte history and intentionally do
        // NOT roll back when a peer entry is removed.
        assert_eq!(metrics.cumulative_bytes_received(), 100);
    }

    #[test]
    fn test_remove_peer_is_idempotent() {
        // Removing a non-existent peer is a no-op (e.g. when
        // record_peer_disconnected fires for a peer whose stats slot was
        // already evicted by LRU).
        let metrics = TransportMetrics::new();
        let addr: std::net::SocketAddr = "10.0.0.99:9999".parse().unwrap();
        metrics.remove_peer(addr); // must not panic / corrupt state
        assert!(metrics.per_peer_snapshot().is_empty());

        metrics.record_packet_received(addr, 50);
        assert_eq!(metrics.per_peer_snapshot().len(), 1);
        metrics.remove_peer(addr);
        metrics.remove_peer(addr); // second remove must be a no-op
        assert!(metrics.per_peer_snapshot().is_empty());
    }

    #[test]
    fn test_peer_session_teardown_fences_late_updates_and_reconnect_starts_fresh() {
        let metrics = TransportMetrics::new();
        let addr: std::net::SocketAddr = "10.0.0.15:5015".parse().unwrap();
        let mapped: std::net::SocketAddr = "[::ffff:10.0.0.15]:5015".parse().unwrap();

        // Session 1 starts and exchanges traffic in both directions (UDP + QUIC).
        metrics.begin_peer_session(addr);
        metrics.record_packet_sent(addr, 100);
        metrics.record_packet_received(addr, 200);
        metrics.record_quic_received(Some(addr), 50);
        assert_eq!(metrics.peer_bytes(addr), Some((100, 250)));
        assert_eq!(metrics.peer_bytes(mapped), Some((100, 250)));

        // Teardown removes the per-peer entry immediately while preserving cumulative totals.
        metrics.end_peer_session(addr);
        assert_eq!(metrics.peer_bytes(addr), None);
        assert!(metrics.per_peer_snapshot().is_empty());
        assert_eq!(metrics.cumulative_bytes_sent(), 100);
        assert_eq!(metrics.cumulative_bytes_received(), 250);

        // Late in-flight updates after teardown (e.g. QUIC CONNECTION_CLOSE or
        // racing PathReport tick) still update cumulative counters, but MUST NOT
        // recreate the per-peer entry.
        metrics.record_packet_sent(addr, 42);
        metrics.record_packet_sent(mapped, 18);
        metrics.record_packet_received(addr, 30);
        metrics.record_quic_received(Some(addr), 20);
        assert_eq!(metrics.peer_bytes(addr), None);
        assert!(metrics.per_peer_snapshot().is_empty());
        assert_eq!(metrics.cumulative_bytes_sent(), 160);
        assert_eq!(metrics.cumulative_bytes_received(), 300);

        // Reconnect unfences the address and starts fresh with only new bytes.
        metrics.begin_peer_session(addr);
        assert_eq!(metrics.peer_bytes(addr), None);
        metrics.record_packet_sent(addr, 64);
        metrics.record_quic_received(Some(addr), 128);
        assert_eq!(metrics.peer_bytes(addr), Some((64, 128)));

        // Overlapping handles (e.g. ConnectionEntry + PeerConnection, or
        // held_native / QUIC upgrade): ending one handle must not remove or
        // fence the peer while another handle remains active.
        metrics.begin_peer_session(addr);
        metrics.end_peer_session(addr);
        assert_eq!(metrics.peer_bytes(addr), Some((64, 128)));
        metrics.record_packet_sent(addr, 16);
        assert_eq!(metrics.peer_bytes(addr), Some((80, 128)));

        // Ending the last handle removes and fences again.
        metrics.end_peer_session(addr);
        assert_eq!(metrics.peer_bytes(addr), None);
        metrics.record_packet_sent(addr, 10);
        assert_eq!(metrics.peer_bytes(addr), None);

        // Unmatched end_peer_session for an untracked peer must be a no-op and
        // must not fence that peer.
        let untracked: std::net::SocketAddr = "10.0.0.16:5016".parse().unwrap();
        metrics.end_peer_session(untracked);
        metrics.record_packet_sent(untracked, 77);
        assert_eq!(metrics.peer_bytes(untracked), Some((77, 0)));

        // Starting a fresh session (0 -> 1) clears any stale pre-session entry.
        metrics.begin_peer_session(untracked);
        assert_eq!(
            metrics.peer_bytes(untracked),
            None,
            "0 -> 1 session start must clear stale pre-session per_peer_stats"
        );
        metrics.record_packet_sent(untracked, 12);
        assert_eq!(metrics.peer_bytes(untracked), Some((12, 0)));

        // remove_peer normalizes mapped IPv6 and clears stats without fencing
        // the active session; begin/end also normalize mapped IPv6.
        let untracked_mapped: std::net::SocketAddr = "[::ffff:10.0.0.16]:5016".parse().unwrap();
        metrics.remove_peer(untracked_mapped);
        assert_eq!(metrics.peer_bytes(untracked), None);
        metrics.record_packet_sent(untracked, 24);
        assert_eq!(metrics.peer_bytes(untracked), Some((24, 0)));
        metrics.end_peer_session(untracked_mapped);
        assert_eq!(metrics.peer_bytes(untracked), None);
        metrics.record_packet_sent(untracked, 10);
        assert_eq!(metrics.peer_bytes(untracked), None);
        metrics.begin_peer_session(untracked_mapped);
        metrics.record_packet_sent(untracked, 15);
        assert_eq!(metrics.peer_bytes(untracked), Some((15, 0)));
        metrics.end_peer_session(untracked);
        assert_eq!(metrics.peer_bytes(untracked), None);
    }

    #[test]
    fn test_peer_lifecycle_closed_fence_is_bounded() {
        let metrics = TransportMetrics::new();
        let total = MAX_CLOSED_PEERS + 32;
        let addr_of = |i: usize| -> std::net::SocketAddr {
            format!("10.2.{}.{}:{}", i / 256, i % 256, 6000 + i)
                .parse()
                .unwrap()
        };
        for i in 0..total {
            let addr = addr_of(i);
            metrics.begin_peer_session(addr);
            metrics.record_packet_sent(addr, 10);
            metrics.end_peer_session(addr);
        }
        assert!(metrics.per_peer_snapshot().is_empty());
        {
            let lifecycle = metrics.peer_lifecycle.read();
            assert!(lifecycle.active.is_empty());
            assert_eq!(lifecycle.closed.len(), MAX_CLOSED_PEERS);
            for i in 0..32 {
                assert!(
                    !lifecycle.is_closed(&addr_of(i)),
                    "oldest closed peer {i} must have been evicted"
                );
            }
            for i in 32..total {
                assert!(
                    lifecycle.is_closed(&addr_of(i)),
                    "newest closed peer {i} must remain fenced"
                );
            }
        }
        // Newest closed peers stay fenced against late sends.
        let newest = addr_of(total - 1);
        metrics.record_packet_sent(newest, 99);
        assert_eq!(metrics.peer_bytes(newest), None);
    }

    #[test]
    fn test_peer_lifecycle_concurrent_record_and_teardown_no_resurrection() {
        use std::sync::{Arc, Barrier};
        let metrics = Arc::new(TransportMetrics::new());
        let addr: std::net::SocketAddr = "10.3.0.1:7001".parse().unwrap();

        for _round in 0..32 {
            metrics.begin_peer_session(addr);
            let start = Arc::new(Barrier::new(3));
            let m_writer = Arc::clone(&metrics);
            let s_writer = Arc::clone(&start);
            let writer = std::thread::spawn(move || {
                s_writer.wait();
                for _ in 0..200 {
                    m_writer.record_packet_sent(addr, 16);
                    m_writer.record_packet_received(addr, 16);
                    m_writer.record_quic_received(Some(addr), 8);
                }
            });
            let m_reader = Arc::clone(&metrics);
            let s_reader = Arc::clone(&start);
            let reader = std::thread::spawn(move || {
                s_reader.wait();
                for _ in 0..50 {
                    let _ = m_reader.per_peer_snapshot();
                    let _ = m_reader.peer_bytes(addr);
                }
            });
            start.wait();
            metrics.end_peer_session(addr);
            writer.join().expect("writer");
            reader.join().expect("reader");
            assert_eq!(
                metrics.peer_bytes(addr),
                None,
                "concurrent writers must not resurrect per_peer_stats after end_peer_session"
            );
        }
    }

    /// The dashboard reads `period_age` to say which period the counters cover.
    /// Reading must not start a new period; a reset must, including one with no
    /// activity (which returns `None`), and a later reset must restart it.
    #[tokio::test(start_paused = true)]
    async fn period_age_counts_from_the_last_take_snapshot() {
        use std::time::Duration;
        let metrics = TransportMetrics::new();
        metrics.record_rtt_sample(1_000);
        metrics.read_snapshot();
        tokio::time::advance(Duration::from_secs(5)).await;
        assert_eq!(metrics.period_age(), None);

        assert!(metrics.take_snapshot().is_some());
        tokio::time::advance(Duration::from_secs(20)).await;
        assert_eq!(metrics.period_age(), Some(Duration::from_secs(20)));

        assert!(metrics.take_snapshot().is_none(), "no activity since");
        tokio::time::advance(Duration::from_secs(3)).await;
        assert_eq!(metrics.period_age(), Some(Duration::from_secs(3)));
    }

    /// Sentinel values (`u32::MAX` / `u64::MAX`) must be mapped to 0 in the
    /// read-snapshot — the dashboard displays them as "0ms" / "0 B", not
    /// garbage. No samples are ever recorded, so the sentinels survive.
    #[test]
    fn read_snapshot_sentinels_map_to_zero() {
        let metrics = TransportMetrics::new();
        let snap = metrics.read_snapshot();
        assert_eq!(snap.min_cwnd_bytes, 0, "no cwnd samples → min should be 0");
        assert_eq!(snap.min_rtt_us, 0, "no RTT samples → min should be 0");
    }

    /// Happy-path: record known cwnd samples, verify read_snapshot
    /// returns correct average.
    #[test]
    fn read_snapshot_happy_path() {
        let metrics = TransportMetrics::new();
        metrics.record_cwnd_sample(4000);
        metrics.record_cwnd_sample(2000);
        metrics.record_cwnd_sample(6000);
        let snap = metrics.read_snapshot();
        assert_eq!(snap.avg_cwnd_bytes, Some(4000));
    }

    /// The loss / retransmit / standalone-ACK counters reach the snapshot
    /// that telemetry uploads, count as activity on their own, and reset.
    #[test]
    fn loss_counters_reach_snapshot_and_reset() {
        let metrics = TransportMetrics::new();
        metrics.record_rto_expiry();
        metrics.record_rto_expiry();
        metrics.record_tlp_probe();
        metrics.record_retransmission_sent(1200);
        metrics.record_retransmission_sent(800);
        metrics.record_retransmission_sent(400);
        metrics.record_packet_abandoned();
        metrics.record_standalone_ack(60);
        metrics.record_standalone_ack(40);

        let snap = metrics
            .take_snapshot()
            .expect("loss events alone must produce a snapshot");
        assert_eq!(snap.rto_expiries, 2);
        assert_eq!(snap.tlp_probes, 1);
        assert_eq!(snap.packets_retransmitted, 3);
        assert_eq!(snap.bytes_retransmitted, 2400);
        assert_eq!(snap.packets_abandoned, 1);
        assert_eq!(snap.standalone_ack_packets, 2);
        assert_eq!(snap.standalone_ack_bytes, 100);
        assert!(metrics.take_snapshot().is_none(), "counters must reset");
    }

    #[test]
    fn bytes_retransmitted_alone_is_activity_and_resets() {
        assert!(
            SnapshotExtras {
                bytes_retransmitted: 1,
                ..Default::default()
            }
            .has_activity(),
            "trailing bytes_retransmitted after a split concurrent swap must not be dropped"
        );

        let metrics = TransportMetrics::new();
        metrics.record_retransmission_sent(1350);
        let snap = metrics
            .take_snapshot()
            .expect("record_retransmission_sent alone must produce a snapshot");
        assert_eq!(snap.packets_retransmitted, 1);
        assert_eq!(snap.bytes_retransmitted, 1350);
        let after = metrics.read_snapshot();
        assert_eq!(after.packets_retransmitted, 0);
        assert_eq!(after.bytes_retransmitted, 0);
        assert!(metrics.take_snapshot().is_none());
    }

    /// `packets_sent` is metered by `record_packet_sent`, alongside the
    /// cumulative counter, and is a period counter.
    #[test]
    fn packets_sent_is_a_period_counter() {
        let metrics = TransportMetrics::new();
        let addr: SocketAddr = "10.0.0.1:5000".parse().unwrap();
        metrics.record_packet_sent(addr, 10);
        metrics.record_packet_sent(addr, 10);
        let snap = metrics.take_snapshot().expect("sends are activity");
        assert_eq!(snap.packets_sent, 2);
        metrics.record_packet_sent(addr, 10);
        assert_eq!(metrics.take_snapshot().expect("activity").packets_sent, 1);
        assert_eq!(metrics.cumulative_packets().0, 3, "cumulative is not reset");
    }

    /// A transfer with no bounded cwnd must not feed the cwnd accumulators,
    /// and `avg_cwnd_bytes` must then be null, not a sentinel.
    #[test]
    fn unbounded_cwnd_transfer_leaves_avg_cwnd_null() {
        let metrics = TransportMetrics::new();
        let stats = crate::transport::TransferStats {
            stream_id: 1,
            remote_addr: "127.0.0.1:8080".parse().unwrap(),
            bytes_transferred: 1024,
            elapsed: Duration::from_millis(100),
            peak_cwnd_bytes: None,
            final_cwnd_bytes: None,
            slowdowns_triggered: 0,
            base_delay: Duration::ZERO,
            final_ssthresh_bytes: 0,
            min_ssthresh_floor_bytes: 0,
            total_timeouts: 0,
            final_flightsize: 0,
            configured_rate: 0,
        };
        metrics.record_transfer_completed(&stats);
        let snap = metrics.take_snapshot().expect("a transfer completed");
        assert_eq!(snap.avg_cwnd_bytes, None);
        assert_eq!(snap.peak_cwnd_bytes, 0);
        assert_eq!(snap.min_cwnd_bytes, 0);
        let json = serde_json::to_value(&snap).unwrap();
        assert!(json["avg_cwnd_bytes"].is_null(), "{json}");
    }

    /// Final-ACK timing: mean and max over fully acknowledged transfers,
    /// null when none.
    #[test]
    fn transfer_ack_time_avg_and_max() {
        let metrics = TransportMetrics::new();
        metrics.record_transfer_acked(100);
        metrics.record_transfer_acked(300);
        let snap = metrics
            .take_snapshot()
            .expect("acked transfers are activity");
        assert_eq!(snap.transfers_acked, 2);
        assert_eq!(snap.avg_transfer_ack_time_ms, Some(200));
        assert_eq!(snap.max_transfer_ack_time_ms, Some(300));

        metrics.record_packet_sent("10.0.0.1:1".parse().unwrap(), 1);
        let snap = metrics.take_snapshot().expect("activity");
        assert_eq!(snap.transfers_acked, 0);
        assert_eq!(snap.avg_transfer_ack_time_ms, None);
        assert_eq!(snap.max_transfer_ack_time_ms, None);
    }

    /// Inbound queue gauge keeps the high-water mark; drops are counted.
    #[test]
    fn inbound_queue_hwm_and_drops() {
        let metrics = TransportMetrics::new();
        metrics.record_inbound_queue_depth(3);
        metrics.record_inbound_queue_depth(17);
        metrics.record_inbound_queue_depth(5);
        metrics.record_inbound_queue_drop();
        let snap = metrics.take_snapshot().expect("a drop is activity");
        assert_eq!(snap.inbound_queue_depth_hwm, 17);
        assert_eq!(snap.inbound_queue_drops, 1);
    }

    /// Each gateway intro counter reaches its own snapshot field and resets.
    #[test]
    fn gateway_intro_counters_reach_snapshot_and_reset() {
        let metrics = TransportMetrics::new();
        type Record = fn(&TransportMetrics);
        let record: [(Record, u64); 7] = [
            (TransportMetrics::record_gw_intro_bucket_drop, 2),
            (TransportMetrics::record_gw_intro_demotion_denied, 3),
            (TransportMetrics::record_gw_handshake_eviction, 5),
            (TransportMetrics::record_gw_ramp_window_full, 7),
            (TransportMetrics::record_gw_ramp_group_share, 11),
            (TransportMetrics::record_gw_ramp_refused_after_decrypt, 13),
            (TransportMetrics::record_gw_intro_no_session_key, 17),
        ];
        for (f, n) in record {
            for _ in 0..n {
                f(&metrics);
            }
        }
        let fields = |snap: &TransportSnapshot| {
            [
                snap.gw_intro_bucket_drops,
                snap.gw_intro_demotion_denials,
                snap.gw_handshake_evictions,
                snap.gw_ramp_window_full_refusals,
                snap.gw_ramp_group_share_refusals,
                snap.gw_ramp_refusals_after_decrypt,
                snap.gw_intro_no_session_key,
            ]
        };
        let snap = metrics.take_snapshot().expect("the counters are activity");
        assert_eq!(fields(&snap), [2, 3, 5, 7, 11, 13, 17]);
        let again = metrics.take_snapshot().unwrap_or_default();
        assert_eq!(fields(&again), [0; 7]);
    }

    /// The QUIC-native connect counters reach the snapshot by kind and reset;
    /// the effective offer is a state that stays.
    #[test]
    fn connect_native_counters_reach_snapshot_and_reset() {
        use crate::operations::connect::native::{
            JoinerDecisionFailure, NativeDecision, NativeOffer,
        };
        let metrics = TransportMetrics::new();
        metrics.record_connect_native_offered(NativeOffer::capable(0), false);
        metrics.record_connect_native_offered(NativeOffer::capable(0), false);
        metrics.record_connect_native_offered(NativeOffer::capable(25), true);
        metrics.record_connect_native_decided(NativeDecision::Udp);
        metrics.record_connect_native_decided(NativeDecision::Udp);
        metrics.record_connect_native_decided(NativeDecision::Native);
        metrics.record_connect_native_decision_failure(JoinerDecisionFailure::DecisionWithoutOffer);
        metrics.record_connect_native_decision_failure(JoinerDecisionFailure::NativeUnsupported);
        metrics.record_connect_native_decision_failure(JoinerDecisionFailure::NativeUnsupported);
        let snap = metrics.take_snapshot().expect("offers are activity");
        assert_eq!(snap.connect_native_offered_zero, 2);
        assert_eq!(snap.connect_native_offered_nonzero, 1);
        assert_eq!(snap.connect_native_decided_udp, 2);
        assert_eq!(snap.connect_native_decided_native, 1);
        assert_eq!(snap.connect_native_decision_without_offer, 1);
        assert_eq!(snap.connect_native_decision_native_unsupported, 2);
        assert_eq!(snap.connect_native_offer_level, 1);
        assert_eq!(snap.connect_native_offer_percent, 25);
        assert!(snap.connect_native_offer_ready);
        let json = serde_json::to_value(&snap).unwrap();
        assert_eq!(json["connect_native_offered_zero"], 2);
        assert_eq!(json["connect_native_offer_percent"], 25);
        assert!(metrics.take_snapshot().is_none(), "the counters reset");
        metrics.record_connect_native_decided(NativeDecision::Udp);
        let snap = metrics.take_snapshot().expect("a decision is activity");
        assert_eq!(snap.connect_native_offer_percent, 25, "the state stays");
        assert_eq!(snap.connect_native_offered_zero, 0);
    }

    /// Received QUIC upgrade control messages reach the snapshot, count as
    /// activity on their own, and reset.
    #[test]
    fn upgrade_decline_suppressed_reaches_snapshot_and_resets() {
        let metrics = TransportMetrics::new();
        metrics.record_upgrade_decline_suppressed();
        metrics.record_upgrade_decline_suppressed();
        let snap = metrics
            .take_snapshot()
            .expect("a held back reply is activity");
        assert_eq!(snap.upgrade_decline_suppressed, 2);
        assert_eq!(metrics.cumulative_upgrade_decline_suppressed(), 2);
        let json = serde_json::to_value(&snap).unwrap();
        assert_eq!(json["upgrade_decline_suppressed"], 2);
        assert!(metrics.take_snapshot().is_none(), "the counter must reset");
        assert_eq!(metrics.cumulative_upgrade_decline_suppressed(), 2);
    }

    #[test]
    fn upgrade_control_received_reaches_snapshot_and_resets() {
        let metrics = TransportMetrics::new();
        metrics.record_upgrade_control_received();
        metrics.record_upgrade_control_received();
        let snap = metrics
            .take_snapshot()
            .expect("a received upgrade message is activity");
        assert_eq!(snap.upgrade_control_received, 2);
        assert_eq!(metrics.cumulative_upgrade_control_received(), 2);
        let json = serde_json::to_value(&snap).unwrap();
        assert_eq!(json["upgrade_control_received"], 2);
        assert!(metrics.take_snapshot().is_none(), "the counter must reset");
        assert_eq!(
            metrics.cumulative_upgrade_control_received(),
            2,
            "the cumulative twin is never reset"
        );
    }

    /// Dropped handshake packets reach the snapshot and its JSON, count as
    /// activity on their own, and reset.
    #[test]
    fn handshake_unauthenticated_dropped_reaches_snapshot_and_resets() {
        let metrics = TransportMetrics::new();
        let remote: SocketAddr = "10.255.9.1:7".parse().unwrap();
        assert!(
            metrics.take_snapshot().is_none(),
            "a fresh instance is idle"
        );
        metrics.record_handshake_unauthenticated_dropped(remote);
        metrics.record_handshake_unauthenticated_dropped(remote);
        metrics.record_handshake_unauthenticated_dropped(remote);
        let snap = metrics
            .take_snapshot()
            .expect("dropped handshake packets alone are activity");
        assert_eq!(snap.handshake_unauthenticated_dropped, 3);
        let json = serde_json::to_value(&snap).unwrap();
        assert_eq!(json["handshake_unauthenticated_dropped"], 3);
        assert!(metrics.take_snapshot().is_none(), "the counter must reset");
        assert_eq!(metrics.handshake_unauthenticated_dropped_from(remote), 3);
    }

    /// QUIC endpoint deaths reach the snapshot and its JSON, count as
    /// activity on their own, and reset.
    #[test]
    fn quic_endpoint_down_reaches_snapshot_and_resets() {
        let metrics = TransportMetrics::new();
        let local: SocketAddr = "10.255.10.1:7".parse().unwrap();
        assert!(
            metrics.take_snapshot().is_none(),
            "a fresh instance is idle"
        );
        metrics.record_quic_endpoint_down(local);
        let snap = metrics
            .take_snapshot()
            .expect("an endpoint death alone is activity");
        assert_eq!(snap.quic_endpoint_down, 1);
        let json = serde_json::to_value(&snap).unwrap();
        assert_eq!(json["quic_endpoint_down"], 1);
        assert!(metrics.take_snapshot().is_none(), "the counter must reset");
        assert_eq!(metrics.quic_endpoint_down_at(local), 1);
    }

    /// Socket-adapter panics reach the snapshot and its JSON, count as
    /// activity on their own, and reset.
    #[test]
    fn quic_adapter_panicked_reaches_snapshot_and_resets() {
        let metrics = TransportMetrics::new();
        let local: SocketAddr = "10.255.10.2:7".parse().unwrap();
        assert!(
            metrics.take_snapshot().is_none(),
            "a fresh instance is idle"
        );
        metrics.record_quic_adapter_panicked(local);
        let snap = metrics
            .take_snapshot()
            .expect("a caught panic alone is activity");
        assert_eq!(snap.quic_adapter_panicked, 1);
        let json = serde_json::to_value(&snap).unwrap();
        assert_eq!(json["quic_adapter_panicked"], 1);
        assert!(metrics.take_snapshot().is_none(), "the counter must reset");
        assert_eq!(metrics.quic_adapter_panicked_at(local), 1);
    }

    /// The QUIC flow-control window is a state: carried in every snapshot,
    /// not reset, and not activity by itself.
    #[test]
    fn quic_flow_control_window_is_a_state_in_the_snapshot() {
        let metrics = TransportMetrics::new();
        metrics.set_quic_flow_control_window_bytes(128 * 1024);
        assert!(
            metrics.take_snapshot().is_none(),
            "the window alone is not activity"
        );
        metrics.record_upgrade_control_received();
        let snap = metrics.take_snapshot().expect("activity");
        assert_eq!(snap.quic_flow_control_window_bytes, 128 * 1024);
        let json = serde_json::to_value(&snap).unwrap();
        assert_eq!(json["quic_flow_control_window_bytes"], 128 * 1024);
        metrics.record_upgrade_control_received();
        let snap = metrics.take_snapshot().expect("activity");
        assert_eq!(snap.quic_flow_control_window_bytes, 128 * 1024, "not reset");
    }

    /// The QUIC data counts go through `take_snapshot` end to end: a count makes
    /// the period active and reaches the upload under its key, the next period
    /// is empty, the gauge alone is not activity and is not reset, and a read
    /// that does not reset leaves the counts for the next snapshot.
    #[test]
    fn quic_data_counts_go_through_take_snapshot() {
        use crate::transport::quic::path::{QuicSendResult, SendKind};
        let metrics = TransportMetrics::new();
        metrics.quic_data.data_path_started();
        assert!(
            metrics.take_snapshot().is_none(),
            "the gauge alone is not activity"
        );
        metrics
            .quic_data
            .record_send(SendKind::Short, QuicSendResult::Sent);
        let peek = metrics.read_snapshot();
        assert_eq!(peek.quic_data.sends.iter().sum::<u64>(), 1);
        let snap = metrics.take_snapshot().expect("a send is activity");
        let json = snap.upload_json().unwrap();
        assert_eq!(
            json["quic_data_send_short_sent"], 1,
            "the peek did not reset"
        );
        assert_eq!(json["quic_live_data_paths"], 1);
        assert!(metrics.take_snapshot().is_none(), "the count was reset");
        metrics.quic_data.record_open(false);
        let snap = metrics.take_snapshot().expect("an open is activity");
        let json = snap.upload_json().unwrap();
        assert_eq!(json["quic_live_data_paths"], 1, "the gauge survives");
        assert!(json.get("quic_data_send_short_sent").is_none());
        assert_eq!(json["quic_sends"], 1);
    }

    /// quinn's per-path loss counts go through `take_snapshot` end to end: a
    /// report makes the period active and reaches the upload under its keys with
    /// its own values, the loss-rate bucket included, a read that does not reset
    /// leaves them, and the next period is empty.
    #[test]
    fn quic_path_loss_goes_through_take_snapshot() {
        let metrics: &'static TransportMetrics = Box::leak(Box::new(TransportMetrics::new()));
        let mut window = PathLossWindow::new(&metrics.quic_data);
        metrics.quic_data.record_path_loss(
            &mut window,
            crate::transport::quic::recycle::PathLoss {
                sent_packets: 1000,
                lost_packets: 7,
                lost_bytes: 8400,
                congestion_events: 3,
            },
            false,
        );
        let peek = metrics.read_snapshot();
        assert_eq!(peek.quic_data.lost_packets, 7);
        let snap = metrics.take_snapshot().expect("a report is activity");
        let json = snap.upload_json().unwrap();
        assert_eq!(json["quic_sent_packets"], 1000, "the peek did not reset");
        assert_eq!(json["quic_lost_packets"], 7);
        assert_eq!(json["quic_lost_bytes"], 8400);
        assert_eq!(json["quic_congestion_events"], 3);
        assert_eq!(json["quic_loss_rate_lt_1pct"], 1);
        assert_eq!(json["quic_loss_rate_zero"], 0, "a gauge of 0 is sent");
        assert!(
            json.get("quic_ended_loss_rate_zero").is_none(),
            "a count of 0 is not"
        );
        assert!(json.get("quic_ended_paths_below_floor").is_none());
        assert!(
            metrics.take_snapshot().is_none(),
            "the sums were reset, and the bucket alone is not activity"
        );
        assert_eq!(metrics.read_snapshot().quic_data.loss_rate[2], 1, "a gauge");
        // A path that ends below the floor reaches the JSON by its own key.
        drop(PathLossWindow::new(&metrics.quic_data));
        let json = metrics
            .take_snapshot()
            .expect("an ended path is activity")
            .upload_json()
            .unwrap();
        assert_eq!(json["quic_ended_paths_below_floor"], 1);
    }

    /// A breaker trip reaches the snapshot and its JSON, counts as activity
    /// on its own, and resets; the suppressed state is carried while it
    /// holds and is not activity by itself.
    #[test]
    fn quic_breaker_reaches_snapshot_and_trips_reset() {
        let metrics = TransportMetrics::new();
        assert!(
            metrics.take_snapshot().is_none(),
            "a fresh instance is idle"
        );
        metrics.set_quic_breaker_suppressed(true);
        assert!(
            metrics.take_snapshot().is_none(),
            "a suppressed state alone is not activity"
        );
        metrics.record_quic_breaker_trip();
        let snap = metrics
            .take_snapshot()
            .expect("a breaker trip alone is activity");
        assert_eq!(snap.quic_breaker_trips, 1);
        assert!(snap.quic_breaker_suppressed);
        let json = serde_json::to_value(&snap).unwrap();
        assert_eq!(json["quic_breaker_trips"], 1);
        assert_eq!(json["quic_breaker_suppressed"], true);
        assert!(
            metrics.take_snapshot().is_none(),
            "the trip count must reset"
        );
        metrics.record_upgrade_control_received();
        let snap = metrics.take_snapshot().expect("activity");
        assert_eq!(snap.quic_breaker_trips, 0);
        assert!(snap.quic_breaker_suppressed, "the state is not reset");
    }

    /// The endpoint state reaches the snapshot as its label, is not activity,
    /// is never reset, and `died` is final: nothing recorded after a death
    /// replaces it.
    #[test]
    fn quic_endpoint_state_reaches_snapshot_and_died_is_final() {
        let metrics = TransportMetrics::new();
        assert_eq!(metrics.quic_endpoint_state(), QuicEndpointState::Unknown);
        metrics.set_quic_endpoint_state(QuicEndpointState::Up);
        assert!(
            metrics.take_snapshot().is_none(),
            "an endpoint state alone is not activity"
        );
        metrics.record_upgrade_control_received();
        let snap = metrics.take_snapshot().expect("activity");
        assert_eq!(snap.quic_endpoint, "up");
        let json = serde_json::to_value(&snap).unwrap();
        assert_eq!(json["quic_endpoint"], "up");
        metrics.record_quic_endpoint_down("127.0.0.1:1".parse().unwrap());
        assert_eq!(metrics.quic_endpoint_state(), QuicEndpointState::Died);
        for state in QuicEndpointState::ALL {
            metrics.set_quic_endpoint_state(state);
            assert_eq!(
                metrics.quic_endpoint_state(),
                QuicEndpointState::Died,
                "{state:?} after a death"
            );
        }
        let snap = metrics.take_snapshot().expect("the death is activity");
        assert_eq!(snap.quic_endpoint, "died", "the state is not reset");
    }

    /// A rebuilt endpoint makes the state `Up` again, except one that
    /// already died: its death stays the state.
    #[test]
    fn a_rebuilt_endpoint_replaces_died_only_while_it_is_up() {
        let metrics = TransportMetrics::new();
        metrics.record_quic_endpoint_down("127.0.0.1:1".parse().unwrap());
        assert_eq!(metrics.quic_endpoint_state(), QuicEndpointState::Died);
        metrics.record_quic_endpoint_rebuilt(false);
        assert_eq!(metrics.quic_endpoint_state(), QuicEndpointState::Died);
        metrics.record_quic_endpoint_rebuilt(true);
        assert_eq!(metrics.quic_endpoint_state(), QuicEndpointState::Up);
    }

    /// Every endpoint state has its own label and survives the round trip
    /// through the atomic.
    #[test]
    fn quic_endpoint_states_have_distinct_labels_and_round_trip() {
        let labels: std::collections::BTreeSet<_> =
            QuicEndpointState::ALL.iter().map(|s| s.label()).collect();
        assert_eq!(labels.len(), QuicEndpointState::ALL.len());
        for state in QuicEndpointState::ALL {
            assert_eq!(QuicEndpointState::from_u8(state as u8), state);
        }
        assert_eq!(QuicEndpointState::from_u8(200), QuicEndpointState::Unknown);
    }

    #[test]
    fn quic_send_refused_is_activity_reaches_snapshot_and_resets() {
        let metrics = TransportMetrics::new();
        assert!(metrics.take_snapshot().is_none());
        metrics.record_quic_send_refused();
        let snap = metrics
            .take_snapshot()
            .expect("a refused send alone is activity");
        assert_eq!(snap.quic_send_refused, 1);
        let json = serde_json::to_value(&snap).unwrap();
        assert_eq!(json["quic_send_refused"], 1);
        assert!(metrics.take_snapshot().is_none(), "the count must reset");
    }

    /// The snapshot field that carries the period count of closes sent
    /// with `code`. Exhaustive on purpose: a new `QuicCloseCode` fails to
    /// compile here until it is given a `TransportSnapshot` field.
    fn quic_close_sent_count(snap: &TransportSnapshot, code: QuicCloseCode) -> u64 {
        match code {
            QuicCloseCode::NodeDroppedPeer => snap.quic_close_sent_node_dropped_peer,
            QuicCloseCode::Downgrade => snap.quic_close_sent_downgrade,
            QuicCloseCode::IdentityMismatch => snap.quic_close_sent_identity_mismatch,
            QuicCloseCode::SendAbortLimit => snap.quic_close_sent_send_abort_limit,
            QuicCloseCode::PeerNotAcknowledging => snap.quic_close_sent_peer_not_acknowledging,
            QuicCloseCode::ControlRefused => snap.quic_close_sent_control_refused,
            QuicCloseCode::SessionEnded => snap.quic_close_sent_session_ended,
            QuicCloseCode::RecycleForData => snap.quic_close_sent_recycle_for_data,
            QuicCloseCode::OverBudget => snap.quic_close_sent_over_budget,
            QuicCloseCode::VersionIncompatible => snap.quic_close_sent_version_incompatible,
            QuicCloseCode::HelloRefused => snap.quic_close_sent_hello_refused,
        }
    }

    /// Each close code is counted in its own snapshot field and JSON key
    /// (`quic_close_sent_<label>`), alone counts as activity, and resets.
    #[test]
    fn quic_close_sent_counts_snapshot_and_reset() {
        let remote: SocketAddr = "10.255.10.2:7".parse().unwrap();
        for (i, code) in QuicCloseCode::ALL.into_iter().enumerate() {
            let metrics = TransportMetrics::new();
            for _ in 0..=i {
                metrics.record_quic_close_sent(code, remote);
            }
            let snap = metrics
                .take_snapshot()
                .expect("a sent close alone is activity");
            let json = serde_json::to_value(&snap).unwrap();
            for other in QuicCloseCode::ALL {
                let expected = if other == code { i as u64 + 1 } else { 0 };
                assert_eq!(quic_close_sent_count(&snap, other), expected, "{other:?}");
                assert_eq!(
                    json[format!("quic_close_sent_{}", other.label())],
                    expected,
                    "{other:?}"
                );
            }
            assert!(metrics.take_snapshot().is_none(), "the counter must reset");
            assert_eq!(metrics.quic_close_sent_to(remote), vec![code; i + 1]);
        }
    }

    /// The slot counts of a family: one record per slot index plus one, so
    /// each slot has its own value, alone counts as activity, and resets.
    fn check_quic_family<const N: usize>(
        record: impl Fn(&TransportMetrics, usize, SocketAddr),
        read: impl Fn(&TransportSnapshot) -> [u64; N],
    ) {
        let remote: SocketAddr = "10.255.11.2:7".parse().unwrap();
        for slot in 0..N {
            let metrics = TransportMetrics::new();
            for _ in 0..=slot {
                record(&metrics, slot, remote);
            }
            let snap = metrics.take_snapshot().expect("a count alone is activity");
            let mut expected = [0u64; N];
            expected[slot] = slot as u64 + 1;
            assert_eq!(read(&snap), expected, "slot {slot}");
            assert!(metrics.take_snapshot().is_none(), "slot {slot} must reset");
        }
    }

    #[test]
    fn quic_upgrade_outcomes_count_snapshot_and_reset() {
        check_quic_family(
            |m, slot, remote| m.record_quic_upgrade(QuicUpgradeOutcome::ALL[slot], remote),
            |snap| snap.quic_upgrade,
        );
    }

    #[test]
    fn quic_fallbacks_count_snapshot_and_reset() {
        check_quic_family(
            |m, slot, remote| m.record_quic_fallback(QuicFallback::ALL[slot], remote),
            |snap| snap.quic_fallback,
        );
    }

    #[test]
    fn quic_carried_fallbacks_count_snapshot_and_reset() {
        check_quic_family(
            |m, slot, remote| m.record_quic_carried_fallback(QuicFallback::ALL[slot], remote),
            |snap| snap.quic_carried_fallback,
        );
    }

    #[test]
    fn quic_churned_fallbacks_count_snapshot_and_reset() {
        check_quic_family(
            |m, slot, remote| m.record_quic_churned_fallback(QuicFallback::ALL[slot], remote),
            |snap| snap.quic_churned_fallback,
        );
    }

    /// A raw close code is counted under its name; one this node does not
    /// know, under the last slot.
    #[test]
    fn quic_close_received_counts_by_raw_code_and_reset() {
        let raw = |slot: usize| {
            QuicCloseCode::ALL
                .get(slot)
                .map_or(0xAB, |code| u64::from(code.code()))
        };
        check_quic_family(
            |m, slot, remote| m.record_quic_close_received(raw(slot), remote),
            |snap| snap.quic_close_received,
        );
    }

    #[test]
    fn only_path_failures_say_native_failed_on_path() {
        let counted: Vec<NativeSetupOutcome> = NativeSetupOutcome::ALL
            .into_iter()
            .filter(|o| o.says_native_failed_on_path())
            .collect();
        assert_eq!(
            counted,
            [
                NativeSetupOutcome::TimedOut,
                NativeSetupOutcome::HandshakeFailed,
                NativeSetupOutcome::HelloLost,
            ]
        );
    }

    #[test]
    fn connect_native_setup_outcomes_count_snapshot_and_reset() {
        check_quic_family(
            |m, slot, remote| m.record_connect_native_setup(NativeSetupOutcome::ALL[slot], remote),
            |snap| snap.connect_native_setup,
        );
    }

    /// The two admission counters (treated refusals, control drops) are each
    /// activity, reach the snapshot and its JSON under their own keys, and
    /// reset with the snapshot.
    #[test]
    fn native_admission_counters_count_snapshot_and_reset() {
        let metrics = TransportMetrics::new();
        assert!(
            metrics.take_snapshot().is_none(),
            "a fresh instance is idle"
        );
        metrics.record_connect_native_admission_refused();
        metrics.record_connect_native_control_dropped();
        metrics.record_connect_native_control_dropped();
        let snap = metrics.take_snapshot().expect("activity");
        assert_eq!(snap.connect_native_admission_refused, 1);
        assert_eq!(snap.connect_native_admission_control_dropped, 2);
        let json = serde_json::to_value(&snap).unwrap();
        assert_eq!(json["connect_native_admission_control_dropped"], 2);
        assert!(metrics.take_snapshot().is_none(), "both reset");
    }

    /// The two retired demotion keys stay in the snapshot JSON (it is
    /// additive and older nodes still report them), always 0.
    #[test]
    fn retired_demotion_keys_stay_in_the_snapshot_as_zero() {
        let metrics = TransportMetrics::new();
        metrics.record_connect_native_decision_over_cap();
        let snap = metrics
            .take_snapshot()
            .expect("a decision drop is activity");
        let json = serde_json::to_value(&snap).unwrap();
        assert_eq!(json["connect_native_demotions"], 0);
        assert_eq!(json["connect_native_acceptor_demotions"], 0);
    }

    #[test]
    fn connect_native_setup_by_side_counts_snapshot_and_reset() {
        check_quic_family(
            |m, slot, _| {
                m.record_connect_native_setup_by_side(
                    NativeConnectSide::Joiner,
                    NativeSetupOutcome::ALL[slot],
                )
            },
            |snap| snap.connect_native_setup_joiner,
        );
        check_quic_family(
            |m, slot, _| {
                m.record_connect_native_setup_by_side(
                    NativeConnectSide::Acceptor,
                    NativeSetupOutcome::ALL[slot],
                )
            },
            |snap| snap.connect_native_setup_acceptor,
        );
    }

    /// Each (arm, side) dial moves its own attempts counter, and its
    /// established counter only when it gave a connection; nothing else moves.
    #[test]
    fn connect_arm_dials_count_attempts_and_established_apart() {
        use ConnectArmCounter as C;
        let cases = [
            (
                ConnectArm::Treated,
                NativeConnectSide::Joiner,
                C::TreatedAttemptsJoiner,
                C::TreatedEstablishedJoiner,
            ),
            (
                ConnectArm::Treated,
                NativeConnectSide::Acceptor,
                C::TreatedAttemptsAcceptor,
                C::TreatedEstablishedAcceptor,
            ),
            (
                ConnectArm::Control,
                NativeConnectSide::Joiner,
                C::ControlAttemptsJoiner,
                C::ControlEstablishedJoiner,
            ),
            (
                ConnectArm::Control,
                NativeConnectSide::Acceptor,
                C::ControlAttemptsAcceptor,
                C::ControlEstablishedAcceptor,
            ),
        ];
        for (arm, side, attempts, established) in cases {
            let metrics = TransportMetrics::new();
            metrics.record_connect_arm(arm, side, false);
            let snap = metrics.take_snapshot().expect("a count is activity");
            let mut want = [0u64; ConnectArmCounter::COUNT];
            want[attempts as usize] = 1;
            assert_eq!(snap.connect_arm, want, "{arm:?} {side:?} failed dial");
            metrics.record_connect_arm(arm, side, true);
            let snap = metrics.take_snapshot().expect("a count is activity");
            want[established as usize] = 1;
            assert_eq!(snap.connect_arm, want, "{arm:?} {side:?} connected dial");
            assert!(metrics.take_snapshot().is_none(), "reset");
        }
    }

    #[test]
    fn connect_evaluator_events_count_snapshot_and_reset() {
        check_quic_family(
            |m, slot, _| m.record_connect_evaluator(EvaluatorEvent::ALL[slot]),
            |snap| snap.connect_evaluator,
        );
    }

    #[test]
    fn gateway_admission_outcomes_count_snapshot_and_reset() {
        check_quic_family(
            |m, slot, _| m.record_gateway_admission(GatewayAdmission::ALL[slot]),
            |snap| snap.quic_gateway_admission,
        );
    }

    #[test]
    fn gateway_native_join_outcomes_count_snapshot_and_reset() {
        check_quic_family(
            |m, slot, remote| m.record_gateway_native_join(GatewayNativeJoin::ALL[slot], remote),
            |snap| snap.gateway_native_join,
        );
        check_quic_family(
            |m, slot, remote| {
                m.record_gateway_native_join_failure(NativeSetupOutcome::ALL[slot], remote)
            },
            |snap| snap.gateway_native_join_failure,
        );
        // One duration per bucket, at its lower edge.
        let edges = [0, 1_000, 2_000, 5_000, 10_000, 20_000];
        check_quic_family(
            |m, slot, remote| {
                m.record_gateway_native_join_time(
                    std::time::Duration::from_millis(edges[slot]),
                    remote,
                )
            },
            |snap| snap.gateway_native_join_time,
        );
    }

    #[test]
    fn gateway_native_join_time_buckets_split_at_their_edges() {
        use std::time::Duration;
        for (ms, want) in [
            (0, GatewayNativeJoinTime::Lt1S),
            (999, GatewayNativeJoinTime::Lt1S),
            (1_000, GatewayNativeJoinTime::Lt2S),
            (1_999, GatewayNativeJoinTime::Lt2S),
            (2_000, GatewayNativeJoinTime::Lt5S),
            (4_999, GatewayNativeJoinTime::Lt5S),
            (5_000, GatewayNativeJoinTime::Lt10S),
            (9_999, GatewayNativeJoinTime::Lt10S),
            (10_000, GatewayNativeJoinTime::Lt20S),
            (19_999, GatewayNativeJoinTime::Lt20S),
            (20_000, GatewayNativeJoinTime::Ge20S),
            (3_600_000, GatewayNativeJoinTime::Ge20S),
        ] {
            assert_eq!(
                GatewayNativeJoinTime::bucket(Duration::from_millis(ms)),
                want,
                "{ms} ms"
            );
        }
    }

    #[test]
    fn quic_path_age_buckets_count_snapshot_and_reset() {
        let secs = [0, 59, 60, 599, 600, 3599, 3600, 86399, 86400];
        let want = [2, 2, 2, 2, 1];
        let metrics = TransportMetrics::new();
        let remote: SocketAddr = "10.255.11.3:7".parse().unwrap();
        for s in secs {
            metrics.record_quic_path_closed(std::time::Duration::from_secs(s), remote);
        }
        let snap = metrics.take_snapshot().expect("a closed path is activity");
        assert_eq!(snap.quic_path_age_at_close, want);
        assert!(metrics.take_snapshot().is_none());
        check_quic_family(
            |m, slot, remote| {
                let age = [0, 60, 600, 3600, 86400][slot];
                m.record_quic_path_closed(std::time::Duration::from_secs(age), remote)
            },
            |snap| snap.quic_path_age_at_close,
        );
    }

    #[test]
    fn quic_establish_latency_reports_percentiles_and_resets() {
        let metrics = TransportMetrics::new();
        let remote: SocketAddr = "10.255.11.4:7".parse().unwrap();
        assert!(metrics.take_snapshot().is_none());
        for ms in 1..=10u64 {
            metrics.record_quic_establish_latency(std::time::Duration::from_millis(ms), remote);
        }
        let snap = metrics.take_snapshot().expect("a sample is activity");
        assert_eq!(
            (
                snap.quic_establish_ms_p50,
                snap.quic_establish_ms_p90,
                snap.quic_establish_samples
            ),
            (Some(5), Some(9), 10)
        );
        assert!(metrics.take_snapshot().is_none());
        for _ in 0..QUIC_ESTABLISH_SAMPLES_MAX + 5 {
            metrics.record_quic_establish_latency(std::time::Duration::from_millis(3), remote);
        }
        let snap = metrics.take_snapshot().unwrap();
        assert_eq!(
            snap.quic_establish_samples,
            QUIC_ESTABLISH_SAMPLES_MAX as u64 + 5,
            "the count includes samples past the bound"
        );
    }

    /// The gauges follow attempts and paths, survive a snapshot, and are
    /// activity while non-zero.
    #[test]
    fn quic_path_gauges_follow_paths_and_survive_snapshots() {
        let metrics = TransportMetrics::new();
        let remote: SocketAddr = "10.255.11.5:7".parse().unwrap();
        metrics.quic_path_attempting(remote);
        metrics.quic_path_attempting(remote);
        let snap = metrics.take_snapshot().expect("a live attempt is activity");
        assert_eq!(
            (snap.quic_paths_offered_or_dialing, snap.quic_paths_active),
            (2, 0)
        );
        metrics.quic_path_activated(remote);
        let snap = metrics
            .take_snapshot()
            .expect("gauges stay across snapshots");
        assert_eq!(
            (snap.quic_paths_offered_or_dialing, snap.quic_paths_active),
            (1, 1)
        );
        assert_eq!(metrics.quic_paths_active(), 1);
        metrics.quic_path_left(true, remote);
        metrics.quic_path_left(false, remote);
        // The two leaves are activity of their own only through the gauges.
        assert!(metrics.take_snapshot().is_none());
    }

    /// The snapshot field that carries `outcome`'s period count. Exhaustive
    /// on purpose: a new `InboundStreamOutcome` fails to compile here until it
    /// is given a `TransportSnapshot` field.
    fn snapshot_count(snap: &TransportSnapshot, outcome: InboundStreamOutcome) -> u32 {
        match outcome {
            InboundStreamOutcome::RefusedInvalidLength => {
                snap.inbound_stream_refused_invalid_length
            }
            InboundStreamOutcome::RefusedConnectionBytes => {
                snap.inbound_stream_refused_connection_bytes
            }
            InboundStreamOutcome::RefusedConnectionStreams => {
                snap.inbound_stream_refused_connection_streams
            }
            InboundStreamOutcome::ClosedTooManyRefusals => {
                snap.inbound_stream_closed_too_many_refusals
            }
            InboundStreamOutcome::EvictedIdle => snap.inbound_stream_evicted_idle,
            InboundStreamOutcome::EvictedAge => snap.inbound_stream_evicted_age,
            InboundStreamOutcome::StreamIdOnBothPaths => {
                snap.inbound_stream_stream_id_on_both_paths
            }
            InboundStreamOutcome::EvictedBelowRate => snap.inbound_stream_evicted_below_rate,
            InboundStreamOutcome::CompleteChargePastAge => {
                snap.inbound_stream_complete_charge_past_age
            }
        }
    }

    /// Recorded outcomes reach the snapshot per reason; `take_snapshot` resets
    /// the period counts but never the cumulative ones the OTel instrument
    /// reads.
    #[test]
    fn inbound_stream_outcomes_snapshot_and_reset() {
        let metrics = TransportMetrics::new();
        // Outcome `i` is recorded `i + 1` times so every reason has a
        // distinct count and a swapped field is caught.
        for (i, outcome) in InboundStreamOutcome::ALL.into_iter().enumerate() {
            for _ in 0..=i {
                metrics.record_inbound_stream_outcome(outcome);
            }
        }
        let read = metrics.read_snapshot();
        for (i, outcome) in InboundStreamOutcome::ALL.into_iter().enumerate() {
            assert_eq!(snapshot_count(&read, outcome), i as u32 + 1, "{outcome:?}");
        }
        let snap = metrics.take_snapshot().expect("outcomes are activity");
        for (i, outcome) in InboundStreamOutcome::ALL.into_iter().enumerate() {
            assert_eq!(snapshot_count(&snap, outcome), i as u32 + 1, "{outcome:?}");
        }

        metrics.record_packet_sent("10.0.0.1:1".parse().unwrap(), 1);
        let snap = metrics.take_snapshot().expect("activity");
        for outcome in InboundStreamOutcome::ALL {
            assert_eq!(snapshot_count(&snap, outcome), 0, "{outcome:?} must reset");
        }
        for (i, (outcome, total)) in metrics
            .cumulative_inbound_stream_outcomes()
            .into_iter()
            .enumerate()
        {
            assert_eq!(total, i as u64 + 1, "{outcome:?} cumulative must not reset");
        }
    }

    /// Each reason alone, on a fresh collector, counts as activity: an
    /// outcome missing from `has_activity` would be dropped whenever it is
    /// the only thing that happened in a period.
    #[test]
    fn each_inbound_stream_outcome_alone_is_activity() {
        for outcome in InboundStreamOutcome::ALL {
            let metrics = TransportMetrics::new();
            metrics.record_inbound_stream_outcome(outcome);
            let snap = metrics
                .take_snapshot()
                .unwrap_or_else(|| panic!("{outcome:?} alone must be activity"));
            assert_eq!(snapshot_count(&snap, outcome), 1, "{outcome:?}");
        }
    }

    /// Every reason's snapshot field is uploaded as `inbound_stream_<label>`.
    #[test]
    fn inbound_stream_outcome_json_keys_match_labels() {
        let json = serde_json::to_value(TransportSnapshot::default()).unwrap();
        for outcome in InboundStreamOutcome::ALL {
            let key = format!("inbound_stream_{}", outcome.label());
            assert!(json.get(&key).is_some(), "missing snapshot key {key}");
        }
    }

    /// Every labelled enum's `ALL` lists its variants in declaration order
    /// (the counter arrays are indexed by `variant as usize`), and its labels
    /// are distinct (each is a snapshot field suffix).
    #[test]
    fn labelled_counter_enums_are_in_declaration_order_with_distinct_labels() {
        fn check<T: Copy + std::fmt::Debug>(
            all: &[T],
            index: fn(T) -> usize,
            label: fn(T) -> &'static str,
        ) {
            for (i, v) in all.iter().enumerate() {
                assert_eq!(index(*v), i, "{v:?}");
            }
            let mut labels: Vec<_> = all.iter().map(|v| label(*v)).collect();
            labels.sort_unstable();
            labels.dedup();
            assert_eq!(labels.len(), all.len());
        }
        check(
            &NatAttemptOrigin::ALL,
            |v| v as usize,
            NatAttemptOrigin::label,
        );
        check(&StrayIntro::ALL, |v| v as usize, StrayIntro::label);
        check(&DialQueueWait::ALL, |v| v as usize, DialQueueWait::label);
        check(&DemuxClass::ALL, |v| v as usize, DemuxClass::label);
        check(
            &QuicIngressOutcome::ALL,
            |v| v as usize,
            QuicIngressOutcome::label,
        );
        check(&EgressDecision::ALL, |v| v as usize, EgressDecision::label);
        check(&WaitCause::ALL, |v| v as usize, WaitCause::label);
        check(&ConnIdentity::ALL, |v| v as usize, ConnIdentity::label);
    }

    /// The snapshot fields carrying an origin's period attempts and
    /// establishments. Exhaustive on purpose: a new `NatAttemptOrigin` fails
    /// to compile here until it is given `TransportSnapshot` fields.
    fn origin_counts(snap: &TransportSnapshot, origin: NatAttemptOrigin) -> (u32, u32) {
        match origin {
            NatAttemptOrigin::ConnectJoiner => (
                snap.nat_attempts_connect_joiner,
                snap.nat_established_connect_joiner,
            ),
            NatAttemptOrigin::ConnectAcceptor => (
                snap.nat_attempts_connect_acceptor,
                snap.nat_established_connect_acceptor,
            ),
            NatAttemptOrigin::Gateway => (snap.nat_attempts_gateway, snap.nat_established_gateway),
            NatAttemptOrigin::RingPeerNoTransport => (
                snap.nat_attempts_ring_peer_no_transport,
                snap.nat_established_ring_peer_no_transport,
            ),
        }
    }

    fn conn_identity_count(snap: &TransportSnapshot, kind: ConnIdentity) -> u32 {
        snap.conn_identity(kind)
    }

    /// Connection identity decisions reach the snapshot and its JSON per
    /// kind, each kind alone is activity, and they reset.
    #[test]
    fn conn_identity_counts_snapshot_json_and_reset() {
        let metrics = TransportMetrics::new();
        assert!(
            metrics.take_snapshot().is_none(),
            "a fresh instance is idle"
        );
        for (i, kind) in ConnIdentity::ALL.into_iter().enumerate() {
            for _ in 0..=i {
                metrics.record_conn_identity(TEST_REMOTE, kind);
            }
        }
        let read = metrics.read_snapshot();
        let snap = metrics
            .take_snapshot()
            .expect("connection identity decisions are activity");
        let json = serde_json::to_value(&snap).unwrap();
        for s in [&read, &snap] {
            for (i, kind) in ConnIdentity::ALL.into_iter().enumerate() {
                assert_eq!(conn_identity_count(s, kind), i as u32 + 1, "{kind:?}");
            }
        }
        for (i, kind) in ConnIdentity::ALL.into_iter().enumerate() {
            let key = format!("conn_identity_{}", kind.label());
            assert_eq!(json[key.as_str()], i as u64 + 1, "JSON key {key}");
        }
        assert!(
            metrics.take_snapshot().is_none(),
            "connection identity counts must reset"
        );
        for kind in ConnIdentity::ALL {
            let metrics = TransportMetrics::new();
            metrics.record_conn_identity(TEST_REMOTE, kind);
            let snap = metrics
                .take_snapshot()
                .unwrap_or_else(|| panic!("{kind:?} alone must be activity"));
            assert_eq!(conn_identity_count(&snap, kind), 1, "{kind:?}");
        }
    }

    /// Every `conn_identity_*` snapshot field is a `ConnIdentity` label, so
    /// `upload_json`, which rebuilds those keys from the labels, cannot drop
    /// a field added without one.
    #[test]
    fn every_conn_identity_field_has_a_label() {
        let json = serde_json::to_value(TransportSnapshot::default()).unwrap();
        let fields: std::collections::BTreeSet<String> = json
            .as_object()
            .unwrap()
            .keys()
            .filter(|key| key.starts_with("conn_identity_"))
            .cloned()
            .collect();
        let labels: std::collections::BTreeSet<String> = ConnIdentity::ALL
            .into_iter()
            .map(|kind| format!("conn_identity_{}", kind.label()))
            .collect();
        assert_eq!(fields, labels);
    }

    /// The `inbound_concurrency_conns_ge_<T>` field for each threshold, in
    /// threshold order.
    fn concurrency_ge(snap: &TransportSnapshot) -> [u32; 6] {
        [
            snap.inbound_concurrency_conns_ge_8,
            snap.inbound_concurrency_conns_ge_16,
            snap.inbound_concurrency_conns_ge_32,
            snap.inbound_concurrency_conns_ge_64,
            snap.inbound_concurrency_conns_ge_128,
            snap.inbound_concurrency_conns_ge_256,
        ]
    }

    /// Samples racing snapshots never produce an impossible row: in every
    /// period, ge_256 <= ... <= ge_8 <= conns_sampled, a non-zero maximum
    /// has a sampled connection, and a non-zero ge_T has a maximum of at
    /// least T. Each thread is one connection whose estimates climb to 300
    /// and start again, so it keeps crossing every threshold and the start
    /// of new periods.
    #[test]
    fn inbound_concurrency_rows_stay_consistent_under_concurrent_snapshots() {
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;

        const THREADS: usize = 4;
        let metrics = Arc::new(TransportMetrics::new());
        let stop = Arc::new(AtomicBool::new(false));
        let samplers: Vec<_> = (0..THREADS)
            .map(|_| {
                let metrics = Arc::clone(&metrics);
                let stop = Arc::clone(&stop);
                std::thread::spawn(move || {
                    let mut conn = InboundConcurrencyPeak::default();
                    let mut estimate = 0u32;
                    while !stop.load(Ordering::Relaxed) {
                        estimate = if estimate >= 300 { 1 } else { estimate + 1 };
                        metrics.record_inbound_concurrency(&mut conn, estimate);
                    }
                })
            })
            .collect();

        let check = |snap: &TransportSnapshot| -> Result<(), String> {
            let ge = concurrency_ge(snap);
            let sampled = snap.inbound_concurrency_conns_sampled;
            let max = snap.inbound_concurrency_max;
            let row = format!("sampled {sampled}, ge {ge:?}, max {max}");
            if ge[0] > sampled {
                return Err(format!("ge_8 above conns_sampled: {row}"));
            }
            if ge.windows(2).any(|pair| pair[1] > pair[0]) {
                return Err(format!("thresholds out of order: {row}"));
            }
            if max > 0 && sampled == 0 {
                return Err(format!("maximum with no sampled connection: {row}"));
            }
            for (count, threshold) in ge.iter().zip(INBOUND_CONCURRENCY_THRESHOLDS) {
                if *count > 0 && max < threshold {
                    return Err(format!("ge_{threshold} above the maximum: {row}"));
                }
            }
            if sampled as usize > THREADS {
                return Err(format!("more connections than samplers: {row}"));
            }
            Ok(())
        };
        // A fixed number of periods with samples in them, not a duration, so
        // a slow runner checks as many rows as a fast one. The attempt cap
        // only stops a hang (samplers that never run); it is far above what
        // PERIODS needs while the samplers are running.
        const PERIODS: usize = 200;
        const MAX_ATTEMPTS: usize = 50_000_000;
        let mut failure = None;
        let mut periods = 0;
        let mut attempts = 0;
        while periods < PERIODS && attempts < MAX_ATTEMPTS && failure.is_none() {
            attempts += 1;
            // Four spinning samplers must not starve this loop on a small
            // runner.
            std::thread::yield_now();
            if let Some(snap) = metrics.take_snapshot() {
                periods += 1;
                failure = check(&snap).err();
            }
        }
        stop.store(true, Ordering::Relaxed);
        for sampler in samplers {
            sampler.join().expect("sampler thread");
        }
        if let Some(failure) = failure {
            panic!("after {periods} periods: {failure}");
        }
        assert_eq!(
            periods, PERIODS,
            "the samplers produced only {periods} periods in {attempts} snapshots"
        );
    }

    /// Each threshold lands in its own field: six connections peaking at
    /// exactly 8, 16, 32, 64, 128 and 256 give ge_8..ge_256 = 6, 5, 4, 3,
    /// 2, 1, through the extras-to-snapshot copy (`take_snapshot` and
    /// `read_snapshot`), the serde JSON and the uploaded JSON. A swap of
    /// any two thresholds or fields changes one of these values.
    #[test]
    fn inbound_concurrency_thresholds_map_to_their_fields() {
        // The tests below iterate the list, so a changed list would pass
        // them; pin its value here.
        assert_eq!(INBOUND_CONCURRENCY_THRESHOLDS, [8, 16, 32, 64, 128, 256]);
        let metrics = TransportMetrics::new();
        for peak in INBOUND_CONCURRENCY_THRESHOLDS {
            metrics.record_inbound_concurrency(&mut InboundConcurrencyPeak::default(), peak);
        }
        let expected = [
            ("inbound_concurrency_conns_ge_8", 6),
            ("inbound_concurrency_conns_ge_16", 5),
            ("inbound_concurrency_conns_ge_32", 4),
            ("inbound_concurrency_conns_ge_64", 3),
            ("inbound_concurrency_conns_ge_128", 2),
            ("inbound_concurrency_conns_ge_256", 1),
        ];
        let read = metrics.read_snapshot();
        let taken = metrics.take_snapshot().expect("activity");
        for snap in [&read, &taken] {
            assert_eq!(concurrency_ge(snap), [6, 5, 4, 3, 2, 1]);
            assert_eq!(snap.inbound_concurrency_conns_sampled, 6);
            assert_eq!(snap.inbound_concurrency_max, 256);
        }
        let serde = serde_json::to_value(&taken).unwrap();
        let upload = taken.upload_json().unwrap();
        for (key, value) in expected {
            assert_eq!(serde[key], value, "serde value for {key}");
            assert_eq!(upload[key], value, "uploaded value for {key}");
        }
    }

    /// A connection's peak counts each threshold it reaches once per
    /// period, and the connection itself once per period.
    #[test]
    fn inbound_concurrency_counts_each_threshold_once_per_period() {
        let metrics = TransportMetrics::new();
        let mut conn = InboundConcurrencyPeak::default();
        metrics.record_inbound_concurrency(&mut conn, 40);
        let snap = metrics.read_snapshot();
        assert_eq!(snap.inbound_concurrency_conns_sampled, 1);
        assert_eq!(concurrency_ge(&snap), [1, 1, 1, 0, 0, 0]);
        assert_eq!(snap.inbound_concurrency_max, 40);

        // The same and lower estimates in the same period add nothing.
        metrics.record_inbound_concurrency(&mut conn, 40);
        metrics.record_inbound_concurrency(&mut conn, 3);
        let snap = metrics.read_snapshot();
        assert_eq!(snap.inbound_concurrency_conns_sampled, 1);
        assert_eq!(concurrency_ge(&snap), [1, 1, 1, 0, 0, 0]);

        // A higher one counts only the thresholds it newly reaches.
        metrics.record_inbound_concurrency(&mut conn, 300);
        let snap = metrics
            .take_snapshot()
            .expect("inbound concurrency samples are activity");
        assert_eq!(snap.inbound_concurrency_conns_sampled, 1);
        assert_eq!(concurrency_ge(&snap), [1, 1, 1, 1, 1, 1]);
        assert_eq!(snap.inbound_concurrency_max, 300);

        // A new period: the same connection counts again from zero.
        metrics.record_inbound_concurrency(&mut conn, 40);
        let snap = metrics.read_snapshot();
        assert_eq!(snap.inbound_concurrency_conns_sampled, 1);
        assert_eq!(concurrency_ge(&snap), [1, 1, 1, 0, 0, 0]);
        assert_eq!(snap.inbound_concurrency_max, 40);

        // A second connection is counted beside it; the maximum is the
        // larger of the two.
        let mut other = InboundConcurrencyPeak::default();
        metrics.record_inbound_concurrency(&mut other, 8);
        metrics.record_inbound_concurrency(&mut other, 7);
        let snap = metrics.read_snapshot();
        assert_eq!(snap.inbound_concurrency_conns_sampled, 2);
        assert_eq!(concurrency_ge(&snap), [2, 1, 1, 0, 0, 0]);
        assert_eq!(snap.inbound_concurrency_max, 40);

        // A threshold is reached at exactly T, not below it.
        let metrics = TransportMetrics::new();
        let mut conn = InboundConcurrencyPeak::default();
        metrics.record_inbound_concurrency(&mut conn, 255);
        assert_eq!(concurrency_ge(&metrics.read_snapshot()), [1, 1, 1, 1, 1, 0]);
        metrics.record_inbound_concurrency(&mut conn, 256);
        assert_eq!(concurrency_ge(&metrics.read_snapshot()), [1, 1, 1, 1, 1, 1]);
    }

    /// Inbound concurrency reaches the snapshot and its JSON, a sample is
    /// activity on its own, the counts reset, and the uploaded JSON carries
    /// the keys only when non-zero.
    #[test]
    fn inbound_concurrency_snapshot_json_and_reset() {
        let metrics = TransportMetrics::new();
        assert!(
            metrics.take_snapshot().is_none(),
            "a fresh instance is idle"
        );
        let mut conn = InboundConcurrencyPeak::default();
        metrics.record_inbound_concurrency(&mut conn, 1);
        let snap = metrics
            .take_snapshot()
            .expect("one sample alone is activity");
        assert_eq!(snap.inbound_concurrency_conns_sampled, 1);
        assert_eq!(snap.inbound_concurrency_max, 1);

        let mut conn = InboundConcurrencyPeak::default();
        metrics.record_inbound_concurrency(&mut conn, 70);
        let snap = metrics.take_snapshot().expect("activity");
        let json = serde_json::to_value(&snap).unwrap();
        let upload = snap.upload_json().unwrap();
        for (key, expected) in [
            ("inbound_concurrency_conns_sampled", 1),
            ("inbound_concurrency_conns_ge_8", 1),
            ("inbound_concurrency_conns_ge_16", 1),
            ("inbound_concurrency_conns_ge_32", 1),
            ("inbound_concurrency_conns_ge_64", 1),
            ("inbound_concurrency_max", 70),
        ] {
            assert_eq!(json[key], expected, "serde value for {key}");
            assert_eq!(upload[key], expected, "uploaded value for {key}");
        }
        let uploaded: Vec<&String> = upload
            .as_object()
            .unwrap()
            .keys()
            .filter(|key| key.starts_with("inbound_concurrency_"))
            .collect();
        assert_eq!(
            uploaded.len(),
            6,
            "the zero ge_128 and ge_256 are not uploaded: {uploaded:?}"
        );

        assert!(
            metrics.take_snapshot().is_none(),
            "inbound concurrency counts must reset"
        );
        let idle = metrics.read_snapshot();
        assert_eq!(idle.inbound_concurrency_conns_sampled, 0);
        assert_eq!(idle.inbound_concurrency_max, 0);
        let upload = idle.upload_json().unwrap();
        assert!(
            !upload
                .as_object()
                .unwrap()
                .keys()
                .any(|key| key.starts_with("inbound_concurrency_")),
            "a period with no samples uploads no inbound concurrency key"
        );
    }

    /// Every `inbound_concurrency_*` snapshot field is in
    /// `inbound_concurrency_fields`, so `upload_json`, which rebuilds those
    /// keys from it, cannot drop one, and each carries its own field.
    #[test]
    fn every_inbound_concurrency_field_is_listed() {
        let snap = TransportSnapshot {
            inbound_concurrency_conns_sampled: 1,
            inbound_concurrency_conns_ge_8: 2,
            inbound_concurrency_conns_ge_16: 3,
            inbound_concurrency_conns_ge_32: 4,
            inbound_concurrency_conns_ge_64: 5,
            inbound_concurrency_conns_ge_128: 6,
            inbound_concurrency_conns_ge_256: 7,
            inbound_concurrency_max: 8,
            ..Default::default()
        };
        let json = serde_json::to_value(&snap).unwrap();
        let fields: std::collections::BTreeSet<String> = json
            .as_object()
            .unwrap()
            .keys()
            .filter(|key| key.starts_with("inbound_concurrency_"))
            .cloned()
            .collect();
        let listed: std::collections::BTreeSet<String> = snap
            .inbound_concurrency_fields()
            .iter()
            .map(|(key, _)| key.to_string())
            .collect();
        assert_eq!(fields, listed);
        for (key, value) in snap.inbound_concurrency_fields() {
            assert_eq!(json[key], value, "{key} carries its own field");
        }
    }

    /// The test record holds only watched remotes, in order.
    #[test]
    fn conn_identity_test_record_is_per_watched_remote() {
        let metrics = TransportMetrics::new();
        let watched: SocketAddr = "10.255.9.2:7".parse().unwrap();
        let other: SocketAddr = "10.255.9.3:7".parse().unwrap();
        metrics.watch_conn_identity(watched);
        metrics.record_conn_identity(watched, ConnIdentity::SetDialed);
        metrics.record_conn_identity(other, ConnIdentity::OwnKey);
        metrics.record_conn_identity(watched, ConnIdentity::SameConnectRequest);
        assert_eq!(
            metrics.conn_identity_from(watched),
            vec![ConnIdentity::SetDialed, ConnIdentity::SameConnectRequest]
        );
        assert!(metrics.conn_identity_from(other).is_empty());
    }

    /// The snapshot field carrying a stray-intro kind (exhaustive, as above).
    fn stray_count(snap: &TransportSnapshot, kind: StrayIntro) -> u32 {
        match kind {
            StrayIntro::AfterDeadline => snap.stray_intro_after_deadline,
            StrayIntro::SameIpOtherPort => snap.stray_intro_same_ip_other_port,
            StrayIntro::Other => snap.stray_intro_other,
        }
    }

    /// The snapshot field carrying a demultiplexer class (exhaustive).
    fn demux_count(snap: &TransportSnapshot, class: DemuxClass) -> u64 {
        match class {
            DemuxClass::Legacy => snap.demux_legacy,
            DemuxClass::Quic => snap.demux_quic,
            DemuxClass::Other => snap.demux_other,
        }
    }

    /// The snapshot field carrying a QUIC ingress outcome (exhaustive).
    fn quic_ingress_count(snap: &TransportSnapshot, outcome: QuicIngressOutcome) -> u64 {
        match outcome {
            QuicIngressOutcome::Forwarded => snap.quic_ingress_forwarded,
            QuicIngressOutcome::NotAllowed => snap.quic_ingress_not_allowed,
            QuicIngressOutcome::QueueFull => snap.quic_ingress_queue_full,
            QuicIngressOutcome::SourceFull => snap.quic_ingress_source_full,
            QuicIngressOutcome::NoIngress => snap.quic_ingress_no_ingress,
            QuicIngressOutcome::ReserveFull => snap.quic_ingress_reserve_full,
        }
    }

    /// The snapshot field carrying an egress decision (exhaustive).
    fn egress_count(snap: &TransportSnapshot, decision: EgressDecision) -> u64 {
        match decision {
            EgressDecision::Immediate => snap.egress_immediate,
            EgressDecision::Waited => snap.egress_waited,
            EgressDecision::Unpaced => snap.egress_unpaced,
        }
    }

    /// The snapshot field carrying a dial-queue-wait bucket (exhaustive).
    fn wait_count(snap: &TransportSnapshot, bucket: DialQueueWait) -> u32 {
        match bucket {
            DialQueueWait::Lt100Ms => snap.dial_queue_wait_lt_100ms,
            DialQueueWait::Lt1S => snap.dial_queue_wait_lt_1s,
            DialQueueWait::Lt3S => snap.dial_queue_wait_lt_3s,
            DialQueueWait::Ge3S => snap.dial_queue_wait_ge_3s,
        }
    }

    /// Attempts and establishments reach the snapshot per origin, summing to
    /// the untagged counters; `take_snapshot` resets them, but never the
    /// cumulative totals the OTel instrument reads.
    #[test]
    fn nat_origin_counts_snapshot_and_reset() {
        let metrics = TransportMetrics::new();
        // Origin `i` is attempted `i + 1` times and established once fewer,
        // so every field has a distinct count and a swapped one is caught.
        for (i, origin) in NatAttemptOrigin::ALL.into_iter().enumerate() {
            for _ in 0..=i {
                metrics.record_nat_traversal_attempt(TEST_REMOTE, origin);
            }
            for _ in 0..i {
                metrics.record_nat_traversal_established(TEST_REMOTE, origin);
            }
        }
        let n = NatAttemptOrigin::COUNT as u32;
        let attempts = n * (n + 1) / 2;
        let established = n * (n - 1) / 2;
        let read = metrics.read_snapshot();
        let snap = metrics.take_snapshot().expect("attempts are activity");
        for s in [&read, &snap] {
            for (i, origin) in NatAttemptOrigin::ALL.into_iter().enumerate() {
                assert_eq!(
                    origin_counts(s, origin),
                    (i as u32 + 1, i as u32),
                    "{origin:?}"
                );
            }
            assert_eq!(s.nat_traversal_attempts, attempts);
            assert_eq!(s.nat_traversal_established, established);
        }

        metrics.record_packet_sent("10.0.0.1:1".parse().unwrap(), 1);
        let snap = metrics.take_snapshot().expect("activity");
        for origin in NatAttemptOrigin::ALL {
            assert_eq!(
                origin_counts(&snap, origin),
                (0, 0),
                "{origin:?} must reset"
            );
        }
        let (cum_attempts, cum_established, _, _) = metrics.cumulative_nat_traversal();
        assert_eq!(
            (cum_attempts, cum_established),
            (u64::from(attempts), u64::from(established)),
            "cumulative totals must not reset"
        );
    }

    /// Stray intros reach the snapshot per kind and reset with it.
    #[test]
    fn stray_intro_counts_snapshot_and_reset() {
        let metrics = TransportMetrics::new();
        for (i, kind) in StrayIntro::ALL.into_iter().enumerate() {
            for _ in 0..=i {
                metrics.record_stray_intro(TEST_REMOTE, kind);
            }
        }
        let read = metrics.read_snapshot();
        let snap = metrics.take_snapshot().expect("stray intros are activity");
        for s in [&read, &snap] {
            for (i, kind) in StrayIntro::ALL.into_iter().enumerate() {
                assert_eq!(stray_count(s, kind), i as u32 + 1, "{kind:?}");
            }
        }
        assert!(metrics.take_snapshot().is_none(), "stray intros must reset");
    }

    /// Demultiplexer counts reach the snapshot per class and reset with it.
    #[test]
    fn demux_counts_snapshot_and_reset() {
        let metrics = TransportMetrics::new();
        for (i, class) in DemuxClass::ALL.into_iter().enumerate() {
            for _ in 0..=i {
                metrics.record_demux(TEST_REMOTE, class);
            }
        }
        let read = metrics.read_snapshot();
        let snap = metrics.take_snapshot().expect("demux counts are activity");
        for s in [&read, &snap] {
            for (i, class) in DemuxClass::ALL.into_iter().enumerate() {
                assert_eq!(demux_count(s, class), i as u64 + 1, "{class:?}");
            }
        }
        assert!(metrics.take_snapshot().is_none(), "demux counts must reset");
    }

    /// QUIC ingress outcomes reach the snapshot per outcome and reset with it.
    #[test]
    fn quic_ingress_counts_snapshot_and_reset() {
        let metrics = TransportMetrics::new();
        for (i, outcome) in QuicIngressOutcome::ALL.into_iter().enumerate() {
            for _ in 0..=i {
                metrics.record_quic_ingress(outcome);
            }
        }
        let read = metrics.read_snapshot();
        let snap = metrics
            .take_snapshot()
            .expect("quic ingress counts are activity");
        for s in [&read, &snap] {
            for (i, outcome) in QuicIngressOutcome::ALL.into_iter().enumerate() {
                assert_eq!(quic_ingress_count(s, outcome), i as u64 + 1, "{outcome:?}");
            }
        }
        assert!(
            metrics.take_snapshot().is_none(),
            "quic ingress counts must reset"
        );
    }

    /// Egress cap counts reach the snapshot per decision, with bytes, waits,
    /// long waits, debt and forgiveness, and all reset with it.
    #[test]
    fn egress_counts_snapshot_and_reset() {
        let metrics = TransportMetrics::new();
        for (i, decision) in EgressDecision::ALL.into_iter().enumerate() {
            for _ in 0..=i {
                let wait_us = match decision {
                    EgressDecision::Waited => 300,
                    EgressDecision::Immediate | EgressDecision::Unpaced => 0,
                };
                metrics.record_egress(decision, 100, wait_us);
            }
        }
        metrics.record_egress(EgressDecision::Waited, 100, 3_000_000);
        metrics.record_egress_long_wait(WaitCause::Connection);
        metrics.record_egress_stream_abandoned(WaitCause::Cap);
        metrics.record_egress_stream_abandoned(WaitCause::Cap);
        metrics.record_egress_stream_abandoned(WaitCause::Other);
        metrics.record_egress_stream_refused(WaitCause::Connection);
        metrics.record_egress_debt(5_000);
        metrics.record_egress_debt(2_000);
        metrics.record_egress_forgiven(7);
        let read = metrics.read_snapshot();
        let snap = metrics.take_snapshot().expect("egress counts are activity");
        for s in [&read, &snap] {
            // 1 immediate, 2 + 1 waited, 3 unpaced, all of 100 bytes.
            assert_eq!(s.egress_immediate, 1);
            assert_eq!(s.egress_waited, 3);
            assert_eq!(s.egress_unpaced, 3);
            assert_eq!(s.egress_bytes, 700);
            assert_eq!(s.egress_bytes_waited, 300);
            assert_eq!(s.egress_wait_us_sum, 2 * 300 + 3_000_000);
            assert_eq!(s.egress_wait_us_max, 3_000_000);
            assert_eq!(s.egress_long_waits_cap, 0);
            assert_eq!(s.egress_long_waits_connection, 1);
            assert_eq!(s.egress_long_waits_other, 0);
            assert_eq!(s.egress_streams_abandoned_cap, 2);
            assert_eq!(s.egress_streams_abandoned_connection, 0);
            assert_eq!(s.egress_streams_abandoned_other, 1);
            assert_eq!(s.egress_streams_refused_cap, 0);
            assert_eq!(s.egress_streams_refused_connection, 1);
            assert_eq!(s.egress_streams_refused_other, 0);
            assert_eq!(s.egress_debt_hwm_bytes, 5_000);
            assert_eq!(s.egress_debt_forgiven_bytes, 7);
        }
        assert!(
            metrics.take_snapshot().is_none(),
            "egress counts must reset"
        );
        let after = metrics.read_snapshot();
        assert_eq!(after.egress_debt_hwm_bytes, 0, "the high-water mark resets");
    }

    /// Evictions from the recent-failure table reach the snapshot, count as
    /// activity on their own, and reset.
    #[test]
    fn stray_intro_failures_evicted_snapshot_and_reset() {
        let metrics = TransportMetrics::new();
        metrics.record_stray_intro_failures_evicted(0);
        assert!(metrics.take_snapshot().is_none(), "zero is not activity");
        metrics.record_stray_intro_failures_evicted(2);
        metrics.record_stray_intro_failures_evicted(1);
        assert_eq!(metrics.read_snapshot().stray_intro_failures_evicted, 3);
        let snap = metrics.take_snapshot().expect("evictions are activity");
        assert_eq!(snap.stray_intro_failures_evicted, 3);
        assert!(metrics.take_snapshot().is_none(), "evictions must reset");
    }

    /// Bucket boundaries: each bound belongs to the bucket above it.
    #[test]
    fn dial_queue_wait_bucket_boundaries() {
        let ms = Duration::from_millis;
        for (wait, bucket) in [
            (ms(0), DialQueueWait::Lt100Ms),
            (ms(99), DialQueueWait::Lt100Ms),
            (ms(100), DialQueueWait::Lt1S),
            (ms(999), DialQueueWait::Lt1S),
            (ms(1000), DialQueueWait::Lt3S),
            (ms(2999), DialQueueWait::Lt3S),
            (ms(3000), DialQueueWait::Ge3S),
            (Duration::MAX, DialQueueWait::Ge3S),
        ] {
            assert_eq!(DialQueueWait::bucket(wait), bucket, "{wait:?}");
        }
    }

    /// Dial queue waits reach the snapshot per bucket and reset with it.
    #[test]
    fn dial_queue_wait_counts_snapshot_and_reset() {
        let metrics = TransportMetrics::new();
        let waits = [0, 150, 150, 1500, 1500, 1500, 4000, 4000, 4000, 4000];
        for wait in waits {
            metrics.record_dial_queue_wait(TEST_REMOTE, Duration::from_millis(wait));
        }
        let snap = metrics.take_snapshot().expect("waits are activity");
        for (i, bucket) in DialQueueWait::ALL.into_iter().enumerate() {
            assert_eq!(wait_count(&snap, bucket), i as u32 + 1, "{bucket:?}");
        }
        assert!(metrics.take_snapshot().is_none(), "waits must reset");
    }

    /// Each new counter alone, on a fresh collector, is activity: one
    /// missing from `has_activity` would be dropped whenever it is the only
    /// thing that happened in a period.
    #[test]
    fn each_new_counter_alone_is_activity() {
        for origin in NatAttemptOrigin::ALL {
            let metrics = TransportMetrics::new();
            metrics.nat_established_by_origin[origin as usize].fetch_add(1, Ordering::Relaxed);
            let snap = metrics
                .take_snapshot()
                .unwrap_or_else(|| panic!("established {origin:?} alone must be activity"));
            assert_eq!(origin_counts(&snap, origin), (0, 1), "{origin:?}");
            let metrics = TransportMetrics::new();
            metrics.nat_attempts_by_origin[origin as usize].fetch_add(1, Ordering::Relaxed);
            let snap = metrics
                .take_snapshot()
                .unwrap_or_else(|| panic!("attempt {origin:?} alone must be activity"));
            assert_eq!(origin_counts(&snap, origin), (1, 0), "{origin:?}");
        }
        for kind in StrayIntro::ALL {
            let metrics = TransportMetrics::new();
            metrics.record_stray_intro(TEST_REMOTE, kind);
            let snap = metrics
                .take_snapshot()
                .unwrap_or_else(|| panic!("{kind:?} alone must be activity"));
            assert_eq!(stray_count(&snap, kind), 1, "{kind:?}");
        }
        for decision in EgressDecision::ALL {
            let metrics = TransportMetrics::new();
            metrics.record_egress(decision, 1, 0);
            let snap = metrics
                .take_snapshot()
                .unwrap_or_else(|| panic!("{decision:?} alone must be activity"));
            assert_eq!(egress_count(&snap, decision), 1, "{decision:?}");
        }
        {
            let metrics = TransportMetrics::new();
            metrics.record_egress_forgiven(1);
            assert!(
                metrics.take_snapshot().is_some(),
                "forgiven debt alone must be activity"
            );
        }
        for class in DemuxClass::ALL {
            let metrics = TransportMetrics::new();
            metrics.record_demux(TEST_REMOTE, class);
            let snap = metrics
                .take_snapshot()
                .unwrap_or_else(|| panic!("{class:?} alone must be activity"));
            assert_eq!(demux_count(&snap, class), 1, "{class:?}");
        }
        for outcome in QuicIngressOutcome::ALL {
            let metrics = TransportMetrics::new();
            metrics.record_quic_ingress(outcome);
            let snap = metrics
                .take_snapshot()
                .unwrap_or_else(|| panic!("{outcome:?} alone must be activity"));
            assert_eq!(quic_ingress_count(&snap, outcome), 1, "{outcome:?}");
        }
        for bucket in DialQueueWait::ALL {
            let metrics = TransportMetrics::new();
            metrics.dial_queue_wait[bucket as usize].fetch_add(1, Ordering::Relaxed);
            let snap = metrics
                .take_snapshot()
                .unwrap_or_else(|| panic!("{bucket:?} alone must be activity"));
            assert_eq!(wait_count(&snap, bucket), 1, "{bucket:?}");
        }
        {
            // The connections sampled are the inbound concurrency activity
            // term, and the only one: the thresholds and the maximum never
            // appear without it.
            let sampled = SnapshotExtras {
                inbound_concurrency_conns_sampled: 1,
                ..Default::default()
            };
            assert!(sampled.has_activity(), "conns_sampled alone is activity");
            let rest = SnapshotExtras {
                inbound_concurrency_conns_ge_8: 1,
                inbound_concurrency_conns_ge_16: 1,
                inbound_concurrency_conns_ge_32: 1,
                inbound_concurrency_conns_ge_64: 1,
                inbound_concurrency_conns_ge_128: 1,
                inbound_concurrency_conns_ge_256: 1,
                inbound_concurrency_max: 1,
                ..Default::default()
            };
            assert!(
                !rest.has_activity(),
                "thresholds and maximum are not activity terms"
            );
            let metrics = TransportMetrics::new();
            metrics.record_inbound_concurrency(&mut InboundConcurrencyPeak::default(), 1);
            let snap = metrics
                .take_snapshot()
                .expect("one inbound concurrency sample alone is activity");
            assert_eq!(snap.inbound_concurrency_conns_sampled, 1);
        }
    }

    /// Every new field is uploaded under `<prefix>_<label>`.
    #[test]
    fn new_counter_json_keys_match_labels() {
        let json = serde_json::to_value(TransportSnapshot::default()).unwrap();
        let mut keys = Vec::new();
        for origin in NatAttemptOrigin::ALL {
            keys.push(format!("nat_attempts_{}", origin.label()));
            keys.push(format!("nat_established_{}", origin.label()));
        }
        for kind in StrayIntro::ALL {
            keys.push(format!("stray_intro_{}", kind.label()));
        }
        for class in DemuxClass::ALL {
            keys.push(format!("demux_{}", class.label()));
        }
        for outcome in QuicIngressOutcome::ALL {
            keys.push(format!("quic_ingress_{}", outcome.label()));
        }
        for decision in EgressDecision::ALL {
            keys.push(format!("egress_{}", decision.label()));
        }
        for cause in WaitCause::ALL {
            keys.push(format!("egress_long_waits_{}", cause.label()));
            keys.push(format!("egress_streams_abandoned_{}", cause.label()));
            keys.push(format!("egress_streams_refused_{}", cause.label()));
        }
        for bucket in DialQueueWait::ALL {
            keys.push(format!("dial_queue_wait_{}", bucket.label()));
        }
        for key in keys {
            assert!(json.get(&key).is_some(), "missing snapshot key {key}");
        }
    }

    /// Each NAT failure kind lands in its own counter.
    #[test]
    fn nat_failure_kinds_are_partitioned() {
        let metrics = TransportMetrics::new();
        for kind in [
            NatFailureKind::NoResponse,
            NatFailureKind::NoResponse,
            NatFailureKind::Undecryptable,
            NatFailureKind::VersionIncompatible,
            NatFailureKind::Incomplete,
            NatFailureKind::SendError,
            NatFailureKind::Other,
        ] {
            metrics.record_nat_failure_kind(kind);
        }
        let snap = metrics.take_snapshot().expect("NAT failures are activity");
        assert_eq!(
            (
                snap.nat_fail_no_response,
                snap.nat_fail_undecryptable,
                snap.nat_fail_version_incompatible,
                snap.nat_fail_incomplete,
                snap.nat_fail_send_error,
                snap.nat_fail_other,
            ),
            (2, 1, 1, 1, 1, 1)
        );
    }

    /// Per-attempt NAT failure samples are bounded per period, the overflow
    /// is counted, and both reset with the snapshot.
    #[test]
    fn nat_failure_samples_are_bounded_and_reset() {
        let metrics = TransportMetrics::new();
        for _ in 0..(MAX_NAT_FAILURE_SAMPLES + 3) {
            metrics.record_nat_failure(
                TEST_REMOTE,
                NatFailureKind::Undecryptable,
                NatAttemptSeen {
                    received_any: true,
                    decrypted_any: false,
                    deadline_reached: true,
                },
                NatAttemptOrigin::ConnectJoiner,
            );
        }
        let snap = metrics.take_snapshot().expect("failures are activity");
        assert_eq!(
            snap.nat_fail_undecryptable as usize,
            MAX_NAT_FAILURE_SAMPLES + 3
        );
        assert_eq!(snap.nat_fail_samples.len(), MAX_NAT_FAILURE_SAMPLES);
        assert_eq!(snap.nat_fail_samples_dropped, 3);
        assert_eq!(
            snap.nat_fail_samples[0],
            NatFailureSample {
                sub_reason: "undecryptable".into(),
                received_any: true,
                decrypted_any: false,
                deadline_reached: true,
                origin: "connect_joiner".into(),
            }
        );
        let json = serde_json::to_value(&snap).unwrap();
        assert_eq!(json["nat_fail_samples"][0]["sub_reason"], "undecryptable");
        assert_eq!(json["nat_fail_samples"][0]["origin"], "connect_joiner");
        assert!(metrics.take_snapshot().is_none(), "samples must reset");
    }

    /// Same IP with a different port is the endpoint-dependent mapping
    /// signal; a different IP is counted separately; the first report and a
    /// repeat of the same address change nothing.
    #[test]
    fn observed_external_addr_change_classification() {
        let metrics = TransportMetrics::new();
        let gw1: SocketAddr = "192.0.2.1:31337".parse().unwrap();
        let gw2: SocketAddr = "192.0.2.2:31337".parse().unwrap();
        let peer: SocketAddr = "192.0.2.3:5000".parse().unwrap();
        let v6_gw: SocketAddr = "[2001:db8::1]:31337".parse().unwrap();
        // Same mapping seen by two gateways: no change (no false positive).
        metrics.record_observed_external_addr(gw1, "203.0.113.5:40000".parse().unwrap());
        metrics.record_observed_external_addr(gw2, "203.0.113.5:40000".parse().unwrap());
        // Dual-stack: a v6 report is never compared with v4 ones.
        metrics.record_observed_external_addr(v6_gw, "[2001:db8::5]:40000".parse().unwrap());
        // The same reporter seeing a new port later is a rebinding, not EDM.
        metrics.record_observed_external_addr(gw2, "203.0.113.5:40001".parse().unwrap());
        // An IPv4-mapped IPv6 report is compared as IPv4 (same mapping: no change).
        metrics.record_observed_external_addr(gw1, "[::ffff:203.0.113.5]:40001".parse().unwrap());
        // A different reporter, same IP, different port: EDM signal.
        metrics.record_observed_external_addr(peer, "203.0.113.5:40123".parse().unwrap());
        // A different reporter, different IP.
        metrics.record_observed_external_addr(gw1, "198.51.100.9:40123".parse().unwrap());
        let snap = metrics.take_snapshot().expect("reports are activity");
        assert_eq!(snap.observed_addr_reports, 7);
        assert_eq!(snap.observed_addr_port_changes, 1);
        assert_eq!(snap.observed_addr_ip_changes, 1);
    }

    /// Percentiles are nearest-rank over one value per connection.
    #[test]
    fn conn_rtt_distribution_percentiles() {
        let d = ConnRttDistribution::from_samples(
            vec![50, 10, 40, 20, 30, 100, 90, 80, 70, 60],
            vec![5, 1],
        );
        assert_eq!(d.connections, 10);
        assert_eq!(d.srtt_p50_us, Some(50));
        assert_eq!(d.srtt_p90_us, Some(90));
        assert_eq!(d.srtt_max_us, Some(100));
        assert_eq!(d.min_rtt_p50_us, Some(1));
        assert_eq!(d.min_rtt_p90_us, Some(5));
        assert_eq!(d.min_rtt_max_us, Some(5));

        let single = ConnRttDistribution::from_samples(vec![7], vec![7]);
        assert_eq!((single.srtt_p50_us, single.srtt_p90_us), (Some(7), Some(7)));

        let empty = ConnRttDistribution::from_samples(vec![], vec![]);
        assert_eq!(empty.connections, 0);
        assert_eq!(empty.srtt_p50_us, None);
        assert_eq!(empty.min_rtt_max_us, None);
    }

    /// The uploaded JSON is additive: every pre-existing key is still
    /// present, and the new keys are there too.
    #[test]
    fn snapshot_json_keeps_old_keys_and_adds_new_ones() {
        let json = serde_json::to_value(TransportSnapshot::default()).unwrap();
        let obj = json.as_object().unwrap();
        for key in [
            "transfers_completed",
            "transfers_failed",
            "bytes_sent",
            "bytes_received",
            "avg_transfer_time_ms",
            "peak_throughput_bps",
            "avg_cwnd_bytes",
            "peak_cwnd_bytes",
            "min_cwnd_bytes",
            "slowdowns_triggered",
            "nat_traversal_attempts",
            "nat_traversal_established",
            "nat_traversal_failed_error",
            "nat_traversal_failed_version",
            "avg_rtt_us",
            "min_rtt_us",
            "max_rtt_us",
            "packets_sent",
            "packets_retransmitted",
            "bytes_retransmitted",
            "packets_abandoned",
            "rto_expiries",
            "tlp_probes",
            "standalone_ack_packets",
            "standalone_ack_bytes",
            "conn_rtt_connections",
            "conn_srtt_p50_us",
            "conn_srtt_p90_us",
            "conn_srtt_max_us",
            "conn_min_rtt_p50_us",
            "conn_min_rtt_p90_us",
            "conn_min_rtt_max_us",
            "nat_fail_no_response",
            "nat_fail_undecryptable",
            "nat_fail_version_incompatible",
            "nat_fail_incomplete",
            "nat_fail_send_error",
            "nat_fail_other",
            "observed_addr_reports",
            "observed_addr_port_changes",
            "observed_addr_ip_changes",
            "transfers_acked",
            "avg_transfer_ack_time_ms",
            "max_transfer_ack_time_ms",
            "inbound_queue_depth_hwm",
            "inbound_queue_drops",
            "gw_intro_bucket_drops",
            "gw_intro_demotion_denials",
            "gw_handshake_evictions",
            "gw_ramp_window_full_refusals",
            "gw_ramp_group_share_refusals",
            "gw_ramp_refusals_after_decrypt",
            "gw_intro_no_session_key",
            "upgrade_control_received",
            "upgrade_decline_suppressed",
            "handshake_unauthenticated_dropped",
            "quic_endpoint_down",
            "quic_adapter_panicked",
            "quic_breaker_trips",
            "quic_send_refused",
            "quic_breaker_suppressed",
            "quic_endpoint",
            "connect_native_offered_zero",
            "connect_native_offered_nonzero",
            "connect_native_decided_native",
            "connect_native_decided_udp",
            "connect_native_decision_without_offer",
            "connect_native_decision_native_unsupported",
            "connect_native_decision_over_cap",
            "connect_native_demotions",
            "connect_native_acceptor_demotions",
            "connect_native_admission_refused",
            "connect_native_setup_declined",
            "connect_native_refused_decided_udp",
            "connect_native_admission_control_dropped",
            "connect_native_rescued_by_udp_joiner",
            "connect_native_rescued_by_udp_acceptor",
            "connect_native_fallback_connected_joiner",
            "connect_native_fallback_connected_acceptor",
            "connect_native_both_dials_connected_udp_first",
            "connect_native_both_dials_connected_native_first",
            "connect_native_survivor_swapped",
            "connect_native_survivor_udp_dropped",
            "connect_native_punch_allowance_used",
            "connect_native_punch_allowance_exhausted_peer",
            "connect_native_punch_allowance_exhausted_node",
            "connect_native_punch_refused_proven",
            "connect_native_punch_refused_unproven",
            "connect_native_offer_level",
            "connect_native_offer_percent",
            "connect_native_offer_ready",
            "quic_close_sent_node_dropped_peer",
            "quic_close_sent_downgrade",
            "quic_close_sent_identity_mismatch",
            "quic_close_sent_send_abort_limit",
            "quic_close_sent_peer_not_acknowledging",
            "quic_close_sent_control_refused",
            "quic_close_sent_session_ended",
            "quic_close_sent_recycle_for_data",
            "quic_close_sent_over_budget",
            "quic_close_sent_version_incompatible",
            "quic_close_sent_hello_refused",
            "quic_close_received",
            "quic_upgrade",
            "quic_fallback",
            "quic_churned_fallback",
            "quic_carried_fallback",
            "quic_path_age_at_close",
            "connect_native_setup",
            "connect_native_setup_joiner",
            "connect_native_setup_acceptor",
            "connect_arm",
            "quic_gateway_admission",
            "gateway_native_join",
            "gateway_native_join_failure",
            "gateway_native_join_time",
            "quic_establish_ms_p50",
            "quic_establish_ms_p90",
            "quic_establish_samples",
            "quic_paths_offered_or_dialing",
            "quic_paths_active",
            "quic_flow_control_window_bytes",
            "nat_fail_samples",
            "nat_fail_samples_dropped",
            "inbound_stream_refused_invalid_length",
            "inbound_stream_refused_connection_bytes",
            "inbound_stream_refused_connection_streams",
            "inbound_stream_closed_too_many_refusals",
            "inbound_stream_evicted_idle",
            "inbound_stream_evicted_age",
            "inbound_stream_stream_id_on_both_paths",
            "inbound_stream_complete_charge_past_age",
            "inbound_stream_evicted_below_rate",
            "nat_attempts_connect_joiner",
            "nat_attempts_connect_acceptor",
            "nat_attempts_gateway",
            "nat_attempts_ring_peer_no_transport",
            "nat_established_connect_joiner",
            "nat_established_connect_acceptor",
            "nat_established_gateway",
            "nat_established_ring_peer_no_transport",
            "stray_intro_after_deadline",
            "stray_intro_same_ip_other_port",
            "stray_intro_other",
            "stray_intro_failures_evicted",
            "dial_queue_wait_lt_100ms",
            "dial_queue_wait_lt_1s",
            "dial_queue_wait_lt_3s",
            "dial_queue_wait_ge_3s",
            "demux_legacy",
            "demux_quic",
            "demux_other",
            "quic_ingress_forwarded",
            "quic_ingress_not_allowed",
            "quic_ingress_queue_full",
            "quic_ingress_source_full",
            "quic_ingress_no_ingress",
            "quic_ingress_reserve_full",
            "egress_immediate",
            "egress_waited",
            "egress_unpaced",
            "egress_bytes",
            "egress_bytes_waited",
            "egress_wait_us_sum",
            "egress_wait_us_max",
            "egress_long_waits_cap",
            "egress_long_waits_connection",
            "egress_long_waits_other",
            "egress_streams_abandoned_cap",
            "egress_streams_abandoned_connection",
            "egress_streams_abandoned_other",
            "egress_streams_refused_cap",
            "egress_streams_refused_connection",
            "egress_streams_refused_other",
            "egress_debt_hwm_bytes",
            "egress_debt_forgiven_bytes",
            "egress_retransmits_deferred",
            "egress_probes_skipped",
            "conn_identity_set_dialed",
            "conn_identity_set_proven",
            "conn_identity_expected_inbound_bound",
            "conn_identity_expected_inbound_unbound",
            "conn_identity_set_connect_request",
            "conn_identity_same_connect_request",
            "conn_identity_changed_connect_request",
            "conn_identity_connect_request_known_addr",
            "conn_identity_set_connect_peer",
            "conn_identity_same_connect_peer",
            "conn_identity_changed_connect_peer",
            "conn_identity_changed_ring_promotion",
            "conn_identity_claim_held",
            "conn_identity_pending_claim_bound",
            "conn_identity_quiet_holder_replaced",
            "conn_identity_claim_held_long",
            "conn_identity_own_key",
            "conn_identity_duplicate_key",
            "conn_identity_teardown_key_elsewhere",
            "conn_identity_teardown_unidentified",
            "conn_identity_teardown_key_unmapped",
            "conn_identity_promotion_key_mismatch",
            "conn_identity_transport_key_set",
            "conn_identity_transport_key_same",
            "conn_identity_transport_key_refused",
            "conn_identity_transport_key_sent",
            "conn_identity_transport_key_undelivered",
            "inbound_concurrency_conns_sampled",
            "inbound_concurrency_conns_ge_8",
            "inbound_concurrency_conns_ge_16",
            "inbound_concurrency_conns_ge_32",
            "inbound_concurrency_conns_ge_64",
            "inbound_concurrency_conns_ge_128",
            "inbound_concurrency_conns_ge_256",
            "inbound_concurrency_max",
        ] {
            assert!(obj.contains_key(key), "missing key {key}");
        }
        // The snapshot is also bincode-encoded into the local event log, so
        // it must round-trip there (no `serde(flatten)` / untagged tricks).
        let snap = TransportSnapshot {
            rto_expiries: 4,
            conn_srtt_p50_us: Some(12),
            avg_cwnd_bytes: None,
            ..Default::default()
        };
        let bytes = bincode::serialize(&snap).unwrap();
        let back: TransportSnapshot = bincode::deserialize(&bytes).unwrap();
        assert_eq!(back.rto_expiries, 4);
        assert_eq!(back.conn_srtt_p50_us, Some(12));
    }
}
