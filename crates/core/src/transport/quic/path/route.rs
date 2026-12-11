//! What the node does with the outcome of a data send on a path (#5940).
//!
//! A message has one route, chosen when it is sent. [`next_step`] is the table
//! that says whether it goes again on the UDP session. The rule behind every
//! row: a message goes on UDP only when the outcome proves the receiver cannot
//! deliver it. So a message is never delivered twice, and a Short needs no dedup
//! at the receiver.
//!
//! | Outcome | Short | Stream or pipe |
//! |---|---|---|
//! | `Sent` | done | done |
//! | `MaybeDelivered` | done | done |
//! | `Failed(NotOpened)` | UDP | UDP, same id |
//! | `Failed(NotOpened(NoCredit))` on a native path | same path again, `NOT_OPENED_RETRIES` times, then dropped | same |
//! | `Failed(NotOpened(Paced))` (the pacer refused it) | UDP, charged to the pacer | UDP, same id, charged to the pacer |
//! | `Failed(TimedOut)` after open | UDP | give up |
//! | `Failed(Paced)` after open | UDP, charged to the pacer | give up |
//! | `ConnectionLost` before the end | UDP | give up |
//! | Stopped `NOT_ACCEPTING_DATA` | UDP | UDP, same id |
//! | Stopped `BUDGET_REFUSED` | UDP | give up |
//! | Any other stop | give up | give up |
//! | A frame that cannot be built | UDP | UDP, same id |
//! | `Source`, `LengthMismatch` | not reached | give up |
//!
//! A Short needs its end to be delivered, so one whose end was not sent cannot
//! arrive. A Stream that opened may be known to the receiver, which remembers its
//! id and may hold its handle (now cancelled) and its metadata, so it never goes
//! again under that id. The operation layer retries with a fresh id, as it does
//! after a UDP stream fails. A frame that cannot be built opened no stream, and
//! UDP then refuses or carries the message by its own rules.
//!
//! Every outcome goes through [`QuicPath::settle`], which also counts it and
//! keeps the path's stall count.

use std::time::Duration;

use super::super::recycle::{self, ACK_WATCH_WINDOW, cap_held};
use super::super::socket::CapHoldReading;
use super::bounded::{BoundedSend, MaybeDelivered, NotOpened, QuietProof, SendFailure};
use super::{QuicPath, QuicSendError, stop_code};
use crate::transport::metrics::{QuicCloseCode, ShortDropCause};

/// Send timeouts in a row, with no acknowledgement on the path, that close it
/// with `DOWNGRADE` ([`StallCount`]). A send that never opens or that waits for
/// its acknowledgement past its deadline costs no reset, so
/// `recycle::SEND_ABORT_LIMIT` does not see it, and that limit is too slow to catch
/// a path that has stopped moving. This costs a normal backoff and is never
/// permanent.
pub(crate) const STALLED_SENDS_LIMIT: u32 = 8;

/// Which kind of data send an outcome belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SendKind {
    /// A Short of one packet, from the path's short queue.
    Short,
    /// A Short past one packet, which goes on UDP as a stream.
    LargeShort,
    /// A Stream from bytes.
    Stream,
    /// A Stream from an inbound stream being forwarded.
    Pipe,
}

impl SendKind {
    pub(crate) const ALL: [Self; 4] = [Self::Short, Self::LargeShort, Self::Stream, Self::Pipe];

    /// Its name in telemetry (`quic_data_send_<kind>_<result>`).
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Short => "short",
            Self::LargeShort => "large_short",
            Self::Stream => "stream",
            Self::Pipe => "pipe",
        }
    }

    fn is_short(self) -> bool {
        match self {
            Self::Short | Self::LargeShort => true,
            Self::Stream | Self::Pipe => false,
        }
    }
}

/// What the sender does next with a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NextStep {
    /// The send happened: `Sent` or `MaybeDelivered`.
    Done,
    /// The receiver cannot deliver this: send it on the UDP session.
    SendOnUdp,
    /// The message is gone. The operation layer retries if it wants to.
    GiveUp,
}

quic_outcomes! {
    /// How a data send ended, for the path's counters.
    enum QuicSendResult {
        Sent => "sent",
        MaybeDelivered => "maybe_delivered",
        /// No stream was opened, and the message went on UDP.
        NotOpenedUdp => "not_opened_udp",
        /// A stream was opened, and the message went on UDP.
        FailedUdp => "failed_udp",
        Dropped => "dropped",
    }
}

quic_outcomes! {
    /// What else happened to the path's data sends.
    enum QuicSendEvent {
        /// The short queue was full, so the message went on UDP at once.
        ShortOverflowUdp => "short_overflow_udp",
        /// The peer refused data with `NOT_ACCEPTING_DATA`.
        DataRefused => "data_refused",
        /// The path was closed after `STALLED_SENDS_LIMIT` send timeouts in a row.
        StalledClosed => "stalled_closed",
        /// A message on its way to UDP could not be sent there, and is lost.
        UdpSendFailed => "udp_send_failed",
        /// A send timed out with nothing acknowledged for the window, so new
        /// sends went on UDP ([`QuicPath::is_suspect`]).
        SuspectEntered => "suspect_entered",
        /// The connection acknowledged something again, so the path took sends
        /// again.
        SuspectLeft => "suspect_left",
        /// The connection's bandwidth-limit pacer refused a send, before or
        /// after its stream opened (`pacer` module). Also counted under its
        /// kind's result.
        PacerRefused => "pacer_refused",
        /// A cancelled one-packet send whose acknowledgement had not come
        /// released its send epoch at once: `ACK_WAITS_WITHOUT_PERMIT` such
        /// sends were already waiting on the path (`Outgoing`'s drop).
        AckWaitReleased => "ack_wait_released",
        /// A send ended while it waited in `open_uni` for a stream credit: the
        /// peer's uni-stream limit was full for its whole open deadline, so it
        /// ended `NotOpened` (and went on UDP if it could). Most often a fresh
        /// data path whose peer has not raised its limit from
        /// `config::DATA_START_UNI_STREAMS` yet. Also counted under its
        /// kind's result.
        StreamLimitFull => "stream_limit_full",
        /// A send on a native path (no UDP session) opened no stream within its
        /// deadline, and was sent again on the same path instead of dropped
        /// (`QuicPath::retry_not_opened`). Nothing reached the receiver, so the
        /// second attempt cannot duplicate it.
        NotOpenedRetried => "not_opened_retried",
        /// A send that was retried after `NotOpenedRetried` then went through, so
        /// the retry saved a message the first attempt would have dropped.
        NotOpenedRetrySent => "not_opened_retry_sent",
        /// A native connection's short was refused because its queue was full
        /// (`DataRoute::queue_native_short`): the path is behind. Not a give-up
        /// after the open deadline, which counts `short_dropped`.
        NativeShortQueueFull => "native_short_queue_full",
        /// A native connection's route worker panicked (counted, then the panic
        /// is raised again). An upgrade's worker counts as
        /// `quic_upgrade_task_panicked` instead.
        NativeWorkerPanicked => "native_worker_panicked",
    }
}

/// Extra attempts a native path makes at a send that waited out its open deadline
/// for the peer's stream credit. Each attempt waits the open deadline again for a stream credit, so
/// the wait between attempts is the deadline itself and needs no timer of its own.
/// Two keeps a send that cannot open from holding its slot for more than three
/// open deadlines.
pub(crate) const NOT_OPENED_RETRIES: u32 = 2;

/// What to do after `outcome` of a send of `kind`, and how to count it.
pub(crate) fn next_step(kind: SendKind, outcome: &BoundedSend) -> (NextStep, QuicSendResult) {
    use NextStep::{Done, GiveUp, SendOnUdp};
    use QuicSendResult as R;
    let short_goes_on_udp = if kind.is_short() { SendOnUdp } else { GiveUp };
    let (step, opened) = match outcome {
        BoundedSend::Sent => return (Done, R::Sent),
        BoundedSend::MaybeDelivered(_) => return (Done, R::MaybeDelivered),
        BoundedSend::Failed(SendFailure::NotOpened(_)) => (SendOnUdp, false),
        BoundedSend::Failed(SendFailure::TimedOut | SendFailure::Paced) => {
            (short_goes_on_udp, true)
        }
        BoundedSend::Failed(SendFailure::Error(error)) => match error {
            QuicSendError::InvalidFrame(_) => (SendOnUdp, false),
            QuicSendError::ConnectionLost(_) | QuicSendError::Closed => (short_goes_on_udp, true),
            QuicSendError::Source(_) | QuicSendError::LengthMismatch { .. } => (GiveUp, true),
            QuicSendError::Stopped(code) => match u32::try_from(*code) {
                Ok(stop_code::NOT_ACCEPTING_DATA) => (SendOnUdp, true),
                Ok(stop_code::BUDGET_REFUSED) => (short_goes_on_udp, true),
                Ok(_) | Err(_) => (GiveUp, true),
            },
        },
    };
    let result = match (step, opened) {
        (SendOnUdp, false) => R::NotOpenedUdp,
        (SendOnUdp, true) => R::FailedUdp,
        (Done | GiveUp, _) => R::Dropped,
    };
    (step, result)
}

/// Why a Short whose send ended in `outcome` was given up, for
/// `quic_short_dropped_<cause>`. Read where `settle` decides the drop, from the
/// outcome that decided it. A message goes on UDP and is never given up for
/// `Sent` or `MaybeDelivered`, so those have no cause.
pub(crate) fn short_drop_cause(outcome: &BoundedSend) -> ShortDropCause {
    use ShortDropCause as C;
    match outcome {
        BoundedSend::Sent | BoundedSend::MaybeDelivered(_) => {
            debug_assert!(false, "a send that was done is not a drop");
            C::StoppedOther
        }
        BoundedSend::Failed(SendFailure::NotOpened(NotOpened::TimedOut | NotOpened::NoCredit)) => {
            C::NotOpenedExhausted
        }
        BoundedSend::Failed(SendFailure::NotOpened(NotOpened::ConnectionLost(_))) => {
            C::ConnectionLost
        }
        BoundedSend::Failed(SendFailure::NotOpened(NotOpened::Paced) | SendFailure::Paced) => {
            C::Paced
        }
        BoundedSend::Failed(SendFailure::TimedOut) => C::TimedOut,
        BoundedSend::Failed(SendFailure::Error(error)) => match error {
            QuicSendError::InvalidFrame(_) => C::InvalidFrame,
            QuicSendError::ConnectionLost(_) | QuicSendError::Closed => C::ConnectionLost,
            QuicSendError::Source(_) | QuicSendError::LengthMismatch { .. } => C::SourceError,
            QuicSendError::Stopped(code) => match u32::try_from(*code) {
                Ok(stop_code::NOT_ACCEPTING_DATA) => C::PeerRefusedData,
                Ok(stop_code::BUDGET_REFUSED) => C::BudgetRefused,
                Ok(_) | Err(_) => C::StoppedOther,
            },
        },
    }
}

/// Whether `outcome` is a send deadline running out with the stream open and
/// not moving, or waiting for the acknowledgement of its end. Whether it
/// counts against the path is [`StallCount`]'s decision. A send the pacer
/// refused is not one: this side held it back, and the path said nothing
/// (`pacer` module), so it never counts toward the stall close. Nor is one
/// that ran out before its stream opened: it waited for its source, for one
/// of this side's permits or for the peer's stream credit, which is
/// back-pressure, not a stall. What ends the cases these timeouts no longer
/// count: a path whose sends nothing acknowledges is closed by its
/// acknowledgement watch's dark-path rule (`recycle::AckWatch`) if it has no
/// UDP session, and by quinn's idle timeout if it has one; a peer that
/// acknowledges other traffic but never a stream's end has the stream reset
/// at its ack wait (`bounded::SendDeadlines::ack_wait`), and three strikes
/// within 30 min close a path with no UDP session
/// (`recycle::ACK_WAIT_EXPIRY_LIMIT`); on a path with one that rule only
/// observes (`recycle::ACK_WAITS_EXPIRED_CLOSES_WITH_UDP`), so such a peer is
/// bounded there by `recycle::SEND_ABORT_LIMIT` and the fallback; and a peer that withholds its stream limit is
/// closed by the stream-credit rule (`recycle::StreamCreditWatch`).
fn timed_out(outcome: &BoundedSend) -> bool {
    match outcome {
        BoundedSend::MaybeDelivered(MaybeDelivered::TimedOut)
        | BoundedSend::Failed(SendFailure::TimedOut) => true,
        BoundedSend::Failed(SendFailure::NotOpened(NotOpened::TimedOut | NotOpened::NoCredit))
        | BoundedSend::Sent
        | BoundedSend::MaybeDelivered(MaybeDelivered::ConnectionLost)
        | BoundedSend::Failed(SendFailure::NotOpened(NotOpened::ConnectionLost(_)))
        | BoundedSend::Failed(SendFailure::NotOpened(NotOpened::Paced))
        | BoundedSend::Failed(SendFailure::Paced)
        | BoundedSend::Failed(SendFailure::Error(_)) => false,
    }
}

/// How long the path must have gone with no packet newly acknowledged before a
/// timeout counts against it: the acknowledgement watch's window.
pub(crate) const STALL_PROGRESS_WINDOW: Duration = ACK_WATCH_WINDOW;

/// How long after a connection's last acknowledgement an egress cap hold of
/// its transmits still counts as progress: the window, or the longest one
/// transmit can wait at this cap ([`socket::cap_transmit_wait`]), whichever is
/// longer. A live path whose transmits the cap holds is acknowledged again
/// within that; a held transmit on a connection nothing has acknowledged for
/// longer is no evidence it is alive (a dark connection's own probes wait for a
/// saturated cap too, and counted without that limit they kept a dark
/// send going for 32 s). 10 s (the window) at 1 MB/s, about 13.3 s at
/// 100 kB/s, about 19.8 s at 64 KiB/s, longer at lower caps.
///
/// [`socket::cap_transmit_wait`]: super::super::socket::cap_transmit_wait
pub(crate) fn hold_credit(cap: &CapHoldReading) -> Duration {
    STALL_PROGRESS_WINDOW.max(cap.longest_wait)
}

/// What [`StallCount::take`] decided.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct StallVerdict {
    /// The eighth such timeout in a row or a later one: close the path.
    pub(crate) close: bool,
    /// The eighth exactly: the close is counted here even when the path was
    /// already closed, as before a close could be left for a later timeout.
    pub(crate) at_limit: bool,
    /// A timeout that counted: the path made no progress for the window.
    pub(crate) quiet_timeout: bool,
}

/// The path's count of send timeouts in a row, kept only while the path makes no
/// forward progress.
///
/// A timeout with the stream open counts, `MaybeDelivered(TimedOut)` included;
/// one before the stream opened does not ([`timed_out`]: a wait for a permit or
/// for the peer's stream credit is back-pressure; [`timed_out`] says what ends
/// those cases instead). A timeout counts only when no packet on the connection
/// was newly acknowledged within [`STALL_PROGRESS_WINDOW`] (quinn's acknowledged
/// packets, read from `recycle::CappedCubic`). So a busy relay whose 48 permits
/// are held by transfers that are being acknowledged, or a receiver whose consumer
/// is slow while its QUIC stack keeps acknowledging, never closes, and a path with
/// no acknowledgements does. Any acknowledgement, like any `Sent`, starts the
/// count again. Do not drop a kind of timeout from the count, and do not count
/// one while acknowledgements arrive.
///
/// The first counted timeout also makes the path suspect
/// ([`QuicPath::become_suspect`]), which keeps new sends off it. So on a path
/// that went dark the close fires only if `STALLED_SENDS_LIMIT` sends were
/// already on it, and on a path with a UDP session only before the dark rule
/// would have closed it (`QuicPath::settle`); otherwise a native path is closed
/// by the acknowledgement watch's dark rule (`recycle::dark_close_bound`) and
/// one with a UDP session by quinn's idle timeout, with its new data on UDP
/// meanwhile.
///
/// The acknowledgement count is read when a send settles, so progress is seen at
/// the next settle after it, within one send's deadline. A receiver whose
/// consumer stays stalled past the window while nothing else on the path is
/// acknowledged reads as a stalled path.
///
/// An egress cap hold of this connection's transmit counts as progress, as it
/// does for the acknowledgement watch (`recycle::cap_held`), while
/// `total-bandwidth-limit` holds them nothing can be acknowledged; but only
/// for [`hold_credit`] after the connection's last acknowledgement (the window,
/// or the longest one transmit can wait at the cap if that is longer). A held
/// transmit on a connection nothing has acknowledged for longer is no evidence
/// it is alive: a dark connection's own probes wait for a saturated cap too.
/// The record is the connection's own
/// (`socket::with_poller_holds`): a node-wide one would read as progress on
/// every path whenever any connection is held, and on a node whose cap binds
/// this count would never fire.
///
/// A [`QuietProof`] a timed-out send left dates the progress this sees
/// ([`Self::take`]), so a path that went dark mid-send counts its first
/// timeout.
///
/// A send the path's pacer refused ([`NotOpened::Paced`], [`SendFailure::Paced`])
/// is not a timeout and never counts: this side held it back. A pacer's waits
/// are not progress: they only hold writes into quinn's buffer, and on a live
/// path acknowledgements keep arriving meanwhile, so a paced path that goes
/// dark still goes suspect and closes.
#[derive(Debug)]
pub(crate) struct StallCount {
    in_a_row: u32,
    /// The acknowledged-packet count at the last settle.
    acked: Option<u64>,
    /// When the count last moved, or the cap last held a transmit, on the
    /// path's clock.
    progressed_at: u64,
    /// When the count last moved (or the path was built), on the path's clock.
    /// A cap hold is progress only within [`hold_credit`] of it.
    acked_at: u64,
    /// The cap's holds at the last settle, and since when a hold has been
    /// reported with no new hold event (`recycle::cap_held`).
    cap: Option<CapHoldReading>,
    hold_unchanged_since: Option<u64>,
}

impl StallCount {
    /// A count for a path built at `now_nanos`, when the connection had
    /// acknowledged `acked` packets: the path counts as having moved then.
    pub(crate) fn new(acked: Option<u64>, now_nanos: u64) -> Self {
        Self {
            in_a_row: 0,
            acked,
            progressed_at: now_nanos,
            acked_at: now_nanos,
            cap: None,
            hold_unchanged_since: None,
        }
    }

    /// Take `outcome`, with the connection's acknowledged-packet count `acked`
    /// (`None` when the controller does not count them) and the connection's
    /// egress cap holds `cap`, at `now_nanos`: whether it counted, and whether
    /// the path should close now (once, at the limit).
    ///
    /// Progress seen here is dated `now_nanos`. If `quiet` (a send that ran out
    /// of gap, [`QuietProof`]) still matches the counts, nothing moved after its
    /// `since`, and the last progress is dated no later than that, whether this
    /// settle or an earlier one saw it.
    pub(crate) fn take(
        &mut self,
        outcome: &BoundedSend,
        source_stalled: bool,
        acked: Option<u64>,
        cap: CapHoldReading,
        quiet: Option<QuietProof>,
        now_nanos: u64,
    ) -> StallVerdict {
        let previous = self.cap.replace(cap).unwrap_or(cap);
        let held = cap_held(&mut self.hold_unchanged_since, now_nanos, &cap, &previous);
        let acknowledged = acked.is_some_and(|acked| self.acked != Some(acked));
        if acknowledged {
            self.acked = acked;
            self.acked_at = now_nanos;
        }
        let window = u64::try_from(STALL_PROGRESS_WINDOW.as_nanos()).unwrap_or(u64::MAX);
        // A held transmit on a connection nothing has acknowledged for the
        // window is no evidence the path is alive: a dark connection's own
        // probes wait for a saturated cap too.
        let credit = u64::try_from(hold_credit(&cap).as_nanos()).unwrap_or(u64::MAX);
        let held = held && now_nanos.saturating_sub(self.acked_at) <= credit;
        if acknowledged || held {
            self.progressed_at = now_nanos;
            self.in_a_row = 0;
        }
        // A proof that still matches says nothing moved after its `since`, so
        // the last progress was no later than that, whichever settle first saw
        // it and dated it when it did. Both values are no earlier than the real
        // last move, so the smaller one still is.
        if let Some(proof) = quiet
            && !proof.live_hold_seen
            && acked == Some(proof.acked)
            && cap.holds == proof.holds
            && !cap.held_now
        {
            self.progressed_at = self.progressed_at.min(proof.since);
            // The same for the last acknowledgement, which a settle dates when
            // it sees it: nothing moved after `since`.
            self.acked_at = self.acked_at.min(proof.since);
        }
        if matches!(outcome, BoundedSend::Sent) {
            self.in_a_row = 0;
            return StallVerdict::default();
        }
        let quiet = acked.is_none() || now_nanos.saturating_sub(self.progressed_at) >= window;
        if !timed_out(outcome) || source_stalled || !quiet {
            return StallVerdict::default();
        }
        self.in_a_row += 1;
        StallVerdict {
            // At or past the limit: a close left alone at the limit (a dark
            // path with a UDP session, `QuicPath::settle`) is tried again at
            // the next counted timeout. Closing an already closed path sends
            // and counts nothing.
            close: self.in_a_row >= STALLED_SENDS_LIMIT,
            at_limit: self.in_a_row == STALLED_SENDS_LIMIT,
            quiet_timeout: true,
        }
    }
    /// Take a later acknowledgement time from the path's record (a send's
    /// watch may have seen the count move since this count last read it).
    pub(crate) fn note_acked_at(&mut self, at: u64) {
        if at != super::bounded::NO_ACK {
            self.acked_at = self.acked_at.max(at);
        }
    }

    /// When this count last saw the connection acknowledged.
    pub(crate) fn acked_at(&self) -> u64 {
        self.acked_at
    }

    /// Counted timeouts in a row. Tests only.
    #[cfg(test)]
    pub(crate) fn in_a_row(&self) -> u32 {
        self.in_a_row
    }

    /// [`Self::take`] with no egress cap.
    #[cfg(test)]
    pub(crate) fn take_uncapped(
        &mut self,
        outcome: &BoundedSend,
        source_stalled: bool,
        acked: Option<u64>,
        now_nanos: u64,
    ) -> bool {
        let no_cap = CapHoldReading {
            holds: 0,
            held_now: false,
            validity: Duration::ZERO,
            longest_wait: Duration::ZERO,
        };
        self.take(outcome, source_stalled, acked, no_cap, None, now_nanos)
            .close
    }
}

impl QuicPath {
    /// The stall count's timeouts in a row, and the quiet proof a timed-out
    /// send left. Tests only.
    #[cfg(test)]
    pub(crate) fn stall_state(&self) -> (u32, Option<QuietProof>) {
        (self.stall.lock().in_a_row(), *self.quiet.lock())
    }

    /// Whether a send that ended `outcome` on its `attempt`th try (from 0) should
    /// be sent again on this path, and counts the retry if so. Only a native path
    /// (no UDP session to fall back to) that still takes data retries, and only a
    /// send that waited out its open deadline for the peer's stream credit
    /// ([`NotOpened::NoCredit`]): `NotOpened` proves no stream existed and nothing
    /// reached the receiver, so a second attempt cannot duplicate the message.
    /// A closed connection, a pacer refusal or a wait on this side's own resources
    /// would fail the same way again, and a peer that refused data is not asked
    /// again. An upgraded path never retries: its fallback is UDP. Each attempt
    /// counts `StreamLimitFull` once.
    pub(crate) fn retry_not_opened(&self, outcome: &BoundedSend, attempt: u32) -> bool {
        let retry = !self.udp_fallback
            && self.sends_data()
            && attempt < NOT_OPENED_RETRIES
            && matches!(
                outcome,
                BoundedSend::Failed(SendFailure::NotOpened(NotOpened::NoCredit))
            );
        if retry {
            self.stats
                .record_send_event(QuicSendEvent::NotOpenedRetried);
        }
        retry
    }

    /// Count a send that went through after `attempt` retries.
    pub(crate) fn note_retry_outcome(&self, outcome: &BoundedSend, attempt: u32) {
        if attempt > 0 && matches!(outcome, BoundedSend::Sent) {
            self.stats
                .record_send_event(QuicSendEvent::NotOpenedRetrySent);
        }
    }

    /// Count `outcome` of a send of `kind` and say what to do with the message.
    /// Every data send of the node ends here.
    ///
    /// `source_stalled`: the send was waiting for its source when it timed out.
    /// That says nothing about the path, so the stall count does not move.
    /// `now_nanos` is on the path's clock ([`StallCount`]).
    pub(crate) fn settle(
        &self,
        kind: SendKind,
        outcome: &BoundedSend,
        source_stalled: bool,
        now_nanos: u64,
    ) -> NextStep {
        let (step, result) = match next_step(kind, outcome) {
            // A native path has no UDP session: what would go there is given up.
            (NextStep::SendOnUdp, _) if !self.udp_fallback => {
                (NextStep::GiveUp, QuicSendResult::Dropped)
            }
            other => other,
        };
        if kind == SendKind::Short && result == QuicSendResult::Dropped {
            self.stats.record_short_dropped(short_drop_cause(outcome));
        } else {
            self.stats.record_send(kind, result);
        }
        if matches!(
            outcome,
            BoundedSend::Failed(SendFailure::NotOpened(NotOpened::Paced) | SendFailure::Paced)
        ) {
            self.stats.record_send_event(QuicSendEvent::PacerRefused);
        }
        if let BoundedSend::Failed(SendFailure::Error(QuicSendError::Stopped(code))) = outcome {
            self.stats.record_stop(*code);
            if *code == u64::from(stop_code::NOT_ACCEPTING_DATA) {
                self.stop_sending_data();
            }
        }
        // The counts are read under the stall lock, so concurrent settles take
        // them in order. The proof is read, not taken: it checks itself against
        // the counts, so one left for another send's settle stays usable.
        let (verdict, acked) = {
            let mut stall = self.stall.lock();
            let cap = self.connection.cap_holds().read();
            let quiet = *self.quiet.lock();
            // The record's lock is taken under the stall lock (never the
            // reverse), and the count is read inside it, so a watch cannot
            // date a newer count between this read and the write below.
            self.last_acked.with(|seen| {
                let acked = self.ack_progress.as_ref().map(recycle::AckProgress::acked);
                stall.note_acked_at(seen.at);
                let verdict = stall.take(outcome, source_stalled, acked, cap, quiet, now_nanos);
                seen.settle(acked, stall.acked_at());
                (verdict, acked)
            })
        };
        // Suspect diverts new sends to UDP; a native path has none to divert to.
        if let (true, Some(acked), true) = (verdict.quiet_timeout, acked, self.udp_fallback) {
            self.become_suspect(acked);
        }
        // A path the dark rule would have closed by now (the acknowledgement
        // watch's flag, `recycle::AckWatch::publishing_dark`: two probe rounds
        // after its window unanswered, nothing heard from the peer) is the
        // dark rule's: on a path with a UDP session new sends already go on
        // UDP (suspect, above), and the close is left to quinn's idle timeout,
        // as the dark rule leaves it (`recycle::DARK_CLOSES_WITH_UDP`). A
        // stall the dark rule would not have closed (the peer still heard, or
        // before the rule's close) closes as before, and so does a native
        // path. The flag moves at the watch's 2 s samples, the same samples the
        // dark rule decides at, so a stall close before the flag is set is one
        // the dark rule had not yet made either.
        if verdict.close
            && self.udp_fallback
            && !recycle::DARK_CLOSES_WITH_UDP
            && self.dark.load(std::sync::atomic::Ordering::Acquire)
        {
            tracing::debug!(
                in_a_row = STALLED_SENDS_LIMIT,
                "QUIC path: sends keep timing out and the peer is silent; the path is \
                 left to the idle timeout, and new data goes on UDP"
            );
        } else if verdict.close
            && (self.close_for(
                QuicCloseCode::Downgrade,
                crate::transport::boundary::QuicPathEnd::Stalled,
            ) || verdict.at_limit)
        {
            // Counted once: at the limit, or at the later timeout that made a
            // close left alone at the limit; a verdict after that finds the
            // path closed.
            self.stats.record_send_event(QuicSendEvent::StalledClosed);
            if self.udp_fallback {
                tracing::warn!(
                    in_a_row = STALLED_SENDS_LIMIT,
                    remote = %self.connection.inner().remote_address(),
                    age_secs = now_nanos.saturating_sub(self.built_at) / 1_000_000_000,
                    "QUIC path: sends keep timing out and nothing is acknowledged; closing \
                     the path, and the connection stays on UDP"
                );
            } else {
                tracing::warn!(
                    in_a_row = STALLED_SENDS_LIMIT,
                    remote = %self.connection.inner().remote_address(),
                    age_secs = now_nanos.saturating_sub(self.built_at) / 1_000_000_000,
                    "QUIC path: sends keep timing out and nothing is acknowledged; closing \
                     the native connection"
                );
            }
        }
        step
    }
}
