//! The detail a large QUIC transfer's `transfer_completed` event carries
//! ([`QuicTransferDetail`]): the connection's figures at the transfer's start
//! and end, from which the event reports what held the transfer back.
//!
//! Both ends of a hop record one: the sender in `quic_send` (sends and pipes),
//! the receiver in `inbound` (data streams it reads whole). Transfers below
//! [`QuicTransferDetail::MIN_BYTES`] get none, and the receiver emits no event
//! for them, so the event volume of small transfers does not change.

use std::sync::Arc;
use std::time::Duration;

use super::super::recycle::{self, AckCounts, CappedCubic, WindowWatch};
use super::super::socket::CapHolds;
use super::super::{QuicCloser, QuicConnection};
use crate::message::Transaction;
use crate::tracing::QuicTransferDetail;

/// A connection's congestion figures at one moment ([`FiguresSource::figures`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PathFigures {
    pub(crate) srtt: Duration,
    pub(crate) min_rtt: Duration,
    pub(crate) cwnd: u64,
    pub(crate) sent_packets: u64,
    pub(crate) lost_packets: u64,
    pub(crate) congestion_events: u64,
    pub(crate) data_blocked_sent: u64,
    pub(crate) stream_data_blocked_sent: u64,
    pub(crate) data_blocked_received: u64,
    pub(crate) stream_data_blocked_received: u64,
    pub(crate) cap_holds: u64,
    pub(crate) cap_held: Duration,
    /// `None` if the controller is not a [`CappedCubic`].
    pub(crate) acks: Option<AckCounts>,
    /// `None` if the controller is not a gate.
    pub(crate) gate: Option<[u64; recycle::loss_gate::GATE_VERDICTS]>,
    pub(crate) controller: &'static str,
}

/// What reads a connection's [`PathFigures`], for the path's sends and its
/// receiver.
#[derive(Clone)]
pub(crate) struct FiguresSource {
    connection: quinn::Connection,
    closer: QuicCloser,
    cap_holds: Arc<CapHolds>,
    peer_key: String,
}

impl FiguresSource {
    pub(crate) fn of(connection: &QuicConnection) -> Self {
        Self {
            connection: connection.inner().clone(),
            closer: connection.closer(),
            cap_holds: connection.cap_holds(),
            peer_key: connection.peer().transport_key().to_string(),
        }
    }

    /// The figures now; `None` if quinn may be poisoned for the connection
    /// (nothing may call it then).
    pub(crate) fn figures(&self) -> Option<PathFigures> {
        if self.closer.quinn_may_be_poisoned() {
            return None;
        }
        let capped = self
            .connection
            .congestion_state()
            .into_any()
            .downcast::<CappedCubic>()
            .ok();
        let stats = self.connection.stats();
        let path = stats.path;
        Some(PathFigures {
            srtt: path.rtt,
            min_rtt: path.min_rtt,
            cwnd: path.cwnd,
            sent_packets: path.sent_packets,
            lost_packets: path.lost_packets,
            congestion_events: path.congestion_events,
            data_blocked_sent: stats.frame_tx.data_blocked,
            stream_data_blocked_sent: stats.frame_tx.stream_data_blocked,
            data_blocked_received: stats.frame_rx.data_blocked,
            stream_data_blocked_received: stats.frame_rx.stream_data_blocked,
            cap_holds: self.cap_holds.read().holds,
            cap_held: self.cap_holds.held_time(),
            acks: capped.as_ref().map(|capped| capped.ack_progress().counts()),
            gate: capped
                .as_ref()
                .and_then(|capped| capped.gate_verdicts())
                .map(|verdicts| verdicts.read()),
            controller: capped
                .as_ref()
                .map_or("other", |capped| capped.controller_name()),
        })
    }

    /// The connection's remote address.
    pub(crate) fn remote_addr(&self) -> std::net::SocketAddr {
        self.connection.remote_address()
    }

    fn watch_window(&self, start: u64) -> Option<WindowWatch> {
        if self.closer.quinn_may_be_poisoned() {
            return None;
        }
        self.connection
            .congestion_state()
            .into_any()
            .downcast::<CappedCubic>()
            .ok()?
            .ack_progress()
            .watch_window(start)
    }
}

/// The operation a stream belongs to: the id of the operation message its
/// metadata carries, if it carries one.
fn transaction_of(metadata: Option<&[u8]>) -> Option<Transaction> {
    use crate::message::MessageStats;
    let message: crate::message::NetMessage = bincode::deserialize(metadata?).ok()?;
    Some(*message.id())
}

/// A large transfer's figures at its start, for its detail at the end.
pub(crate) struct TransferWatch {
    at_start: PathFigures,
    window: Option<WindowWatch>,
    tx_id: Option<Transaction>,
    peer_key: String,
}

impl TransferWatch {
    /// Start watching a transfer of `bytes` whose figures at the start are
    /// `at_start`; `None` below [`QuicTransferDetail::MIN_BYTES`] or when the
    /// figures could not be read.
    pub(crate) fn start(
        source: &FiguresSource,
        at_start: Option<PathFigures>,
        bytes: u64,
        metadata: Option<&[u8]>,
    ) -> Option<Self> {
        if bytes < QuicTransferDetail::MIN_BYTES {
            return None;
        }
        let at_start = at_start?;
        Some(Self {
            window: source.watch_window(at_start.cwnd),
            at_start,
            tx_id: transaction_of(metadata),
            peer_key: source.peer_key.clone(),
        })
    }

    /// The figures at the start.
    pub(crate) fn at_start(&self) -> PathFigures {
        self.at_start
    }

    /// The transfer's detail, from the figures `at_end`; a pipe gives the
    /// time it waited for its inbound stream as `source_wait`. `None` if the
    /// end figures cannot be read.
    pub(crate) fn finish(
        self,
        at_end: Option<PathFigures>,
        source_wait: Option<Duration>,
    ) -> Option<Box<QuicTransferDetail>> {
        let end = at_end?;
        let start = self.at_start;
        let ms32 = |d: Duration| u32::try_from(d.as_millis()).unwrap_or(u32::MAX);
        let ms64 = |d: Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
        let acks = start.acks.zip(end.acks).map(|(start, end)| AckCounts {
            acked: end.acked.saturating_sub(start.acked),
            batches: end.batches.saturating_sub(start.batches),
            congestion_limited_batches: end
                .congestion_limited_batches
                .saturating_sub(start.congestion_limited_batches),
            capped_acks: end.capped_acks.saturating_sub(start.capped_acks),
            window_sum: end.window_sum.saturating_sub(start.window_sum),
        });
        let batches = acks.map_or(0, |acks| acks.batches);
        let gate_verdicts = match (start.gate, end.gate) {
            (Some(start), Some(end)) => recycle::loss_gate::VERDICT_LABELS
                .iter()
                .zip(start.iter().zip(end.iter()))
                .map(|(label, (start, end))| ((*label).to_string(), end.saturating_sub(*start)))
                .collect(),
            _ => Vec::new(),
        };
        Some(Box::new(QuicTransferDetail {
            tx_id: self.tx_id,
            peer_key: Some(self.peer_key),
            controller: end.controller.to_string(),
            srtt_start_ms: ms32(start.srtt),
            srtt_end_ms: ms32(end.srtt),
            min_rtt_start_ms: ms32(start.min_rtt),
            min_rtt_end_ms: ms32(end.min_rtt),
            cwnd_start: start.cwnd,
            cwnd_min: self
                .window
                .as_ref()
                .filter(|_| batches > 0)
                .map(WindowWatch::low),
            cwnd_mean: acks
                .filter(|acks| acks.batches > 0)
                .map(|acks| acks.window_sum / acks.batches),
            cwnd_end: end.cwnd,
            congestion_events: end
                .congestion_events
                .saturating_sub(start.congestion_events),
            ack_batches: batches,
            congestion_limited_batches: acks.map_or(0, |acks| acks.congestion_limited_batches),
            acked_packets: acks.map_or(0, |acks| acks.acked),
            cap_limited_acks: acks.map_or(0, |acks| acks.capped_acks),
            cap_holds: end.cap_holds.saturating_sub(start.cap_holds),
            cap_held_ms: ms64(end.cap_held.saturating_sub(start.cap_held)),
            data_blocked_sent: end
                .data_blocked_sent
                .saturating_sub(start.data_blocked_sent),
            stream_data_blocked_sent: end
                .stream_data_blocked_sent
                .saturating_sub(start.stream_data_blocked_sent),
            data_blocked_received: end
                .data_blocked_received
                .saturating_sub(start.data_blocked_received),
            stream_data_blocked_received: end
                .stream_data_blocked_received
                .saturating_sub(start.stream_data_blocked_received),
            source_wait_ms: source_wait.map(ms64),
            gate_verdicts,
        }))
    }
}

/// Emit a QUIC transfer's `transfer_completed`: the path's window, smoothed
/// and minimum RTT at the end, the packets it sent and lost while the
/// transfer ran (the path's, so concurrent transfers on one path count the
/// same packets), and the large-transfer `detail`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn emit_completed(
    stream_id: u64,
    peer_addr: std::net::SocketAddr,
    bytes: u64,
    elapsed: Duration,
    at_start: Option<PathFigures>,
    at_end: Option<PathFigures>,
    detail: Option<Box<QuicTransferDetail>>,
    direction: crate::tracing::TransferDirection,
) {
    let ms = |d: Duration| u32::try_from(d.as_millis()).unwrap_or(u32::MAX);
    let during = at_start.zip(at_end).map(|(start, end)| {
        (
            end.sent_packets.saturating_sub(start.sent_packets),
            end.lost_packets.saturating_sub(start.lost_packets),
        )
    });
    let elapsed_ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX);
    crate::transport::metrics::emit_transfer_completed(
        stream_id,
        peer_addr,
        bytes,
        elapsed_ms,
        bytes.saturating_mul(1000) / elapsed_ms.max(1),
        None,
        at_end.map(|f| u32::try_from(f.cwnd).unwrap_or(u32::MAX)),
        None,
        at_end.map(|f| ms(f.srtt)),
        None,
        None,
        None,
        at_end.map(|f| ms(f.min_rtt)),
        None,
        during.map(|(_, lost)| lost),
        during.map(|(sent, _)| sent),
        detail,
        direction,
        crate::tracing::TransferTransport::Quic,
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    fn figures(scale: u64) -> PathFigures {
        PathFigures {
            srtt: Duration::from_millis(100 + scale),
            min_rtt: Duration::from_millis(50),
            cwnd: 10_000 * (scale + 1),
            sent_packets: 100 * scale,
            lost_packets: 3 * scale,
            congestion_events: 2 * scale,
            data_blocked_sent: scale,
            stream_data_blocked_sent: 2 * scale,
            data_blocked_received: 3 * scale,
            stream_data_blocked_received: 4 * scale,
            cap_holds: 5 * scale,
            cap_held: Duration::from_millis(7 * scale),
            acks: Some(AckCounts {
                acked: 90 * scale,
                batches: 10 * scale,
                congestion_limited_batches: 4 * scale,
                capped_acks: 6 * scale,
                window_sum: 10 * scale * 20_000,
            }),
            gate: Some([scale, 2 * scale, 0, 0, 0, 9 * scale]),
            controller: "cubic_gate",
        }
    }

    fn watch(at_start: PathFigures) -> TransferWatch {
        TransferWatch {
            at_start,
            window: None,
            tx_id: None,
            peer_key: "key".into(),
        }
    }

    /// Every connection-wide count in the detail is the change over the
    /// transfer, never the connection's running total, and the mean window is
    /// the batch-weighted mean over the transfer's own batches.
    #[test]
    fn the_detail_reports_what_changed_while_the_transfer_ran() {
        let detail = watch(figures(1))
            .finish(Some(figures(3)), Some(Duration::from_millis(1500)))
            .expect("end figures read");
        assert_eq!(detail.congestion_events, 4);
        assert_eq!(detail.ack_batches, 20);
        assert_eq!(detail.congestion_limited_batches, 8);
        assert_eq!(detail.acked_packets, 180);
        assert_eq!(detail.cap_limited_acks, 12);
        assert_eq!(detail.cwnd_mean, Some(20_000));
        assert_eq!((detail.cwnd_start, detail.cwnd_end), (20_000, 40_000));
        assert_eq!((detail.srtt_start_ms, detail.srtt_end_ms), (101, 103));
        assert_eq!((detail.cap_holds, detail.cap_held_ms), (10, 14));
        assert_eq!(
            (
                detail.data_blocked_sent,
                detail.stream_data_blocked_sent,
                detail.data_blocked_received,
                detail.stream_data_blocked_received
            ),
            (2, 4, 6, 8)
        );
        assert_eq!(detail.source_wait_ms, Some(1500));
        assert_eq!(detail.peer_key.as_deref(), Some("key"));
        let verdicts: Vec<(&str, u64)> = detail
            .gate_verdicts
            .iter()
            .map(|(label, count)| (label.as_str(), *count))
            .collect();
        let expected: Vec<(&str, u64)> = recycle::loss_gate::VERDICT_LABELS
            .iter()
            .copied()
            .zip([2, 4, 0, 0, 0, 18])
            .collect();
        assert_eq!(verdicts, expected);
    }

    /// No acknowledgement batch while the transfer ran: no mean and no low
    /// window rather than a made-up zero; a plain-Cubic controller has no
    /// verdicts; unreadable end figures give no detail.
    #[test]
    fn a_transfer_with_no_batches_or_no_gate_reports_nothing_made_up() {
        let mut end = figures(1);
        end.gate = None;
        end.controller = "cubic";
        let detail = watch(figures(1)).finish(Some(end), None).expect("read");
        assert_eq!(detail.ack_batches, 0);
        assert_eq!((detail.cwnd_mean, detail.cwnd_min), (None, None));
        assert!(detail.gate_verdicts.is_empty());
        assert_eq!(detail.controller, "cubic");
        assert!(watch(figures(1)).finish(None, None).is_none());
    }

    /// The metadata of an operation stream carries its message, so the
    /// detail names the operation; metadata that is not one names none.
    #[test]
    fn the_operation_is_read_from_the_stream_metadata() {
        use crate::message::{NetMessage, NetMessageV1};
        let tx = Transaction::new::<crate::operations::get::GetMsg>();
        let bytes = bincode::serialize(&NetMessage::V1(NetMessageV1::Aborted(tx))).expect("ser");
        assert_eq!(transaction_of(Some(&bytes)), Some(tx));
        assert_eq!(transaction_of(Some(b"meta")), None);
        assert_eq!(transaction_of(None), None);
    }
}
