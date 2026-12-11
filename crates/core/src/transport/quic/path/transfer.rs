//! The detail a large QUIC transfer's event carries ([`QuicTransferDetail`]):
//! the connection's figures at the transfer's start and end, from which the
//! event reports what held the transfer back.
//!
//! Both ends of a hop record one: the sender in `quic_send` (sends and pipes),
//! the receiver in `inbound` (data streams it reads whole). Each reports only
//! the figures of its own direction ([`QuicTransferSide`]). Transfers below
//! [`QuicTransferDetail::MIN_BYTES`] get none, and the receiver emits no event
//! for them, so the event volume of small transfers does not change. A large
//! transfer that fails carries its detail on `transfer_failed`, at both ends.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use parking_lot::Mutex;

use super::super::recycle::{self, AckCounts, CappedCubic, WindowWatch};
use super::super::socket::CapHolds;
use super::super::{QuicCloser, QuicConnection};
use crate::message::Transaction;
use crate::tracing::{
    QuicReceiveDetail, QuicSendDetail, QuicTransferDetail, QuicTransferSide, TransferDirection,
};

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
    /// FloorGate's decision counts and `p0` (parts per million) as of its
    /// latest judged round or loss event; `None` if the controller is not
    /// FloorGate.
    pub(crate) floor: Option<([u64; recycle::floor_gate::FLOOR_COUNTS], u64)>,
    pub(crate) controller: &'static str,
}

/// What reads a connection's [`PathFigures`], for the path's sends and its
/// receiver. One per connection, shared by both (clones share its
/// [`ActiveTransfers`]).
#[derive(Clone)]
pub(crate) struct FiguresSource {
    connection: quinn::Connection,
    closer: QuicCloser,
    cap_holds: Arc<CapHolds>,
    peer_key: String,
    /// Read once, when the connection is built: quinn may not be called
    /// once it may be poisoned, and migration is off (`config.rs`), so the
    /// address does not change.
    remote_addr: SocketAddr,
    transfers: Arc<ActiveTransfers>,
}

impl FiguresSource {
    pub(crate) fn of(connection: &QuicConnection) -> Self {
        Self {
            connection: connection.inner().clone(),
            closer: connection.closer(),
            cap_holds: connection.cap_holds(),
            peer_key: connection.peer().transport_key().to_string(),
            remote_addr: connection.inner().remote_address(),
            transfers: Arc::default(),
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
            floor: capped
                .as_ref()
                .and_then(|capped| capped.floor_counts())
                .map(|counts| (counts.read(), counts.p0_ppm())),
            controller: capped
                .as_ref()
                .map_or("other", |capped| capped.controller_name()),
        })
    }

    /// The connection's remote address, as read when it was built.
    pub(crate) fn remote_addr(&self) -> SocketAddr {
        self.remote_addr
    }

    /// The watched transfers live on the connection. Tests only.
    #[cfg(test)]
    pub(crate) fn live_transfers(&self) -> usize {
        self.transfers.live.lock().len()
    }

    /// The window watches live on the connection; `None` if the controller
    /// is not a [`CappedCubic`]. Tests only.
    #[cfg(test)]
    pub(crate) fn window_watchers(&self) -> Option<u32> {
        let capped = self
            .connection
            .congestion_state()
            .into_any()
            .downcast::<CappedCubic>()
            .ok()?;
        Some(capped.ack_progress().window_watchers())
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

/// The watched transfers live on one connection, for each one's
/// `concurrent_peak`. Only transfers of at least
/// [`QuicTransferDetail::MIN_BYTES`] register, so the lock is taken twice per
/// large transfer and never on the small ones.
#[derive(Default)]
pub(crate) struct ActiveTransfers {
    live: Mutex<Vec<ActiveEntry>>,
    next_id: std::sync::atomic::AtomicU64,
}

struct ActiveEntry {
    id: u64,
    send: bool,
    peak: Arc<AtomicU32>,
}

impl ActiveTransfers {
    /// Register a transfer in `direction`. Every live transfer in that
    /// direction, the new one included, then sees the number of others.
    fn register(self: &Arc<Self>, direction: TransferDirection) -> ActiveSlot {
        let send = matches!(direction, TransferDirection::Send);
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let peak = Arc::new(AtomicU32::new(0));
        let mut live = self.live.lock();
        live.push(ActiveEntry {
            id,
            send,
            peak: peak.clone(),
        });
        let same: Vec<&ActiveEntry> = live.iter().filter(|entry| entry.send == send).collect();
        let others = u32::try_from(same.len().saturating_sub(1)).unwrap_or(u32::MAX);
        for entry in same {
            entry.peak.fetch_max(others, Ordering::Relaxed);
        }
        drop(live);
        ActiveSlot {
            transfers: self.clone(),
            id,
            peak,
        }
    }
}

/// A transfer's place in [`ActiveTransfers`], released on drop (whatever
/// ends the transfer: completion, failure, or a dropped future).
pub(crate) struct ActiveSlot {
    transfers: Arc<ActiveTransfers>,
    id: u64,
    peak: Arc<AtomicU32>,
}

impl ActiveSlot {
    fn peak(&self) -> u32 {
        self.peak.load(Ordering::Relaxed)
    }
}

impl Drop for ActiveSlot {
    fn drop(&mut self) {
        self.transfers
            .live
            .lock()
            .retain(|entry| entry.id != self.id);
    }
}

/// The operation a stream belongs to: the id of the operation message its
/// metadata carries, if it carries one.
fn transaction_of(metadata: Option<&[u8]>) -> Option<Transaction> {
    use crate::message::MessageStats;
    let message: crate::message::NetMessage = bincode::deserialize(metadata?).ok()?;
    Some(*message.id())
}

/// What only one end can observe of its transfer, given at the end.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) enum EndObservations {
    /// A send; a pipe gives the time it waited on its inbound stream.
    Send { source_wait: Option<Duration> },
    /// A receive: the longest gap between reads that returned bytes, and
    /// the time it waited for room to be announced.
    Receive {
        longest_gap: Option<Duration>,
        announce_wait: Duration,
        throttled: bool,
    },
    /// Nothing more (tests).
    #[default]
    None,
}

/// A large transfer's figures at its start, for its detail at the end.
pub(crate) struct TransferWatch {
    at_start: PathFigures,
    direction: TransferDirection,
    /// The low-window watch; sends only (a receive reports no window).
    window: Option<WindowWatch>,
    slot: Option<ActiveSlot>,
    tx_id: Option<Transaction>,
    peer_key: String,
}

impl TransferWatch {
    /// Start watching a transfer of `bytes` in `direction` whose figures at
    /// the start are `at_start`; `None` below
    /// [`QuicTransferDetail::MIN_BYTES`] or when the figures could not be
    /// read.
    pub(crate) fn start(
        source: &FiguresSource,
        at_start: Option<PathFigures>,
        bytes: u64,
        metadata: Option<&[u8]>,
        direction: TransferDirection,
    ) -> Option<Self> {
        if bytes < QuicTransferDetail::MIN_BYTES {
            return None;
        }
        let at_start = at_start?;
        let window = match direction {
            TransferDirection::Send => source.watch_window(at_start.cwnd),
            TransferDirection::Receive => None,
        };
        Some(Self {
            window,
            slot: Some(source.transfers.register(direction)),
            at_start,
            direction,
            tx_id: transaction_of(metadata),
            peer_key: source.peer_key.clone(),
        })
    }

    /// The figures at the start.
    pub(crate) fn at_start(&self) -> PathFigures {
        self.at_start
    }

    /// The transfer's detail, from the figures `at_end` and what only this
    /// end observed. `None` if the end figures cannot be read.
    pub(crate) fn finish(
        self,
        at_end: Option<PathFigures>,
        observed: EndObservations,
    ) -> Option<Box<QuicTransferDetail>> {
        let end = at_end?;
        let start = self.at_start;
        let ms32 = |d: Duration| u32::try_from(d.as_millis()).unwrap_or(u32::MAX);
        let ms64 = |d: Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
        let side = match self.direction {
            TransferDirection::Send => {
                let source_wait = match observed {
                    EndObservations::Send { source_wait } => source_wait,
                    EndObservations::Receive { .. } | EndObservations::None => None,
                };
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
                        .map(|(label, (start, end))| {
                            ((*label).to_string(), end.saturating_sub(*start))
                        })
                        .collect(),
                    _ => match (start.floor, end.floor) {
                        (Some((start, _)), Some((end, _))) => recycle::floor_gate::FLOOR_LABELS
                            .iter()
                            .zip(start.iter().zip(end.iter()))
                            .map(|(label, (start, end))| {
                                (format!("floor_{label}"), end.saturating_sub(*start))
                            })
                            .collect(),
                        _ => Vec::new(),
                    },
                };
                QuicTransferSide::Send(QuicSendDetail {
                    controller: end.controller.to_string(),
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
                    congestion_limited_batches: acks
                        .map_or(0, |acks| acks.congestion_limited_batches),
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
                    source_wait_ms: source_wait.map(ms64),
                    gate_verdicts,
                    floor_p0_ppm: end.floor.map(|(_, p0)| p0),
                })
            }
            TransferDirection::Receive => {
                let (longest_gap, announce_wait, throttled) = match observed {
                    EndObservations::Receive {
                        longest_gap,
                        announce_wait,
                        throttled,
                    } => (longest_gap, announce_wait, throttled),
                    EndObservations::Send { .. } | EndObservations::None => {
                        (None, Duration::ZERO, false)
                    }
                };
                QuicTransferSide::Receive(QuicReceiveDetail {
                    data_blocked_received: end
                        .data_blocked_received
                        .saturating_sub(start.data_blocked_received),
                    stream_data_blocked_received: end
                        .stream_data_blocked_received
                        .saturating_sub(start.stream_data_blocked_received),
                    longest_gap_ms: longest_gap.map(ms64),
                    announce_wait_ms: ms64(announce_wait),
                    throttled,
                })
            }
        };
        Some(Box::new(QuicTransferDetail {
            tx_id: self.tx_id,
            peer_key: Some(self.peer_key),
            srtt_start_ms: ms32(start.srtt),
            srtt_end_ms: ms32(end.srtt),
            min_rtt_start_ms: ms32(start.min_rtt),
            min_rtt_end_ms: ms32(end.min_rtt),
            concurrent_peak: self.slot.as_ref().map_or(0, ActiveSlot::peak),
            side,
        }))
    }
}

/// Emit a QUIC transfer's `transfer_completed`: the path's smoothed and
/// minimum RTT at the end and the large-transfer `detail`; for a send also
/// the window at the end and the packets the path sent and lost while the
/// transfer ran (the path's, so concurrent transfers on one path count the
/// same packets). A receive leaves those `None`: they describe our sending.
#[allow(clippy::too_many_arguments)]
pub(crate) fn emit_completed(
    stream_id: u64,
    peer_addr: SocketAddr,
    bytes: u64,
    elapsed: Duration,
    at_start: Option<PathFigures>,
    at_end: Option<PathFigures>,
    detail: Option<Box<QuicTransferDetail>>,
    direction: TransferDirection,
) {
    let ms = |d: Duration| u32::try_from(d.as_millis()).unwrap_or(u32::MAX);
    let sending = matches!(direction, TransferDirection::Send);
    let during = at_start
        .zip(at_end)
        .filter(|_| sending)
        .map(|(start, end)| {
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
        at_end
            .filter(|_| sending)
            .map(|f| u32::try_from(f.cwnd).unwrap_or(u32::MAX)),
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

/// Emit a QUIC transfer's `transfer_failed`, with the large-transfer
/// `detail` up to the failure.
#[allow(clippy::too_many_arguments)]
pub(crate) fn emit_failed(
    stream_id: u64,
    peer_addr: SocketAddr,
    bytes: u64,
    reason: String,
    elapsed: Duration,
    at_start: Option<PathFigures>,
    at_end: Option<PathFigures>,
    fell_back_to_udp: bool,
    detail: Option<Box<QuicTransferDetail>>,
    direction: TransferDirection,
) {
    // A send's packets over the transfer, as on a completed one; a receive's
    // would describe our sending, not this transfer.
    let packets = match direction {
        TransferDirection::Send => at_start.zip(at_end).map(|(start, end)| {
            (
                end.lost_packets.saturating_sub(start.lost_packets),
                end.sent_packets.saturating_sub(start.sent_packets),
            )
        }),
        TransferDirection::Receive => None,
    };
    crate::transport::metrics::emit_transfer_failed_with_detail(
        stream_id,
        peer_addr,
        bytes,
        reason,
        u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
        direction,
        crate::tracing::TransferTransport::Quic,
        packets.map(|(lost, _)| lost),
        packets.map(|(_, sent)| sent),
        fell_back_to_udp,
        detail,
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
            floor: None,
            controller: "cubic_gate",
        }
    }

    fn watch(at_start: PathFigures, direction: TransferDirection) -> TransferWatch {
        TransferWatch {
            at_start,
            direction,
            window: None,
            slot: None,
            tx_id: None,
            peer_key: "key".into(),
        }
    }

    fn send_side(detail: &QuicTransferDetail) -> &QuicSendDetail {
        match &detail.side {
            QuicTransferSide::Send(send) => send,
            QuicTransferSide::Receive(_) => panic!("a send reported a receive side"),
        }
    }

    /// Every connection-wide count in the detail is the change over the
    /// transfer, never the connection's running total, and the mean window is
    /// the batch-weighted mean over the transfer's own batches.
    #[test]
    fn the_detail_reports_what_changed_while_the_transfer_ran() {
        let detail = watch(figures(1), TransferDirection::Send)
            .finish(
                Some(figures(3)),
                EndObservations::Send {
                    source_wait: Some(Duration::from_millis(1500)),
                },
            )
            .expect("end figures read");
        assert_eq!((detail.srtt_start_ms, detail.srtt_end_ms), (101, 103));
        assert_eq!(detail.peer_key.as_deref(), Some("key"));
        let send = send_side(&detail);
        assert_eq!(send.congestion_events, 4);
        assert_eq!(send.ack_batches, 20);
        assert_eq!(send.congestion_limited_batches, 8);
        assert_eq!(send.acked_packets, 180);
        assert_eq!(send.cap_limited_acks, 12);
        assert_eq!(send.cwnd_mean, Some(20_000));
        assert_eq!((send.cwnd_start, send.cwnd_end), (20_000, 40_000));
        assert_eq!((send.cap_holds, send.cap_held_ms), (10, 14));
        assert_eq!(
            (send.data_blocked_sent, send.stream_data_blocked_sent),
            (2, 4)
        );
        assert_eq!(send.source_wait_ms, Some(1500));
        let verdicts: Vec<(&str, u64)> = send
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

    /// A FloorGate connection reports its decisions as `floor_<label>`, each
    /// the change over the transfer, and `p0` at the end, with no loss-gate
    /// verdicts.
    #[test]
    fn a_floor_gate_transfer_reports_its_decisions_and_p0() {
        use recycle::floor_gate::{FLOOR_COUNTS, FLOOR_LABELS};
        let floor = |scale: u64, p0: u64| {
            let mut f = figures(scale);
            f.gate = None;
            f.controller = "cubic_floor";
            let counts: [u64; FLOOR_COUNTS] = std::array::from_fn(|i| scale * (i as u64 + 1));
            f.floor = Some((counts, p0));
            f
        };
        let detail = watch(floor(1, 5_000), TransferDirection::Send)
            .finish(Some(floor(3, 21_000)), EndObservations::None)
            .expect("end figures read");
        let send = send_side(&detail);
        assert_eq!(send.controller, "cubic_floor");
        let verdicts: Vec<(String, u64)> = send.gate_verdicts.clone();
        let expected: Vec<(String, u64)> = FLOOR_LABELS
            .iter()
            .enumerate()
            .map(|(i, label)| (format!("floor_{label}"), 2 * (i as u64 + 1)))
            .collect();
        assert_eq!(verdicts, expected);
        assert_eq!(send.floor_p0_ppm, Some(21_000));
        // Without FloorGate figures there is no p0.
        let detail = watch(figures(1), TransferDirection::Send)
            .finish(Some(figures(3)), EndObservations::None)
            .expect("read");
        assert_eq!(send_side(&detail).floor_p0_ppm, None);
    }

    /// A receive reports only what describes the data coming in: our flow
    /// control holding the peer, its own gaps and announce wait, and the RTT.
    /// None of the sender-side figures (window, loss, cap, verdicts) appear.
    #[test]
    fn a_receive_reports_only_the_inbound_direction() {
        let detail = watch(figures(1), TransferDirection::Receive)
            .finish(
                Some(figures(3)),
                EndObservations::Receive {
                    longest_gap: Some(Duration::from_millis(820)),
                    announce_wait: Duration::from_millis(45),
                    throttled: true,
                },
            )
            .expect("end figures read");
        assert_eq!((detail.srtt_start_ms, detail.srtt_end_ms), (101, 103));
        assert_eq!(
            detail.side,
            QuicTransferSide::Receive(QuicReceiveDetail {
                data_blocked_received: 6,
                stream_data_blocked_received: 8,
                longest_gap_ms: Some(820),
                announce_wait_ms: 45,
                throttled: true,
            })
        );
    }

    /// No acknowledgement batch while the transfer ran: no mean and no low
    /// window rather than a made-up zero; a plain-Cubic controller has no
    /// verdicts; unreadable end figures give no detail.
    #[test]
    fn a_transfer_with_no_batches_or_no_gate_reports_nothing_made_up() {
        let mut end = figures(1);
        end.gate = None;
        end.controller = "cubic";
        let detail = watch(figures(1), TransferDirection::Send)
            .finish(Some(end), EndObservations::None)
            .expect("read");
        let send = send_side(&detail);
        assert_eq!(send.ack_batches, 0);
        assert_eq!((send.cwnd_mean, send.cwnd_min), (None, None));
        assert!(send.gate_verdicts.is_empty());
        assert_eq!(send.controller, "cubic");
        assert_eq!(send.source_wait_ms, None);
        assert!(
            watch(figures(1), TransferDirection::Send)
                .finish(None, EndObservations::None)
                .is_none()
        );
    }

    /// Each transfer sees the most OTHER transfers in its own direction that
    /// were live at once while it ran: a later one raises an earlier one's
    /// peak, a finished one stops counting, and the other direction never
    /// counts.
    #[test]
    fn concurrent_transfers_are_counted_per_direction_and_released_on_drop() {
        let transfers = Arc::new(ActiveTransfers::default());
        let first = transfers.register(TransferDirection::Send);
        assert_eq!(first.peak(), 0);
        let receive = transfers.register(TransferDirection::Receive);
        assert_eq!((first.peak(), receive.peak()), (0, 0));
        let second = transfers.register(TransferDirection::Send);
        let third = transfers.register(TransferDirection::Send);
        assert_eq!((first.peak(), second.peak(), third.peak()), (2, 2, 2));
        drop(second);
        drop(third);
        assert_eq!(transfers.live.lock().len(), 2);
        let fourth = transfers.register(TransferDirection::Send);
        // The peak keeps its high mark; the newcomer sees only `first`.
        assert_eq!((first.peak(), fourth.peak()), (2, 1));
        drop((first, fourth, receive));
        assert!(transfers.live.lock().is_empty());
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
