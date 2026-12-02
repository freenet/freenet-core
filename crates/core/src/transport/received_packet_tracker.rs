use crate::transport::PacketId;
use crate::util::time_source::{InstantTimeSrc, TimeSource};
use std::collections::{HashMap, VecDeque};
use std::mem;
use std::time::Duration;
use tokio::time::Instant;

/// How long to retain packets in case they need to be retransmitted
const RETAIN_TIME: Duration = Duration::from_secs(60);

/// Maximum number of pending receipts before forcing an ACK send.
/// When this many packets have been received without sending ACKs,
/// the receiver will send a NOOP with all pending receipts.
#[cfg(test)]
pub(crate) const MAX_PENDING_RECEIPTS: usize = 20;
#[cfg(not(test))]
const MAX_PENDING_RECEIPTS: usize = 20;

/// This struct is responsible for tracking received packets and deciding when to send receipts
/// from/to a specific peer.
///
/// The caller reports received packets via `report_received_packet` (or `requeue_receipt` for
/// duplicate re-acks), flushes pending receipts via `get_receipts` on outbound traffic or when
/// the event-driven `ack_deadline` fires (bounded by `ACK_CHECK_INTERVAL`), and calls `cleanup`
/// periodically (e.g. on `timeout_check`) so dedup entries expire past `RETAIN_TIME` even while
/// the connection is idle.
pub(super) struct ReceivedPacketTracker<T: TimeSource> {
    pending_receipts: Vec<PacketId>,
    packet_id_time: VecDeque<(PacketId, Instant)>,
    time_by_packet_id: HashMap<PacketId, Instant>,
    time_source: T,
}

impl ReceivedPacketTracker<InstantTimeSrc> {
    pub(super) fn new() -> Self {
        ReceivedPacketTracker {
            pending_receipts: Vec::new(),
            packet_id_time: VecDeque::new(),
            time_by_packet_id: HashMap::new(),
            time_source: InstantTimeSrc::new(),
        }
    }
}

impl<T: TimeSource> ReceivedPacketTracker<T> {
    pub(super) fn report_received_packet(&mut self, packet_id: PacketId) -> ReportResult {
        self.cleanup();
        let current_time = self.time_source.now();

        match self.time_by_packet_id.entry(packet_id) {
            std::collections::hash_map::Entry::Occupied(_) => ReportResult::AlreadyReceived,
            std::collections::hash_map::Entry::Vacant(e) => {
                e.insert(current_time);
                self.packet_id_time.push_back((packet_id, current_time));
                self.pending_receipts.push(packet_id);

                if self.pending_receipts.len() < MAX_PENDING_RECEIPTS {
                    ReportResult::Ok
                } else {
                    ReportResult::QueueFull
                }
            }
        }
    }

    /// Queue a receipt again for a packet already reported, because the
    /// sender retransmitted it (so our previous receipt was lost).
    ///
    /// Does not touch the dedup window. A receipt already pending is not
    /// queued twice. Returns `QueueFull` when the caller must flush now, `Ok`
    /// otherwise (including the not-queued-twice case).
    pub(super) fn requeue_receipt(&mut self, packet_id: PacketId) -> ReportResult {
        if !self.pending_receipts.contains(&packet_id) {
            self.pending_receipts.push(packet_id);
        }
        if self.pending_receipts.len() < MAX_PENDING_RECEIPTS {
            ReportResult::Ok
        } else {
            ReportResult::QueueFull
        }
    }

    /// Returns true if any received packet IDs are awaiting acknowledgement.
    pub(super) fn has_pending_receipts(&self) -> bool {
        !self.pending_receipts.is_empty()
    }

    #[cfg(test)]
    pub(super) fn dedup_len(&self) -> usize {
        self.time_by_packet_id.len()
    }

    /// Returns a list of packets that have been received since the last call to this function.
    /// Called when piggybacking receipts on outbound traffic or when the event-driven ACK
    /// deadline fires (`ACK_CHECK_INTERVAL`).
    pub(super) fn get_receipts(&mut self) -> Vec<PacketId> {
        self.cleanup();

        mem::take(self.pending_receipts.as_mut())
    }

    /// This function cleans up the `packet_id_time` and `time_by_packet_id` data structures.
    /// It removes entries that are older than `RETAIN_TIME`.
    pub(super) fn cleanup(&mut self) {
        let Some(remove_before) = self.time_source.now().checked_sub(RETAIN_TIME) else {
            return;
        };
        while self
            .packet_id_time
            .front()
            .is_some_and(|&(_, time)| time < remove_before)
        {
            let expired = self.packet_id_time.pop_front();
            if let Some((packet_id, _)) = expired {
                self.time_by_packet_id.remove(&packet_id);
            }
        }
        // Note: We deliberately don't clean up the pending_receipts list because it will
        // be emptied every time get_receipts is called.
    }
}

#[must_use]
#[derive(Debug, PartialEq)]
pub(super) enum ReportResult {
    /// Packet was received for the first time and recorded
    Ok,

    /// The packet has already been received, it will be re-acknowledged but
    /// should otherwise be ignored
    AlreadyReceived,

    /// The queue is full and receipts must be sent immediately
    QueueFull,
}

#[cfg(test)]
pub(in crate::transport) mod tests {
    use super::*;
    use crate::util::time_source::MockTimeSource;

    pub(in crate::transport) fn mock_received_packet_tracker()
    -> ReceivedPacketTracker<MockTimeSource> {
        ReceivedPacketTracker {
            pending_receipts: Vec::new(),
            packet_id_time: VecDeque::new(),
            time_by_packet_id: HashMap::new(),
            time_source: MockTimeSource::new(Instant::now()),
        }
    }

    #[test]
    fn test_initialization() {
        let mut tracker = ReceivedPacketTracker {
            pending_receipts: Vec::new(),
            packet_id_time: VecDeque::new(),
            time_by_packet_id: HashMap::new(),
            time_source: MockTimeSource::new(Instant::now()),
        };

        assert_eq!(tracker.get_receipts().len(), 0);
        assert_eq!(tracker.pending_receipts.len(), 0);
        assert_eq!(tracker.time_by_packet_id.len(), 0);
    }

    #[test]
    fn test_report_receipt_ok() {
        let mut tracker = ReceivedPacketTracker {
            pending_receipts: Vec::new(),
            packet_id_time: VecDeque::new(),
            time_by_packet_id: HashMap::new(),
            time_source: MockTimeSource::new(Instant::now()),
        };

        assert_eq!(tracker.report_received_packet(0), ReportResult::Ok);
        assert_eq!(tracker.pending_receipts.len(), 1);
        assert_eq!(tracker.time_by_packet_id.len(), 1);
    }

    #[test]
    fn test_report_receipt_already_received() {
        let mut tracker = mock_received_packet_tracker();

        assert_eq!(tracker.report_received_packet(0), ReportResult::Ok);
        assert_eq!(
            tracker.report_received_packet(0),
            ReportResult::AlreadyReceived
        );
        assert_eq!(tracker.pending_receipts.len(), 1);
        assert_eq!(tracker.time_by_packet_id.len(), 1);
    }

    #[test]
    fn test_report_receipt_queue_full() {
        let mut tracker = ReceivedPacketTracker {
            pending_receipts: Vec::new(),
            packet_id_time: VecDeque::new(),
            time_by_packet_id: HashMap::new(),
            time_source: MockTimeSource::new(Instant::now()),
        };

        for i in 0..(MAX_PENDING_RECEIPTS - 1) {
            assert_eq!(
                tracker.report_received_packet(i as PacketId),
                ReportResult::Ok
            );
        }
        assert_eq!(
            tracker.report_received_packet((MAX_PENDING_RECEIPTS as PacketId) + 1),
            ReportResult::QueueFull
        );
        assert_eq!(tracker.pending_receipts.len(), MAX_PENDING_RECEIPTS);
        assert_eq!(tracker.time_by_packet_id.len(), MAX_PENDING_RECEIPTS);
    }

    #[test]
    fn test_cleanup() {
        let mut tracker = ReceivedPacketTracker {
            pending_receipts: Vec::new(),
            packet_id_time: VecDeque::new(),
            time_by_packet_id: HashMap::new(),
            time_source: MockTimeSource::new(Instant::now()),
        };

        for i in 0..10 {
            assert_eq!(tracker.report_received_packet(i), ReportResult::Ok);
        }
        assert_eq!(tracker.time_by_packet_id.len(), 10);
        assert_eq!(tracker.packet_id_time.len(), 10);

        tracker
            .time_source
            .advance_time(RETAIN_TIME + Duration::from_secs(1));

        tracker.cleanup();
        assert_eq!(tracker.time_by_packet_id.len(), 0);
        assert_eq!(tracker.packet_id_time.len(), 0);
    }

    #[test]
    fn test_has_pending_receipts_and_cleanup_retains_fresh_entries() {
        let mut tracker = mock_received_packet_tracker();
        assert!(!tracker.has_pending_receipts());
        assert_eq!(tracker.dedup_len(), 0);

        assert_eq!(tracker.report_received_packet(42), ReportResult::Ok);
        assert!(tracker.has_pending_receipts());
        assert_eq!(tracker.dedup_len(), 1);

        // Cleanup just before RETAIN_TIME elapses keeps the dedup entry intact.
        tracker
            .time_source
            .advance_time(RETAIN_TIME - Duration::from_secs(1));
        tracker.cleanup();
        assert_eq!(tracker.dedup_len(), 1);

        assert_eq!(tracker.get_receipts(), vec![42]);
        assert!(!tracker.has_pending_receipts());
        assert_eq!(tracker.dedup_len(), 1);

        // Re-queuing a duplicate receipt restores `has_pending_receipts()`.
        assert_eq!(tracker.requeue_receipt(42), ReportResult::Ok);
        assert!(tracker.has_pending_receipts());
    }

    /// A retransmitted packet's receipt is queued again after the original
    /// receipt was sent (#5795), once per flush, and still forces a flush at
    /// capacity.
    #[test]
    fn requeue_receipt_queues_once_and_respects_capacity() {
        let mut tracker = mock_received_packet_tracker();
        assert_eq!(tracker.report_received_packet(1), ReportResult::Ok);
        assert_eq!(tracker.get_receipts(), vec![1], "original receipt sent");
        assert_eq!(
            tracker.report_received_packet(1),
            ReportResult::AlreadyReceived
        );
        assert!(
            tracker.pending_receipts.is_empty(),
            "dedup alone queues nothing"
        );
        assert_eq!(tracker.requeue_receipt(1), ReportResult::Ok);
        assert_eq!(tracker.requeue_receipt(1), ReportResult::Ok);
        assert_eq!(tracker.get_receipts(), vec![1], "re-queued once, not twice");
        assert_eq!(tracker.time_by_packet_id.len(), 1, "dedup window untouched");

        for id in 100..(100 + MAX_PENDING_RECEIPTS as PacketId - 1) {
            assert_eq!(tracker.requeue_receipt(id), ReportResult::Ok);
        }
        assert_eq!(
            tracker.requeue_receipt(1),
            ReportResult::QueueFull,
            "reaching MAX_PENDING_RECEIPTS must force a flush"
        );
        assert_eq!(tracker.get_receipts().len(), MAX_PENDING_RECEIPTS);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_many_trackers() {
        let mut trackers = vec![];
        for _ in 1..100 {
            trackers.push(ReceivedPacketTracker::new());
        }
    }
}
