use crate::transport::PacketId;
use crate::util::time_source::{InstantTimeSrc, TimeSource};
use std::collections::{HashMap, VecDeque};
use std::mem;
use std::time::Duration;
use tokio::time::Instant;

/// How long to retain packets in case they need to be retransmitted
const RETAIN_TIME: Duration = Duration::from_secs(60);

/// Hard cap on the number of packet ids remembered for duplicate detection.
///
/// Age-based cleanup alone bounds the window by `rate x RETAIN_TIME`, which a
/// peer choosing its own packet rate controls. An honest sender stops
/// retransmitting a packet after `MAX_PACKET_RETRANSMITS` (12) timeouts: at
/// least ~6 s (12 x the 500 ms `MIN_RTO` floor, see `sent_packet_tracker.rs`),
/// longer with a larger RTO or backoff. The window only has to outlast that.
/// 57,344 ids cover 6 s up to ~9,500 pkt/s, about 9x the ~1,000 pkt/s of
/// default FixedRate pacing (~10 Mbps of ~1.2 KB packets). A sustained
/// transfer at default pacing fills the 60 s window past the cap (~60,000
/// ids), so a busy connection can hit it; the remaining window is then still
/// far above the retransmit horizon. In general the window is
/// `57,344 / rate` and the horizon `12 x RTO`, so a fast sender with a large
/// RTO (BBR startup, LEDBAT on a fast link) can have a window shorter than
/// its own horizon. A retransmission that late needs many consecutive lost
/// receipts, and is then processed once more (see below).
///
/// Why 57,344: hashbrown allows 7/8 load, so 131,072 buckets hold 114,688
/// items. Under constant evict-and-insert, tombstones force a rehash, and a
/// rehash of a table holding more than half its usable capacity (57,344)
/// doubles it to 262,144 buckets (~8 MiB, ~11 MiB mid-resize). Capping at half
/// keeps the table at 131,072 buckets.
///
/// Memory: 24 bytes per `VecDeque` entry (`PacketId` + `Instant`, padded) at
/// 65,536 slots = 1.5 MiB, plus 131,072 map buckets x ~25 bytes (24 + 1
/// control byte) = ~3.1 MiB: about 4.6 MiB per connection at the cap.
/// `cleanup` returns the space as entries expire; it also runs on the
/// connection's periodic timeout check, so an idle connection drains too.
///
/// At the cap the OLDEST entries are evicted rather than new ids refused, so
/// receipts for new packets are never lost. The cost is a shorter duplicate
/// window: a retransmission of an evicted id is processed once more, exactly
/// as a repeat arriving after `RETAIN_TIME` already was. Stream fragments are
/// idempotent in reassembly (`streaming_buffer::insert`) and Upgrade control
/// messages are ignored by the upgrade machine when repeated; a
/// `ShortMessage` is dispatched again. The receipt is queued again, as for
/// any duplicate.
pub(super) const MAX_TRACKED_PACKETS: usize = 57_344;

/// Evictions between repeats of the cap log line, per tracker.
const CAP_LOG_INTERVAL: u64 = 65_536;

/// `cleanup` only shrinks storage larger than this many entries, so small
/// trackers never churn their allocations.
const SHRINK_MIN_CAPACITY: usize = 1024;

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
    /// Evictions forced by `MAX_TRACKED_PACKETS` on this tracker.
    cap_evictions: u64,
    /// Set by the first eviction; cleared by `take_first_cap_hit`.
    first_cap_hit_unreported: bool,
}

impl ReceivedPacketTracker<InstantTimeSrc> {
    pub(super) fn new() -> Self {
        ReceivedPacketTracker {
            pending_receipts: Vec::new(),
            packet_id_time: VecDeque::new(),
            time_by_packet_id: HashMap::new(),
            time_source: InstantTimeSrc::new(),
            cap_evictions: 0,
            first_cap_hit_unreported: false,
        }
    }
}

impl<T: TimeSource> ReceivedPacketTracker<T> {
    pub(super) fn report_received_packet(&mut self, packet_id: PacketId) -> ReportResult {
        self.cleanup();
        let current_time = self.time_source.now();

        // Make room before inserting so storage never grows past the cap.
        if self.time_by_packet_id.len() >= MAX_TRACKED_PACKETS
            && !self.time_by_packet_id.contains_key(&packet_id)
        {
            self.evict_over_cap();
        }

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

    /// Evict the oldest entries until there is room for one more id.
    /// O(1) per evicted id, no allocation.
    fn evict_over_cap(&mut self) {
        // The caller checks the map's length and this loop the deque's; they
        // are one count because every insert and removal touches both.
        debug_assert_eq!(self.packet_id_time.len(), self.time_by_packet_id.len());
        while self.packet_id_time.len() >= MAX_TRACKED_PACKETS {
            let Some((old_id, _)) = self.packet_id_time.pop_front() else {
                break;
            };
            self.time_by_packet_id.remove(&old_id);
            self.cap_evictions += 1;
            if self.cap_evictions == 1 {
                self.first_cap_hit_unreported = true;
            }
            if self.cap_evictions % CAP_LOG_INTERVAL == 0 {
                tracing::info!(
                    cap = MAX_TRACKED_PACKETS,
                    total_evictions = self.cap_evictions,
                    "received packet tracker at its cap; evicting oldest duplicate-detection entries"
                );
            }
        }
    }

    /// True exactly once, after this tracker's first cap eviction, so the
    /// caller can log it with the remote address.
    pub(super) fn take_first_cap_hit(&mut self) -> bool {
        mem::take(&mut self.first_cap_hit_unreported)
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
        let mut removed = false;
        while self
            .packet_id_time
            .front()
            .is_some_and(|&(_, time)| time < remove_before)
        {
            let expired = self.packet_id_time.pop_front();
            if let Some((packet_id, _)) = expired {
                self.time_by_packet_id.remove(&packet_id);
            }
            removed = true;
        }
        // Return memory once a burst has drained. Only checked after removals;
        // it is a constant-time check that allocates only when it shrinks.
        if removed {
            self.shrink_if_sparse();
        }
        // Note: We deliberately don't clean up the pending_receipts list because it will
        // be emptied every time get_receipts is called.
    }
}

impl<T: TimeSource> ReceivedPacketTracker<T> {
    /// Ask both structures to shrink when they hold at most a quarter of
    /// their capacity, to twice the live length (hysteresis against churn),
    /// rounded up to a power of two. The rounding is for the deque:
    /// `VecDeque` grows by doubling from the capacity it holds, so only a
    /// power of two refills to the same 65,536 slots a never-shrunk tracker
    /// has at the cap; 20,000 would refill to 80,000
    /// (`refill_after_partial_shrink_stays_within_bound`). The map's bucket
    /// count is a power of two anyway, and a target of `t` items needs about
    /// `2t` buckets at 7/8 load, so the map only actually shrinks once the
    /// live length is near an eighth of its buckets; until then its
    /// `shrink_to` changes nothing.
    fn shrink_if_sparse(&mut self) {
        let len = self.packet_id_time.len();
        let target = len
            .saturating_mul(2)
            .max(SHRINK_MIN_CAPACITY)
            .next_power_of_two();
        if self.packet_id_time.capacity() > SHRINK_MIN_CAPACITY
            && len <= self.packet_id_time.capacity() / 4
        {
            self.packet_id_time.shrink_to(target);
        }
        if self.time_by_packet_id.capacity() > SHRINK_MIN_CAPACITY
            && len <= self.time_by_packet_id.capacity() / 4
        {
            self.time_by_packet_id.shrink_to(target);
        }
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
            cap_evictions: 0,
            first_cap_hit_unreported: false,
        }
    }

    #[test]
    fn test_initialization() {
        let mut tracker = ReceivedPacketTracker {
            pending_receipts: Vec::new(),
            packet_id_time: VecDeque::new(),
            time_by_packet_id: HashMap::new(),
            time_source: MockTimeSource::new(Instant::now()),
            cap_evictions: 0,
            first_cap_hit_unreported: false,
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
            cap_evictions: 0,
            first_cap_hit_unreported: false,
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
            cap_evictions: 0,
            first_cap_hit_unreported: false,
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
            cap_evictions: 0,
            first_cap_hit_unreported: false,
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

    fn assert_consistent(t: &ReceivedPacketTracker<MockTimeSource>) {
        assert_eq!(t.packet_id_time.len(), t.time_by_packet_id.len());
    }

    /// Many distinct ids inside `RETAIN_TIME` must not grow either structure
    /// past the cap, and recording must keep working at the cap.
    #[test]
    fn count_cap_bounds_both_structures() {
        let mut tracker = mock_received_packet_tracker();
        let total = MAX_TRACKED_PACKETS * 3;
        for i in 0..total {
            let r = tracker.report_received_packet(i as PacketId);
            assert!(matches!(r, ReportResult::Ok | ReportResult::QueueFull));
            assert!(tracker.packet_id_time.len() <= MAX_TRACKED_PACKETS);
            assert!(tracker.time_by_packet_id.len() <= MAX_TRACKED_PACKETS);
            if i % 1000 == 0 {
                drop(tracker.get_receipts());
            }
        }
        assert_eq!(tracker.dedup_len(), MAX_TRACKED_PACKETS);
        assert_eq!(tracker.cap_evictions, (total - MAX_TRACKED_PACKETS) as u64);
        assert_consistent(&tracker);
    }

    /// Eviction removes the oldest ids and keeps the newest recognised.
    #[test]
    fn count_cap_evicts_oldest_keeps_newest() {
        let mut tracker = mock_received_packet_tracker();
        let extra = 10;
        for i in 0..(MAX_TRACKED_PACKETS + extra) {
            drop(tracker.report_received_packet(i as PacketId));
            if i % 10 == 0 {
                drop(tracker.get_receipts());
            }
        }
        assert_consistent(&tracker);
        let newest = (MAX_TRACKED_PACKETS + extra - 1) as PacketId;
        assert_eq!(
            tracker.report_received_packet(newest),
            ReportResult::AlreadyReceived
        );
        assert_eq!(
            tracker.report_received_packet(extra as PacketId),
            ReportResult::AlreadyReceived,
            "oldest surviving id is still tracked"
        );
        // An evicted id is recorded as new again (shorter window, by design).
        assert!(matches!(
            tracker.report_received_packet(0),
            ReportResult::Ok | ReportResult::QueueFull
        ));
        assert_consistent(&tracker);
        assert!(tracker.dedup_len() <= MAX_TRACKED_PACKETS);
    }

    /// Exactly at the cap nothing is evicted; one more evicts exactly one.
    #[test]
    fn count_cap_boundary_and_age_cleanup_still_work() {
        let mut tracker = mock_received_packet_tracker();
        for i in 0..MAX_TRACKED_PACKETS {
            drop(tracker.report_received_packet(i as PacketId));
            if i % 10 == 0 {
                drop(tracker.get_receipts());
            }
        }
        assert_eq!(tracker.dedup_len(), MAX_TRACKED_PACKETS);
        assert_eq!(
            tracker.report_received_packet(0),
            ReportResult::AlreadyReceived,
            "no eviction at exactly the cap"
        );
        drop(tracker.report_received_packet(MAX_TRACKED_PACKETS as PacketId));
        assert!(
            !tracker.time_by_packet_id.contains_key(&0),
            "the oldest id is the one evicted"
        );
        assert!(tracker.time_by_packet_id.contains_key(&1));
        assert_eq!(tracker.dedup_len(), MAX_TRACKED_PACKETS);
        assert_eq!(tracker.packet_id_time.len(), MAX_TRACKED_PACKETS);

        tracker
            .time_source
            .advance_time(RETAIN_TIME + Duration::from_secs(1));
        tracker.cleanup();
        assert_eq!(tracker.dedup_len(), 0);
        assert_eq!(tracker.packet_id_time.len(), 0);
    }

    /// At the cap, once everything has aged out, a new id keeps both
    /// structures consistent and correctly sized.
    #[test]
    fn count_cap_then_age_out_then_new_id() {
        let mut tracker = mock_received_packet_tracker();
        for i in 0..MAX_TRACKED_PACKETS {
            drop(tracker.report_received_packet(i as PacketId));
            if i % 10 == 0 {
                drop(tracker.get_receipts());
            }
        }
        assert_eq!(tracker.dedup_len(), MAX_TRACKED_PACKETS);
        tracker
            .time_source
            .advance_time(RETAIN_TIME + Duration::from_secs(1));
        assert!(matches!(
            tracker.report_received_packet(u32::MAX as PacketId),
            ReportResult::Ok | ReportResult::QueueFull
        ));
        assert_eq!(tracker.dedup_len(), 1);
        assert_eq!(tracker.packet_id_time.len(), 1);
        assert_consistent(&tracker);
    }

    /// Storage is returned once the tracker drains, and not before it is
    /// sparse: a partial drain just above capacity/4 keeps it, one below
    /// releases it.
    #[test]
    fn capacity_shrinks_after_drain() {
        let mut tracker = mock_received_packet_tracker();
        // Thresholds are the deque's (65,536 slots, so capacity/4 is
        // 16,384). The map does not shrink until later (see
        // `shrink_if_sparse`); only the deque is asserted mid-drain.
        let keep_above = 28_673; // above the deque's capacity/4
        let last = 16_000; // below the deque's capacity/4
        let first = MAX_TRACKED_PACKETS - keep_above;
        let second = keep_above - last;
        let mut next: PacketId = 0;
        for (count, step) in [(first, 10), (second, 10), (last, 0)] {
            for _ in 0..count {
                drop(tracker.report_received_packet(next));
                next += 1;
                if next % 10 == 0 {
                    drop(tracker.get_receipts());
                }
            }
            tracker.time_source.advance_time(Duration::from_secs(step));
        }
        assert_eq!(tracker.dedup_len(), MAX_TRACKED_PACKETS);
        let (dq, hm) = (
            tracker.packet_id_time.capacity(),
            tracker.time_by_packet_id.capacity(),
        );
        assert!(dq >= MAX_TRACKED_PACKETS && hm >= MAX_TRACKED_PACKETS);

        // Ages are now 20 s, 10 s and 0 s. Expire only the first group.
        tracker
            .time_source
            .advance_time(RETAIN_TIME - Duration::from_secs(20) + Duration::from_secs(1));
        tracker.cleanup();
        assert_eq!(tracker.dedup_len(), keep_above);
        assert_eq!(tracker.packet_id_time.capacity(), dq, "no shrink yet");
        // `HashMap::capacity` is not a stable "no shrink" signal: it also
        // moves as removals turn tombstones into empty slots.

        // Expire the second group too: now below capacity/4.
        tracker.time_source.advance_time(Duration::from_secs(10));
        tracker.cleanup();
        assert_eq!(tracker.dedup_len(), last);
        assert!(tracker.packet_id_time.capacity() < dq);

        // Full drain.
        tracker
            .time_source
            .advance_time(RETAIN_TIME + Duration::from_secs(1));
        tracker.cleanup();
        assert_eq!(tracker.dedup_len(), 0);
        assert!(tracker.packet_id_time.capacity() <= SHRINK_MIN_CAPACITY);
        assert!(tracker.time_by_packet_id.capacity() <= 2 * SHRINK_MIN_CAPACITY);
    }

    /// Sustained evict-and-insert at the cap must not let the map rehash up
    /// to the next size class (tombstones), or the memory bound is wrong.
    /// Depends on hashbrown rehashing in place when the items are at most
    /// half its usable capacity: 57,344 sits exactly on that line (see
    /// `MAX_TRACKED_PACKETS`), so a change there fails this test.
    #[test]
    fn churn_at_the_cap_keeps_storage_bounded() {
        let mut tracker = mock_received_packet_tracker();
        for i in 0..1_000_000u32 {
            drop(tracker.report_received_packet(i as PacketId));
            if i % 10 == 0 {
                drop(tracker.get_receipts());
            }
        }
        assert_eq!(tracker.dedup_len(), MAX_TRACKED_PACKETS);
        assert!(
            tracker.time_by_packet_id.capacity() <= 114_688,
            "map grew to {} items of capacity",
            tracker.time_by_packet_id.capacity()
        );
        assert!(
            tracker.packet_id_time.capacity() <= MAX_TRACKED_PACKETS.next_power_of_two(),
            "deque grew to {}",
            tracker.packet_id_time.capacity()
        );
    }

    /// A partial drain shrinks the deque; refilling to the cap must not then
    /// grow it past the size a never-shrunk tracker reaches. `VecDeque`
    /// grows by doubling from whatever capacity it holds, so a shrink to a
    /// capacity that is not a power of two (20,000 here) refills to 80,000
    /// slots, and the worst case is about 114,686.
    #[test]
    fn refill_after_partial_shrink_stays_within_bound() {
        let mut tracker = mock_received_packet_tracker();
        let live = 10_000;
        let mut next: PacketId = 0;
        for (count, step) in [(MAX_TRACKED_PACKETS - live, 30), (live, 0)] {
            for _ in 0..count {
                drop(tracker.report_received_packet(next));
                next += 1;
                if next % 10 == 0 {
                    drop(tracker.get_receipts());
                }
            }
            tracker.time_source.advance_time(Duration::from_secs(step));
        }
        // Expire the first group only: `live` entries remain, below the
        // deque's capacity/4, so the deque shrinks (to 32,768). The map's
        // 65,536 buckets are already what a 32,768-item target needs, so it
        // keeps them; its assertion below covers churn, not a shrink.
        // Depends on `VecDeque` doubling from its current capacity, which
        // std does not document.
        tracker
            .time_source
            .advance_time(RETAIN_TIME - Duration::from_secs(30) + Duration::from_secs(1));
        tracker.cleanup();
        assert_eq!(tracker.dedup_len(), live);
        assert!(tracker.packet_id_time.capacity() < MAX_TRACKED_PACKETS);

        // Refill to the cap and churn there.
        for _ in 0..(2 * MAX_TRACKED_PACKETS) {
            drop(tracker.report_received_packet(next));
            next += 1;
            if next % 10 == 0 {
                drop(tracker.get_receipts());
            }
        }
        assert_eq!(tracker.dedup_len(), MAX_TRACKED_PACKETS);
        assert!(
            tracker.packet_id_time.capacity() <= MAX_TRACKED_PACKETS.next_power_of_two(),
            "deque grew to {} after a shrink and refill",
            tracker.packet_id_time.capacity()
        );
        assert!(
            tracker.time_by_packet_id.capacity() <= 114_688,
            "map grew to {} items of capacity after a refill",
            tracker.time_by_packet_id.capacity()
        );
        assert_consistent(&tracker);
    }

    /// The first cap hit is reported to the caller exactly once.
    #[test]
    fn first_cap_hit_reported_once() {
        let mut tracker = mock_received_packet_tracker();
        for i in 0..MAX_TRACKED_PACKETS {
            drop(tracker.report_received_packet(i as PacketId));
            if i % 10 == 0 {
                drop(tracker.get_receipts());
            }
        }
        assert!(!tracker.take_first_cap_hit());
        for i in 0..3 {
            drop(tracker.report_received_packet((MAX_TRACKED_PACKETS + i) as PacketId));
        }
        assert!(tracker.take_first_cap_hit());
        assert!(!tracker.take_first_cap_hit());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_many_trackers() {
        let mut trackers = vec![];
        for _ in 1..100 {
            trackers.push(ReceivedPacketTracker::new());
        }
    }
}
