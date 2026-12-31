use crate::message::Transaction;
use dashmap::DashMap;
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::time::Instant;

use crate::util::time_source::DynTimeSource;

/// How long a transaction stays tracked against a peer after its most recent
/// registration there, if neither completion nor a disconnect removes it
/// first (#4565).
///
/// Every outbound message registers its transaction, but only some
/// transactions reach `remove_finished_transaction`: relayed UPDATE
/// broadcasts, the `Transaction::NULL` that gossip and control messages
/// carry, and CONNECTs whose driver ended elsewhere never do. Before this
/// sweep they stayed until the peer disconnected, which on a long-lived
/// connection is never.
///
/// Ten minutes is twice the `UNDER_PROGRESS_TTL_MULTIPLIER * OPERATION_TTL`
/// (5 minute) cutoff after which the GC task
/// stops waiting for an op still in `under_progress`, so no driver that is
/// still allowed to run loses its entry while it keeps sending.
pub(crate) const LIVE_TX_RETENTION: Duration =
    Duration::from_secs(10 * crate::config::OPERATION_TTL.as_secs());

// A swept entry is no longer returned as orphaned when its peer disconnects,
// so the retention must outlast every driver still allowed to wait on a peer.
const _: () = assert!(
    LIVE_TX_RETENTION.as_secs()
        >= 2 * crate::config::UNDER_PROGRESS_TTL_MULTIPLIER
            * crate::config::OPERATION_TTL.as_secs(),
    "LIVE_TX_RETENTION must stay at least twice the under_progress GC cutoff"
);

/// After a sweep, a map whose table holds more than this many slots per
/// entry is shrunk, so a burst does not pin its peak table size for the
/// life of the process.
const SHRINK_CAPACITY_FACTOR: usize = 4;

/// Tables at or below this capacity are never shrunk: rehashing a small
/// table every sweep would cost more than the memory it frees.
const SHRINK_MIN_CAPACITY: usize = 1024;

/// Retention period for one generation of local transaction start timestamps.
///
/// Two generations are kept (`current` + `previous`), so an entry survives for
/// at least 10 minutes and at most 20 minutes unless capacity rotation evicts
/// it sooner. This exceeds `5 * OPERATION_TTL` (5 minutes) so every active
/// operation and post-completion telemetry event retains its monotonic start
/// timestamp.
const TX_START_RETENTION: Duration = Duration::from_secs(600);

/// Maximum number of transaction start timestamps stored in one generation.
/// Total memory is bounded to at most `2 * MAX_TX_START_ENTRIES_PER_GEN`
/// entries (~32,768 entries).
const MAX_TX_START_ENTRIES_PER_GEN: usize = 16_384;

/// Bounded two-generation map of `Transaction -> local monotonic Instant` used
/// to compute telemetry `elapsed_ms` locally instead of subtracting remote ULID
/// wall-clock timestamps (#6514).
///
/// Uses a single `parking_lot::Mutex` rather than `DashMap` because generation
/// rotation (`current -> previous` + `rotated_at` update) must happen
/// atomically across all keys in one critical section (see
/// `.claude/rules/code-style.md` DashMap exception).
struct TxStartTimes {
    current: HashMap<Transaction, Instant>,
    previous: HashMap<Transaction, Instant>,
    rotated_at: Option<Instant>,
    retention: Duration,
    max_per_gen: usize,
    /// Start times of transactions whose driver is still running, with the
    /// number of live [`TxStartPin`]s for each. The generations above drop an
    /// entry after 10 to 20 minutes (sooner when a generation fills), but a
    /// GET with stream recovery, or any op over a slow link, can run longer.
    /// Its terminal event then found no start and reported `elapsed_ms 0`.
    /// An entry here lives exactly as long as the driver's pin, so it is
    /// bounded by the number of running drivers.
    pinned: HashMap<Transaction, (Instant, usize)>,
}

impl TxStartTimes {
    fn new(retention: Duration, max_per_gen: usize) -> Self {
        Self {
            current: HashMap::new(),
            previous: HashMap::new(),
            rotated_at: None,
            retention,
            max_per_gen,
            pinned: HashMap::new(),
        }
    }

    /// Record `tx` like [`Self::record_start`] and hold its start time until
    /// the matching [`Self::unpin`]. The pinned start is the first sighting:
    /// an existing generation entry or pin wins over `now`.
    fn pin(&mut self, tx: Transaction, now: Instant) {
        if tx == *Transaction::NULL {
            return;
        }
        if let Some((_, count)) = self.pinned.get_mut(&tx) {
            *count += 1;
            return;
        }
        self.record_start(tx, now);
        // Read the start through `elapsed`, so a pin adopts only a start the
        // ordinary lookup would still report (same age bound).
        let start = self
            .elapsed(tx, now)
            .and_then(|since| now.checked_sub(since))
            .unwrap_or(now);
        self.pinned.insert(tx, (start, 1));
    }

    fn unpin(&mut self, tx: Transaction) {
        if let Some((_, count)) = self.pinned.get_mut(&tx) {
            *count -= 1;
            if *count == 0 {
                self.pinned.remove(&tx);
            }
        }
    }

    fn expire_if_needed(&mut self, now: Instant) {
        let Some(rotated) = self.rotated_at else {
            self.rotated_at = Some(now);
            return;
        };
        let elapsed = now.saturating_duration_since(rotated);
        if elapsed >= self.retention.saturating_mul(2) {
            // Replace with fresh empty maps so burst heap capacity is released.
            self.current = HashMap::new();
            self.previous = HashMap::new();
            self.rotated_at = Some(now);
        } else if elapsed >= self.retention {
            self.previous = std::mem::take(&mut self.current);
            self.rotated_at = Some(now);
        }
    }

    /// Record the first local sighting of `tx`. Subsequent calls for an
    /// already-tracked transaction are no-ops (first-sighting-wins) and never
    /// rotate `previous`.
    fn record_start(&mut self, tx: Transaction, now: Instant) {
        if tx == *Transaction::NULL || self.max_per_gen == 0 {
            return;
        }
        self.expire_if_needed(now);
        if self.current.contains_key(&tx) || self.previous.contains_key(&tx) {
            return;
        }
        if self.current.len() >= self.max_per_gen {
            self.previous = std::mem::take(&mut self.current);
            self.rotated_at = Some(now);
        }
        self.current.insert(tx, now);
    }

    /// Look up the local monotonic duration since `tx` was first recorded.
    ///
    /// Strictly read-only: misses never insert or rotate, so unsolicited
    /// responses with random transaction IDs cannot pollute or evict active
    /// start timestamps.
    fn elapsed(&self, tx: Transaction, now: Instant) -> Option<Duration> {
        if tx == *Transaction::NULL {
            return None;
        }
        // A running driver's start is held until it ends, however long that
        // is, so the age bound below does not apply to it.
        if let Some((start, _)) = self.pinned.get(&tx) {
            return Some(now.saturating_duration_since(*start));
        }
        let rotated = self.rotated_at?;
        let since_rotation = now.saturating_duration_since(rotated);
        let max_age = self.retention.saturating_mul(2);
        let start = if since_rotation >= max_age {
            return None;
        } else if since_rotation >= self.retention {
            self.current.get(&tx)?
        } else {
            self.current.get(&tx).or_else(|| self.previous.get(&tx))?
        };
        let age = now.saturating_duration_since(*start);
        if age >= max_age {
            return None;
        }
        Some(age)
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.current.len() + self.previous.len()
    }
}

/// Keeps a transaction's start time for telemetry `elapsed_ms` while held.
/// Returned by [`LiveTransactionTracker::pin_tx_start`]; dropping it releases
/// the start time to the ordinary two-generation retention.
#[must_use = "the start time is kept only while the pin is held"]
pub(crate) struct TxStartPin {
    tx_start_times: Arc<Mutex<TxStartTimes>>,
    tx: Transaction,
}

impl Drop for TxStartPin {
    fn drop(&mut self) {
        self.tx_start_times.lock().unpin(self.tx);
    }
}

/// Tracks live transactions per peer address.
///
/// Uses `SocketAddr` as the key since transactions are tied to network connections,
/// not cryptographic identities.
///
/// Maintains a reverse index (tx -> peer) for O(1) transaction removal instead of
/// O(n) full-map iteration. This significantly reduces lock contention under load.
///
/// Every entry in both maps carries the time of its most recent registration,
/// and three paths remove it:
/// 1. `remove_finished_transaction` when the transaction completes;
/// 2. `prune_transactions_from_peer` when the peer disconnects;
/// 3. `sweep_expired`, run by the OpManager GC task once a minute, for any
///    entry not registered again within [`LIVE_TX_RETENTION`] (#4565).
///
/// Registering again restamps an entry, so an entry outlives the retention
/// only while its transaction keeps sending to that peer. That is bounded by
/// the transaction's driver, which ends on its own `OPERATION_TTL`, except
/// for `Transaction::NULL`, which gossip renews indefinitely. That entry is
/// one per peer (the maps dedupe) and is bounded only by the connection
/// closing, so it inherits the open-ended connection gap (#5922).
#[derive(Clone)]
pub struct LiveTransactionTracker {
    /// Transactions registered against each peer, with the time of their most
    /// recent registration there. A map rather than a list, so a transaction
    /// that sends several messages to one peer holds one entry.
    tx_per_peer: Arc<DashMap<SocketAddr, BTreeMap<Transaction, Instant>>>,
    /// Reverse index: Transaction -> (SocketAddr, registered at) for O(1)
    /// lookup during removal. Without this, remove_finished_transaction would
    /// need to iterate all peers.
    peer_for_tx: Arc<DashMap<Transaction, (SocketAddr, Instant)>>,
    /// Clock that stamps registrations and drives `sweep_expired`.
    time_source: DynTimeSource,
    /// Entries removed by `sweep_expired` since start, across both maps
    /// (reverse-index entries only, so one per transaction). A rising value
    /// means transactions are being sent without ever completing.
    swept_total: Arc<AtomicU64>,
    /// CONNECT transactions this node *initiated itself* via `Ring::acquire_new`
    /// (i.e. genuine connection-acquisition attempts), as opposed to CONNECTs it
    /// is merely relaying for other peers.
    ///
    /// `connection_maintenance` throttles concurrent acquisition attempts on
    /// this count. It must NOT include relayed CONNECTs: a relay holds a
    /// `tx_per_peer` entry for each CONNECT it forwards (registered in
    /// `p2p_protoc`) until the op completes, the peer disconnects, or
    /// `sweep_expired` drops it after [`LIVE_TX_RETENTION`], so counting
    /// those would let a relay-heavy node's own acquisition budget be consumed
    /// by other peers' traffic — once at/above `min_connections` the budget is
    /// only `BASE = 3`, so a few relayed CONNECTs would stall the node's own
    /// growth flat just above `min_connections` (#4348). An entry is cleared
    /// only by `remove_finished_transaction` (NOT by `prune_transactions_from_peer`):
    /// an acquisition stays "in flight" across peer churn until its driver
    /// actually finishes. The acquisition driver always reaches
    /// `remove_finished_transaction` — on completion, on an orphan wake
    /// (`handle_orphaned_transactions` after a peer disconnect), or via the
    /// driver's 60s `OPERATION_TTL` exit (`should_exit_for_ttl` →
    /// `release_pending_op_slot` → `TransactionCompleted`) — so the set cannot
    /// leak, and tying cleanup to completion alone keeps the gauge race-free
    /// under concurrent rebinds.
    acquisition_txs: Arc<crate::util::CompactDashSet<Transaction>>,
    /// Bounded two-generation local monotonic start timestamps per transaction,
    /// used for telemetry `elapsed_ms` (#6514). Deliberately NOT cleared by
    /// `remove_finished_transaction` so post-release terminal events (such as
    /// `ClientTerminal`, `PutSuccess`, or `ConnectEvent::ResponseReceived`)
    /// still report accurate local durations instead of 0 ms.
    tx_start_times: Arc<Mutex<TxStartTimes>>,
}

impl LiveTransactionTracker {
    pub fn add_transaction(&self, peer_addr: SocketAddr, tx: Transaction) {
        // Insert to reverse index first to prevent race condition:
        // If remove_finished_transaction runs concurrently, it will find the tx
        // in peer_for_tx and clean up properly. If we did tx_per_peer first,
        // a concurrent remove could miss the tx in peer_for_tx and leave orphans.
        //
        // NOTE: this is the pre-#4154 behavior. Re-registering the same
        // `tx` against multiple peers leaves stale entries in the older
        // peers' `tx_per_peer` maps until `sweep_expired` drops them after
        // `LIVE_TX_RETENTION` (#4565), so a peer with no registration in that
        // window drops out of `has_live_connection` and becomes a swap
        // candidate again. Rebind-safe semantics were attempted
        // in PR #4164 but interacted badly with topology maintenance:
        // the "inflated" Vec entries acted as a soft signal that masked
        // peers from neighbor consideration, and tightening that
        // semantic caused `test_six_peer_contract_lifecycle` to diverge
        // (CRDT broadcast missed one peer). Choosing a connection to remove
        // no longer depends on `has_live_connection`, but swaps and new
        // connection targets still do (`evaluate_topology` in `ring.rs`).
        // Until they are decoupled too, keep the loose semantics here.
        let now = self.time_source.now();
        self.peer_for_tx.insert(tx, (peer_addr, now));
        self.tx_per_peer
            .entry(peer_addr)
            .or_default()
            .insert(tx, now);
    }

    pub fn remove_finished_transaction(&self, tx: Transaction) {
        // Clear the acquisition gauge in lockstep with the live-tx removal so a
        // completed acquisition frees its maintenance-throttle slot. No-op for
        // relayed CONNECTs (never registered as acquisitions).
        self.acquisition_txs.remove(&tx);
        // O(1) lookup using reverse index instead of O(n) full-map iteration
        if let Some((_, (peer_addr, _))) = self.peer_for_tx.remove(&tx) {
            self.tx_per_peer.remove_if_mut(&peer_addr, |_, txs| {
                txs.remove(&tx);
                txs.is_empty()
            });
        }
    }

    /// Mark `tx` as a self-initiated connection-acquisition attempt so it counts
    /// toward the `connection_maintenance` concurrency throttle. Call this only
    /// from `Ring::acquire_new`; relayed CONNECTs must NOT be registered here.
    pub(crate) fn register_acquisition(&self, tx: Transaction) {
        self.acquisition_txs.insert(tx);
    }

    #[cfg(test)]
    pub(crate) fn new() -> Self {
        Self::with_time_source(Arc::new(crate::util::time_source::InstantTimeSrc::new()))
    }

    pub(crate) fn with_time_source(time_source: DynTimeSource) -> Self {
        Self {
            tx_per_peer: Arc::new(crate::util::compact_dashmap_with_shards(
                crate::util::HOT_DASHMAP_SHARDS,
            )),
            peer_for_tx: Arc::new(crate::util::compact_dashmap_with_shards(
                crate::util::HOT_DASHMAP_SHARDS,
            )),
            time_source,
            swept_total: Arc::new(AtomicU64::new(0)),
            acquisition_txs: Arc::new(crate::util::CompactDashSet::new()),
            tx_start_times: Arc::new(Mutex::new(TxStartTimes::new(
                TX_START_RETENTION,
                MAX_TX_START_ENTRIES_PER_GEN,
            ))),
        }
    }

    /// Record the first local monotonic sighting of `tx` for telemetry
    /// `elapsed_ms` calculation (#6514). Subsequent calls for the same `tx`
    /// preserve the original start timestamp.
    pub(crate) fn record_tx_start(&self, tx: Transaction, now: Instant) {
        self.tx_start_times.lock().record_start(tx, now);
    }

    /// Record `tx`'s start and keep it for as long as the returned pin lives.
    ///
    /// An operation driver holds the pin across its whole run, including the
    /// emission of its terminal event, so that event reports the real
    /// duration however long the run took. Without it the start falls out of
    /// the generations after 10 to 20 minutes and the event reports 0.
    pub(crate) fn pin_tx_start(&self, tx: Transaction, now: Instant) -> TxStartPin {
        self.tx_start_times.lock().pin(tx, now);
        TxStartPin {
            tx_start_times: self.tx_start_times.clone(),
            tx,
        }
    }

    #[cfg(test)]
    pub(crate) fn pinned_tx_starts_len(&self) -> usize {
        self.tx_start_times.lock().pinned.len()
    }

    /// Return the local monotonic duration since `tx` was first recorded, or
    /// `None` if `tx` has not been seen (or has expired). Read-only: never
    /// inserts on miss.
    pub(crate) fn tx_elapsed(&self, tx: Transaction, now: Instant) -> Option<Duration> {
        self.tx_start_times.lock().elapsed(tx, now)
    }

    #[cfg(test)]
    pub(crate) fn tx_start_times_len(&self) -> usize {
        self.tx_start_times.lock().len()
    }

    /// Prune all transactions associated with a peer and return them.
    ///
    /// Returns the list of transactions that were associated with this peer,
    /// allowing callers to handle them appropriately (e.g., retry via alternate routes).
    pub(crate) fn prune_transactions_from_peer(&self, peer_addr: SocketAddr) -> Vec<Transaction> {
        // Remove all transactions for this peer from the reverse index.
        //
        // NOTE: this deliberately does NOT touch `acquisition_txs`. A pruned
        // peer means a disconnect, not acquisition completion — the orphaned
        // acquisition's driver is woken (`handle_orphaned_transactions`) and
        // retries or fails, and either way reaches `remove_finished_transaction`
        // (on completion or on the driver's `OPERATION_TTL` exit), which clears
        // the gauge. Removing here would
        // (a) undercount a tx that was rebound to a still-live peer, and
        // (b) race a concurrent `add_transaction` rebind between the owner check
        // and the remove. Leaving acquisition cleanup solely to
        // `remove_finished_transaction` is race-free and, during the brief
        // orphan window, errs toward over-counting — the safe direction for a
        // concurrency throttle (#4348 review).
        if let Some((_, txs)) = self.tx_per_peer.remove(&peer_addr) {
            // Only remove and return transactions whose reverse index still
            // points to this peer. If `tx` was rebound to another peer before
            // `peer_addr` disconnected:
            // (1) blindly removing `tx` from `peer_for_tx` would strand `tx` in
            //     `tx_per_peer[new_peer]` until that peer disconnects; and
            // (2) returning `tx` to callers would make `orphan_transaction`
            //     prematurely tear down the driver waiting on `new_peer`.
            let mut owned = Vec::with_capacity(txs.len());
            for tx in txs.into_keys() {
                if self
                    .peer_for_tx
                    .remove_if(&tx, |_, (addr, _)| *addr == peer_addr)
                    .is_some()
                {
                    owned.push(tx);
                }
            }
            owned
        } else {
            Vec::new()
        }
    }

    pub(crate) fn has_live_connection(&self, peer_addr: SocketAddr) -> bool {
        self.tx_per_peer.contains_key(&peer_addr)
    }

    /// Returns true if `peer_addr` has at least one tracked transaction for
    /// which `is_active` returns true.
    pub(crate) fn has_active_transaction_for(
        &self,
        peer_addr: SocketAddr,
        is_active: impl Fn(&Transaction) -> bool,
    ) -> bool {
        self.tx_per_peer
            .get(&peer_addr)
            .is_some_and(|txs| txs.keys().any(is_active))
    }

    /// Drop every entry not registered again within [`LIVE_TX_RETENTION`],
    /// then shrink either map whose table has become sparse. Returns the
    /// number of transactions dropped from the reverse index.
    ///
    /// This is the backstop for transactions that never reach
    /// `remove_finished_transaction` (#4565). It does not touch
    /// `acquisition_txs`, whose drivers always complete.
    pub(crate) fn sweep_expired(&self) -> usize {
        let now = self.time_source.now();
        let expired = |at: &Instant| now.saturating_duration_since(*at) >= LIVE_TX_RETENTION;
        // Count inside `retain`, so the total is what this sweep removed
        // even while other tasks insert and remove concurrently.
        let mut swept = 0usize;
        self.peer_for_tx.retain(|_, (_, at)| {
            let keep = !expired(at);
            if !keep {
                swept += 1;
            }
            keep
        });
        self.tx_per_peer.retain(|_, txs| {
            txs.retain(|_, at| !expired(at));
            !txs.is_empty()
        });
        shrink_if_sparse(&self.peer_for_tx);
        shrink_if_sparse(&self.tx_per_peer);
        self.swept_total.fetch_add(swept as u64, Ordering::Relaxed);
        swept
    }

    /// Number of transactions currently tracked (reverse-index entries).
    /// Exported on the router snapshot so tracker growth is visible on live
    /// nodes (#4565).
    pub(crate) fn tracked_transaction_count(&self) -> usize {
        self.peer_for_tx.len()
    }

    /// Total transactions dropped by [`Self::sweep_expired`] since start.
    pub(crate) fn swept_transactions_total(&self) -> u64 {
        self.swept_total.load(Ordering::Relaxed)
    }

    pub(crate) fn len(&self) -> usize {
        self.tx_per_peer.len()
    }

    /// Returns the total number of active transactions across all peers.
    #[cfg(test)]
    pub(crate) fn active_transaction_count(&self) -> usize {
        self.tx_per_peer
            .iter()
            .map(|entry| entry.value().len())
            .sum()
    }

    /// Returns the number of in-flight connection-acquisition attempts this node
    /// initiated itself (via `Ring::acquire_new`). `connection_maintenance` uses
    /// this to throttle concurrent acquisitions.
    ///
    /// This deliberately excludes CONNECTs the node is relaying for other peers
    /// (those are tracked in `tx_per_peer` for cancellation/`has_live_connection`
    /// but never registered as acquisitions), so relay load cannot consume the
    /// node's own acquisition budget — see the `acquisition_txs` field (#4348).
    pub(crate) fn active_acquisition_transaction_count(&self) -> usize {
        self.acquisition_txs.len()
    }
}

/// Shrink `map`'s table when a sweep has left it sparse (#4565): a DashMap
/// never returns table memory on its own, so one burst would otherwise hold
/// its peak size for the life of the process.
fn shrink_if_sparse<K: Eq + std::hash::Hash, V>(map: &DashMap<K, V>) {
    let capacity = map.capacity();
    if capacity > SHRINK_MIN_CAPACITY && capacity > map.len().saturating_mul(SHRINK_CAPACITY_FACTOR)
    {
        map.shrink_to_fit();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operations::connect::ConnectMsg;
    use crate::operations::get::GetMsg;
    use crate::operations::put::PutMsg;

    #[test]
    fn active_transaction_count_empty() {
        let tracker = LiveTransactionTracker::new();
        assert_eq!(tracker.active_transaction_count(), 0);
    }

    #[test]
    fn active_transaction_count_single_peer() {
        let tracker = LiveTransactionTracker::new();
        let addr: SocketAddr = "127.0.0.1:8080".parse().unwrap();

        tracker.add_transaction(addr, Transaction::new::<ConnectMsg>());
        assert_eq!(tracker.active_transaction_count(), 1);

        tracker.add_transaction(addr, Transaction::new::<ConnectMsg>());
        assert_eq!(tracker.active_transaction_count(), 2);
    }

    #[test]
    fn active_transaction_count_multiple_peers() {
        let tracker = LiveTransactionTracker::new();
        let addr1: SocketAddr = "127.0.0.1:8080".parse().unwrap();
        let addr2: SocketAddr = "127.0.0.1:8081".parse().unwrap();

        tracker.add_transaction(addr1, Transaction::new::<ConnectMsg>());
        tracker.add_transaction(addr1, Transaction::new::<ConnectMsg>());
        tracker.add_transaction(addr2, Transaction::new::<ConnectMsg>());

        assert_eq!(tracker.active_transaction_count(), 3);
    }

    #[test]
    fn active_transaction_count_after_removal() {
        let tracker = LiveTransactionTracker::new();
        let addr: SocketAddr = "127.0.0.1:8080".parse().unwrap();

        let tx1 = Transaction::new::<ConnectMsg>();
        let tx2 = Transaction::new::<ConnectMsg>();

        tracker.add_transaction(addr, tx1);
        tracker.add_transaction(addr, tx2);
        assert_eq!(tracker.active_transaction_count(), 2);

        tracker.remove_finished_transaction(tx1);
        assert_eq!(tracker.active_transaction_count(), 1);

        tracker.remove_finished_transaction(tx2);
        assert_eq!(tracker.active_transaction_count(), 0);
    }

    /// #4565: every outbound message registers its transaction, so a
    /// transaction that sends several messages to one peer, and the
    /// `Transaction::NULL` that gossip and control messages carry, must
    /// occupy one entry per peer, not one per message. Before the fix each
    /// send pushed another copy into the peer's list.
    #[test]
    fn repeated_registration_of_one_tx_to_one_peer_keeps_one_entry() {
        let tracker = LiveTransactionTracker::new();
        let peer: SocketAddr = "127.0.0.1:8080".parse().unwrap();
        let tx = Transaction::new::<GetMsg>();

        for _ in 0..3 {
            tracker.add_transaction(peer, tx);
        }
        assert_eq!(tracker.active_transaction_count(), 1);

        for _ in 0..100 {
            tracker.add_transaction(peer, *Transaction::NULL);
        }
        assert_eq!(
            tracker.active_transaction_count(),
            2,
            "repeated gossip sends must not grow the peer's list"
        );

        // Completion still clears the transaction in one call.
        tracker.remove_finished_transaction(tx);
        assert_eq!(tracker.active_transaction_count(), 1);
        assert!(tracker.has_live_connection(peer));
    }

    fn tracker_with_mock_clock() -> (
        LiveTransactionTracker,
        Arc<crate::util::time_source::SharedMockTimeSource>,
    ) {
        let clock = Arc::new(crate::util::time_source::SharedMockTimeSource::new());
        (
            LiveTransactionTracker::with_time_source(clock.clone()),
            clock,
        )
    }

    /// #4565: the sweep keeps an entry until exactly `LIVE_TX_RETENTION`
    /// after its last registration and drops it from that moment, in both
    /// maps, and counts what it dropped.
    #[test]
    fn sweep_expired_drops_entries_at_the_retention_boundary() {
        let (tracker, clock) = tracker_with_mock_clock();
        let peer: SocketAddr = "127.0.0.1:8080".parse().unwrap();
        let tx = Transaction::new::<crate::operations::update::UpdateMsg>();
        tracker.add_transaction(peer, tx);

        // Empty sweep and a sweep just inside the window drop nothing.
        assert_eq!(tracker.sweep_expired(), 0);
        clock.advance_time(LIVE_TX_RETENTION - Duration::from_millis(1));
        assert_eq!(tracker.sweep_expired(), 0);
        assert_eq!(tracker.tracked_transaction_count(), 1);
        assert!(tracker.has_live_connection(peer));

        clock.advance_time(Duration::from_millis(1));
        assert_eq!(tracker.sweep_expired(), 1);
        assert_eq!(tracker.tracked_transaction_count(), 0);
        assert_eq!(tracker.active_transaction_count(), 0);
        assert!(!tracker.has_live_connection(peer));
        assert_eq!(tracker.len(), 0, "an emptied peer must lose its key");
        assert_eq!(tracker.swept_transactions_total(), 1);
        // A swept transaction is no longer reported as orphaned when its
        // peer later disconnects; the retention outlasts every driver that
        // could still be waiting on it (see the assertion on the constant).
        assert!(tracker.prune_transactions_from_peer(peer).is_empty());

        // A second sweep has nothing left and does not recount.
        assert_eq!(tracker.sweep_expired(), 0);
        assert_eq!(tracker.swept_transactions_total(), 1);
    }

    /// Registering again restamps the entry, so a transaction (or gossip's
    /// `Transaction::NULL`) that keeps sending to a peer stays tracked.
    #[test]
    fn sweep_expired_keeps_entries_registered_again() {
        let (tracker, clock) = tracker_with_mock_clock();
        let peer: SocketAddr = "127.0.0.1:8080".parse().unwrap();
        tracker.add_transaction(peer, *Transaction::NULL);
        for _ in 0..3 {
            clock.advance_time(LIVE_TX_RETENTION / 2);
            tracker.add_transaction(peer, *Transaction::NULL);
            clock.advance_time(LIVE_TX_RETENTION / 2);
            // Exactly one retention after the first registration and half a
            // retention after the latest: both maps must have been restamped.
            assert_eq!(tracker.sweep_expired(), 0);
            assert!(tracker.has_live_connection(peer));
            assert_eq!(tracker.active_transaction_count(), 1);
            assert_eq!(tracker.tracked_transaction_count(), 1);
        }
    }

    /// A transaction rebound to a second peer leaves its entry in the first
    /// peer's map (the `has_live_connection` semantics `add_transaction`
    /// documents). The sweep must drop that stale entry on its own clock
    /// while keeping the current binding.
    #[test]
    fn sweep_expired_drops_stale_rebind_entries_and_keeps_current_binding() {
        let (tracker, clock) = tracker_with_mock_clock();
        let old_peer: SocketAddr = "127.0.0.1:8080".parse().unwrap();
        let new_peer: SocketAddr = "127.0.0.1:8081".parse().unwrap();
        let tx = Transaction::new::<crate::operations::update::UpdateMsg>();
        tracker.add_transaction(old_peer, tx);
        clock.advance_time(LIVE_TX_RETENTION / 2);
        tracker.add_transaction(new_peer, tx);
        assert!(tracker.has_live_connection(old_peer));

        clock.advance_time(LIVE_TX_RETENTION / 2);
        assert_eq!(
            tracker.sweep_expired(),
            0,
            "the reverse index points at new_peer, which is still fresh"
        );
        assert!(!tracker.has_live_connection(old_peer));
        assert!(tracker.has_live_connection(new_peer));
        assert_eq!(tracker.tracked_transaction_count(), 1);

        // Completion still finds and clears the current binding.
        tracker.remove_finished_transaction(tx);
        assert!(!tracker.has_live_connection(new_peer));
        assert_eq!(tracker.tracked_transaction_count(), 0);
    }

    /// A sweep that empties a large map must give the table memory back:
    /// a DashMap keeps its peak capacity otherwise, and in the #4565 heap
    /// profile most of the tracker's memory was this table.
    #[test]
    fn sweep_expired_shrinks_a_sparse_table() {
        let (tracker, clock) = tracker_with_mock_clock();
        let peer: SocketAddr = "127.0.0.1:8080".parse().unwrap();
        for _ in 0..(SHRINK_MIN_CAPACITY * 8) {
            tracker.add_transaction(peer, Transaction::new::<GetMsg>());
        }
        let keep = Transaction::new::<GetMsg>();
        let peak = tracker.peer_for_tx.capacity();
        assert!(peak > SHRINK_MIN_CAPACITY * SHRINK_CAPACITY_FACTOR);

        clock.advance_time(LIVE_TX_RETENTION);
        tracker.add_transaction(peer, keep);
        assert_eq!(tracker.sweep_expired(), SHRINK_MIN_CAPACITY * 8);
        assert_eq!(tracker.tracked_transaction_count(), 1);
        assert!(
            tracker.peer_for_tx.capacity() <= SHRINK_MIN_CAPACITY,
            "capacity {} after the sweep, peak {peak}",
            tracker.peer_for_tx.capacity()
        );
    }

    #[test]
    fn acquisition_count_empty() {
        let tracker = LiveTransactionTracker::new();
        assert_eq!(tracker.active_acquisition_transaction_count(), 0);
    }

    /// Regression test for the residual half of #4348: the
    /// `connection_maintenance` acquisition throttle must count ONLY CONNECTs
    /// this node initiated itself, not CONNECTs it is relaying for other peers.
    /// Relayed CONNECTs land in `tx_per_peer` (via `add_transaction`) and are
    /// held until the op completes, the peer disconnects, or the retention
    /// sweep drops them; counting them let a
    /// relay-heavy node's own acquisition budget (only `BASE = 3` once at/above
    /// `min_connections`) be consumed by other peers' traffic, stalling its
    /// growth flat just above `min_connections`.
    #[test]
    fn acquisition_count_excludes_relayed_connects() {
        let tracker = LiveTransactionTracker::new();
        let peer1: SocketAddr = "127.0.0.1:8080".parse().unwrap();
        let peer2: SocketAddr = "127.0.0.1:8081".parse().unwrap();

        // Three CONNECTs this node is merely relaying for others.
        tracker.add_transaction(peer1, Transaction::new::<ConnectMsg>());
        tracker.add_transaction(peer1, Transaction::new::<ConnectMsg>());
        tracker.add_transaction(peer2, Transaction::new::<ConnectMsg>());

        // None of them are this node's own acquisition attempts.
        assert_eq!(
            tracker.active_acquisition_transaction_count(),
            0,
            "relayed CONNECTs must not consume the acquisition throttle budget"
        );

        // One CONNECT this node initiated itself via acquire_new.
        let own = Transaction::new::<ConnectMsg>();
        tracker.add_transaction(peer1, own);
        tracker.register_acquisition(own);
        assert_eq!(tracker.active_acquisition_transaction_count(), 1);
    }

    /// A self-initiated CONNECT rebound across hops (acquire_new registers once,
    /// then the tx is forwarded to successive peers via `add_transaction`) is
    /// still a single in-flight acquisition.
    #[test]
    fn acquisition_count_unaffected_by_cross_peer_rebind() {
        let tracker = LiveTransactionTracker::new();
        let addr1: SocketAddr = "127.0.0.1:9001".parse().unwrap();
        let addr2: SocketAddr = "127.0.0.1:9002".parse().unwrap();
        let tx = Transaction::new::<ConnectMsg>();

        tracker.register_acquisition(tx);
        tracker.add_transaction(addr1, tx);
        tracker.add_transaction(addr2, tx); // rebind to a second hop

        assert_eq!(tracker.active_acquisition_transaction_count(), 1);
    }

    /// The acquisition gauge drains on transaction completion (and only then),
    /// so a completed acquisition frees its throttle slot and the set cannot
    /// leak and pin acquisition at the cap.
    #[test]
    fn acquisition_count_drains_on_completion() {
        let tracker = LiveTransactionTracker::new();
        let addr: SocketAddr = "127.0.0.1:9001".parse().unwrap();

        let first = Transaction::new::<ConnectMsg>();
        tracker.add_transaction(addr, first);
        tracker.register_acquisition(first);
        let second = Transaction::new::<ConnectMsg>();
        tracker.add_transaction(addr, second);
        tracker.register_acquisition(second);
        assert_eq!(tracker.active_acquisition_transaction_count(), 2);

        tracker.remove_finished_transaction(first);
        assert_eq!(tracker.active_acquisition_transaction_count(), 1);

        tracker.remove_finished_transaction(second);
        assert_eq!(tracker.active_acquisition_transaction_count(), 0);
    }

    /// Pruning a peer (a disconnect, NOT completion) must NOT drain the
    /// acquisition gauge: the orphaned acquisition is still in flight (its
    /// driver retries or fails and reaches `remove_finished_transaction`). This
    /// holds even for a tx cross-peer-rebound to a still-live peer, where a
    /// remove-on-prune would undercount and let the maintenance throttle exceed
    /// max_concurrent during churn (#4348 review). The gauge clears only on
    /// completion.
    #[test]
    fn acquisition_count_unaffected_by_prune() {
        let tracker = LiveTransactionTracker::new();
        let old_peer: SocketAddr = "127.0.0.1:9001".parse().unwrap();
        let new_peer: SocketAddr = "127.0.0.1:9002".parse().unwrap();
        let tx = Transaction::new::<ConnectMsg>();

        tracker.register_acquisition(tx);
        tracker.add_transaction(old_peer, tx);
        tracker.add_transaction(new_peer, tx); // rebind; old_peer entry now stale
        assert_eq!(tracker.active_acquisition_transaction_count(), 1);

        // old_peer disconnects — its stale entry is pruned, but the tx is still
        // in flight (live on new_peer), so the acquisition gauge must stay at 1.
        tracker.prune_transactions_from_peer(old_peer);
        assert_eq!(
            tracker.active_acquisition_transaction_count(),
            1,
            "prune must not drain an in-flight acquisition"
        );
        assert!(tracker.has_live_connection(new_peer));

        // Completion finally drains it.
        tracker.remove_finished_transaction(tx);
        assert_eq!(tracker.active_acquisition_transaction_count(), 0);
    }

    #[test]
    fn prune_transactions_from_peer_cleans_both_indices() {
        let tracker = LiveTransactionTracker::new();
        let addr1: SocketAddr = "127.0.0.1:8080".parse().unwrap();
        let addr2: SocketAddr = "127.0.0.1:8081".parse().unwrap();

        let tx1 = Transaction::new::<ConnectMsg>();
        let tx2 = Transaction::new::<GetMsg>();
        let tx3 = Transaction::new::<PutMsg>();

        // Add transactions for two peers
        tracker.add_transaction(addr1, tx1);
        tracker.add_transaction(addr1, tx2);
        tracker.add_transaction(addr2, tx3);

        assert_eq!(tracker.active_transaction_count(), 3);
        assert_eq!(tracker.peer_for_tx.len(), 3);

        // Prune peer1
        tracker.prune_transactions_from_peer(addr1);

        // peer1's transactions should be gone from both indices
        assert_eq!(tracker.active_transaction_count(), 1);
        assert_eq!(tracker.peer_for_tx.len(), 1);
        assert!(!tracker.peer_for_tx.contains_key(&tx1));
        assert!(!tracker.peer_for_tx.contains_key(&tx2));
        assert!(tracker.peer_for_tx.contains_key(&tx3));

        // peer2's transaction should still exist
        assert!(tracker.has_live_connection(addr2));
        assert!(!tracker.has_live_connection(addr1));
    }

    #[test]
    fn prune_transactions_from_peer_returns_transactions() {
        let tracker = LiveTransactionTracker::new();
        let addr1: SocketAddr = "127.0.0.1:8080".parse().unwrap();
        let addr2: SocketAddr = "127.0.0.1:8081".parse().unwrap();

        let tx1 = Transaction::new::<ConnectMsg>();
        let tx2 = Transaction::new::<GetMsg>();
        let tx3 = Transaction::new::<PutMsg>();

        // Add transactions for two peers
        tracker.add_transaction(addr1, tx1);
        tracker.add_transaction(addr1, tx2);
        tracker.add_transaction(addr2, tx3);

        // Prune peer1 and check returned transactions
        let pruned = tracker.prune_transactions_from_peer(addr1);
        assert_eq!(pruned.len(), 2);
        assert!(pruned.contains(&tx1));
        assert!(pruned.contains(&tx2));

        // Prune peer2 and check returned transaction
        let pruned = tracker.prune_transactions_from_peer(addr2);
        assert_eq!(pruned.len(), 1);
        assert!(pruned.contains(&tx3));

        // Prune nonexistent peer returns empty
        let pruned = tracker.prune_transactions_from_peer(addr1);
        assert!(pruned.is_empty());
    }

    /// Pins the load-bearing invariant for the `has_live_connection` filter
    /// that `Ring::connection_maintenance` applies to swap candidates
    /// (`evaluate_topology` in `crates/core/src/ring.rs`):
    /// once a `tx` has been
    /// registered against a peer, `has_live_connection(that_peer)` must
    /// remain `true` until the tx is explicitly cleared, even after the
    /// same `tx` is re-registered against another peer.
    ///
    /// Tightening this (`add_transaction` made rebind-safe in an earlier
    /// commit of #4164) caused `test_six_peer_contract_lifecycle` to
    /// diverge: topology, which then used the filter for removals too, saw a
    /// wider candidate-neighbor set and made a different RemoveConnections
    /// decision, breaking a CRDT broadcast chain. See the topology-coupling
    /// note in `LiveTransactionTracker::add_transaction`'s rustdoc.
    #[test]
    fn add_transaction_rebind_preserves_old_peer_has_live_connection() {
        let tracker = LiveTransactionTracker::new();
        let addr1: SocketAddr = "127.0.0.1:9001".parse().unwrap();
        let addr2: SocketAddr = "127.0.0.1:9002".parse().unwrap();
        let tx = Transaction::new::<GetMsg>();

        tracker.add_transaction(addr1, tx);
        tracker.add_transaction(addr2, tx);

        assert!(
            tracker.has_live_connection(addr1),
            "old peer must retain has_live_connection=true after rebind \
             (topology-coupling invariant for Ring::connection_maintenance)"
        );
        assert!(tracker.has_live_connection(addr2));
    }

    #[test]
    fn prune_old_peer_after_rebind_preserves_new_peer_reverse_index() {
        let tracker = LiveTransactionTracker::new();
        let addr1: SocketAddr = "127.0.0.1:9003".parse().unwrap();
        let addr2: SocketAddr = "127.0.0.1:9004".parse().unwrap();
        let rebound_tx = Transaction::new::<GetMsg>();
        let owned_tx = Transaction::new::<GetMsg>();

        tracker.add_transaction(addr1, rebound_tx);
        tracker.add_transaction(addr1, owned_tx);
        // Rebind rebound_tx to addr2 (e.g. retry on alternate route).
        tracker.add_transaction(addr2, rebound_tx);

        // Old peer disconnects while rebound_tx is still live on addr2:
        // only owned_tx is returned as orphaned; rebound_tx stays live on addr2.
        let pruned = tracker.prune_transactions_from_peer(addr1);
        assert_eq!(pruned, vec![owned_tx]);
        assert!(!tracker.has_live_connection(addr1));
        assert!(tracker.has_live_connection(addr2));

        // Now rebound_tx finishes: addr2's reverse index must still exist so tx is
        // removed from tx_per_peer[addr2] rather than leaking until addr2 drops.
        tracker.remove_finished_transaction(rebound_tx);
        assert!(
            !tracker.has_live_connection(addr2),
            "rebound peer must be cleaned up when tx finishes after old peer pruned"
        );
        assert_eq!(tracker.active_transaction_count(), 0);
    }

    #[test]
    fn tx_start_times_first_sighting_wins_and_survives_remove_finished() {
        let tracker = LiveTransactionTracker::new();
        let addr: SocketAddr = "127.0.0.1:9010".parse().unwrap();
        let tx = Transaction::new::<GetMsg>();
        let t0 = Instant::now();

        tracker.add_transaction(addr, tx);
        tracker.record_tx_start(tx, t0);
        // Re-recording later (e.g. on retry or forward) must keep t0.
        tracker.record_tx_start(tx, t0 + Duration::from_millis(40));
        assert_eq!(
            tracker.tx_elapsed(tx, t0 + Duration::from_millis(100)),
            Some(Duration::from_millis(100))
        );

        // Clearing the live-tx slot must NOT erase the start timestamp so
        // post-release terminal telemetry still sees the real duration.
        tracker.remove_finished_transaction(tx);
        assert_eq!(
            tracker.tx_elapsed(tx, t0 + Duration::from_millis(125)),
            Some(Duration::from_millis(125))
        );
    }

    /// A pinned start survives capacity rotation and the age bound, keeps the
    /// first sighting, nests (the last pin releases), and ignores NULL.
    #[test]
    fn pinned_tx_start_survives_rotation_and_releases_with_the_last_pin() {
        let retention = Duration::from_secs(60);
        let mut table = TxStartTimes::new(retention, 2);
        let t0 = Instant::now();
        let long = Transaction::new::<GetMsg>();

        // First sighting before the pin wins over the pin's `now`.
        table.record_start(long, t0);
        table.pin(long, t0 + Duration::from_secs(5));
        table.pin(long, t0 + Duration::from_secs(6));

        // Fill and rotate the generations several times over, then go well
        // past twice the retention.
        for i in 0..10u64 {
            table.record_start(Transaction::new::<GetMsg>(), t0 + Duration::from_secs(i));
        }
        let late = t0 + Duration::from_secs(1_000);
        table.record_start(Transaction::new::<GetMsg>(), late);
        assert_eq!(table.elapsed(long, late), Some(Duration::from_secs(1_000)));

        // One of two pins released: still held.
        table.unpin(long);
        assert_eq!(table.elapsed(long, late), Some(Duration::from_secs(1_000)));
        // The last pin released: ordinary retention again, long gone.
        table.unpin(long);
        assert_eq!(table.elapsed(long, late), None);
        assert!(table.pinned.is_empty());
        // An unmatched unpin is a no-op.
        table.unpin(long);

        table.pin(*Transaction::NULL, t0);
        assert!(table.pinned.is_empty(), "NULL is never pinned");
    }

    #[test]
    fn tx_start_pin_releases_on_drop() {
        let tracker = LiveTransactionTracker::new();
        let tx = Transaction::new::<GetMsg>();
        let t0 = Instant::now();
        {
            let _pin = tracker.pin_tx_start(tx, t0);
            assert_eq!(tracker.pinned_tx_starts_len(), 1);
        }
        assert_eq!(tracker.pinned_tx_starts_len(), 0);
        // The ordinary entry recorded by the pin is still there.
        assert_eq!(
            tracker.tx_elapsed(tx, t0 + Duration::from_millis(10)),
            Some(Duration::from_millis(10))
        );
    }

    #[test]
    fn tx_start_times_ignores_null_and_miss_never_inserts() {
        let tracker = LiveTransactionTracker::new();
        let t0 = Instant::now();
        let unseen = Transaction::new::<PutMsg>();

        tracker.record_tx_start(*Transaction::NULL, t0);
        assert_eq!(tracker.tx_elapsed(*Transaction::NULL, t0), None);
        assert_eq!(tracker.tx_elapsed(unseen, t0), None);
        assert_eq!(
            tracker.tx_start_times_len(),
            0,
            "unseen lookups and NULL txs must not insert into tx_start_times"
        );
    }

    #[test]
    fn tx_start_times_two_generation_time_and_capacity_rotation() {
        let retention = Duration::from_secs(60);
        let mut table = TxStartTimes::new(retention, 2);
        let t0 = Instant::now();
        let tx1 = Transaction::new::<GetMsg>();
        let tx2 = Transaction::new::<GetMsg>();
        let tx3 = Transaction::new::<GetMsg>();
        let tx4 = Transaction::new::<GetMsg>();

        table.record_start(tx1, t0);
        table.record_start(tx2, t0 + Duration::from_secs(1));
        // Current is at capacity (2); inserting tx3 rotates tx1,tx2 into previous.
        table.record_start(tx3, t0 + Duration::from_secs(2));
        table.record_start(tx4, t0 + Duration::from_secs(3));
        assert_eq!(table.len(), 4);

        // Re-recording an existing entry in previous while current is full must
        // NOT evict previous or overwrite tx1's start time.
        table.record_start(tx1, t0 + Duration::from_secs(5));
        assert_eq!(table.len(), 4);
        assert_eq!(
            table.elapsed(tx1, t0 + Duration::from_secs(10)),
            Some(Duration::from_secs(10))
        );

        // Missing lookup must NOT insert or evict previous.
        let tx_miss = Transaction::new::<GetMsg>();
        assert_eq!(table.elapsed(tx_miss, t0 + Duration::from_secs(10)), None);
        assert_eq!(table.len(), 4);

        // After 1 retention period past last rotation (tx3 rotated at t0 + 2s,
        // so boundary is t0 + 62s), previous (tx1, tx2) expires while current
        // (tx3, tx4) remains readable.
        assert_eq!(table.elapsed(tx1, t0 + Duration::from_secs(62)), None);
        assert_eq!(
            table.elapsed(tx3, t0 + Duration::from_secs(62)),
            Some(Duration::from_secs(60))
        );

        // After 2 retention periods past last rotation, everything expires.
        assert_eq!(table.elapsed(tx3, t0 + Duration::from_secs(122)), None);

        // Second capacity rotation evicts previous cleanly.
        let mut cap_table = TxStartTimes::new(retention, 2);
        let c1 = Transaction::new::<GetMsg>();
        let c2 = Transaction::new::<GetMsg>();
        let c3 = Transaction::new::<GetMsg>();
        let c4 = Transaction::new::<GetMsg>();
        let c5 = Transaction::new::<GetMsg>();
        cap_table.record_start(c1, t0);
        cap_table.record_start(c2, t0);
        cap_table.record_start(c3, t0);
        cap_table.record_start(c4, t0);
        cap_table.record_start(c5, t0);
        assert_eq!(cap_table.elapsed(c1, t0), None);
        assert_eq!(cap_table.elapsed(c3, t0), Some(Duration::ZERO));
        assert_eq!(cap_table.elapsed(c5, t0), Some(Duration::ZERO));
    }

    #[test]
    fn tx_start_times_write_path_expiry_resurrection_bound_and_edge_cases() {
        let retention = Duration::from_secs(60);
        let t0 = Instant::now();

        // Zero-capacity table stays empty.
        let mut zero = TxStartTimes::new(retention, 0);
        let tz = Transaction::new::<GetMsg>();
        zero.record_start(tz, t0);
        assert_eq!(zero.len(), 0);
        assert_eq!(zero.elapsed(tz, t0), None);

        // Write-path single-retention rotation + 2*retention resurrection cap.
        let mut table = TxStartTimes::new(retention, 4);
        let tx1 = Transaction::new::<GetMsg>();
        let tx2 = Transaction::new::<GetMsg>();
        table.record_start(tx1, t0);
        // Write at 2*retention - 1s rotates tx1 into previous; tx1 is still
        // valid at 119s but strictly expires at 120s (never surviving to 179s).
        table.record_start(tx2, t0 + Duration::from_secs(119));
        assert_eq!(
            table.elapsed(tx1, t0 + Duration::from_secs(119)),
            Some(Duration::from_secs(119))
        );
        assert_eq!(table.elapsed(tx1, t0 + Duration::from_secs(120)), None);
        assert_eq!(
            table.elapsed(tx2, t0 + Duration::from_secs(120)),
            Some(Duration::from_secs(1))
        );

        // Write-path >= 2*retention expiry drops both generations and frees them.
        let tx3 = Transaction::new::<GetMsg>();
        table.record_start(tx3, t0 + Duration::from_secs(240));
        assert_eq!(table.len(), 1);
        assert_eq!(table.elapsed(tx2, t0 + Duration::from_secs(240)), None);
        assert_eq!(
            table.elapsed(tx3, t0 + Duration::from_secs(240)),
            Some(Duration::ZERO)
        );

        // Reading with `now < start` saturates to 0 rather than underflowing.
        let mut backward = TxStartTimes::new(retention, 4);
        let tb = Transaction::new::<GetMsg>();
        backward.record_start(tb, t0 + Duration::from_secs(10));
        assert_eq!(backward.elapsed(tb, t0), Some(Duration::ZERO));
    }

    #[test]
    fn has_active_transaction_for_respects_predicate() {
        let tracker = LiveTransactionTracker::new();
        let peer: SocketAddr = "127.0.0.1:41001".parse().unwrap();
        let stale_tx = Transaction::new::<GetMsg>();
        let live_tx = Transaction::new::<GetMsg>();

        assert!(!tracker.has_active_transaction_for(peer, |_| true));

        tracker.add_transaction(peer, stale_tx);
        assert!(!tracker.has_active_transaction_for(peer, |tx| *tx == live_tx));
        assert!(tracker.has_active_transaction_for(peer, |tx| *tx == stale_tx));

        tracker.add_transaction(peer, live_tx);
        assert!(tracker.has_active_transaction_for(peer, |tx| *tx == live_tx));

        tracker.remove_finished_transaction(live_tx);
        assert!(!tracker.has_active_transaction_for(peer, |tx| *tx == live_tx));
    }
}
