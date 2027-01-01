//! One contract's neighbour interest records, with each distinct neighbour
//! summary stored once (#5786).
//!
//! Neighbours that are in sync report byte-identical summaries for the same
//! contract (River rooms are the main case: ~33 KB per room, the same bytes
//! from every in-sync member). Storing one copy per neighbour made the bytes
//! held for a contract grow with its neighbour count instead of with the number
//! of distinct versions in play, which #5779's counted hosting budget would
//! have charged against the node (#5647).
//!
//! [`ContractPeers`] owns both the records and an intern table mapping summary
//! bytes to one shared allocation plus the number of records holding it. The
//! summary field of [`PeerInterest`] is private to this module, so every write
//! to it goes through a [`ContractPeers`] method that keeps the holder counts
//! exact: a table entry exists exactly while at least one record holds those
//! bytes. The table lives inside the same `interested_peers` value as the
//! records, so it is updated under the contract's existing shard guard and adds
//! no cross-map lock ordering; when the contract's value is removed, its table
//! goes with it.
//!
//! Reads are unchanged: [`ContractPeers`] dereferences to the record map, and
//! [`PeerInterest::summary`] returns the shared bytes.

use std::borrow::Borrow;
use std::collections::hash_map::Entry;
use std::collections::{BTreeSet, HashMap};
use std::hash::{Hash, Hasher};
use std::ops::Deref;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use freenet_stdlib::prelude::{ContractKey, StateSummary};
use parking_lot::Mutex;
use tokio::time::Instant;

use super::{
    INTEREST_TTL, NeverPopulatedOrigin, PeerKey, SummaryMissingReason, summary_cap_for_len,
};

/// Tracking information for a peer's interest in a specific contract.
#[derive(Clone)]
pub struct PeerInterest {
    /// The peer's current state summary. `None` if interested but has no state
    /// yet. Shared with every other record of the same contract holding the
    /// same bytes, and private so that only [`ContractPeers`] can change it.
    summary: Option<Arc<StateSummary<'static>>>,

    /// Why [`Self::summary`] is absent. Stale (and unread) whenever `summary`
    /// is `Some` — always read it via [`Self::summary_missing_reason`], which
    /// returns `None` in that case rather than a misleading last-clear cause.
    summary_absence: SummaryMissingReason,

    /// Diagnostic-only provenance for the current NeverPopulated epoch.
    pub(super) never_populated_origin: NeverPopulatedOrigin,

    /// Start time and send-attempt count for that epoch.
    pub(super) never_populated_since: Instant,
    pub(super) never_populated_send_starts: u32,

    /// What [`Self::summary`] currently adds to this peer's totals in the
    /// node-wide [`SummaryLedger`]. Written only by [`ContractPeers`].
    holding: Holding,

    /// Whether [`Self::summary`] has been this node's own summary while it was
    /// stored: we delivered it, the peer was in sync, or we caught up with it.
    /// After our summary moves on it is an old version of ours, so it does not
    /// use up the peer's share.
    was_ours: bool,

    /// When this interest entry was last refreshed.
    /// Used for TTL-based expiration.
    pub last_refreshed: Instant,

    /// Whether this peer is our upstream in the subscription tree.
    /// Internal routing hint, not exposed to protocol.
    pub is_upstream: bool,
}

impl std::fmt::Debug for PeerInterest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            summary,
            summary_absence,
            never_populated_origin,
            never_populated_since,
            never_populated_send_starts,
            holding,
            was_ours,
            last_refreshed,
            is_upstream,
        } = self;
        f.debug_struct("PeerInterest")
            .field(
                "summary",
                &crate::util::bounded_debug::OptBytesPreview(
                    summary.as_deref().map(|s| s.as_ref()),
                ),
            )
            .field("summary_absence", summary_absence)
            .field("never_populated_origin", never_populated_origin)
            .field("never_populated_since", never_populated_since)
            .field("never_populated_send_starts", never_populated_send_starts)
            .field("holding", holding)
            .field("was_ours", was_ours)
            .field("last_refreshed", last_refreshed)
            .field("is_upstream", is_upstream)
            .finish()
    }
}

impl PeerInterest {
    /// A `None` summary here is [`SummaryMissingReason::NeverPopulated`] by
    /// construction — this is the only constructor, so an entry cannot come
    /// into existence summaryless without carrying that tag.
    fn new(summary: Option<Arc<StateSummary<'static>>>, is_upstream: bool, now: Instant) -> Self {
        Self {
            summary,
            summary_absence: SummaryMissingReason::NeverPopulated,
            never_populated_origin: NeverPopulatedOrigin::New { recreated: false },
            never_populated_since: now,
            never_populated_send_starts: 0,
            holding: Holding::default(),
            was_ours: false,
            last_refreshed: now,
            is_upstream,
        }
    }

    /// The peer's cached summary, if any.
    pub fn summary(&self) -> Option<&StateSummary<'static>> {
        self.summary.as_deref()
    }

    /// Refresh the TTL timestamp with the given current time.
    pub fn refresh(&mut self, now: Instant) {
        self.last_refreshed = now;
    }

    /// Check if this interest has expired relative to the given current time.
    pub fn is_expired_at(&self, now: Instant) -> bool {
        now.saturating_duration_since(self.last_refreshed) > INTEREST_TTL
    }

    /// Why this peer has no cached summary, or `None` when one IS cached.
    pub fn summary_missing_reason(&self) -> Option<SummaryMissingReason> {
        self.summary.is_none().then_some(self.summary_absence)
    }

    /// Record why the summary is absent. The caller has already taken the
    /// summary out through [`ContractPeers`].
    ///
    /// Taking `reason` by value (rather than accepting an `Option` summary) is
    /// deliberate: it makes an untagged clear unrepresentable, so a future
    /// clear site cannot silently land in the `NeverPopulated` bucket and
    /// mis-aim the next fix.
    fn mark_cleared(&mut self, reason: SummaryMissingReason, now: Instant) {
        debug_assert!(self.summary.is_none());
        self.summary_absence = reason;
        self.was_ours = false;
        if reason == SummaryMissingReason::NeverPopulated {
            self.never_populated_origin = NeverPopulatedOrigin::New { recreated: false };
            self.never_populated_since = now;
            self.never_populated_send_starts = 0;
        }
        self.refresh(now);
    }
}

/// Intern-table key: hashes and compares by the summary BYTES, so a lookup can
/// use a borrowed `&[u8]` without allocating.
struct InternedBytes(Arc<StateSummary<'static>>);

impl std::fmt::Debug for InternedBytes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self(inner) = self;
        f.debug_tuple("InternedBytes")
            .field(&crate::util::bounded_debug::BytesPreview(inner.as_ref()))
            .finish()
    }
}

impl Borrow<[u8]> for InternedBytes {
    fn borrow(&self) -> &[u8] {
        self.0.as_ref()
    }
}

impl Hash for InternedBytes {
    fn hash<H: Hasher>(&self, state: &mut H) {
        // Must match `<[u8] as Hash>` for the `Borrow<[u8]>` lookups.
        <[u8] as Hash>::hash(self.0.as_ref(), state);
    }
}

impl PartialEq for InternedBytes {
    fn eq(&self, other: &Self) -> bool {
        <[u8] as PartialEq>::eq(self.0.as_ref(), other.0.as_ref())
    }
}

impl Eq for InternedBytes {}

/// Node-wide totals of the neighbour summaries held, shared by every
/// contract's records and kept exact by them.
#[derive(Debug, Default)]
pub(super) struct SummaryLedger {
    /// Distinct summary bytes other than our own summaries (#5781).
    total: AtomicU64,
    /// What each peer holds, across all contracts. Peers holding nothing that
    /// counts have no entry, so this never outgrows the records.
    ///
    /// A leaf lock: it may be taken under an `interested_peers` shard guard,
    /// and nothing else is locked while it is held.
    by_peer: Mutex<HashMap<PeerKey, PeerHoldings>>,
}

/// What one record adds to its peer's [`PeerHoldings`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct Holding {
    /// Summary bytes charged against the peer's share: zero when the summary
    /// is, or once was, our own.
    charged: u64,
    /// Summary bytes that count toward the node-wide total: zero only when the
    /// summary is our own now. An old version of ours counts.
    counted: u64,
}

/// One peer's summaries across all contracts. Every holder of the same bytes
/// has them in full here, so a peer's totals depend only on what it holds,
/// never on what other peers hold or drop.
#[derive(Debug, Default)]
struct PeerHoldings {
    /// Sum of [`Holding::charged`]. The sweep's charge is wider (it splits
    /// shared bytes and includes old versions of ours), so it still trims what
    /// this leaves out.
    charged: u64,
    /// Sum of [`Holding::counted`].
    counted: u64,
    /// The records behind `counted`, shortest first.
    records: BTreeSet<RecordRank>,
}

/// Orders one peer's records by summary length, then contract id. A peer has
/// one record per contract, so no two of its records rank equal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct RecordRank {
    pub(super) len: u64,
    pub(super) contract: ContractKey,
}

impl Ord for RecordRank {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.len.cmp(&other.len).then_with(|| {
            let (a, b) = (self.contract.id(), other.contract.id());
            a.as_bytes().cmp(b.as_bytes())
        })
    }
}

impl PartialOrd for RecordRank {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// Bytes the ledger keeps for one record whose summary counts toward the
/// node-wide total.
pub(super) const LEDGER_RECORD_BYTES: u64 = std::mem::size_of::<RecordRank>() as u64;

/// Who may be asked to give up a summary so that another fits.
#[derive(Debug, Clone, Copy)]
pub(super) struct RoomRequest<'a> {
    /// The peer whose summary needs the room and the contract it is for. The
    /// peer's own records are left alone.
    pub(super) writer: &'a PeerKey,
    pub(super) contract: ContractKey,
    /// Only peers holding more counted bytes than this give anything up. It is
    /// what the writer would hold afterwards, so a peer can never displace one
    /// that holds no more than itself, and two peers can never keep displacing
    /// each other.
    pub(super) floor: u64,
    /// Bytes to free.
    pub(super) need: u64,
}

/// A stored summary that can be cleared to make room.
pub(super) struct RoomFound {
    pub(super) len: u64,
    /// Everyone who would lose a copy, in no particular order.
    pub(super) holders: Vec<PeerKey>,
}

impl SummaryLedger {
    pub(super) fn total(&self) -> u64 {
        self.total.load(Ordering::Relaxed)
    }

    /// Summary bytes charged to `peer` across all contracts.
    pub(super) fn peer_bytes(&self, peer: &PeerKey) -> u64 {
        self.by_peer.lock().get(peer).map_or(0, |held| held.charged)
    }

    /// Summary bytes `peer` holds across all contracts that count toward the
    /// node-wide total.
    pub(super) fn peer_counted_bytes(&self, peer: &PeerKey) -> u64 {
        self.by_peer.lock().get(peer).map_or(0, |held| held.counted)
    }

    /// Replace what one record adds to `peer`'s totals (`old`) with `new`.
    /// `contract` is `None` only for records built without a ledger.
    fn recharge(&self, contract: Option<ContractKey>, peer: &PeerKey, old: Holding, new: Holding) {
        if old == new {
            return;
        }
        let mut by_peer = self.by_peer.lock();
        if !by_peer.contains_key(peer) {
            by_peer.insert(peer.clone(), PeerHoldings::default());
        }
        let Some(held) = by_peer.get_mut(peer) else {
            return;
        };
        debug_assert!(
            held.charged >= old.charged && held.counted >= old.counted,
            "peer holds less than it is releasing"
        );
        held.charged = held
            .charged
            .saturating_sub(old.charged)
            .saturating_add(new.charged);
        held.counted = held
            .counted
            .saturating_sub(old.counted)
            .saturating_add(new.counted);
        if let Some(contract) = contract {
            let rank = |len| RecordRank { len, contract };
            if old.counted > 0 {
                held.records.remove(&rank(old.counted));
            }
            if new.counted > 0 {
                held.records.insert(rank(new.counted));
            }
        }
        if held.charged == 0 && held.counted == 0 {
            by_peer.remove(peer);
        }
    }

    /// The peers `room` may be taken from, with the counted bytes each holds, in
    /// peer-key order.
    pub(super) fn peers_over(&self, room: RoomRequest<'_>) -> Vec<(PeerKey, u64)> {
        let mut over: Vec<_> = self
            .by_peer
            .lock()
            .iter()
            .filter(|(peer, held)| held.counted > room.floor && *peer != room.writer)
            .map(|(peer, held)| (peer.clone(), held.counted))
            .collect();
        over.sort_by(|(a, _), (b, _)| a.0.as_bytes().cmp(b.0.as_bytes()));
        over
    }

    /// `peer`'s longest counted record, or the next one ranked under `below`.
    pub(super) fn next_record(
        &self,
        peer: &PeerKey,
        below: Option<RecordRank>,
    ) -> Option<RecordRank> {
        let by_peer = self.by_peer.lock();
        let records = &by_peer.get(peer)?.records;
        match below {
            Some(below) => records.range(..below).next_back(),
            None => records.last(),
        }
        .copied()
    }

    /// Every peer with a charge.
    #[cfg(test)]
    pub(super) fn by_peer(&self) -> HashMap<PeerKey, u64> {
        self.by_peer
            .lock()
            .iter()
            .filter(|(_, held)| held.charged > 0)
            .map(|(peer, held)| (peer.clone(), held.charged))
            .collect()
    }

    /// The records and lengths indexed for every peer, after checking that
    /// each peer's counted total is their sum.
    #[cfg(test)]
    pub(super) fn indexed_records(&self) -> std::collections::HashSet<(PeerKey, ContractKey, u64)> {
        let by_peer = self.by_peer.lock();
        let mut all = std::collections::HashSet::new();
        for (peer, held) in by_peer.iter() {
            assert_eq!(
                held.counted,
                held.records.iter().map(|rank| rank.len).sum::<u64>(),
                "a peer's counted total is not the sum of its records"
            );
            for rank in &held.records {
                all.insert((peer.clone(), rank.contract, rank.len));
            }
        }
        all
    }
}

/// One contract's neighbour records plus the table that stores each distinct
/// summary among them once. See the module docs.
#[derive(Debug, Default)]
pub(super) struct ContractPeers {
    /// The contract these records are for. `None` only for records built
    /// without a node-wide ledger.
    contract: Option<ContractKey>,
    peers: crate::util::DecisionHashMap<PeerKey, PeerInterest>,
    /// Distinct summary bytes held by `peers`, each with the number of records
    /// holding it. Never contains a zero count.
    summaries: HashMap<InternedBytes, Slot>,
    /// Length of this node's own summary of the contract, as last seen by a
    /// path that had it (#5647, #5781). Sizes [`Self::summary_cap`]. Lives
    /// here so it goes with the contract's records and needs no cleanup.
    own_len: Option<usize>,
    /// The allocation holding this node's own summary bytes, when a record
    /// holds them (a neighbour that is in sync with us). Such a summary costs
    /// nothing a neighbour caused: the per-peer share does not charge it, and
    /// the cap never drops it. A `Weak` keeps the allocation's address from
    /// being reused while it is compared, without keeping the bytes alive.
    own_shared: Weak<StateSummary<'static>>,
    /// Node-wide neighbour-summary totals, shared by every contract's records
    /// (#5781): this contract adds [`Self::counted`] to the node total and each
    /// record's `charged` to its peer's. Read by the write-time checks.
    ledger: Arc<SummaryLedger>,
    /// This contract's contribution to the node total: its distinct summary bytes
    /// other than the allocation holding our own summary. Kept exact by
    /// [`Self::resync_neighbour_bytes`] after every change, and subtracted
    /// when the records are dropped.
    counted: u64,
    /// Calls to `acquire` and `release`, so tests can tell the same-bytes
    /// early returns apart from an acquire/release pair that nets to zero.
    #[cfg(test)]
    table_ops: usize,
}

/// One distinct summary and the number of records holding it.
struct Slot {
    shared: Arc<StateSummary<'static>>,
    holders: usize,
}

impl std::fmt::Debug for Slot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self { shared, holders } = self;
        f.debug_struct("Slot")
            .field(
                "shared",
                &crate::util::bounded_debug::BytesPreview(shared.as_ref()),
            )
            .field("holders", holders)
            .finish()
    }
}

impl Deref for ContractPeers {
    type Target = crate::util::DecisionHashMap<PeerKey, PeerInterest>;

    fn deref(&self) -> &Self::Target {
        &self.peers
    }
}

impl Drop for ContractPeers {
    fn drop(&mut self) {
        self.ledger.total.fetch_sub(self.counted, Ordering::Relaxed);
        for (peer, record) in &self.peers {
            self.ledger
                .recharge(self.contract, peer, record.holding, Holding::default());
        }
    }
}

impl ContractPeers {
    /// Empty records for a contract, contributing to the node-wide
    /// neighbour-summary totals in `ledger` (#5781).
    pub(super) fn with_ledger(contract: ContractKey, ledger: Arc<SummaryLedger>) -> Self {
        let mut peers = Self::default();
        peers.contract = Some(contract);
        peers.ledger = ledger;
        peers
    }

    /// Bytes the ledger keeps for this contract's records.
    pub(super) fn ledger_bytes(&self) -> u64 {
        let counted = self.peers.values().filter(|r| r.holding.counted > 0);
        (counted.count() as u64).saturating_mul(LEDGER_RECORD_BYTES)
    }

    /// This contract's current contribution to the node-wide counter.
    pub(super) fn counted_bytes(&self) -> u64 {
        self.counted
    }

    /// Distinct summary bytes other than our own summary's allocation.
    pub(super) fn neighbour_bytes(&self) -> u64 {
        self.summaries
            .values()
            .filter(|slot| !self.is_own(&slot.shared))
            .map(|slot| slot.shared.as_ref().as_ref().len() as u64)
            .sum()
    }

    /// Bring this contract's contributions to the node-wide totals up to date
    /// after a change (#5781). O(records), comparing pointers and lengths only;
    /// the ledger is locked only for peers whose charge changed. It covers
    /// every record because marking or unmarking our own summary changes the
    /// charge of all its holders.
    fn resync_neighbour_bytes(&mut self) {
        let now = self.neighbour_bytes();
        if now >= self.counted {
            self.ledger
                .total
                .fetch_add(now - self.counted, Ordering::Relaxed);
        } else {
            self.ledger
                .total
                .fetch_sub(self.counted - now, Ordering::Relaxed);
        }
        self.counted = now;

        let own = Weak::as_ptr(&self.own_shared);
        for (peer, record) in &mut self.peers {
            let mut holding = Holding::default();
            if let Some(shared) = &record.summary
                && !std::ptr::eq(own, Arc::as_ptr(shared))
            {
                holding.counted = shared.as_ref().as_ref().len() as u64;
                if !record.was_ours {
                    holding.charged = holding.counted;
                }
            }
            self.ledger
                .recharge(self.contract, peer, record.holding, holding);
            record.holding = holding;
        }
    }

    /// Whether `peer`'s summary becoming `bytes` would raise what the peer is
    /// charged across all contracts to more than `share`.
    ///
    /// Only a write that raises the charge can be refused. A peer can be over
    /// its share through no write of its own, when the share shrinks; it can
    /// still refresh or shrink what it holds, and the sweep trims it.
    pub(super) fn exceeds_peer_share(&self, peer: &PeerKey, bytes: &[u8], share: u64) -> bool {
        let record = self.peers.get(peer);
        let current = record.map_or(0, |r| r.holding.charged);
        let new = bytes.len() as u64;
        if new <= current || Self::holds_same_bytes(record, bytes) || self.is_own_bytes(bytes) {
            return false;
        }
        self.ledger
            .peer_bytes(peer)
            .saturating_sub(current)
            .saturating_add(new)
            > share
    }

    /// Whether these exact bytes are already stored for this contract.
    /// Storing them again adds nothing, so neither the contract's cap nor the
    /// node-wide budget refuses them.
    pub(super) fn holds_bytes(&self, bytes: &[u8]) -> bool {
        self.summaries.contains_key(bytes)
    }

    /// The node-wide neighbour-summary bytes if `peer`'s summary became
    /// `bytes`, which are not already held here (#5781): the current count,
    /// plus the new bytes, minus `peer`'s current summary if only it holds it
    /// and it is not our own.
    pub(super) fn projected_node_neighbour_bytes(&self, peer: &PeerKey, bytes: &[u8]) -> u64 {
        let freed = self
            .peers
            .get(peer)
            .and_then(|r| r.summary.as_ref())
            .filter(|old| !self.is_own(old))
            .and_then(|old| {
                let old_bytes: &[u8] = old.as_ref().as_ref();
                self.summaries
                    .get(old_bytes)
                    .filter(|slot| slot.holders == 1)
                    .map(|_| old_bytes.len() as u64)
            })
            .unwrap_or(0);
        self.ledger
            .total()
            .saturating_sub(freed)
            .saturating_add(bytes.len() as u64)
    }

    /// Take one holder reference on `summary`'s bytes, returning the shared
    /// allocation. Identical bytes already held by another record are reused
    /// and `summary` is dropped.
    fn acquire(&mut self, summary: StateSummary<'static>) -> Arc<StateSummary<'static>> {
        #[cfg(test)]
        {
            self.table_ops += 1;
        }
        // One hash per acquire: the entry API needs an owned key, and moving
        // the summary into an `Arc` copies no bytes. On a hit the new `Arc`
        // (and the duplicate bytes it owns) is dropped.
        let candidate = Arc::new(summary);
        match self.summaries.entry(InternedBytes(Arc::clone(&candidate))) {
            Entry::Occupied(mut slot) => {
                slot.get_mut().holders += 1;
                Arc::clone(&slot.get().shared)
            }
            Entry::Vacant(vacant) => {
                vacant.insert(Slot {
                    shared: Arc::clone(&candidate),
                    holders: 1,
                });
                candidate
            }
        }
    }

    /// Drop one holder reference on `summary`'s bytes, removing the table entry
    /// when it was the last.
    ///
    /// This hashes the bytes again. Storing each record's hash to skip that
    /// would need a lookup by precomputed hash, which std's `HashMap` does not
    /// offer; the same-bytes early returns in [`Self::set_summary`] and
    /// [`Self::insert`] already keep the steady state (an in-sync neighbour
    /// resending identical bytes) from reaching here.
    fn release(&mut self, summary: &StateSummary<'static>) {
        #[cfg(test)]
        {
            self.table_ops += 1;
        }
        let bytes: &[u8] = summary.as_ref();
        match self.summaries.get_mut(bytes) {
            Some(slot) if slot.holders > 1 => slot.holders -= 1,
            Some(_) => {
                self.summaries.remove(bytes);
            }
            None => {
                // Unreachable while every summary write goes through this
                // type. Logged so an accounting bug is visible in release
                // builds, where the debug_assert is compiled out.
                tracing::warn!(
                    summary_len = bytes.len(),
                    "neighbour summary table: released a summary it does not hold"
                );
                debug_assert!(false, "released a summary the table does not hold");
            }
        }
    }

    /// Whether `record` already holds exactly `bytes`. Compares length first,
    /// so a changed summary of a different size costs no byte comparison.
    fn holds_same_bytes(record: Option<&PeerInterest>, bytes: &[u8]) -> bool {
        record
            .and_then(|r| r.summary.as_deref())
            .is_some_and(|held| {
                let held: &[u8] = held.as_ref();
                held.len() == bytes.len() && held == bytes
            })
    }

    /// Mutable access to a record's non-summary fields.
    pub(super) fn get_mut(&mut self, peer: &PeerKey) -> Option<&mut PeerInterest> {
        self.peers.get_mut(peer)
    }

    /// Insert a fresh record for `peer`, replacing any existing one (whose
    /// summary is released), and return it.
    pub(super) fn insert(
        &mut self,
        peer: PeerKey,
        summary: Option<StateSummary<'static>>,
        is_upstream: bool,
        now: Instant,
    ) -> &mut PeerInterest {
        // Re-registering with the bytes the record already holds keeps its
        // shared allocation and holder count as they are: no hashing, no
        // acquire/release.
        let reuse = summary
            .as_ref()
            .is_some_and(|s| Self::holds_same_bytes(self.peers.get(&peer), s.as_ref()));
        let shared = if reuse {
            self.peers.get(&peer).and_then(|p| p.summary.clone())
        } else {
            summary.map(|s| self.acquire(s))
        };
        let previous = self
            .peers
            .insert(peer.clone(), PeerInterest::new(shared, is_upstream, now));
        if !reuse && let Some(old) = previous.as_ref().and_then(|p| p.summary.as_deref()) {
            self.release(old);
        }
        // The new record takes over what the old one added, which the resync then
        // corrects.
        if let Some(previous) = &previous
            && let Some(record) = self.peers.get_mut(&peer)
        {
            record.holding = previous.holding;
            record.was_ours = reuse && previous.was_ours;
        }
        self.mark_holders_of_own();
        self.resync_neighbour_bytes();
        self.peers
            .get_mut(&peer)
            .expect("record was inserted under this &mut borrow")
    }

    /// Remove `peer`'s record and release its summary. The returned record
    /// still carries its summary so callers can read why it was missing.
    pub(super) fn remove(&mut self, peer: &PeerKey) -> Option<PeerInterest> {
        let mut removed = self.peers.remove(peer)?;
        self.ledger
            .recharge(self.contract, peer, removed.holding, Holding::default());
        removed.holding = Holding::default();
        if let Some(summary) = removed.summary.as_deref() {
            self.release(summary);
        }
        self.resync_neighbour_bytes();
        Some(removed)
    }

    /// Cache `summary` for an existing record and refresh its TTL. Returns
    /// whether the record existed and whether it already held a summary.
    pub(super) fn set_summary(
        &mut self,
        peer: &PeerKey,
        summary: StateSummary<'static>,
        now: Instant,
    ) -> Option<bool> {
        let record = self.peers.get_mut(peer)?;
        // Steady state: an in-sync neighbour resends the bytes we hold. Only
        // the TTL changes; the table and the stored `Arc` are left alone.
        if Self::holds_same_bytes(Some(&*record), summary.as_ref()) {
            record.refresh(now);
            return Some(true);
        }
        // Acquire before releasing, so replacing a summary with identical
        // bytes never drops the table entry in between.
        let shared = self.acquire(summary);
        let interest = self
            .peers
            .get_mut(peer)
            .expect("presence checked above under the same &mut borrow");
        let previous = interest.summary.replace(shared);
        interest.was_ours = std::ptr::eq(
            Weak::as_ptr(&self.own_shared),
            interest
                .summary
                .as_ref()
                .map_or(std::ptr::null(), Arc::as_ptr),
        );
        interest.refresh(now);
        let had_summary = previous.is_some();
        if let Some(old) = previous.as_deref() {
            self.release(old);
        }
        self.resync_neighbour_bytes();
        Some(had_summary)
    }

    /// Drop an existing record's cached summary, recording why, and refresh its
    /// TTL. Returns whether the record existed.
    pub(super) fn clear_summary(
        &mut self,
        peer: &PeerKey,
        reason: SummaryMissingReason,
        now: Instant,
    ) -> bool {
        let Some(interest) = self.peers.get_mut(peer) else {
            return false;
        };
        let previous = interest.summary.take();
        interest.mark_cleared(reason, now);
        if let Some(old) = previous.as_deref() {
            self.release(old);
        }
        self.resync_neighbour_bytes();
        true
    }

    /// Every record holding a summary other than this node's own, with the
    /// bytes charged to that peer for it and the allocation address (#5781):
    /// the summary's length divided by the number of records holding it,
    /// rounded up. A summary only one peer sent is charged to it in full;
    /// identical bytes from several peers split the charge, so peers sending
    /// the same bytes together still use up their shares.
    ///
    /// Identical bytes always share one allocation (the table's invariant,
    /// checked by [`Self::assert_consistent`]), so holders are counted by
    /// allocation without hashing bytes.
    pub(super) fn charged_summaries(&self) -> Vec<(PeerKey, u64, Weak<StateSummary<'static>>)> {
        let mut holders: HashMap<*const StateSummary<'static>, u64> = HashMap::new();
        for record in self.peers.values() {
            if let Some(shared) = &record.summary {
                *holders.entry(Arc::as_ptr(shared)).or_default() += 1;
            }
        }
        self.peers
            .iter()
            .filter_map(|(peer, record)| {
                let shared = record.summary.as_ref()?;
                if self.is_own(shared) {
                    return None;
                }
                let ptr = Arc::as_ptr(shared);
                let len = shared.as_ref().as_ref().len() as u64;
                let count = holders.get(&ptr).copied().unwrap_or(1).max(1);
                Some((peer.clone(), len.div_ceil(count), Arc::downgrade(shared)))
            })
            .collect()
    }

    /// The distinct summaries counted toward the node-wide budget (every one
    /// but our own allocation), for the node-wide trim (#5781).
    pub(super) fn counted_summaries(&self) -> Vec<Arc<StateSummary<'static>>> {
        self.summaries
            .values()
            .filter(|slot| !self.is_own(&slot.shared))
            .map(|slot| Arc::clone(&slot.shared))
            .collect()
    }

    /// Clear every record holding exactly `victim` (by allocation), in
    /// peer-key order, keeping the records (#5781). Returns the records
    /// cleared.
    pub(super) fn clear_allocation(
        &mut self,
        victim: &Arc<StateSummary<'static>>,
        now: Instant,
    ) -> u64 {
        // Never our own summary, even if it became ours after collection.
        if self.is_own(victim) {
            return 0;
        }
        let holders = self.holders_of(victim);
        self.clear_summaries(&holders, now)
    }

    /// The peers whose records hold exactly `summary` (by allocation), in
    /// peer-key order.
    fn holders_of(&self, summary: &Arc<StateSummary<'static>>) -> Vec<PeerKey> {
        let mut holders: Vec<PeerKey> = self
            .peers
            .iter()
            .filter(|(_, r)| r.summary.as_ref().is_some_and(|s| Arc::ptr_eq(s, summary)))
            .map(|(peer, _)| peer.clone())
            .collect();
        holders.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
        holders
    }

    /// Clear the summaries of `peers` as over a size bound, keeping the
    /// records, and bring the totals up to date once at the end. Returns the
    /// records cleared.
    fn clear_summaries(&mut self, peers: &[PeerKey], now: Instant) -> u64 {
        let mut cleared = 0;
        for peer in peers {
            let Some(record) = self.peers.get_mut(peer) else {
                continue;
            };
            let previous = record.summary.take();
            record.mark_cleared(SummaryMissingReason::ClearedOverSizeBound, now);
            if let Some(old) = previous.as_deref() {
                self.release(old);
            }
            cleared += 1;
        }
        self.resync_neighbour_bytes();
        cleared
    }

    /// Address of the allocation holding `peer`'s summary, to recognise copies
    /// of the same bytes. Compared, never dereferenced.
    pub(super) fn summary_address(&self, peer: &PeerKey) -> Option<usize> {
        let summary = self.peers.get(peer)?.summary.as_ref()?;
        Some(Arc::as_ptr(summary) as usize)
    }

    /// Whether clearing `peer`'s summary here helps `room`, and what it frees.
    /// Bytes are only freed when every copy goes, so this is `None` when any
    /// copy has to stay: it is our own summary, a holder would not be over
    /// `room.floor`, or the writer holds a copy that its write does not replace.
    ///
    /// `losing` is what each peer is already set to lose to the same request.
    pub(super) fn room_in(
        &self,
        peer: &PeerKey,
        room: RoomRequest<'_>,
        losing: &HashMap<PeerKey, u64>,
    ) -> Option<RoomFound> {
        let summary = self.peers.get(peer)?.summary.as_ref()?;
        if self.is_own(summary) {
            return None;
        }
        // The write waiting for room replaces the writer's copy in its contract.
        let replaced =
            |holder: &PeerKey| holder == room.writer && self.contract == Some(room.contract);
        let mut holders = Vec::new();
        // Locked once for all holders: there can be hundreds.
        let by_peer = self.ledger.by_peer.lock();
        for (holder, record) in &self.peers {
            let has_copy = record
                .summary
                .as_ref()
                .is_some_and(|s| Arc::ptr_eq(s, summary));
            if !has_copy || replaced(holder) {
                continue;
            }
            let left = by_peer
                .get(holder)
                .map_or(0, |held| held.counted)
                .saturating_sub(losing.get(holder).copied().unwrap_or(0));
            if left <= room.floor || holder == room.writer {
                return None;
            }
            holders.push(holder.clone());
        }
        drop(by_peer);
        Some(RoomFound {
            len: summary.as_ref().as_ref().len() as u64,
            holders,
        })
    }

    /// Clear `peer`'s summary and every other copy of the same bytes if
    /// [`Self::room_in`] still allows it. Returns the records cleared and the
    /// bytes freed.
    pub(super) fn clear_for_room(
        &mut self,
        peer: &PeerKey,
        room: RoomRequest<'_>,
        now: Instant,
    ) -> (u64, u64) {
        match self.room_in(peer, room, &HashMap::new()) {
            Some(found) => (self.clear_summaries(&found.holders, now), found.len),
            None => (0, 0),
        }
    }

    /// Counted bytes `peer` would hold across all contracts if its summary
    /// here became `len` bytes.
    pub(super) fn projected_peer_counted_bytes(&self, peer: &PeerKey, len: usize) -> u64 {
        let current = self.peers.get(peer).map_or(0, |r| r.holding.counted);
        self.ledger
            .peer_counted_bytes(peer)
            .saturating_sub(current)
            .saturating_add(len as u64)
    }

    /// Whether `bytes` are this node's own summary as currently marked.
    pub(super) fn is_own_bytes(&self, bytes: &[u8]) -> bool {
        self.own_shared.upgrade().is_some_and(|marked| {
            let marked: &[u8] = marked.as_ref().as_ref();
            marked.len() == bytes.len() && marked == bytes
        })
    }

    /// Whether `shared` is the allocation holding this node's own summary.
    fn is_own(&self, shared: &Arc<StateSummary<'static>>) -> bool {
        std::ptr::eq(Weak::as_ptr(&self.own_shared), Arc::as_ptr(shared))
    }

    /// The length of this node's own summary of the contract, if known.
    pub(super) fn own_summary_len(&self) -> Option<usize> {
        self.own_len
    }

    /// Record this node's current own summary of the contract (#5781),
    /// computed fresh by the caller. If our bytes changed, the marked
    /// allocation is the one already holding the new bytes, if a neighbour sent
    /// them before we had them (a broadcast we have since applied), and none
    /// otherwise. The same bytes reported again keep it. Either way a neighbour
    /// that is in sync is not charged.
    pub(super) fn note_own_summary(&mut self, ours: &[u8]) {
        self.own_len = Some(ours.len());
        let unchanged = self.own_shared.upgrade().is_some_and(|marked| {
            let marked: &[u8] = marked.as_ref().as_ref();
            marked.len() == ours.len() && marked == ours
        });
        if !unchanged {
            self.own_shared = self
                .summaries
                .get(ours)
                .map_or_else(Weak::new, |slot| Arc::downgrade(&slot.shared));
            self.mark_holders_of_own();
            self.resync_neighbour_bytes();
        }
    }

    /// Record that `peer`'s stored summary is this node's own summary bytes
    /// (#5781). `authoritative` when the digests matched or the peer reported
    /// exactly the summary we just computed. A delivery is not: it can
    /// complete after our summary has moved on, so it marks our summary only
    /// when none is recorded yet ([`Self::delivery_marks_ours`]).
    pub(super) fn note_own_summary_held_by(&mut self, peer: &PeerKey, authoritative: bool) {
        let Some(shared) = self.peers.get(peer).and_then(|r| r.summary.clone()) else {
            return;
        };
        if let Some(record) = self.peers.get_mut(peer) {
            record.was_ours = true;
        }
        let len = shared.as_ref().as_ref().len();
        if !authoritative && !self.delivery_marks_ours() {
            self.resync_neighbour_bytes();
            return;
        }
        self.own_len = Some(len);
        self.own_shared = Arc::downgrade(&shared);
        self.mark_holders_of_own();
        self.resync_neighbour_bytes();
    }

    /// Mark every record holding our own summary as [`PeerInterest::was_ours`],
    /// however it got those bytes.
    fn mark_holders_of_own(&mut self) {
        let own = Weak::as_ptr(&self.own_shared);
        for record in self.peers.values_mut() {
            if record
                .summary
                .as_ref()
                .is_some_and(|shared| std::ptr::eq(own, Arc::as_ptr(shared)))
            {
                record.was_ours = true;
            }
        }
    }

    /// Whether a delivered summary (not authoritative) may be recorded as our
    /// own: only while no own summary is recorded yet.
    pub(super) fn delivery_marks_ours(&self) -> bool {
        self.own_len.is_none()
    }

    /// Most distinct summary bytes this contract may hold with `records`
    /// neighbours, as it applies to a summary of `len` bytes
    /// ([`summary_cap_for_len`]).
    pub(super) fn summary_cap(&self, len: usize, records: usize, node_budget: u64) -> u64 {
        summary_cap_for_len(self.own_len, len, records, node_budget)
    }

    /// Distinct summary bytes held if `peer`'s summary became `bytes`
    /// (#5781). Bytes already in the table add nothing; a summary only `peer`
    /// held is released by the replacement.
    pub(super) fn projected_summary_bytes(&self, peer: &PeerKey, bytes: &[u8]) -> u64 {
        let held = self.held_summary_bytes();
        if self.holds_bytes(bytes) {
            return held;
        }
        let freed = self
            .peers
            .get(peer)
            .and_then(|r| r.summary.as_deref())
            .and_then(|old| {
                let old_bytes: &[u8] = old.as_ref();
                self.summaries
                    .get(old_bytes)
                    .filter(|slot| slot.holders == 1)
                    .map(|_| old_bytes.len() as u64)
            })
            .unwrap_or(0);
        held.saturating_sub(freed)
            .saturating_add(bytes.len() as u64)
    }

    /// Drop the largest distinct summaries, other than this node's own, until
    /// the contract is within [`Self::summary_cap`] for each that is left
    /// (#5781). Every record holding a dropped summary keeps its record and
    /// loses the summary ([`SummaryMissingReason::ClearedOverSizeBound`]).
    /// Returns the records cleared and the distinct bytes freed.
    pub(super) fn trim_to_cap(&mut self, node_budget: u64, now: Instant) -> (u64, u64) {
        let records = self.peers.len();
        let mut held = self.held_summary_bytes();
        // The cap is lowest for the longest summary.
        if held <= self.summary_cap(usize::MAX, records, node_budget) {
            return (0, 0);
        }
        let mut distinct: Vec<Arc<StateSummary<'static>>> = self
            .summaries
            .values()
            .filter(|slot| !self.is_own(&slot.shared))
            .map(|slot| Arc::clone(&slot.shared))
            .collect();
        // Largest first, then by the bytes themselves, so the order is the
        // same on every node and every run.
        distinct.sort_by(|a, b| {
            let (a, b): (&[u8], &[u8]) = (a.as_ref().as_ref(), b.as_ref().as_ref());
            b.len().cmp(&a.len()).then_with(|| a.cmp(b))
        });
        let mut records_cleared = 0;
        let mut bytes_freed = 0u64;
        for victim in distinct {
            let len = victim.as_ref().as_ref().len();
            if held <= self.summary_cap(len, records, node_budget) {
                continue;
            }
            let len = len as u64;
            records_cleared += self.clear_allocation(&victim, now);
            held = held.saturating_sub(len);
            bytes_freed = bytes_freed.saturating_add(len);
        }
        (records_cleared, bytes_freed)
    }

    /// The records whose summary counts toward the node-wide total, with its
    /// length.
    #[cfg(test)]
    pub(super) fn counted_records(&self) -> impl Iterator<Item = (PeerKey, u64)> + '_ {
        self.peers.iter().filter_map(|(peer, record)| {
            let shared = record.summary.as_ref().filter(|s| !self.is_own(s))?;
            let len = shared.as_ref().as_ref().len() as u64;
            (len > 0).then(|| (peer.clone(), len))
        })
    }

    /// Number of distinct summaries stored for this contract.
    #[cfg(test)]
    pub(super) fn distinct_summaries(&self) -> usize {
        self.summaries.len()
    }

    /// Bytes of summary data stored for this contract, counting each distinct
    /// summary once. See [`super::InterestManager::distinct_summary_bytes_for`].
    pub(super) fn held_summary_bytes(&self) -> u64 {
        self.summaries
            .values()
            .map(|slot| slot.shared.as_ref().as_ref().len() as u64)
            .sum()
    }

    /// Each record's peer and the bytes charged to it for this contract.
    #[cfg(test)]
    pub(super) fn charges(&self) -> impl Iterator<Item = (&PeerKey, u64)> {
        self.peers.iter().map(|(peer, r)| (peer, r.holding.charged))
    }

    /// Panics unless the intern table matches the records exactly: every
    /// record's summary is the table's allocation for those bytes, and every
    /// table entry's count is the number of records holding it.
    #[cfg(test)]
    pub(super) fn assert_consistent(&self) {
        let mut expected: HashMap<&[u8], usize> = HashMap::new();
        for interest in self.peers.values() {
            if let Some(summary) = interest.summary.as_ref() {
                let slot = self
                    .summaries
                    .get(summary.as_ref().as_ref())
                    .expect("a held summary is missing from the intern table");
                assert!(
                    Arc::ptr_eq(&slot.shared, summary),
                    "a record holds its own copy instead of the shared one"
                );
                *expected.entry(summary.as_ref().as_ref()).or_default() += 1;
            }
        }
        assert_eq!(
            expected.len(),
            self.summaries.len(),
            "intern table holds summaries no record holds"
        );
        for (bytes, holders) in expected {
            assert_eq!(
                self.summaries.get(bytes).map(|slot| slot.holders),
                Some(holders)
            );
        }
        for record in self.peers.values() {
            let counted = record
                .summary
                .as_ref()
                .filter(|shared| !self.is_own(shared))
                .map_or(0, |shared| shared.as_ref().as_ref().len() as u64);
            let charged = if record.was_ours { 0 } else { counted };
            assert_eq!(
                (record.holding.charged, record.holding.counted),
                (charged, counted),
                "a record's holding is out of date"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::TransportKeypair;

    fn peer() -> PeerKey {
        PeerKey(TransportKeypair::new().public().clone())
    }

    fn summary(bytes: &[u8]) -> StateSummary<'static> {
        StateSummary::from(bytes.to_vec())
    }

    fn shared(records: &ContractPeers, peer: &PeerKey) -> Arc<StateSummary<'static>> {
        Arc::clone(records.peers[peer].summary.as_ref().expect("summary held"))
    }

    #[test]
    fn identical_summaries_share_one_allocation() {
        let now = Instant::now();
        let mut records = ContractPeers::default();
        let (a, b, c) = (peer(), peer(), peer());
        records.insert(a.clone(), Some(summary(&[1; 64])), false, now);
        records.insert(b.clone(), None, false, now);
        assert_eq!(records.set_summary(&b, summary(&[1; 64]), now), Some(false));
        records.insert(c.clone(), Some(summary(&[2; 64])), false, now);

        assert!(Arc::ptr_eq(&shared(&records, &a), &shared(&records, &b)));
        assert!(!Arc::ptr_eq(&shared(&records, &a), &shared(&records, &c)));
        assert_eq!(records.distinct_summaries(), 2);
        assert_eq!(records.held_summary_bytes(), 128);
        records.assert_consistent();
    }

    #[test]
    fn replacing_a_summary_moves_its_holder_count() {
        let now = Instant::now();
        let mut records = ContractPeers::default();
        let (a, b) = (peer(), peer());
        records.insert(a.clone(), Some(summary(&[1])), false, now);
        records.insert(b.clone(), Some(summary(&[1])), false, now);

        // Same bytes: nothing changes, and the entry survives.
        assert_eq!(records.set_summary(&a, summary(&[1]), now), Some(true));
        assert_eq!(records.distinct_summaries(), 1);
        records.assert_consistent();

        // Different bytes: a second entry; the first still has one holder.
        assert_eq!(records.set_summary(&a, summary(&[2]), now), Some(true));
        assert_eq!(records.distinct_summaries(), 2);
        records.assert_consistent();

        // The last holder of [1] moves too: its entry goes.
        assert_eq!(records.set_summary(&b, summary(&[2]), now), Some(true));
        assert_eq!(records.distinct_summaries(), 1);
        assert!(Arc::ptr_eq(&shared(&records, &a), &shared(&records, &b)));
        records.assert_consistent();

        // Re-inserting a record over an existing one releases the old summary.
        records.insert(a.clone(), Some(summary(&[3])), false, now);
        records.insert(b.clone(), None, false, now);
        assert_eq!(records.distinct_summaries(), 1);
        records.assert_consistent();
    }

    #[test]
    fn resending_the_held_bytes_touches_neither_table_nor_arc() {
        let now = Instant::now();
        let later = now + std::time::Duration::from_secs(5);
        let mut records = ContractPeers::default();
        let (a, b) = (peer(), peer());
        records.insert(a.clone(), Some(summary(&[1; 32])), false, now);
        records.insert(b.clone(), Some(summary(&[1; 32])), false, now);
        let before = shared(&records, &a);
        let ops = records.table_ops;

        // set_summary with the bytes already held: TTL only.
        assert_eq!(
            records.set_summary(&a, summary(&[1; 32]), later),
            Some(true)
        );
        assert_eq!(records.table_ops, ops, "no acquire/release for same bytes");
        assert!(Arc::ptr_eq(&before, &shared(&records, &a)));
        assert_eq!(records.peers[&a].last_refreshed, later);

        // Re-inserting over a record with the same bytes keeps its allocation.
        records.insert(b.clone(), Some(summary(&[1; 32])), true, later);
        assert_eq!(records.table_ops, ops, "no acquire/release for same bytes");
        assert!(Arc::ptr_eq(&before, &shared(&records, &b)));
        assert!(
            records.peers[&b].is_upstream,
            "the record itself is replaced"
        );
        assert_eq!(records.distinct_summaries(), 1);
        records.assert_consistent();

        // Same length, different bytes: not taken as equal.
        assert_eq!(
            records.set_summary(&a, summary(&[2; 32]), later),
            Some(true)
        );
        assert_ne!(records.table_ops, ops);
        assert_eq!(records.distinct_summaries(), 2);
        records.assert_consistent();
    }

    #[test]
    fn clearing_and_removing_release_every_holder() {
        let now = Instant::now();
        let mut records = ContractPeers::default();
        let (a, b, c) = (peer(), peer(), peer());
        records.insert(a.clone(), Some(summary(&[1])), false, now);
        records.insert(b.clone(), Some(summary(&[1])), false, now);
        records.insert(c.clone(), Some(summary(&[2])), false, now);

        assert!(records.clear_summary(&a, SummaryMissingReason::ClearedByResync, now));
        assert_eq!(
            records.peers[&a].summary_missing_reason(),
            Some(SummaryMissingReason::ClearedByResync)
        );
        assert_eq!(records.distinct_summaries(), 2);
        records.assert_consistent();

        let removed = records.remove(&b).expect("record existed");
        assert_eq!(
            removed.summary().map(|s| s.as_ref().to_vec()),
            Some(vec![1])
        );
        assert_eq!(records.distinct_summaries(), 1);
        records.assert_consistent();

        records.remove(&c);
        records.remove(&a);
        assert!(records.is_empty());
        assert_eq!(records.distinct_summaries(), 0);

        // Operations on an absent record change nothing.
        assert_eq!(records.set_summary(&a, summary(&[9]), now), None);
        assert!(!records.clear_summary(&a, SummaryMissingReason::ClearedByResync, now));
        assert!(records.remove(&a).is_none());
        assert_eq!(records.distinct_summaries(), 0);
    }
}
