//! Ring entries with no transport ("ghosts") for [`P2pConnManager`] (#6666).
//!
//! A ghost is an established ring entry (`connections_by_location`) whose
//! exact address has no entry in [`P2pConnManager::connections`]. It cannot
//! carry traffic: a message routed to it goes into a lazy dial
//! (`RingPeerNoTransport`). Yet it holds a ring slot and counts toward
//! `max_connections`, and at the cap that lazy dial is refused, so a ghost
//! can outlive any amount of traffic to it. This is the reverse of the zombie
//! sweep (`zombie_sweep`), which collects a transport with no ring entry.
//!
//! Every ghost is removed by [`P2pConnManager::remove_ghost`] (periodic sweep
//! or failed UDP dial, through `Ring::prune_connection`) or
//! [`P2pConnManager::replace_ring_entry_at`] (arriving transport replacement,
//! through `Ring::prune_replaced_ghost` so the arriving transport's transient
//! slot, dashboard entry, and per-address wire byte totals are preserved),
//! running disconnect cleanup (inline orphaned-transaction wake, unready
//! broadcast, and peer-state cleanup). Two non-replacement callers:
//!
//! - the periodic sweep ([`P2pConnManager::sweep_ghost_ring_entries`]), on
//!   the event loop's stats tick: it removes an entry seen as a ghost with
//!   nothing blocking at two sweeps at least [`GHOST_CONFIRM_AFTER`] apart;
//! - a UDP dial to a ghost that failed (`OutboundFailed`), which removes it
//!   at once when nothing blocks it.
//!
//! A connection about to be promoted at an address the ring already holds
//! replaces that entry first ([`P2pConnManager::replace_ring_entry_at`], in
//! `handle_successful_connection` and `promote_existing_connection`, before the
//! cap check). The arriving transport is the only one at the address, so the
//! entry there has no transport of its own. Under another key it is a ghost
//! and goes through `Ring::prune_replaced_ghost` (cause
//! [`GhostCause::Replaced`]) before the cap check, which then runs unexempted;
//! its `became_unready` broadcast is deferred across promotion so a net-zero
//! replacement at `min_ready_connections` does not flap readiness, and the old
//! key's neighbour state is kept if that key is bound to an open transport
//! elsewhere awaiting promotion (`KeyBound`). Under the arriving key it is the
//! same peer coming back: the promotion is a net-zero relocation, as
//! `add_connection` treats it, so the cap check does not count it. The
//! outbound pre-flight check does not count an address whose ring entry has no
//! transport: a dial there can only be promoted through that replacement, so
//! it adds no slot.
//!
//! A failed dial no longer removes a ghost with the bare in-transit prune
//! (`ConnectionManager::prune_in_transit_connection`), which skipped all of
//! that cleanup: see [`P2pConnManager::release_failed_dial`].
//!
//! Both callers run on the event loop task, which owns `connections` and the
//! dial state and is the only task that adds ring entries. So nothing can
//! dial or promote between [`P2pConnManager::ghost_blocker`] and the prune.
//! Pending reservations are shared with other tasks and are re-read right
//! before each prune.

use super::*;
use std::collections::BTreeSet;

/// How long an entry must have been seen as an unblocked ghost, at two
/// sweeps, before the sweep removes it. The sweep runs on the stats tick,
/// which fires on the first event-loop iteration more than 30 s after the
/// last one, so 30 s is the minimum gap between two sweeps and the gap
/// between two sweeps already exceeds this.
///
/// It must exceed [`FALLBACK_OWED_FOR`]. Every dial or handshake that starts
/// between the two sweeps leaves something the second one sees: still in
/// flight, connected (a transport), failed natively (an owed fallback), or
/// failed over UDP (the ghost was then removed by that failure).
pub(super) const GHOST_CONFIRM_AFTER: Duration = Duration::from_secs(30);

/// How long after a failed native dial its UDP fallback is still owed. The
/// connect op starts that dial at `answered_at + NATIVE_FALLBACK_AFTER`, and
/// `answered_at` comes before the native dial ended, so its `ConnectPeer` is
/// issued within [`crate::transport::NATIVE_FALLBACK_AFTER`] of the failure;
/// the extra hole-punch deadline is slack for it to reach the event loop.
/// After that it is an in-flight dial, which blocks removal on its own.
pub(super) const FALLBACK_OWED_FOR: Duration = Duration::from_secs(
    crate::transport::NATIVE_FALLBACK_AFTER.as_secs()
        + crate::transport::connection_handler::NAT_TRAVERSAL_DEADLINE.as_secs(),
);

const _: () = assert!(GHOST_CONFIRM_AFTER.as_secs() >= FALLBACK_OWED_FOR.as_secs());

/// Most ghosts one sweep removes, so a burst cannot hold the event loop.
/// The rest stay confirmed and are removed by the next sweep.
pub(super) const MAX_GHOST_REMOVALS_PER_SWEEP: usize = 16;

/// The reason recorded on the `disconnect` event of a removed ghost.
pub(super) const GHOST_DISCONNECT_REASON: &str = "no_transport";

/// Why a ring entry may not be removed as a ghost now. Every one ends on its
/// own: a transport with that connection's close, a bound key when its
/// connection is promoted into the ring or closed (an unpromoted connection is
/// collected by the zombie sweep or the transient TTL), a dial with its
/// deadline, a reservation with `PENDING_RESERVATION_TTL`, an owed fallback
/// after [`FALLBACK_OWED_FOR`]. [`GhostBlocker::Preseeded`] is the exception:
/// it exists only in simulation runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum GhostBlocker {
    /// A transport is open at the entry's address: not a ghost.
    Transport,
    /// The entry's key is bound to a transport at another address that does
    /// not hold the key in the ring: a promotion of the same peer may be
    /// pending, and routed traffic reaches it by key (`handle_connect_peer`).
    /// A transport with no key yet does not count: nothing ties it to this
    /// entry.
    ///
    /// A key bound to a transport whose ring entry is under that same key does
    /// not block: the peer holds its slot there, and this entry is a stale
    /// copy (the peer moved address). Pruning that stale copy keeps the
    /// peer's state (`forget_peer_state_unless_in_ring`).
    ///
    /// The block lasts as long as the bound transport stays unpromoted: in
    /// the worst case the zombie sweep's cap, about an hour.
    KeyBound,
    /// A dial to the address is in flight (`has_in_flight_dial`).
    DialInFlight,
    /// A CONNECT holds a pending reservation for the address, so a dial or an
    /// expected inbound handshake is coming.
    Reservation,
    /// A native dial to the address failed within [`FALLBACK_OWED_FOR`]: its
    /// UDP fallback may not have been issued yet.
    FallbackOwed,
    /// A simulation preseeded the entry with no transport
    /// (`ConnectionManager::mark_preseeded`); its transport is made on first
    /// use. Compiled only into test and simulation builds.
    #[cfg(any(test, feature = "testing", feature = "simulation_tests"))]
    Preseeded,
}

/// Ghosts removed since the process started, by cause, plus same-key ghost
/// relocations. For the router snapshot (`ghost_removal_totals`).
static REMOVED_BY_SWEEP: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static REMOVED_AFTER_DIAL_FAILED: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
static REMOVED_ON_REPLACE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static SAME_KEY_RELOCATED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

#[cfg(any(test, feature = "testing"))]
thread_local! {
    static REMOVED_THIS_THREAD: std::cell::Cell<GhostRemovalTotals> = const {
        std::cell::Cell::new(GhostRemovalTotals {
            by_sweep: 0,
            after_dial_failed: 0,
            on_replace: 0,
            same_key_relocated: 0,
        })
    };
}

/// Test hook: ghosts removed (and same-key ghosts relocated) by event loops
/// running on the calling thread, by cause. A simulation's nodes run on the
/// thread that drives it, so this is not polluted by other simulations in the
/// same process, as the totals are.
#[cfg(any(test, feature = "testing"))]
pub fn ghost_ring_entries_removed_this_thread() -> GhostRemovalTotals {
    REMOVED_THIS_THREAD.with(|c| c.get())
}

/// Ghost removals by cause, plus same-key ghost relocations (#6686 item 4).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GhostRemovalTotals {
    /// By the periodic sweep.
    pub by_sweep: u64,
    /// After a failed UDP dial to the entry.
    pub after_dial_failed: u64,
    /// When a connection under another key was promoted at its address.
    pub on_replace: u64,
    /// When a newly-arrived connection under the same key relocated over a
    /// pre-existing ghost at its address (not included in [`Self::total`]).
    pub same_key_relocated: u64,
}

impl GhostRemovalTotals {
    /// Total ghosts removed across all three removal causes (excludes
    /// [`Self::same_key_relocated`], which relocates the entry in place).
    pub fn total(&self) -> u64 {
        self.by_sweep + self.after_dial_failed + self.on_replace
    }

    #[cfg(any(test, feature = "testing"))]
    fn add(&mut self, cause: GhostCause) {
        match cause {
            GhostCause::Sweep => self.by_sweep += 1,
            GhostCause::DialFailed => self.after_dial_failed += 1,
            GhostCause::Replaced => self.on_replace += 1,
        }
    }

    /// Write these totals into the router snapshot's ghost fields.
    pub(crate) fn fill_router_snapshot(&self, snapshot: &mut crate::router::RouterSnapshotInfo) {
        snapshot.ghost_ring_entries_removed_total = Some(self.total());
        snapshot.ghost_ring_entries_removed_by_sweep_total = Some(self.by_sweep);
        snapshot.ghost_ring_entries_removed_after_dial_failed_total = Some(self.after_dial_failed);
        snapshot.ghost_ring_entries_removed_on_replace_total = Some(self.on_replace);
        snapshot.ghost_ring_entries_same_key_relocated_total = Some(self.same_key_relocated);
    }
}

/// Record that a newly-arrived connection relocated over a same-key ghost at
/// its address (#6686 item 4).
pub(super) fn record_same_key_relocated() {
    SAME_KEY_RELOCATED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    #[cfg(any(test, feature = "testing"))]
    REMOVED_THIS_THREAD.with(|c| {
        let mut t = c.get();
        t.same_key_relocated += 1;
        c.set(t);
    });
}

/// Ghost removals (and same-key ghost relocations) since the process started.
pub(crate) fn ghost_removal_totals() -> GhostRemovalTotals {
    use std::sync::atomic::Ordering::Relaxed;
    GhostRemovalTotals {
        by_sweep: REMOVED_BY_SWEEP.load(Relaxed),
        after_dial_failed: REMOVED_AFTER_DIAL_FAILED.load(Relaxed),
        on_replace: REMOVED_ON_REPLACE.load(Relaxed),
        same_key_relocated: SAME_KEY_RELOCATED.load(Relaxed),
    }
}

/// Outcome of [`P2pConnManager::replace_ring_entry_at`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct ReplaceRingEntryOutcome {
    /// The ring already held an entry at the address under the arriving key
    /// (the same peer coming back), left in place for relocation.
    pub(super) same_key_held: bool,
    /// Removing a different-key ghost dropped this node below
    /// `min_ready_connections`. The caller defers broadcasting
    /// `ReadyState(false)` until the promotion outcome is known so a net-zero
    /// replacement does not churn readiness broadcasts (#6686).
    pub(super) became_unready: bool,
}

/// What removed a ghost, for the log line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum GhostCause {
    /// The periodic sweep.
    Sweep,
    /// A UDP dial to it failed.
    DialFailed,
    /// A connection under another key is being promoted at its address.
    Replaced,
}

/// The sweep's state: entries seen as unblocked ghosts and when first seen,
/// and the addresses whose UDP fallback is owed. Both are bounded by the
/// ring size: a suspect not seen as a ghost at a sweep is dropped, and an owed
/// fallback is recorded only for a ghost and dropped once it expires.
#[derive(Default)]
pub(super) struct GhostSweep {
    suspects: BTreeMap<SocketAddr, Instant>,
    fallback_owed_until: BTreeMap<SocketAddr, Instant>,
    removed_total: u64,
}

impl GhostSweep {
    /// A native dial to the ghost at `addr` failed at `now`: its UDP fallback
    /// is owed until `now + FALLBACK_OWED_FOR`.
    pub(super) fn owe_fallback(&mut self, addr: SocketAddr, now: Instant) {
        self.fallback_owed_until
            .insert(addr, now + FALLBACK_OWED_FOR);
        self.suspects.remove(&addr);
    }

    /// A UDP dial to `addr` failed that was not running beside a native dial.
    /// The connect op issues its owed fallback as such a dial, so when one
    /// ends nothing is owed any more: either it was the fallback, or it
    /// started after the native failure and its failure says as much about
    /// the address. Not called for a UDP dial that ran beside the native one:
    /// that dial started before the native failure, so the fallback is still
    /// owed (see the beside arm in `OutboundFailed`).
    pub(super) fn fallback_ran(&mut self, addr: SocketAddr) {
        self.fallback_owed_until.remove(&addr);
    }

    fn fallback_owed(&self, addr: SocketAddr, now: Instant) -> bool {
        self.fallback_owed_until
            .get(&addr)
            .is_some_and(|until| now < *until)
    }

    /// Record one sweep's unblocked ghosts and return those due for removal:
    /// seen unblocked at an earlier sweep at least [`GHOST_CONFIRM_AFTER`]
    /// before `now`, at most [`MAX_GHOST_REMOVALS_PER_SWEEP`], in address
    /// order. A suspect missing from `clean` is forgotten, so its wait starts
    /// again.
    pub(super) fn observe(
        &mut self,
        clean: &BTreeSet<SocketAddr>,
        now: Instant,
    ) -> Vec<SocketAddr> {
        self.suspects.retain(|addr, _| clean.contains(addr));
        self.fallback_owed_until.retain(|_, until| now < *until);
        let mut due = Vec::new();
        for addr in clean {
            let first_seen = *self.suspects.entry(*addr).or_insert(now);
            if now.saturating_duration_since(first_seen) >= GHOST_CONFIRM_AFTER
                && due.len() < MAX_GHOST_REMOVALS_PER_SWEEP
            {
                due.push(*addr);
            }
        }
        due
    }

    /// When the sweep first saw `addr` as an unblocked ghost.
    fn first_seen(&self, addr: SocketAddr) -> Option<Instant> {
        self.suspects.get(&addr).copied()
    }

    fn forget(&mut self, addr: SocketAddr) {
        self.suspects.remove(&addr);
    }

    /// Ghosts removed since the node started.
    #[cfg(test)]
    pub(super) fn removed_total(&self) -> u64 {
        self.removed_total
    }
}

impl P2pConnManager {
    /// The ring's established entries whose exact address has no transport,
    /// with the key each entry records. Addresses come from the entries
    /// themselves, never from a lookup by location (two peers in one /24
    /// share a location).
    fn ring_entries_without_transport(&self) -> BTreeMap<SocketAddr, TransportPublicKey> {
        let ring = self
            .bridge
            .op_manager
            .ring
            .connection_manager
            .get_connections_by_location();
        ring.values()
            .flatten()
            .filter_map(|conn| {
                let addr = conn.location.socket_addr()?;
                (!self.connections.contains_key(&addr))
                    .then(|| (addr, conn.location.pub_key().clone()))
            })
            .collect()
    }

    /// Why the ring entry at `addr`, recorded under `key`, may not be
    /// removed as a ghost at `now`; `None` if it may. `dial_in_flight` is
    /// `has_in_flight_dial` for `addr`, read by the caller from the event
    /// loop's dial state (which only the event loop task changes, so it holds
    /// until the caller next handles an event).
    pub(super) fn ghost_blocker(
        &self,
        dial_in_flight: bool,
        addr: SocketAddr,
        key: &TransportPublicKey,
        now: Instant,
    ) -> Option<GhostBlocker> {
        if self.connections.contains_key(&addr) {
            return Some(GhostBlocker::Transport);
        }
        let cm = &self.bridge.op_manager.ring.connection_manager;
        if let Some(bound) = self.addr_by_pub_key.get(key).copied() {
            // Blocks unless the peer holds its slot at `bound` under this
            // key: the transport there is promoted and carries the key, and
            // the ring entry there is recorded under it.
            let holds_slot_there = self
                .connections
                .get(&bound)
                .is_some_and(|conn| conn.promoted && conn.pub_key() == Some(key))
                && self.ring_key_at(bound).as_ref() == Some(key);
            if !holds_slot_there {
                return Some(GhostBlocker::KeyBound);
            }
        }
        if dial_in_flight {
            return Some(GhostBlocker::DialInFlight);
        }
        if self.ghost_sweep.fallback_owed(addr, now) {
            return Some(GhostBlocker::FallbackOwed);
        }
        if cm.has_fresh_pending_reservation(addr) {
            return Some(GhostBlocker::Reservation);
        }
        #[cfg(any(test, feature = "testing", feature = "simulation_tests"))]
        if cm.is_preseeded(addr) {
            return Some(GhostBlocker::Preseeded);
        }
        None
    }

    /// One ghost sweep, run on the event loop's stats tick, with `now` the
    /// tick's own timestamp (so two sweeps are a full tick apart however long
    /// the work before this one took). See the module docs for what it
    /// removes and why it is safe. A due entry blocked at the re-check still
    /// counts toward [`MAX_GHOST_REMOVALS_PER_SWEEP`].
    pub(super) async fn sweep_ghost_ring_entries(
        &mut self,
        state: &mut EventListenerState,
        now: Instant,
    ) {
        // Guard `GhostBlocker::KeyBound` against unbounded blocking: every
        // indexed key must belong to a live entry in `connections` (and vice
        // versa, #6686 item 8).
        self.addr_by_pub_key
            .debug_assert_matches_connections(&self.connections);
        let ghosts = self.ring_entries_without_transport();
        let mut clean = BTreeSet::new();
        let mut blocked = 0usize;
        for (addr, key) in &ghosts {
            let dial_in_flight = connection_lifecycle::has_in_flight_dial(state, addr);
            match self.ghost_blocker(dial_in_flight, *addr, key, now) {
                None => {
                    clean.insert(*addr);
                }
                Some(_) => blocked += 1,
            }
        }
        let due = self.ghost_sweep.observe(&clean, now);
        let mut removed = 0usize;
        for addr in due {
            let dial_in_flight = connection_lifecycle::has_in_flight_dial(state, &addr);
            if self
                .remove_ghost(state, dial_in_flight, addr, GhostCause::Sweep, now)
                .await
            {
                removed += 1;
            }
        }
        if !ghosts.is_empty() {
            tracing::debug!(ghosts = ghosts.len(), blocked, removed, "Ghost ring sweep");
        }
    }

    /// The key the ring entry at exactly `addr` records, if there is one.
    /// No location or /24 fallback.
    pub(super) fn ring_key_at(&self, addr: SocketAddr) -> Option<TransportPublicKey> {
        self.bridge
            .op_manager
            .ring
            .connection_manager
            .ring_key_at(addr)
    }

    /// Whether `key` is currently bound to an open transport at an address
    /// other than `exclude`.
    fn key_bound_to_other_transport(&self, key: &TransportPublicKey, exclude: SocketAddr) -> bool {
        self.addr_by_pub_key.get(key).copied().is_some_and(|bound| {
            bound != exclude
                && self
                    .connections
                    .get(&bound)
                    .is_some_and(|entry| entry.pub_key() == Some(key))
        })
    }

    /// Remove the ring entry at `addr` through the same cleanup as a
    /// disconnect, if it is still there and nothing blocks it now. Returns
    /// whether it was removed.
    pub(super) async fn remove_ghost(
        &mut self,
        state: &mut EventListenerState,
        dial_in_flight: bool,
        addr: SocketAddr,
        cause: GhostCause,
        now: Instant,
    ) -> bool {
        // Re-read here: an earlier removal's awaits may have run, and the
        // entry may be gone or replaced.
        let Some(key) = self.ring_key_at(addr) else {
            self.ghost_sweep.forget(addr);
            return false;
        };
        // Re-checked here: the sweep's blocker check came before earlier
        // removals' awaits, and reservations are shared with other tasks.
        if let Some(blocker) = self.ghost_blocker(dial_in_flight, addr, &key, now) {
            tracing::debug!(%addr, ?blocker, ?cause, "Ghost removal blocked");
            self.ghost_sweep.forget(addr);
            return false;
        }
        let observed_secs = self
            .ghost_sweep
            .first_seen(addr)
            .map(|first| now.saturating_duration_since(first).as_secs());
        self.ghost_sweep.forget(addr);
        let became_unready = self
            .prune_ghost(state, addr, key, cause, observed_secs)
            .await;
        if became_unready {
            self.handle_broadcast_ready_state(false).await;
        }
        true
    }

    /// The full disconnect cleanup for the ring entry at `addr`, recorded
    /// under `key`, which has no transport of its own; counted and logged
    /// under `cause`. Callers check that it may be removed and handle the
    /// returned `became_unready` flag (immediate broadcast for sweep/dial
    /// failure, deferred across promotion for replacement).
    async fn prune_ghost(
        &mut self,
        state: &mut EventListenerState,
        addr: SocketAddr,
        key: TransportPublicKey,
        cause: GhostCause,
        observed_secs: Option<u64>,
    ) -> bool {
        let peer = PeerId::new(key.clone(), addr);
        let reason = crate::tracing::DisconnectReason::Explicit(GHOST_DISCONNECT_REASON.into());
        let prune_result = if cause == GhostCause::Replaced {
            // Do not touch address-keyed transport state (transient slot,
            // dashboard entry, per-address byte counters) that already belongs
            // to the arriving connection (#6686).
            self.bridge
                .op_manager
                .ring
                .prune_replaced_ghost(peer, reason)
                .await
        } else {
            self.bridge
                .op_manager
                .ring
                .prune_connection(peer, reason)
                .await
        };
        let orphaned = prune_result.orphaned_transactions.len();
        // Orphan inline on the event-loop task rather than round-tripping
        // through `notifications_sender`, so a late `TransactionOrphaned`
        // cannot wake a transaction reused on the arriving connection before
        // the notification queue drains (#6686).
        let tracker = &self.bridge.op_manager.ring.live_tx_tracker;
        for tx in prune_result.orphaned_transactions {
            orphan_transaction(state, tracker, tx, addr);
        }
        // On replacement, the ghost at `addr` must go because the arriving peer
        // owns `addr`, even if `key` is bound to an open transport elsewhere
        // awaiting promotion (`KeyBound`). Preserve `key`'s neighbour state in
        // that case; if that transport closes without promoting, its own
        // teardown forgets the state (#6686).
        let keep_state_for_bound =
            cause == GhostCause::Replaced && self.key_bound_to_other_transport(&key, addr);
        if !keep_state_for_bound {
            self.forget_peer_state_unless_in_ring(&key, addr);
        }
        self.ghost_sweep.removed_total += 1;
        #[cfg(any(test, feature = "testing"))]
        REMOVED_THIS_THREAD.with(|c| {
            let mut totals = c.get();
            totals.add(cause);
            c.set(totals);
        });
        let removed_total = self.ghost_sweep.removed_total;
        match cause {
            // Nothing dialled it for a full sweep interval: an upstream path
            // left it behind, which is worth an operator's attention.
            GhostCause::Sweep => {
                REMOVED_BY_SWEEP.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                tracing::warn!(
                    %addr,
                    pub_key = %key,
                    ?cause,
                    observed_secs,
                    orphaned,
                    removed_total,
                    "Removed a ring entry that has no transport"
                );
            }
            // A dial to it failed, the ordinary end of a lost peer.
            GhostCause::DialFailed => {
                REMOVED_AFTER_DIAL_FAILED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                tracing::info!(
                    %addr,
                    pub_key = %key,
                    ?cause,
                    orphaned,
                    removed_total,
                    "Removed a ring entry that has no transport"
                );
            }
            // Another peer connected from its address, the ordinary end of
            // a peer that came back under a new key.
            GhostCause::Replaced => {
                REMOVED_ON_REPLACE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                tracing::info!(
                    %addr,
                    pub_key = %key,
                    ?cause,
                    orphaned,
                    removed_total,
                    "Removed a ring entry that has no transport"
                );
            }
        }
        prune_result.became_unready
    }

    /// A connection under `arriving` at `addr` is about to be promoted into
    /// the ring, and its transport is the only one at `addr`. If the ring
    /// holds an entry at exactly `addr` under another key, that entry is a
    /// ghost of a peer that is not here any more: remove it through
    /// `Ring::prune_replaced_ghost` ([`GhostCause::Replaced`]), preserving the
    /// arriving transport's transient slot, dashboard entry, and byte counters
    /// and keeping the old key's neighbour state if that key is bound to an
    /// open transport elsewhere (`KeyBound`). Removal ignores sweep blockers
    /// because the address now belongs to the arriving peer, so the cap check
    /// that follows counts the ring as it will be. Every transaction tracked at
    /// `addr` is orphaned inline on the event loop, including any that waited
    /// for the arriving connection: the tracker cannot tell them apart, and an
    /// orphaned driver retries, so orphaning too many is safe where keeping
    /// the ghost's would not be.
    ///
    /// Reports whether the entry at `addr` is under `arriving` (left in place
    /// for relocation) and whether removing a different-key ghost dropped the
    /// node below `min_ready_connections` (deferred until promotion outcome is
    /// known).
    pub(super) async fn replace_ring_entry_at(
        &mut self,
        state: &mut EventListenerState,
        addr: SocketAddr,
        arriving: &TransportPublicKey,
    ) -> ReplaceRingEntryOutcome {
        let Some(key) = self.ring_key_at(addr) else {
            return ReplaceRingEntryOutcome::default();
        };
        self.ghost_sweep.forget(addr);
        self.ghost_sweep.fallback_ran(addr);
        if key == *arriving {
            return ReplaceRingEntryOutcome {
                same_key_held: true,
                became_unready: false,
            };
        }
        let became_unready = self
            .prune_ghost(state, addr, key, GhostCause::Replaced, None)
            .await;
        ReplaceRingEntryOutcome {
            same_key_held: false,
            became_unready,
        }
    }

    /// A dial to `addr` ended without a connection and no transport is open
    /// there: release its in-transit state. With no ring entry at `addr`
    /// that is `prune_in_transit_connection`, as before. With one (a ghost)
    /// only the pending reservation is released and the entry is left for
    /// [`Self::remove_ghost`]: the bare prune would drop it without any of
    /// the disconnect cleanup. A native dial's UDP fallback is then owed.
    /// Returns whether `addr` holds a ghost.
    pub(super) fn release_failed_dial(
        &mut self,
        addr: SocketAddr,
        native: bool,
        now: Instant,
    ) -> bool {
        let cm = &self.bridge.op_manager.ring.connection_manager;
        if !cm.is_in_ring(addr) {
            cm.prune_in_transit_connection(addr);
            return false;
        }
        cm.release_pending_reservation(addr);
        if native {
            self.ghost_sweep.owe_fallback(addr, now);
        }
        true
    }

    /// After a UDP dial to the ghost at `addr` failed: remove it now if
    /// nothing blocks it. The failed dial is the evidence, so no second sweep
    /// is waited for. Blocked (say, a native dial's fallback is owed), it is
    /// left for the sweep.
    pub(super) async fn remove_ghost_after_failed_dial(
        &mut self,
        state: &mut EventListenerState,
        addr: SocketAddr,
        now: Instant,
    ) {
        let dial_in_flight = connection_lifecycle::has_in_flight_dial(state, &addr);
        self.remove_ghost(state, dial_in_flight, addr, GhostCause::DialFailed, now)
            .await;
    }
}

#[cfg(test)]
mod tests;
