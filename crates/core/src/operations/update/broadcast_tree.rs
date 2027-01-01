//! Plumtree-style `(eager_peers, lazy_peers)` overlay on top of Freenet's
//! co-host broadcast mesh.
//!
//! Co-hosts discovered via `NeighborHostingManager` start in the implicit eager
//! set. When a receiver observes redundant duplicate deliveries of the same
//! update payload from a peer, it sends `UpdateMsg::BroadcastPrune` to demote
//! that sender edge into `lazy_peers`. Future broadcasts push payloads eagerly
//! only to eager co-hosts and schedule delayed `UpdateMsg::OfferState`
//! (`IHAVE`) announcements for lazy co-hosts. If a lazy co-host misses an
//! update, its `OfferResponse::WantState` triggers a CRDT-guarded graft back
//! into the eager set and a targeted `SyncStateToPeer` heal.
//!
//! All state is stored as a bounded delta (`lazy_peers`) layered over
//! `NeighborHostingManager` rather than duplicating the co-host set, uses
//! `BTreeMap` / `BTreeSet` / `LruCache` with injectable `TimeSource` timestamps
//! for deterministic simulation, acquires no `ConnectionManager` locks while
//! holding `BroadcastTreeManager::state`, and fails open to eager broadcast
//! whenever a cap is reached or a peer is below `PLUMTREE_MIN_VERSION`.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use freenet_stdlib::prelude::{ContractInstanceId, ContractKey, StateSummary};
use lru::LruCache;
use parking_lot::Mutex;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;

use crate::config::GlobalExecutor;
use crate::contract::{ContractHandlerEvent, Priority};
use crate::message::{NetMessage, NodeEvent, Transaction};
use crate::node::OpManager;
use crate::operations::update::UpdateMsg;
use crate::operations::update::stream_offer::{MAX_OFFER_SUMMARY_LEN, OfferDecision};
use crate::ring::interest::{PeerKey, SummaryPopulationSource};
use crate::ring::{ConnectionManager, OpManagerState, PeerKeyLocation, Ring};
use crate::topology::meter::ResourceType;
use crate::transport::TransportPublicKey;

/// Maximum distinct contracts tracked in `lazy_peers`.
pub(crate) const MAX_TRACKED_CONTRACTS: usize = 4096;
/// Maximum lazy peers tracked per contract.
pub(crate) const MAX_LAZY_PEERS_PER_CONTRACT: usize = 256;
/// Idle TTL after which an untouched lazy-peer or outbound-pruned entry
/// expires back to eager.
pub(crate) const LAZY_ENTRY_IDLE_TTL: Duration = Duration::from_secs(30 * 60);
/// Minimum eager connected co-hosts preserved on every contract when pruning
/// or repairing after disconnect/retraction.
pub(crate) const MIN_EAGER_PEERS: usize = 1;

/// Maximum `(contract, peer)` graft-immunity entries.
pub(crate) const GRAFT_IMMUNITY_CAP: usize = 4096;
/// Duration after promotion/graft during which inbound `BroadcastPrune` from
/// that peer is ignored to prevent prune/graft oscillation.
pub(crate) const GRAFT_IMMUNITY_DURATION: Duration = Duration::from_secs(30);

/// Maximum scheduled lazy offers queued globally across all contracts and peers.
pub(crate) const MAX_SCHEDULED_LAZY_OFFERS: usize = 2048;
/// Maximum scheduled lazy offers queued for a single peer.
pub(crate) const MAX_SCHEDULED_LAZY_OFFERS_PER_PEER: usize = 64;
/// Delay before sending a lazy `OfferState` so eager tree paths deliver first.
pub(crate) const LAZY_OFFER_DELAY: Duration = Duration::from_millis(250);
/// Pacing interval when a flush tick hits `MAX_LAZY_OFFERS_PER_TICK`,
/// per-peer offer pacing, or `MAX_GRAFTS_PER_DISCONNECT`.
pub(crate) const LAZY_OFFER_TICK_INTERVAL: Duration = Duration::from_millis(50);
/// Bound on the per-`(contract, peer)` latest write generations that keep an
/// older write from being offered after a newer one. An entry only matters for
/// as long as an older state hash can still be running, so evicting the least
/// recently written pair is safe.
pub(crate) const LATEST_WRITE_GEN_CAP: usize = 8192;
/// Maximum lazy `OfferState` messages emitted per flusher tick globally.
pub(crate) const MAX_LAZY_OFFERS_PER_TICK: usize = 64;
/// Maximum lazy `OfferState` messages emitted to one peer per 1s window.
/// Sized strictly below `StreamOfferRegistry::MAX_INBOUND_OFFER_REPLIES_PER_PEER_PER_SEC`
/// (32) to leave headroom for Phase 1 `BroadcastQueue` stream offers.
pub(crate) const MAX_LAZY_OFFERS_PER_PEER_PER_SEC: u32 = 16;
/// Rate window for per-peer outbound lazy `OfferState` pacing.
pub(crate) const LAZY_OFFER_RATE_WINDOW: Duration = Duration::from_secs(1);

/// Maximum in-flight lazy `OfferState` transactions awaiting `OfferResponse`.
pub(crate) const MAX_PENDING_LAZY_OFFERS: usize = 1024;
/// Maximum in-flight lazy `OfferState` transactions per peer.
/// Kept at 16 so it takes 64 silent peers (not 16) to saturate global 1024
/// and per-peer bursts stay under the receiver's 32/s reply limit.
pub(crate) const MAX_PENDING_LAZY_OFFERS_PER_PEER: usize = 16;
/// Expiry TTL for an unanswered lazy `OfferState` entry.
pub(crate) const PENDING_LAZY_OFFER_TTL: Duration = Duration::from_secs(5);

/// Maximum distinct contracts tracked in `outbound_pruned`.
pub(crate) const MAX_OUTBOUND_PRUNED_CONTRACTS: usize = 4096;
/// Maximum outbound-pruned upstream peers tracked per contract.
pub(crate) const MAX_OUTBOUND_PRUNED_PER_CONTRACT: usize = 64;
/// Cooldown between repeated `BroadcastPrune` emissions for the same
/// `(contract, peer)`.
pub(crate) const PRUNE_SEND_COOLDOWN: Duration = Duration::from_secs(10);

/// Maximum `(contract, payload_hash) -> first_sender` entries for the
/// self-resend anti-oscillation guard.
pub(crate) const RECENT_FIRST_SENDERS_CAP: usize = 2048;
/// TTL for `recent_first_senders` entries, aligned with
/// `BroadcastDedupCache`'s 60s window.
pub(crate) const FIRST_SENDER_TTL: Duration = Duration::from_secs(60);
/// Maximum `(contract, sender_addr)` duplicate streak counters.
pub(crate) const DUP_STREAKS_CAP: usize = 2048;
/// Consecutive duplicate inline broadcasts before emitting `BroadcastPrune`.
pub(crate) const INLINE_PRUNE_DUP_STREAK: u8 = 2;
/// Consecutive duplicate streaming broadcasts before emitting `BroadcastPrune`.
pub(crate) const STREAMING_PRUNE_DUP_STREAK: u8 = 1;

/// Per-peer inbound Plumtree control (`BroadcastPrune` / `BroadcastGraft`) rate
/// cap per `CONTROL_RATE_WINDOW`.
pub(crate) const MAX_CONTROL_MSGS_PER_PEER_PER_SEC: u32 = 64;
/// Maximum distinct peers tracked by the inbound control rate limiter.
pub(crate) const CONTROL_RATE_LIMIT_PEERS_CAP: usize = 1024;
/// Rate-limit window for inbound Plumtree control messages.
pub(crate) const CONTROL_RATE_WINDOW: Duration = Duration::from_secs(1);

/// Maximum concurrent async graft-heal tasks globally across all peers.
pub(crate) const MAX_INFLIGHT_GRAFT_HEALS_GLOBAL: usize = 8;
/// Maximum concurrent async graft-heal tasks per peer.
pub(crate) const MAX_INFLIGHT_GRAFT_HEALS_PER_PEER: usize = 2;
/// Maximum deferred graft-heal items queued when concurrency permits are full.
pub(crate) const MAX_DEFERRED_GRAFT_HEALS: usize = 256;
/// Maximum deferred graft-heal items queued for a single peer.
pub(crate) const MAX_DEFERRED_GRAFT_HEALS_PER_PEER: usize = 32;
/// Maximum concurrent async large-state hashing tasks for lazy offers.
pub(crate) const MAX_CONCURRENT_LAZY_HASH_TASKS: usize = 8;
/// Timeout bounding contract-handler IPC inside an async graft-heal task.
pub(crate) const GRAFT_HEAL_HANDLER_TIMEOUT: Duration = Duration::from_secs(10);
/// Maximum `BroadcastGraft` control messages emitted in one repair pass; any
/// remaining contracts are queued in `pending_repair_contracts` for paced
/// continuation on subsequent 50ms flusher ticks.
pub(crate) const MAX_GRAFTS_PER_DISCONNECT: usize = 64;
/// Maximum contracts queued for paced disconnect/retraction repair continuation.
pub(crate) const MAX_PENDING_REPAIR_CONTRACTS: usize = 4096;

/// Deterministic `Ord` wrapper for `ContractInstanceId` bytes used in
/// `BTreeMap`/`BTreeSet` keys so iteration order is identical across runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct ContractIdKey([u8; 32]);

impl From<&ContractInstanceId> for ContractIdKey {
    fn from(id: &ContractInstanceId) -> Self {
        Self(
            id.as_bytes()
                .try_into()
                .expect("ContractInstanceId is always 32 bytes"),
        )
    }
}

impl From<ContractInstanceId> for ContractIdKey {
    fn from(id: ContractInstanceId) -> Self {
        Self::from(&id)
    }
}

impl ContractIdKey {
    fn into_instance_id(self) -> ContractInstanceId {
        ContractInstanceId::new(self.0)
    }
}

#[derive(Clone, Copy, Debug)]
struct LazyPeerEntry {
    last_activity: Instant,
}

#[derive(Clone, Debug)]
struct ScheduledLazyOffer {
    key: ContractKey,
    peer_addr: SocketAddr,
    state_hash: [u8; 32],
    total_size: u64,
    write_gen: u64,
    due_at: Instant,
}

/// One due lazy offer drained from the scheduler by `run_lazy_offer_flusher`.
#[derive(Clone, Debug)]
pub(crate) struct DueLazyOffer {
    pub(crate) key: ContractKey,
    pub(crate) peer_pub_key: TransportPublicKey,
    pub(crate) state_hash: [u8; 32],
    pub(crate) total_size: u64,
    pub(crate) write_gen: u64,
}

/// What [`BroadcastTreeManager::schedule_lazy_offers`] did with its targets.
#[derive(Debug)]
#[must_use]
pub(crate) struct LazyScheduleOutcome {
    /// Targets whose delayed offer now announces this write.
    pub(crate) scheduled: usize,
    /// Targets skipped because a newer write was already handled for them.
    /// Only the async-hash caller reads this, and `simulation_tests` builds
    /// hash inline instead.
    #[cfg_attr(feature = "simulation_tests", allow(dead_code))]
    pub(crate) superseded: usize,
    /// Targets that could not be scheduled; the caller must deliver eagerly.
    pub(crate) overflow: Vec<PeerKeyLocation>,
}

/// Sender-side record of an in-flight lazy `OfferState` awaiting
/// `OfferResponse`. Kept strictly separate from `StreamOfferRegistry` so lazy
/// offers never block `BroadcastQueue` workers.
#[derive(Clone, Debug)]
pub(crate) struct PendingLazyOffer {
    pub(crate) key: ContractKey,
    pub(crate) peer_pub_key: TransportPublicKey,
    pub(crate) peer_addr: SocketAddr,
    pub(crate) sent_at: Instant,
}

#[derive(Clone, Copy, Debug)]
struct OutboundPruneEntry {
    key: ContractKey,
    sent_at: Instant,
}

#[derive(Clone, Copy, Debug)]
struct RateBucket {
    window_start: Instant,
    count: u32,
}

#[derive(Clone)]
struct DeferredGraftHeal {
    tx: Transaction,
    key: ContractKey,
    sender_addr: SocketAddr,
    peer_pub_key: TransportPublicKey,
    receiver_summary: Option<Vec<u8>>,
}

impl std::fmt::Debug for DeferredGraftHeal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            tx,
            key,
            sender_addr,
            peer_pub_key,
            receiver_summary,
        } = self;
        f.debug_struct("DeferredGraftHeal")
            .field("tx", tx)
            .field("key", key)
            .field("sender_addr", sender_addr)
            .field("peer_pub_key", peer_pub_key)
            .field(
                "receiver_summary",
                &crate::util::bounded_debug::OptBytesPreview(receiver_summary.as_deref()),
            )
            .finish()
    }
}

/// Resolved connected co-host snapshot gathered outside `BroadcastTreeState`
/// so `ConnectionManager` locks are never acquired while holding `state.lock()`.
#[derive(Clone, Debug)]
struct ConnectedCohost {
    pub_key: TransportPublicKey,
    addr: Option<SocketAddr>,
    supports_plumtree: bool,
    /// Not a leaf this node serves: only a ring peer can supply updates from
    /// the rest of the network (#7074).
    in_ring: bool,
}

struct BroadcastTreeState {
    next_write_gen: u64,
    /// Newest write handled per `(contract, peer)`. Not per contract: a newer
    /// write may exclude a peer that still needs the older one. Separate from
    /// `scheduled_lazy_offers`, whose entry is gone once the offer is sent.
    latest_write_gen: LruCache<(ContractIdKey, TransportPublicKey), u64>,
    lazy_peers: LruCache<ContractIdKey, BTreeMap<TransportPublicKey, LazyPeerEntry>>,
    graft_immunity: LruCache<(ContractIdKey, TransportPublicKey), Instant>,
    scheduled_lazy_offers: BTreeMap<(ContractIdKey, TransportPublicKey), ScheduledLazyOffer>,
    scheduled_per_peer: BTreeMap<TransportPublicKey, usize>,
    pending_lazy_offers: BTreeMap<Transaction, PendingLazyOffer>,
    pending_per_peer: BTreeMap<TransportPublicKey, usize>,
    outbound_offer_rates: LruCache<TransportPublicKey, RateBucket>,
    outbound_pruned: LruCache<ContractIdKey, BTreeMap<TransportPublicKey, OutboundPruneEntry>>,
    recent_first_senders: LruCache<(ContractIdKey, u64), (SocketAddr, Instant)>,
    dup_streaks: LruCache<(ContractIdKey, SocketAddr), u8>,
    control_rate_limits: LruCache<TransportPublicKey, RateBucket>,
    inflight_graft_heals_global: usize,
    inflight_graft_heals_per_peer: BTreeMap<TransportPublicKey, usize>,
    deferred_graft_heals: BTreeMap<(ContractIdKey, TransportPublicKey), DeferredGraftHeal>,
    deferred_graft_heals_per_peer: BTreeMap<TransportPublicKey, usize>,
    pending_repair_contracts: BTreeSet<ContractIdKey>,
}

impl BroadcastTreeState {
    fn new() -> Self {
        Self {
            next_write_gen: 1,
            latest_write_gen: LruCache::sparse(
                NonZeroUsize::new(LATEST_WRITE_GEN_CAP).expect("non-zero cap"),
            ),
            lazy_peers: LruCache::sparse(
                NonZeroUsize::new(MAX_TRACKED_CONTRACTS).expect("non-zero cap"),
            ),
            graft_immunity: LruCache::sparse(
                NonZeroUsize::new(GRAFT_IMMUNITY_CAP).expect("non-zero cap"),
            ),
            scheduled_lazy_offers: BTreeMap::new(),
            scheduled_per_peer: BTreeMap::new(),
            pending_lazy_offers: BTreeMap::new(),
            pending_per_peer: BTreeMap::new(),
            outbound_offer_rates: LruCache::sparse(
                NonZeroUsize::new(CONTROL_RATE_LIMIT_PEERS_CAP).expect("non-zero cap"),
            ),
            outbound_pruned: LruCache::sparse(
                NonZeroUsize::new(MAX_OUTBOUND_PRUNED_CONTRACTS).expect("non-zero cap"),
            ),
            recent_first_senders: LruCache::sparse(
                NonZeroUsize::new(RECENT_FIRST_SENDERS_CAP).expect("non-zero cap"),
            ),
            dup_streaks: LruCache::sparse(
                NonZeroUsize::new(DUP_STREAKS_CAP).expect("non-zero cap"),
            ),
            control_rate_limits: LruCache::sparse(
                NonZeroUsize::new(CONTROL_RATE_LIMIT_PEERS_CAP).expect("non-zero cap"),
            ),
            inflight_graft_heals_global: 0,
            inflight_graft_heals_per_peer: BTreeMap::new(),
            deferred_graft_heals: BTreeMap::new(),
            deferred_graft_heals_per_peer: BTreeMap::new(),
            pending_repair_contracts: BTreeSet::new(),
        }
    }

    fn dec_peer_count(map: &mut BTreeMap<TransportPublicKey, usize>, peer: &TransportPublicKey) {
        if let Some(cnt) = map.get_mut(peer) {
            *cnt = cnt.saturating_sub(1);
            if *cnt == 0 {
                map.remove(peer);
            }
        }
    }

    fn remove_scheduled_entry(&mut self, contract: ContractIdKey, peer: &TransportPublicKey) {
        if self
            .scheduled_lazy_offers
            .remove(&(contract, peer.clone()))
            .is_some()
        {
            Self::dec_peer_count(&mut self.scheduled_per_peer, peer);
        }
    }

    fn remove_pending_for_contract_and_peer(
        &mut self,
        contract: ContractIdKey,
        peer: &TransportPublicKey,
    ) {
        let to_remove: Vec<Transaction> = self
            .pending_lazy_offers
            .iter()
            .filter_map(|(tx, e)| {
                (ContractIdKey::from(e.key.id()) == contract && &e.peer_pub_key == peer)
                    .then_some(*tx)
            })
            .collect();
        for tx in to_remove {
            if let Some(removed) = self.pending_lazy_offers.remove(&tx) {
                Self::dec_peer_count(&mut self.pending_per_peer, &removed.peer_pub_key);
            }
        }
    }

    /// Expire unanswered pending offers past `PENDING_LAZY_OFFER_TTL`, failing
    /// open by promoting each timed-out `(contract, peer)` edge back to eager.
    /// Does NOT delete any newer withheld entry in `scheduled_lazy_offers`;
    /// instead expedites it to `now` so the flusher delivers it immediately.
    fn prune_expired_pending(&mut self, now: Instant) -> bool {
        let expired: Vec<Transaction> = self
            .pending_lazy_offers
            .iter()
            .filter_map(|(tx, entry)| {
                (now.saturating_duration_since(entry.sent_at) >= PENDING_LAZY_OFFER_TTL)
                    .then_some(*tx)
            })
            .collect();
        let mut expedited_any = false;
        for tx in expired {
            if let Some(removed) = self.pending_lazy_offers.remove(&tx) {
                Self::dec_peer_count(&mut self.pending_per_peer, &removed.peer_pub_key);
                let cid = ContractIdKey::from(removed.key.id());
                let (_, expedited) =
                    self.promote_to_eager_locked(cid, &removed.peer_pub_key, now, true, false);
                expedited_any |= expedited;
            }
        }
        expedited_any
    }

    fn next_wake_locked(&self) -> Option<Instant> {
        let sched_min = self.scheduled_lazy_offers.values().map(|e| e.due_at).min();
        let pending_min = self
            .pending_lazy_offers
            .values()
            .map(|e| e.sent_at + PENDING_LAZY_OFFER_TTL)
            .min();
        match (sched_min, pending_min) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) | (None, Some(a)) => Some(a),
            (None, None) => None,
        }
    }

    fn prune_expired_lazy_for_contract(&mut self, contract: ContractIdKey, now: Instant) {
        let remove_contract = if let Some(peers) = self.lazy_peers.peek_mut(&contract) {
            peers.retain(|_, entry| {
                now.saturating_duration_since(entry.last_activity) < LAZY_ENTRY_IDLE_TTL
            });
            peers.is_empty()
        } else {
            false
        };
        if remove_contract {
            let _ = self.lazy_peers.pop(&contract);
        }
    }

    fn prune_expired_outbound_pruned_for_contract(
        &mut self,
        contract: ContractIdKey,
        now: Instant,
    ) {
        let remove_contract = if let Some(peers) = self.outbound_pruned.peek_mut(&contract) {
            peers.retain(|_, entry| {
                now.saturating_duration_since(entry.sent_at) < LAZY_ENTRY_IDLE_TTL
            });
            peers.is_empty()
        } else {
            false
        };
        if remove_contract {
            let _ = self.outbound_pruned.pop(&contract);
        }
    }

    fn check_rate_bucket(
        cache: &mut LruCache<TransportPublicKey, RateBucket>,
        peer: &TransportPublicKey,
        now: Instant,
        window: Duration,
        cap: u32,
    ) -> bool {
        if let Some(bucket) = cache.get_mut(peer) {
            if now.saturating_duration_since(bucket.window_start) >= window {
                bucket.window_start = now;
                bucket.count = 1;
                true
            } else if bucket.count < cap {
                bucket.count += 1;
                true
            } else {
                false
            }
        } else {
            cache.put(
                peer.clone(),
                RateBucket {
                    window_start: now,
                    count: 1,
                },
            );
            true
        }
    }

    fn can_emit_offer_rate(&self, peer: &TransportPublicKey, now: Instant) -> bool {
        match self.outbound_offer_rates.peek(peer) {
            Some(bucket) => {
                now.saturating_duration_since(bucket.window_start) >= LAZY_OFFER_RATE_WINDOW
                    || bucket.count < MAX_LAZY_OFFERS_PER_PEER_PER_SEC
            }
            None => true,
        }
    }

    fn record_offer_rate_emit(&mut self, peer: &TransportPublicKey, now: Instant) {
        let _ = Self::check_rate_bucket(
            &mut self.outbound_offer_rates,
            peer,
            now,
            LAZY_OFFER_RATE_WINDOW,
            MAX_LAZY_OFFERS_PER_PEER_PER_SEC,
        );
    }

    fn check_control_rate_limit(&mut self, peer: &TransportPublicKey, now: Instant) -> bool {
        Self::check_rate_bucket(
            &mut self.control_rate_limits,
            peer,
            now,
            CONTROL_RATE_WINDOW,
            MAX_CONTROL_MSGS_PER_PEER_PER_SEC,
        )
    }

    /// Promote `(contract, peer)` out of `lazy_peers`.
    ///
    /// - When `cancel_scheduled` is `true` (active-heal callers that
    ///   immediately emit `NodeEvent::SyncStateToPeer`), deletes any queued
    ///   entry in `scheduled_lazy_offers`.
    /// - When `cancel_scheduled` is `false` (passive promotions such as
    ///   `BroadcastGraft`, disconnect repair, pending expiry, or `verify_soon`),
    ///   preserves any withheld entry in `scheduled_lazy_offers` and expedites
    ///   its `due_at` to `now` so the update is never silently dropped.
    ///
    /// Returns `(was_lazy, expedited_scheduled)`.
    fn promote_to_eager_locked(
        &mut self,
        contract: ContractIdKey,
        peer: &TransportPublicKey,
        now: Instant,
        record_immunity: bool,
        cancel_scheduled: bool,
    ) -> (bool, bool) {
        let mut was_lazy = false;
        let remove_contract = if let Some(peers) = self.lazy_peers.peek_mut(&contract) {
            was_lazy = peers.remove(peer).is_some();
            peers.is_empty()
        } else {
            false
        };
        if remove_contract {
            let _ = self.lazy_peers.pop(&contract);
        }
        let mut expedited_scheduled = false;
        if cancel_scheduled {
            self.remove_scheduled_entry(contract, peer);
        } else if let Some(entry) = self
            .scheduled_lazy_offers
            .get_mut(&(contract, peer.clone()))
        {
            if entry.due_at > now {
                entry.due_at = now;
            }
            expedited_scheduled = true;
        }
        if record_immunity {
            self.graft_immunity
                .put((contract, peer.clone()), now + GRAFT_IMMUNITY_DURATION);
        }
        (was_lazy, expedited_scheduled)
    }

    fn touch_lazy_activity_locked(
        &mut self,
        contract: ContractIdKey,
        peer: &TransportPublicKey,
        now: Instant,
    ) {
        if let Some(peers) = self.lazy_peers.get_mut(&contract)
            && let Some(entry) = peers.get_mut(peer)
        {
            entry.last_activity = now;
        }
    }

    fn queue_deferred_graft_heal_locked(&mut self, heal: DeferredGraftHeal) -> bool {
        let cid = ContractIdKey::from(heal.key.id());
        let map_key = (cid, heal.peer_pub_key.clone());
        if let Some(existing) = self.deferred_graft_heals.get_mut(&map_key) {
            *existing = heal;
            return true;
        }
        let peer_cnt = self
            .deferred_graft_heals_per_peer
            .get(&heal.peer_pub_key)
            .copied()
            .unwrap_or(0);
        if self.deferred_graft_heals.len() >= MAX_DEFERRED_GRAFT_HEALS
            || peer_cnt >= MAX_DEFERRED_GRAFT_HEALS_PER_PEER
        {
            return false;
        }
        let pk = heal.peer_pub_key.clone();
        self.deferred_graft_heals.insert(map_key, heal);
        *self.deferred_graft_heals_per_peer.entry(pk).or_insert(0) += 1;
        true
    }
}

/// RAII guard releasing a bounded graft-heal concurrency slot on drop and
/// waking the background flusher if deferred graft heals are waiting.
struct GraftHealPermit {
    manager: Arc<BroadcastTreeManager>,
    peer: TransportPublicKey,
}

impl Drop for GraftHealPermit {
    fn drop(&mut self) {
        let has_deferred = {
            let mut state = self.manager.state.lock();
            state.inflight_graft_heals_global = state.inflight_graft_heals_global.saturating_sub(1);
            BroadcastTreeState::dec_peer_count(
                &mut state.inflight_graft_heals_per_peer,
                &self.peer,
            );
            !state.deferred_graft_heals.is_empty()
        };
        if has_deferred {
            self.manager.wake.notify_one();
        }
    }
}

/// Bounded Plumtree broadcast-tree state manager owned by `OpManager`.
pub(crate) struct BroadcastTreeManager {
    state: Mutex<BroadcastTreeState>,
    pub(crate) wake: Notify,
    #[cfg_attr(feature = "simulation_tests", allow(dead_code))]
    hash_permits: Arc<Semaphore>,
}

impl BroadcastTreeManager {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(BroadcastTreeState::new()),
            wake: Notify::new(),
            hash_permits: Arc::new(Semaphore::new(MAX_CONCURRENT_LAZY_HASH_TASKS)),
        }
    }

    /// Allocate a monotonic write generation used to guard `scheduled_lazy_offers`
    /// against out-of-order completion of `> 64 KiB` async hash tasks.
    pub(crate) fn alloc_write_gen(&self) -> u64 {
        let mut state = self.state.lock();
        let gen_id = state.next_write_gen;
        state.next_write_gen = state.next_write_gen.saturating_add(1);
        gen_id
    }

    /// Acquire a bounded permit for offloading large-state (`> 64 KiB`)
    /// `blake3` hashing off the event loop before scheduling lazy offers.
    #[cfg_attr(feature = "simulation_tests", allow(dead_code))]
    pub(crate) fn try_acquire_hash_permit(&self) -> Option<OwnedSemaphorePermit> {
        Arc::clone(&self.hash_permits).try_acquire_owned().ok()
    }

    /// Partition resolved broadcast `targets` into `(eager_targets, lazy_targets)`.
    ///
    /// Evaluates `conn_manager.supports_plumtree` BEFORE acquiring `self.state`
    /// so `BroadcastTreeManager` and `ConnectionManager` locks never nest.
    ///
    /// Deliberately does NOT auto-promote a lazy target when `eager_targets` is
    /// empty: `targets` excludes the inbound sender and `#5147` covered peers,
    /// so an empty eager slice here is normal on a leaf in a cycle. The
    /// `MIN_EAGER_PEERS = 1` invariant is enforced over the full connected
    /// co-host set at prune acceptance, disconnect, and hosting retraction.
    pub(crate) fn partition_targets(
        &self,
        contract_id: &ContractInstanceId,
        targets: &[PeerKeyLocation],
        conn_manager: &ConnectionManager,
        now: Instant,
    ) -> (Vec<PeerKeyLocation>, Vec<PeerKeyLocation>) {
        // Resolve version support outside `self.state.lock()` to keep lock
        // domains strictly disjoint.
        let plumtree_ok: Vec<bool> = targets
            .iter()
            .map(|t| {
                t.socket_addr()
                    .is_some_and(|addr| conn_manager.supports_plumtree(addr))
            })
            .collect();

        let cid = ContractIdKey::from(contract_id);
        let mut eager = Vec::with_capacity(targets.len());
        let mut lazy = Vec::new();
        let wake_flusher;

        {
            let mut state = self.state.lock();
            wake_flusher = state.prune_expired_pending(now);
            state.prune_expired_lazy_for_contract(cid, now);

            let Some(lazy_map) = state.lazy_peers.get_mut(&cid) else {
                eager.extend_from_slice(targets);
                drop(state);
                if wake_flusher {
                    self.wake.notify_one();
                }
                return (eager, lazy);
            };

            for (target, supported) in targets.iter().zip(plumtree_ok) {
                if !supported {
                    eager.push(target.clone());
                    continue;
                }
                if let Some(entry) = lazy_map.get_mut(target.pub_key()) {
                    entry.last_activity = now;
                    lazy.push(target.clone());
                } else {
                    eager.push(target.clone());
                }
            }
        }

        if wake_flusher {
            self.wake.notify_one();
        }
        (eager, lazy)
    }

    /// Coalesce delayed `OfferState` announcements for `lazy_targets` without
    /// retaining `WrappedState`.
    ///
    /// Async hashes can finish out of order, so a target is skipped when a
    /// strictly newer `write_gen` was already handled here for that same peer,
    /// whether its offer was scheduled, sent, or overflowed to eager delivery.
    /// Other targets are still scheduled. That can include a peer that got the
    /// newer write eagerly without passing through here: it costs one redundant
    /// offer, since the reply to `WantState` sends current state. Targets that
    /// hit the scheduler caps are returned so callers can fail open to eager
    /// delivery.
    pub(crate) fn schedule_lazy_offers(
        &self,
        key: ContractKey,
        state_hash: [u8; 32],
        total_size: u64,
        write_gen: u64,
        lazy_targets: &[PeerKeyLocation],
        now: Instant,
    ) -> LazyScheduleOutcome {
        let cid = ContractIdKey::from(key.id());
        let due_at = now + LAZY_OFFER_DELAY;
        let mut overflow = Vec::new();
        let mut scheduled = 0;
        let mut superseded = 0;

        {
            let mut state = self.state.lock();
            for target in lazy_targets {
                let peer_pk = target.pub_key().clone();
                let map_key = (cid, peer_pk.clone());
                // The scheduled offer is checked too, in case its LRU entry was
                // evicted while it waited.
                let handled = state.latest_write_gen.peek(&map_key).copied();
                let waiting = state.scheduled_lazy_offers.get(&map_key);
                if handled.max(waiting.map(|offer| offer.write_gen)) > Some(write_gen) {
                    superseded += 1;
                    continue;
                }
                state.latest_write_gen.put(map_key.clone(), write_gen);

                let Some(peer_addr) = target.socket_addr() else {
                    overflow.push(target.clone());
                    continue;
                };

                if let Some(existing) = state.scheduled_lazy_offers.get_mut(&map_key) {
                    // Coalesce in place and keep the earlier due_at so sustained
                    // writes cannot starve lazy delivery.
                    existing.key = key;
                    existing.peer_addr = peer_addr;
                    existing.state_hash = state_hash;
                    existing.total_size = total_size;
                    existing.write_gen = write_gen;
                    scheduled += 1;
                    continue;
                }

                let peer_count = state.scheduled_per_peer.get(&peer_pk).copied().unwrap_or(0);
                if state.scheduled_lazy_offers.len() >= MAX_SCHEDULED_LAZY_OFFERS
                    || peer_count >= MAX_SCHEDULED_LAZY_OFFERS_PER_PEER
                {
                    overflow.push(target.clone());
                    continue;
                }

                state.scheduled_lazy_offers.insert(
                    map_key,
                    ScheduledLazyOffer {
                        key,
                        peer_addr,
                        state_hash,
                        total_size,
                        write_gen,
                        due_at,
                    },
                );
                *state.scheduled_per_peer.entry(peer_pk).or_insert(0) += 1;
                scheduled += 1;
            }
        }

        if scheduled > 0 {
            self.wake.notify_one();
        }
        LazyScheduleOutcome {
            scheduled,
            superseded,
            overflow,
        }
    }

    /// Check whether `lazy_targets` can fit under the scheduler caps (fast
    /// pre-check before spawning an async large-state hash task).
    #[cfg_attr(feature = "simulation_tests", allow(dead_code))]
    pub(crate) fn can_schedule_lazy_offers(
        &self,
        contract_id: &ContractInstanceId,
        lazy_targets: &[PeerKeyLocation],
    ) -> bool {
        let cid = ContractIdKey::from(contract_id);
        let state = self.state.lock();
        let mut added_global = 0usize;
        let mut added_per_peer: BTreeMap<&TransportPublicKey, usize> = BTreeMap::new();
        for target in lazy_targets {
            if target.socket_addr().is_none() {
                return false;
            }
            let pk = target.pub_key();
            if state.scheduled_lazy_offers.contains_key(&(cid, pk.clone())) {
                continue;
            }
            added_global += 1;
            if state.scheduled_lazy_offers.len() + added_global > MAX_SCHEDULED_LAZY_OFFERS {
                return false;
            }
            let base = state.scheduled_per_peer.get(pk).copied().unwrap_or(0);
            let extra = added_per_peer.entry(pk).or_insert(0);
            *extra += 1;
            if base + *extra > MAX_SCHEDULED_LAZY_OFFERS_PER_PEER {
                return false;
            }
        }
        true
    }

    /// Drain up to `max_batch` due lazy offers (`due_at <= now`) ordered by
    /// earliest `due_at` first (preventing key-order starvation).
    ///
    /// Offers whose peer is at `MAX_PENDING_LAZY_OFFERS_PER_PEER`, at
    /// `MAX_LAZY_OFFERS_PER_PEER_PER_SEC`, or blocked by global
    /// `MAX_PENDING_LAZY_OFFERS` stay in `scheduled_lazy_offers` (never
    /// silently dropped) and set `has_deferred_due = true` so the flusher
    /// retries on the next 50ms tick.
    pub(crate) fn take_due_lazy_offers(
        &self,
        now: Instant,
        max_batch: usize,
    ) -> (Vec<DueLazyOffer>, Option<Instant>, bool) {
        let mut state = self.state.lock();
        let _ = state.prune_expired_pending(now);

        let mut due_candidates: Vec<(Instant, ContractIdKey, TransportPublicKey)> = state
            .scheduled_lazy_offers
            .iter()
            .filter(|(_, entry)| entry.due_at <= now)
            .map(|((cid, pk), entry)| (entry.due_at, *cid, pk.clone()))
            .collect();
        // Oldest due_at first (deterministic tie-break by contract + peer key).
        due_candidates.sort_unstable();

        let mut out = Vec::with_capacity(due_candidates.len().min(max_batch));
        let mut virtual_global_pending = state.pending_lazy_offers.len();
        let mut virtual_peer_pending: BTreeMap<TransportPublicKey, usize> = BTreeMap::new();
        let mut has_deferred_due = false;

        for (_due_at, cid, pk) in due_candidates {
            if out.len() >= max_batch {
                has_deferred_due = true;
                break;
            }
            if virtual_global_pending >= MAX_PENDING_LAZY_OFFERS {
                has_deferred_due = true;
                continue;
            }
            let base_pending = state.pending_per_peer.get(&pk).copied().unwrap_or(0);
            let added_pending = virtual_peer_pending.get(&pk).copied().unwrap_or(0);
            if base_pending + added_pending >= MAX_PENDING_LAZY_OFFERS_PER_PEER {
                has_deferred_due = true;
                continue;
            }
            if !state.can_emit_offer_rate(&pk, now) {
                has_deferred_due = true;
                continue;
            }

            if let Some(entry) = state.scheduled_lazy_offers.remove(&(cid, pk.clone())) {
                BroadcastTreeState::dec_peer_count(&mut state.scheduled_per_peer, &pk);
                state.record_offer_rate_emit(&pk, now);
                virtual_global_pending += 1;
                *virtual_peer_pending.entry(pk.clone()).or_insert(0) += 1;
                out.push(DueLazyOffer {
                    key: entry.key,
                    peer_pub_key: pk,
                    state_hash: entry.state_hash,
                    total_size: entry.total_size,
                    write_gen: entry.write_gen,
                });
            }
        }

        let next_wake = state.next_wake_locked();
        (out, next_wake, has_deferred_due)
    }

    /// Compute the earliest next wake time across both `scheduled_lazy_offers`
    /// and `pending_lazy_offers` expiry deadlines.
    pub(crate) fn next_wake(&self) -> Option<Instant> {
        self.state.lock().next_wake_locked()
    }

    /// Re-insert a due offer back into `scheduled_lazy_offers` when a concurrent
    /// race prevented pending registration or event-channel delivery.
    fn requeue_due_offer(&self, offer: DueLazyOffer, peer_addr: SocketAddr, now: Instant) -> bool {
        let cid = ContractIdKey::from(offer.key.id());
        let map_key = (cid, offer.peer_pub_key.clone());
        let mut state = self.state.lock();
        if let Some(existing) = state.scheduled_lazy_offers.get_mut(&map_key) {
            if offer.write_gen >= existing.write_gen {
                existing.state_hash = offer.state_hash;
                existing.total_size = offer.total_size;
                existing.write_gen = offer.write_gen;
                existing.peer_addr = peer_addr;
            }
            return true;
        }
        let peer_cnt = state
            .scheduled_per_peer
            .get(&offer.peer_pub_key)
            .copied()
            .unwrap_or(0);
        if state.scheduled_lazy_offers.len() >= MAX_SCHEDULED_LAZY_OFFERS
            || peer_cnt >= MAX_SCHEDULED_LAZY_OFFERS_PER_PEER
        {
            return false;
        }
        let pk = offer.peer_pub_key.clone();
        state.scheduled_lazy_offers.insert(
            map_key,
            ScheduledLazyOffer {
                key: offer.key,
                peer_addr,
                state_hash: offer.state_hash,
                total_size: offer.total_size,
                write_gen: offer.write_gen,
                due_at: now + LAZY_OFFER_TICK_INTERVAL,
            },
        );
        *state.scheduled_per_peer.entry(pk).or_insert(0) += 1;
        true
    }

    /// Register an outbound lazy `OfferState` transaction before sending it.
    pub(crate) fn register_pending_lazy_offer(
        &self,
        tx: Transaction,
        key: ContractKey,
        peer_pub_key: TransportPublicKey,
        peer_addr: SocketAddr,
        now: Instant,
    ) -> bool {
        let mut state = self.state.lock();
        let _ = state.prune_expired_pending(now);
        let peer_count = state
            .pending_per_peer
            .get(&peer_pub_key)
            .copied()
            .unwrap_or(0);
        if state.pending_lazy_offers.len() >= MAX_PENDING_LAZY_OFFERS
            || peer_count >= MAX_PENDING_LAZY_OFFERS_PER_PEER
        {
            return false;
        }
        state.pending_lazy_offers.insert(
            tx,
            PendingLazyOffer {
                key,
                peer_pub_key: peer_pub_key.clone(),
                peer_addr,
                sent_at: now,
            },
        );
        *state.pending_per_peer.entry(peer_pub_key).or_insert(0) += 1;
        true
    }

    /// Remove a pending lazy offer (for rollback when the event channel
    /// refuses the send).
    pub(crate) fn remove_pending_lazy_offer(&self, tx: Transaction) {
        let mut state = self.state.lock();
        if let Some(removed) = state.pending_lazy_offers.remove(&tx) {
            BroadcastTreeState::dec_peer_count(&mut state.pending_per_peer, &removed.peer_pub_key);
        }
    }

    /// O(1) zero-allocation lookup for an inbound `OfferResponse` before the
    /// rate limiter. Unmatched or spoofed replies return `None` immediately
    /// without scanning `pending_lazy_offers` or mutating another peer's entry.
    /// If the matched entry expired, removes only that entry, fails open by
    /// promoting the edge to eager, and returns `None`.
    pub(crate) fn take_matching_pending_lazy_offer(
        &self,
        tx: Transaction,
        sender_addr: SocketAddr,
        key: ContractKey,
        now: Instant,
    ) -> Option<PendingLazyOffer> {
        let mut state = self.state.lock();
        let (matches, expired) = {
            let entry = state.pending_lazy_offers.get(&tx)?;
            let m = entry.peer_addr == sender_addr && entry.key == key;
            let exp = now.saturating_duration_since(entry.sent_at) >= PENDING_LAZY_OFFER_TTL;
            (m, exp)
        };
        if !matches {
            return None;
        }
        let removed = state.pending_lazy_offers.remove(&tx)?;
        BroadcastTreeState::dec_peer_count(&mut state.pending_per_peer, &removed.peer_pub_key);
        if expired {
            let cid = ContractIdKey::from(removed.key.id());
            let (_, expedited) =
                state.promote_to_eager_locked(cid, &removed.peer_pub_key, now, true, false);
            drop(state);
            if expedited {
                self.wake.notify_one();
            }
            return None;
        }
        Some(removed)
    }

    /// Record the first peer that delivered `(contract_id, payload_hash)` so a
    /// self-resend from that same peer cannot trigger a `BroadcastPrune`.
    /// Overwrites unconditionally so new dedup epochs (> 60s) protect the new
    /// first sender.
    pub(crate) fn record_first_arrival(
        &self,
        contract_id: &ContractInstanceId,
        payload_hash: u64,
        sender_addr: SocketAddr,
        now: Instant,
    ) {
        let key = (ContractIdKey::from(contract_id), payload_hash);
        let mut state = self.state.lock();
        state.recent_first_senders.put(key, (sender_addr, now));
    }

    /// Record a fresh state-advancing broadcast delivery from `sender_addr`,
    /// resetting its duplicate streak and clearing any stale `outbound_pruned`
    /// entry once past `PRUNE_SEND_COOLDOWN` (e.g. if the sender refused our
    /// prune or promoted us back to eager).
    pub(crate) fn record_fresh_delivery(
        &self,
        op_manager: &OpManager,
        contract_id: &ContractInstanceId,
        sender_addr: SocketAddr,
    ) {
        let sender_pk = op_manager
            .ring
            .connection_manager
            .get_peer_by_addr(sender_addr)
            .map(|pkl| pkl.pub_key().clone());
        let now = op_manager.ring.time_source.now();
        let cid = ContractIdKey::from(contract_id);
        let mut state = self.state.lock();
        let _ = state.dup_streaks.pop(&(cid, sender_addr));
        if let Some(pk) = sender_pk {
            let remove_contract = if let Some(pruned_map) = state.outbound_pruned.peek_mut(&cid) {
                if pruned_map.get(&pk).is_some_and(|e| {
                    now.saturating_duration_since(e.sent_at) >= PRUNE_SEND_COOLDOWN
                }) {
                    let _ = pruned_map.remove(&pk);
                }
                pruned_map.is_empty()
            } else {
                false
            };
            if remove_contract {
                let _ = state.outbound_pruned.pop(&cid);
            }
        }
    }

    /// Evaluate whether a duplicate inbound broadcast (`RxDedup` or
    /// `RxAlreadyApplied`) from `sender_addr` should emit
    /// `UpdateMsg::BroadcastPrune`.
    pub(crate) fn maybe_send_prune_on_duplicate(
        &self,
        op_manager: &OpManager,
        key: ContractKey,
        sender_addr: SocketAddr,
        payload_hash: u64,
        is_streaming: bool,
    ) {
        if !op_manager
            .ring
            .connection_manager
            .supports_plumtree(sender_addr)
        {
            return;
        }
        let Some(sender_pkl) = op_manager
            .ring
            .connection_manager
            .get_peer_by_addr(sender_addr)
        else {
            return;
        };
        let sender_pk = sender_pkl.pub_key().clone();
        if !op_manager
            .neighbor_hosting
            .peer_hosts_contract(&sender_pk, key.id())
        {
            return;
        }

        let connected_cohosts = connected_cohosts_for(op_manager, key.id());
        let cid = ContractIdKey::from(key.id());
        let now = op_manager.ring.time_source.now();
        let threshold = if is_streaming {
            STREAMING_PRUNE_DUP_STREAK
        } else {
            INLINE_PRUNE_DUP_STREAK
        };

        let prev_entry = {
            let mut state = self.state.lock();
            if state
                .recent_first_senders
                .peek(&(cid, payload_hash))
                .is_some_and(|&(first, at)| {
                    first == sender_addr && now.saturating_duration_since(at) < FIRST_SENDER_TTL
                })
            {
                return;
            }

            let streak_key = (cid, sender_addr);
            let streak = state
                .dup_streaks
                .get(&streak_key)
                .copied()
                .unwrap_or(0)
                .saturating_add(1);
            state.dup_streaks.put(streak_key, streak);
            if streak < threshold {
                return;
            }

            state.prune_expired_outbound_pruned_for_contract(cid, now);

            if let Some(pruned_map) = state.outbound_pruned.peek(&cid)
                && let Some(entry) = pruned_map.get(&sender_pk)
                && now.saturating_duration_since(entry.sent_at) < PRUNE_SEND_COOLDOWN
            {
                return;
            }

            let other_active_cohosts = connected_cohosts
                .iter()
                .filter(|c| {
                    c.pub_key != sender_pk
                        && !state
                            .outbound_pruned
                            .peek(&cid)
                            .is_some_and(|m| m.contains_key(&c.pub_key))
                })
                .count();
            if other_active_cohosts == 0 {
                return;
            }

            let pruned_map = state.outbound_pruned.get_or_insert_mut(cid, BTreeMap::new);
            if pruned_map.len() >= MAX_OUTBOUND_PRUNED_PER_CONTRACT
                && !pruned_map.contains_key(&sender_pk)
            {
                return;
            }
            let prev =
                pruned_map.insert(sender_pk.clone(), OutboundPruneEntry { key, sent_at: now });
            let _ = state.dup_streaks.pop(&streak_key);
            Some(prev)
        };

        if let Some(prev) = prev_entry {
            let msg = UpdateMsg::BroadcastPrune {
                id: Transaction::new::<UpdateMsg>(),
                key,
            };
            if let Err(err) = op_manager.try_notify_node_event(NodeEvent::SendNetMessage {
                target: sender_addr,
                msg: Box::new(NetMessage::from(msg)),
            }) {
                // Roll back outbound_pruned so a failed channel send does not
                // poison future receiver-side safety floor accounting.
                let mut state = self.state.lock();
                let remove_contract = if let Some(pruned_map) = state.outbound_pruned.peek_mut(&cid)
                {
                    match prev {
                        Some(old) => {
                            pruned_map.insert(sender_pk, old);
                        }
                        None => {
                            let _ = pruned_map.remove(&sender_pk);
                        }
                    }
                    pruned_map.is_empty()
                } else {
                    false
                };
                if remove_contract {
                    let _ = state.outbound_pruned.pop(&cid);
                }
                tracing::debug!(
                    contract = %key,
                    peer = %sender_addr,
                    error = %err,
                    "BroadcastPrune dropped: node event channel full or closed"
                );
            }
        }
    }

    /// Handle an inbound `UpdateMsg::BroadcastPrune` from `sender_addr`.
    ///
    /// Enforces version gate, per-peer rate limit (BEFORE any DashMap scan),
    /// local hosting gate (prevents unhosted-contract LRU eviction DoS),
    /// co-host membership, graft immunity, `MIN_EAGER_PEERS = 1`, and
    /// post-insert disconnect rollback.
    pub(crate) fn handle_inbound_broadcast_prune(
        &self,
        op_manager: &OpManager,
        key: ContractKey,
        sender_addr: SocketAddr,
    ) {
        if !op_manager
            .ring
            .connection_manager
            .supports_plumtree(sender_addr)
        {
            return;
        }
        let Some(sender_pkl) = op_manager
            .ring
            .connection_manager
            .get_peer_by_addr(sender_addr)
        else {
            return;
        };
        let sender_pk = sender_pkl.pub_key().clone();
        let cid = ContractIdKey::from(key.id());
        let now = op_manager.ring.time_source.now();

        // Rate-limit BEFORE any NeighborHosting DashMap scan or hosting check.
        {
            let mut state = self.state.lock();
            if !state.check_control_rate_limit(&sender_pk, now) {
                return;
            }
            if state
                .graft_immunity
                .peek(&(cid, sender_pk.clone()))
                .is_some_and(|&until| now < until)
            {
                return;
            }
        }

        // Only accept prunes for contracts we locally host/broadcast so
        // colluding peers cannot flush `lazy_peers` LRU with random IDs.
        if !is_locally_hosted_for_plumtree(op_manager, &key) {
            return;
        }
        if !op_manager
            .neighbor_hosting
            .peer_hosts_contract(&sender_pk, key.id())
        {
            return;
        }

        let connected_cohosts = connected_cohosts_for(op_manager, key.id());

        let inserted = {
            let mut state = self.state.lock();
            if state
                .graft_immunity
                .peek(&(cid, sender_pk.clone()))
                .is_some_and(|&until| now < until)
            {
                return;
            }
            state.prune_expired_lazy_for_contract(cid, now);

            let other_eager_count = connected_cohosts
                .iter()
                .filter(|c| {
                    c.pub_key != sender_pk
                        && c.in_ring
                        && !state
                            .lazy_peers
                            .peek(&cid)
                            .is_some_and(|m| m.contains_key(&c.pub_key))
                })
                .count();
            if other_eager_count < MIN_EAGER_PEERS {
                return;
            }

            let lazy_map = state.lazy_peers.get_or_insert_mut(cid, BTreeMap::new);
            if lazy_map.len() >= MAX_LAZY_PEERS_PER_CONTRACT && !lazy_map.contains_key(&sender_pk) {
                return;
            }
            lazy_map.insert(sender_pk.clone(), LazyPeerEntry { last_activity: now });
            true
        };

        // Post-insert liveness re-check (closes check-then-lock disconnect race
        // without nesting ConnectionManager inside self.state.lock()).
        if inserted {
            let still_connected = op_manager
                .ring
                .connection_manager
                .get_peer_by_pub_key(&sender_pk)
                .is_some();
            if !still_connected {
                let mut state = self.state.lock();
                let remove_contract = if let Some(peers) = state.lazy_peers.peek_mut(&cid) {
                    let _ = peers.remove(&sender_pk);
                    peers.is_empty()
                } else {
                    false
                };
                if remove_contract {
                    let _ = state.lazy_peers.pop(&cid);
                }
                return;
            }
            // Verify MIN_EAGER_PEERS still holds and sender still hosts the
            // contract if a sibling disconnected or sender retracted concurrently.
            let post_cohosts = connected_cohosts_for(op_manager, key.id());
            let sender_still_hosts = post_cohosts.iter().any(|c| c.pub_key == sender_pk);
            let mut state = self.state.lock();
            let eager_now = post_cohosts
                .iter()
                .filter(|c| {
                    c.in_ring
                        && !state
                            .lazy_peers
                            .peek(&cid)
                            .is_some_and(|m| m.contains_key(&c.pub_key))
                })
                .count();
            if !sender_still_hosts || eager_now < MIN_EAGER_PEERS {
                let remove_contract = if let Some(peers) = state.lazy_peers.peek_mut(&cid) {
                    let _ = peers.remove(&sender_pk);
                    peers.is_empty()
                } else {
                    false
                };
                if remove_contract {
                    let _ = state.lazy_peers.pop(&cid);
                }
            }
        }
    }

    /// Handle an inbound `UpdateMsg::BroadcastGraft` from `sender_addr`.
    ///
    /// Enforces version gate, per-peer rate limit, local hosting gate, co-host
    /// membership, and records `graft_immunity` ONLY when promoting a peer that
    /// was actually in `lazy_peers` (preventing single-peer `graft_immunity`
    /// LRU eviction floods).
    pub(crate) fn handle_inbound_broadcast_graft(
        &self,
        op_manager: &OpManager,
        key: ContractKey,
        sender_addr: SocketAddr,
    ) {
        if !op_manager
            .ring
            .connection_manager
            .supports_plumtree(sender_addr)
        {
            return;
        }
        let Some(sender_pkl) = op_manager
            .ring
            .connection_manager
            .get_peer_by_addr(sender_addr)
        else {
            return;
        };
        let sender_pk = sender_pkl.pub_key().clone();
        let cid = ContractIdKey::from(key.id());
        let now = op_manager.ring.time_source.now();

        {
            let mut state = self.state.lock();
            if !state.check_control_rate_limit(&sender_pk, now) {
                return;
            }
        }

        if !is_locally_hosted_for_plumtree(op_manager, &key) {
            return;
        }
        if !op_manager
            .neighbor_hosting
            .peer_hosts_contract(&sender_pk, key.id())
        {
            return;
        }

        let expedited = {
            let mut state = self.state.lock();
            let (was_lazy, expedited) =
                state.promote_to_eager_locked(cid, &sender_pk, now, false, false);
            if was_lazy {
                state
                    .graft_immunity
                    .put((cid, sender_pk.clone()), now + GRAFT_IMMUNITY_DURATION);
            }
            expedited
        };
        if expedited {
            self.wake.notify_one();
        }

        // Clean up if peer disconnected mid-flight.
        if op_manager
            .ring
            .connection_manager
            .get_peer_by_pub_key(&sender_pk)
            .is_none()
        {
            let mut state = self.state.lock();
            let _ = state.graft_immunity.pop(&(cid, sender_pk));
        }
    }

    /// Passively promote `(contract_id, peer_pk)` back to eager with graft
    /// immunity, preserving and expediting any withheld entry in
    /// `scheduled_lazy_offers` so no update is dropped.
    pub(crate) fn promote_to_eager(
        &self,
        contract_id: &ContractInstanceId,
        peer_pk: &TransportPublicKey,
        now: Instant,
    ) {
        let cid = ContractIdKey::from(contract_id);
        let expedited = {
            let mut state = self.state.lock();
            state
                .promote_to_eager_locked(cid, peer_pk, now, true, false)
                .1
        };
        if expedited {
            self.wake.notify_one();
        }
    }

    /// Promote `(contract_id, peer_pk)` back to eager with graft immunity and
    /// cancel any superseded `scheduled_lazy_offers` entry (ONLY for callers
    /// that immediately emit `NodeEvent::SyncStateToPeer` for the peer).
    pub(crate) fn promote_to_eager_with_heal(
        &self,
        contract_id: &ContractInstanceId,
        peer_pk: &TransportPublicKey,
        now: Instant,
    ) {
        let cid = ContractIdKey::from(contract_id);
        let mut state = self.state.lock();
        let _ = state.promote_to_eager_locked(cid, peer_pk, now, true, true);
    }

    /// Refresh `last_activity` on an existing lazy entry when the peer
    /// confirms it already holds the latest state.
    pub(crate) fn touch_lazy_activity(
        &self,
        contract_id: &ContractInstanceId,
        peer_pk: &TransportPublicKey,
        now: Instant,
    ) {
        let cid = ContractIdKey::from(contract_id);
        let mut state = self.state.lock();
        state.touch_lazy_activity_locked(cid, peer_pk, now);
    }

    /// Cancel address-keyed in-flight lazy offers, duplicate streaks, and
    /// `recent_first_senders` entries when a transport closes in
    /// `P2pConnManager::remove_connection`.
    pub(crate) fn cancel_peer_addr(&self, addr: SocketAddr) {
        let mut state = self.state.lock();

        let pending_to_remove: Vec<Transaction> = state
            .pending_lazy_offers
            .iter()
            .filter_map(|(tx, e)| (e.peer_addr == addr).then_some(*tx))
            .collect();
        for tx in pending_to_remove {
            if let Some(removed) = state.pending_lazy_offers.remove(&tx) {
                BroadcastTreeState::dec_peer_count(
                    &mut state.pending_per_peer,
                    &removed.peer_pub_key,
                );
            }
        }

        let scheduled_to_remove: Vec<(ContractIdKey, TransportPublicKey)> = state
            .scheduled_lazy_offers
            .iter()
            .filter(|(_, e)| e.peer_addr == addr)
            .map(|(k, _)| k.clone())
            .collect();
        for (cid, pk) in scheduled_to_remove {
            state.remove_scheduled_entry(cid, &pk);
        }

        let streak_keys: Vec<(ContractIdKey, SocketAddr)> = state
            .dup_streaks
            .iter()
            .filter_map(|(k, _)| (k.1 == addr).then_some(*k))
            .collect();
        for k in streak_keys {
            let _ = state.dup_streaks.pop(&k);
        }

        let first_sender_keys: Vec<(ContractIdKey, u64)> = state
            .recent_first_senders
            .iter()
            .filter_map(|(k, &(first_addr, _))| (first_addr == addr).then_some(*k))
            .collect();
        for k in first_sender_keys {
            let _ = state.recent_first_senders.pop(&k);
        }

        let deferred_keys: Vec<(ContractIdKey, TransportPublicKey)> = state
            .deferred_graft_heals
            .iter()
            .filter(|(_, h)| h.sender_addr == addr)
            .map(|(k, _)| k.clone())
            .collect();
        for k in deferred_keys {
            if let Some(removed) = state.deferred_graft_heals.remove(&k) {
                BroadcastTreeState::dec_peer_count(
                    &mut state.deferred_graft_heals_per_peer,
                    &removed.peer_pub_key,
                );
            }
        }
    }

    /// Remove `peer_pk` from Plumtree tables on ring disconnect and repair
    /// `MIN_EAGER_PEERS = 1` on both sender side (promote a deterministic lazy
    /// peer) and receiver side (emit `BroadcastGraft` to a connected pruned
    /// peer, continuing beyond 64 contracts via `pending_repair_contracts`).
    pub(crate) fn on_peer_disconnected(
        &self,
        op_manager: &OpManager,
        peer_pk: &TransportPublicKey,
        dropped_contracts: &HashSet<ContractInstanceId>,
    ) {
        let now = op_manager.ring.time_source.now();
        let mut contracts_to_check: Vec<ContractIdKey> = Vec::new();

        {
            let mut state = self.state.lock();
            Self::scrub_peer_locked(&mut state, peer_pk, &mut contracts_to_check);

            for id in dropped_contracts {
                let cid = ContractIdKey::from(id);
                if state.lazy_peers.peek(&cid).is_some()
                    || state.outbound_pruned.peek(&cid).is_some()
                {
                    contracts_to_check.push(cid);
                }
            }
        }

        contracts_to_check.sort_unstable();
        contracts_to_check.dedup();
        self.repair_contracts(op_manager, &contracts_to_check, now);
    }

    /// Fallback disconnect reconciliation used when `handle_message_unless_disconnected`
    /// discovers the peer left the ring mid-message (so `on_ring_connection_lost`
    /// may have missed a contract removed by `handle_message_at` just before
    /// disconnect). Checks all currently tracked `lazy_peers`/`outbound_pruned`
    /// contracts with paced continuation via `pending_repair_contracts`.
    pub(crate) fn on_peer_disconnected_reconcile_tracked(
        &self,
        op_manager: &OpManager,
        peer_pk: &TransportPublicKey,
    ) {
        let now = op_manager.ring.time_source.now();
        let mut contracts_to_check: Vec<ContractIdKey> = Vec::new();
        {
            let mut state = self.state.lock();
            Self::scrub_peer_locked(&mut state, peer_pk, &mut contracts_to_check);
            for (cid, _) in state.lazy_peers.iter() {
                contracts_to_check.push(*cid);
            }
            for (cid, _) in state.outbound_pruned.iter() {
                contracts_to_check.push(*cid);
            }
        }
        contracts_to_check.sort_unstable();
        contracts_to_check.dedup();
        self.repair_contracts(op_manager, &contracts_to_check, now);
    }

    fn scrub_peer_locked(
        state: &mut BroadcastTreeState,
        peer_pk: &TransportPublicKey,
        contracts_to_check: &mut Vec<ContractIdKey>,
    ) {
        let scheduled_to_remove: Vec<(ContractIdKey, TransportPublicKey)> = state
            .scheduled_lazy_offers
            .keys()
            .filter(|(_, pk)| pk == peer_pk)
            .cloned()
            .collect();
        for (cid, pk) in scheduled_to_remove {
            state.remove_scheduled_entry(cid, &pk);
        }

        let pending_to_remove: Vec<Transaction> = state
            .pending_lazy_offers
            .iter()
            .filter_map(|(tx, e)| (&e.peer_pub_key == peer_pk).then_some(*tx))
            .collect();
        for tx in pending_to_remove {
            if let Some(removed) = state.pending_lazy_offers.remove(&tx) {
                BroadcastTreeState::dec_peer_count(
                    &mut state.pending_per_peer,
                    &removed.peer_pub_key,
                );
            }
        }

        let deferred_to_remove: Vec<(ContractIdKey, TransportPublicKey)> = state
            .deferred_graft_heals
            .keys()
            .filter(|(_, pk)| pk == peer_pk)
            .cloned()
            .collect();
        for k in deferred_to_remove {
            if let Some(removed) = state.deferred_graft_heals.remove(&k) {
                BroadcastTreeState::dec_peer_count(
                    &mut state.deferred_graft_heals_per_peer,
                    &removed.peer_pub_key,
                );
            }
        }

        let immunity_keys: Vec<(ContractIdKey, TransportPublicKey)> = state
            .graft_immunity
            .iter()
            .filter(|(k, _)| &k.1 == peer_pk)
            .map(|(k, _)| k.clone())
            .collect();
        for k in immunity_keys {
            let _ = state.graft_immunity.pop(&k);
        }

        let _ = state.control_rate_limits.pop(peer_pk);
        let _ = state.outbound_offer_rates.pop(peer_pk);

        let mut empty_lazy = Vec::new();
        for (cid, peers) in state.lazy_peers.iter_mut() {
            if peers.remove(peer_pk).is_some() {
                contracts_to_check.push(*cid);
            }
            if peers.is_empty() {
                empty_lazy.push(*cid);
            }
        }
        for cid in empty_lazy {
            let _ = state.lazy_peers.pop(&cid);
        }

        let mut empty_pruned = Vec::new();
        for (cid, peers) in state.outbound_pruned.iter_mut() {
            if peers.remove(peer_pk).is_some() {
                contracts_to_check.push(*cid);
            }
            if peers.is_empty() {
                empty_pruned.push(*cid);
            }
        }
        for cid in empty_pruned {
            let _ = state.outbound_pruned.pop(&cid);
        }
    }

    /// Batched synchronization with exact deduplicated `newly_added` and
    /// `actually_removed` sets from `NeighborHostingManager`.
    ///
    /// Runs `repair_contracts` ONCE across all affected retracted contracts so
    /// `MAX_GRAFTS_PER_DISCONNECT` applies across the entire message and work
    /// is strictly proportional to contracts this peer actually added/removed.
    pub(crate) fn on_peer_hosting_changes(
        &self,
        op_manager: &OpManager,
        peer_pk: &TransportPublicKey,
        newly_added: &[ContractInstanceId],
        actually_removed: &[ContractInstanceId],
    ) {
        let now = op_manager.ring.time_source.now();
        let mut contracts_to_repair: Vec<ContractIdKey> = Vec::new();

        {
            let mut state = self.state.lock();

            for id in newly_added {
                let cid = ContractIdKey::from(id);
                let remove_lazy = if let Some(peers) = state.lazy_peers.peek_mut(&cid) {
                    let _ = peers.remove(peer_pk);
                    peers.is_empty()
                } else {
                    false
                };
                if remove_lazy {
                    let _ = state.lazy_peers.pop(&cid);
                }
                state.remove_scheduled_entry(cid, peer_pk);

                let remove_pruned = if let Some(peers) = state.outbound_pruned.peek_mut(&cid) {
                    let _ = peers.remove(peer_pk);
                    peers.is_empty()
                } else {
                    false
                };
                if remove_pruned {
                    let _ = state.outbound_pruned.pop(&cid);
                }
            }

            for id in actually_removed {
                let cid = ContractIdKey::from(id);
                let remove_lazy = if let Some(peers) = state.lazy_peers.peek_mut(&cid) {
                    let _ = peers.remove(peer_pk);
                    peers.is_empty()
                } else {
                    false
                };
                if remove_lazy {
                    let _ = state.lazy_peers.pop(&cid);
                }
                state.remove_scheduled_entry(cid, peer_pk);
                state.remove_pending_for_contract_and_peer(cid, peer_pk);
                if let Some(removed) = state.deferred_graft_heals.remove(&(cid, peer_pk.clone())) {
                    BroadcastTreeState::dec_peer_count(
                        &mut state.deferred_graft_heals_per_peer,
                        &removed.peer_pub_key,
                    );
                }

                let remove_pruned = if let Some(peers) = state.outbound_pruned.peek_mut(&cid) {
                    let _ = peers.remove(peer_pk);
                    peers.is_empty()
                } else {
                    false
                };
                if remove_pruned {
                    let _ = state.outbound_pruned.pop(&cid);
                }

                if state.lazy_peers.peek(&cid).is_some()
                    || state.outbound_pruned.peek(&cid).is_some()
                {
                    contracts_to_repair.push(cid);
                }
            }
        }

        if !contracts_to_repair.is_empty() {
            contracts_to_repair.sort_unstable();
            contracts_to_repair.dedup();
            self.repair_contracts(op_manager, &contracts_to_repair, now);
        }
    }

    fn repair_contracts(&self, op_manager: &OpManager, contracts: &[ContractIdKey], now: Instant) {
        let mut grafts_to_send: Vec<(SocketAddr, ContractKey)> = Vec::new();
        let mut deferred_contracts: Vec<ContractIdKey> = Vec::new();
        let mut expedited_any = false;

        for (idx, &cid) in contracts.iter().enumerate() {
            let instance_id = cid.into_instance_id();
            if op_manager.ring.contract_ban_list.is_banned(&instance_id) {
                continue;
            }
            // Resolve connected co-hosts + Plumtree capability OUTSIDE
            // `self.state.lock()` so lock domains never nest.
            let connected_cohosts = connected_cohosts_for(op_manager, &instance_id);
            if connected_cohosts.is_empty() {
                continue;
            }

            let mut state = self.state.lock();
            state.prune_expired_lazy_for_contract(cid, now);
            state.prune_expired_outbound_pruned_for_contract(cid, now);

            // Sender-side repair: if 0 connected eager peers remain while lazy
            // peers exist, deterministically promote the lowest-key connected
            // lazy peer.
            let eager_count = connected_cohosts
                .iter()
                .filter(|c| {
                    !state
                        .lazy_peers
                        .peek(&cid)
                        .is_some_and(|m| m.contains_key(&c.pub_key))
                })
                .count();
            if eager_count < MIN_EAGER_PEERS {
                let candidate = state.lazy_peers.peek(&cid).and_then(|lazy_map| {
                    connected_cohosts
                        .iter()
                        .find(|c| lazy_map.contains_key(&c.pub_key))
                        .map(|c| c.pub_key.clone())
                });
                if let Some(promote_pk) = candidate {
                    let (_, expedited) =
                        state.promote_to_eager_locked(cid, &promote_pk, now, true, false);
                    expedited_any |= expedited;
                }
            }

            // Receiver-side repair: if 0 non-outbound-pruned connected co-hosts
            // remain while outbound-pruned peers exist, graft the lowest-key
            // connected Plumtree-capable peer back.
            if state.outbound_pruned.peek(&cid).is_some() {
                let active_upstream_count = connected_cohosts
                    .iter()
                    .filter(|c| {
                        !state
                            .outbound_pruned
                            .peek(&cid)
                            .is_some_and(|m| m.contains_key(&c.pub_key))
                    })
                    .count();
                if active_upstream_count == 0 {
                    if grafts_to_send.len() >= MAX_GRAFTS_PER_DISCONNECT {
                        // Queue this contract and the rest of the batch for
                        // paced continuation on the next 50ms flusher tick.
                        deferred_contracts.extend_from_slice(&contracts[idx..]);
                        break;
                    }
                    let graft_pick = state.outbound_pruned.peek(&cid).and_then(|pruned_map| {
                        connected_cohosts.iter().find_map(|c| {
                            if !c.supports_plumtree {
                                return None;
                            }
                            let addr = c.addr?;
                            let entry = pruned_map.get(&c.pub_key)?;
                            Some((c.pub_key.clone(), addr, entry.key))
                        })
                    });

                    if let Some((graft_pk, addr, key)) = graft_pick {
                        let remove_contract =
                            if let Some(pruned_map) = state.outbound_pruned.peek_mut(&cid) {
                                let _ = pruned_map.remove(&graft_pk);
                                pruned_map.is_empty()
                            } else {
                                false
                            };
                        if remove_contract {
                            let _ = state.outbound_pruned.pop(&cid);
                        }
                        grafts_to_send.push((addr, key));
                    }
                }
            }
        }

        if !deferred_contracts.is_empty() {
            let mut state = self.state.lock();
            for cid in deferred_contracts {
                if state.pending_repair_contracts.len() >= MAX_PENDING_REPAIR_CONTRACTS {
                    break;
                }
                state.pending_repair_contracts.insert(cid);
            }
            drop(state);
            self.wake.notify_one();
        } else if expedited_any {
            self.wake.notify_one();
        }

        for (addr, key) in grafts_to_send {
            let msg = UpdateMsg::BroadcastGraft {
                id: Transaction::new::<UpdateMsg>(),
                key,
            };
            if let Err(err) = op_manager.try_notify_node_event(NodeEvent::SendNetMessage {
                target: addr,
                msg: Box::new(NetMessage::from(msg)),
            }) {
                tracing::debug!(
                    contract = %key,
                    peer = %addr,
                    error = %err,
                    "BroadcastGraft dropped: node event channel full or closed"
                );
            }
        }
    }

    fn drain_pending_repair_contracts(&self, op_manager: &OpManager, now: Instant) -> bool {
        let (batch, more) = {
            let mut state = self.state.lock();
            let batch: Vec<ContractIdKey> = state
                .pending_repair_contracts
                .iter()
                .take(MAX_GRAFTS_PER_DISCONNECT)
                .copied()
                .collect();
            for cid in &batch {
                state.pending_repair_contracts.remove(cid);
            }
            let more = !state.pending_repair_contracts.is_empty();
            (batch, more)
        };
        if !batch.is_empty() {
            self.repair_contracts(op_manager, &batch, now);
        }
        more || !self.state.lock().pending_repair_contracts.is_empty()
    }

    fn try_acquire_graft_heal_permit(
        self: &Arc<Self>,
        peer: &TransportPublicKey,
    ) -> Option<GraftHealPermit> {
        let mut state = self.state.lock();
        let peer_count = state
            .inflight_graft_heals_per_peer
            .get(peer)
            .copied()
            .unwrap_or(0);
        if state.inflight_graft_heals_global >= MAX_INFLIGHT_GRAFT_HEALS_GLOBAL
            || peer_count >= MAX_INFLIGHT_GRAFT_HEALS_PER_PEER
        {
            return None;
        }
        state.inflight_graft_heals_global += 1;
        *state
            .inflight_graft_heals_per_peer
            .entry(peer.clone())
            .or_insert(0) += 1;
        Some(GraftHealPermit {
            manager: Arc::clone(self),
            peer: peer.clone(),
        })
    }

    fn drain_deferred_graft_heals(self: &Arc<Self>, op_manager: &Arc<OpManager>) -> bool {
        let mut to_spawn: Vec<(DeferredGraftHeal, GraftHealPermit)> = Vec::new();
        let has_remaining = {
            let mut state = self.state.lock();
            let keys: Vec<(ContractIdKey, TransportPublicKey)> =
                state.deferred_graft_heals.keys().cloned().collect();
            for map_key in keys {
                if state.inflight_graft_heals_global >= MAX_INFLIGHT_GRAFT_HEALS_GLOBAL {
                    break;
                }
                let peer_cnt = state
                    .inflight_graft_heals_per_peer
                    .get(&map_key.1)
                    .copied()
                    .unwrap_or(0);
                if peer_cnt >= MAX_INFLIGHT_GRAFT_HEALS_PER_PEER {
                    continue;
                }
                if let Some(heal) = state.deferred_graft_heals.remove(&map_key) {
                    BroadcastTreeState::dec_peer_count(
                        &mut state.deferred_graft_heals_per_peer,
                        &heal.peer_pub_key,
                    );
                    state.inflight_graft_heals_global += 1;
                    *state
                        .inflight_graft_heals_per_peer
                        .entry(heal.peer_pub_key.clone())
                        .or_insert(0) += 1;
                    let permit = GraftHealPermit {
                        manager: Arc::clone(self),
                        peer: heal.peer_pub_key.clone(),
                    };
                    to_spawn.push((heal, permit));
                }
            }
            !state.deferred_graft_heals.is_empty()
        };

        for (heal, permit) in to_spawn {
            let op_mgr = Arc::clone(op_manager);
            drop(GlobalExecutor::spawn(async move {
                let _permit = permit;
                run_lazy_offer_graft_heal(
                    op_mgr,
                    heal.tx,
                    heal.key,
                    heal.sender_addr,
                    heal.peer_pub_key,
                    heal.receiver_summary,
                )
                .await;
            }));
        }

        has_remaining
    }

    #[cfg(test)]
    pub(crate) fn is_peer_lazy(
        &self,
        contract_id: &ContractInstanceId,
        peer_pk: &TransportPublicKey,
    ) -> bool {
        let cid = ContractIdKey::from(contract_id);
        self.state
            .lock()
            .lazy_peers
            .peek(&cid)
            .is_some_and(|m| m.contains_key(peer_pk))
    }

    #[cfg(test)]
    pub(crate) fn is_outbound_pruned(
        &self,
        contract_id: &ContractInstanceId,
        peer_pk: &TransportPublicKey,
    ) -> bool {
        let cid = ContractIdKey::from(contract_id);
        self.state
            .lock()
            .outbound_pruned
            .peek(&cid)
            .is_some_and(|m| m.contains_key(peer_pk))
    }

    #[cfg(test)]
    pub(crate) fn scheduled_offer_count(&self) -> usize {
        self.state.lock().scheduled_lazy_offers.len()
    }

    #[cfg(test)]
    pub(crate) fn pending_offer_count(&self) -> usize {
        self.state.lock().pending_lazy_offers.len()
    }

    #[cfg(test)]
    pub(crate) fn pending_repair_count(&self) -> usize {
        self.state.lock().pending_repair_contracts.len()
    }

    #[cfg(test)]
    pub(crate) fn deferred_graft_heal_count(&self) -> usize {
        self.state.lock().deferred_graft_heals.len()
    }
}

fn is_locally_hosted_for_plumtree(op_manager: &OpManager, key: &ContractKey) -> bool {
    op_manager.ring.should_summarize_or_broadcast(key)
        || op_manager.neighbor_hosting.is_hosted_locally(key)
}

/// Connected co-hosts for `contract_id` in deterministic `TransportPublicKey`
/// order, with socket address and Plumtree support pre-resolved so callers
/// never acquire `ConnectionManager` locks while holding `BroadcastTreeState`.
fn connected_cohosts_for(
    op_manager: &OpManager,
    contract_id: &ContractInstanceId,
) -> Vec<ConnectedCohost> {
    op_manager
        .neighbor_hosting
        .neighbors_with_contract_id(contract_id)
        .into_iter()
        .filter_map(|pk| {
            let pkl = op_manager
                .ring
                .connection_manager
                .get_peer_by_pub_key(&pk)?;
            let addr = pkl.socket_addr();
            let connections = &op_manager.ring.connection_manager;
            let supports_plumtree = addr.is_some_and(|a| connections.supports_plumtree(a));
            Some(ConnectedCohost {
                pub_key: pk,
                addr,
                supports_plumtree,
                in_ring: !addr.is_some_and(|a| connections.is_leaf(a)),
            })
        })
        .collect()
}

/// Handle an inbound `UpdateMsg::OfferResponse` that did not match an active
/// `StreamOfferRegistry` entry.
///
/// Matches against `pending_lazy_offers` in O(1), handles `AlreadyHave`
/// inline, and spawns (or queues under concurrency saturation) a bounded
/// CRDT-guarded graft-heal task on `WantState`.
pub(crate) fn handle_inbound_lazy_offer_response(
    op_manager: Arc<OpManager>,
    id: Transaction,
    key: ContractKey,
    sender_addr: SocketAddr,
    decision: &OfferDecision,
) {
    let now = op_manager.ring.time_source.now();
    let Some(offer) =
        op_manager
            .broadcast_tree
            .take_matching_pending_lazy_offer(id, sender_addr, key, now)
    else {
        return;
    };

    if !op_manager
        .neighbor_hosting
        .peer_hosts_contract(&offer.peer_pub_key, key.id())
    {
        return;
    }

    let peer_key = PeerKey::from(offer.peer_pub_key.clone());

    match decision {
        OfferDecision::AlreadyHave => {
            op_manager
                .interest_manager
                .refresh_peer_interest(&key, &peer_key);
            op_manager
                .broadcast_tree
                .touch_lazy_activity(key.id(), &offer.peer_pub_key, now);
            tracing::debug!(
                tx = %id,
                contract = %key,
                peer = %sender_addr,
                "Plumtree lazy offer confirmed AlreadyHave"
            );
        }
        OfferDecision::WantState { receiver_summary } => {
            let bounded_summary = receiver_summary
                .as_ref()
                .filter(|b| !b.is_empty() && b.len() <= MAX_OFFER_SUMMARY_LEN)
                .cloned();

            let Some(permit) = op_manager
                .broadcast_tree
                .try_acquire_graft_heal_permit(&offer.peer_pub_key)
            else {
                // Preserve the current heal in the bounded deferred queue so
                // it runs the CRDT guard + targeted SyncStateToPeer as soon as
                // a concurrency slot frees; fail open to eager only if even
                // the deferred queue is full.
                let queued = {
                    let mut state = op_manager.broadcast_tree.state.lock();
                    state.queue_deferred_graft_heal_locked(DeferredGraftHeal {
                        tx: id,
                        key,
                        sender_addr,
                        peer_pub_key: offer.peer_pub_key.clone(),
                        receiver_summary: bounded_summary,
                    })
                };
                if queued {
                    op_manager.broadcast_tree.wake.notify_one();
                } else {
                    op_manager
                        .broadcast_tree
                        .promote_to_eager(key.id(), &offer.peer_pub_key, now);
                }
                tracing::debug!(
                    tx = %id,
                    contract = %key,
                    peer = %sender_addr,
                    queued,
                    "Plumtree graft-heal concurrency cap hit"
                );
                return;
            };

            drop(GlobalExecutor::spawn(async move {
                let _permit = permit;
                run_lazy_offer_graft_heal(
                    op_manager,
                    id,
                    key,
                    sender_addr,
                    offer.peer_pub_key,
                    bounded_summary,
                )
                .await;
            }));
        }
    }
}

async fn run_lazy_offer_graft_heal(
    op_manager: Arc<OpManager>,
    tx: Transaction,
    key: ContractKey,
    sender_addr: SocketAddr,
    peer_pub_key: TransportPublicKey,
    receiver_summary: Option<Vec<u8>>,
) {
    if op_manager.ring.contract_ban_list.is_banned(key.id())
        || !op_manager.ring.should_summarize_or_broadcast(&key)
        || !op_manager
            .neighbor_hosting
            .peer_hosts_contract(&peer_pub_key, key.id())
    {
        return;
    }

    let query_res = tokio::time::timeout(
        GRAFT_HEAL_HANDLER_TIMEOUT,
        op_manager.notify_contract_handler_prioritized(
            ContractHandlerEvent::GetStateAndSummaryQuery { key },
            Priority::NetworkRelay,
        ),
    )
    .await;

    let (stored_state, our_summary) = match query_res {
        Ok(Ok(ContractHandlerEvent::GetStateAndSummaryResponse {
            snapshot: Ok(snapshot),
            ..
        })) => snapshot,
        Ok(Ok(ContractHandlerEvent::GetStateAndSummaryResponse {
            snapshot: Err(_), ..
        }))
        | Ok(Err(_))
        | Err(_) => return,
        #[allow(
            clippy::wildcard_enum_match_arm,
            reason = "only GetStateAndSummaryResponse is a valid reply to GetStateAndSummaryQuery"
        )]
        Ok(Ok(_)) => return,
    };

    let peer_key = PeerKey::from(peer_pub_key.clone());

    // CRDT concurrent-write anti-oscillation guard: if the peer's summary
    // equals ours or yields an empty delta (`Ok(None)`), the peer is already
    // converged (or ahead from a concurrent write) despite a differing state
    // hash. Keep the edge lazy and avoid pushing redundant state.
    if let Some(summary_bytes) = receiver_summary {
        let peer_summary = StateSummary::from(summary_bytes);
        let _ = op_manager.interest_manager.upsert_peer_summary_bounded(
            &key,
            &peer_key,
            peer_summary.clone(),
            SummaryPopulationSource::InterestSummary,
            Some(&our_summary),
        );

        let now = op_manager.ring.time_source.now();
        if peer_summary.as_ref() == our_summary.as_ref() {
            op_manager
                .interest_manager
                .refresh_peer_interest(&key, &peer_key);
            op_manager
                .broadcast_tree
                .touch_lazy_activity(key.id(), &peer_pub_key, now);
            return;
        }

        if !op_manager
            .ring
            .delta_incompat
            .deltas_suppressed_peek(key.id())
        {
            let delta_started = op_manager.ring.time_source.now();
            let delta_res = tokio::time::timeout(
                GRAFT_HEAL_HANDLER_TIMEOUT,
                op_manager.interest_manager.compute_delta(
                    &op_manager,
                    &key,
                    &peer_summary,
                    &our_summary,
                    stored_state.as_ref().len(),
                ),
            )
            .await;
            let delta_elapsed_us = op_manager
                .ring
                .time_source
                .now()
                .saturating_duration_since(delta_started)
                .as_micros() as f64;
            op_manager.ring.report_contract_resource_usage(
                *key.id(),
                ResourceType::ExecCpuMicros,
                delta_elapsed_us,
            );

            if matches!(delta_res, Ok(Ok(None))) {
                let now = op_manager.ring.time_source.now();
                op_manager
                    .interest_manager
                    .refresh_peer_interest(&key, &peer_key);
                op_manager
                    .broadcast_tree
                    .touch_lazy_activity(key.id(), &peer_pub_key, now);
                tracing::debug!(
                    tx = %tx,
                    contract = %key,
                    peer = %sender_addr,
                    "Plumtree lazy WantState yielded empty CRDT delta; keeping edge lazy"
                );
                return;
            }
        }
    }

    // Verify `sender_addr` still belongs to `peer_pub_key` before healing.
    let still_same_peer = op_manager
        .ring
        .connection_manager
        .get_peer_by_addr(sender_addr)
        .is_some_and(|pkl| pkl.pub_key() == &peer_pub_key);
    if !still_same_peer {
        return;
    }

    let now = op_manager.ring.time_source.now();
    op_manager
        .broadcast_tree
        .promote_to_eager_with_heal(key.id(), &peer_pub_key, now);

    if let Err(err) = op_manager.try_notify_node_event(NodeEvent::SyncStateToPeer {
        key,
        new_state: stored_state,
        target: sender_addr,
    }) {
        tracing::debug!(
            tx = %tx,
            contract = %key,
            peer = %sender_addr,
            error = %err,
            "Plumtree graft heal SyncStateToPeer dropped: event channel full or closed"
        );
    }
}

/// Flush one batch of due lazy `OfferState` announcements on `op_manager`.
///
/// Returns `(emitted_or_checked_count, next_wake, has_deferred_due)` so both
/// the background flusher task and unit tests share identical pacing behavior.
pub(crate) fn flush_due_lazy_offers_once(
    op_manager: &OpManager,
    now: Instant,
) -> (usize, Option<Instant>, bool) {
    let (due_offers, _pre_next_wake, mut has_deferred_due) = op_manager
        .broadcast_tree
        .take_due_lazy_offers(now, MAX_LAZY_OFFERS_PER_TICK);
    let drained = due_offers.len();

    for offer in due_offers {
        if op_manager.ring.contract_ban_list.is_banned(offer.key.id()) {
            continue;
        }
        let Some(pkl) = op_manager
            .ring
            .connection_manager
            .get_peer_by_pub_key(&offer.peer_pub_key)
        else {
            continue;
        };
        let Some(addr) = pkl.socket_addr() else {
            continue;
        };
        if !op_manager.ring.connection_manager.supports_plumtree(addr) {
            continue;
        }
        if !op_manager
            .neighbor_hosting
            .peer_hosts_contract(&offer.peer_pub_key, offer.key.id())
        {
            continue;
        }

        let tx = Transaction::new::<UpdateMsg>();
        if !op_manager.broadcast_tree.register_pending_lazy_offer(
            tx,
            offer.key,
            offer.peer_pub_key.clone(),
            addr,
            now,
        ) {
            // Requeue rather than dropping if a concurrent race hit the cap;
            // fail open to eager if the scheduler itself is also full.
            if !op_manager
                .broadcast_tree
                .requeue_due_offer(offer.clone(), addr, now)
            {
                op_manager.broadcast_tree.promote_to_eager(
                    offer.key.id(),
                    &offer.peer_pub_key,
                    now,
                );
            } else {
                has_deferred_due = true;
            }
            continue;
        }

        let msg = UpdateMsg::OfferState {
            id: tx,
            key: offer.key,
            state_hash: offer.state_hash,
            total_size: offer.total_size,
        };
        if let Err(err) = op_manager.try_notify_node_event(NodeEvent::SendNetMessage {
            target: addr,
            msg: Box::new(NetMessage::from(msg)),
        }) {
            op_manager.broadcast_tree.remove_pending_lazy_offer(tx);
            if !op_manager
                .broadcast_tree
                .requeue_due_offer(offer.clone(), addr, now)
            {
                op_manager.broadcast_tree.promote_to_eager(
                    offer.key.id(),
                    &offer.peer_pub_key,
                    now,
                );
            } else {
                has_deferred_due = true;
            }
            tracing::debug!(
                tx = %tx,
                contract = %offer.key,
                peer = %addr,
                error = %err,
                "Plumtree lazy OfferState requeued: node event channel full or closed"
            );
        } else {
            op_manager.ring.report_contract_resource_usage(
                *offer.key.id(),
                ResourceType::BroadcastMessagesSent,
                1.0,
            );
        }
    }

    // Compute next_wake AFTER registering new pending_lazy_offers (and any
    // requeues) so run_lazy_offer_flusher wakes at sent_at + PENDING_LAZY_OFFER_TTL
    // even when scheduled_lazy_offers is empty.
    let next_wake = op_manager.broadcast_tree.next_wake();
    (drained, next_wake, has_deferred_due)
}

/// Lifetime background task flushing scheduled Plumtree lazy `OfferState`
/// announcements, paced disconnect/retraction repair continuations, and
/// deferred graft-heal tasks.
///
/// Registered with `BackgroundTaskMonitor` beside `run_verify_soon`: parks on
/// shutdown or detached `OpManager` rather than returning cleanly (#4292), and
/// makes zero `GlobalRng` draws so simulation runs remain deterministic.
pub(crate) async fn run_lazy_offer_flusher(ring: Arc<Ring>) {
    let shutdown = ring.shutdown_token();
    loop {
        if shutdown.is_cancelled() {
            std::future::pending::<()>().await;
        }
        let op_manager = match ring.op_manager_state() {
            OpManagerState::Live(op_manager) => op_manager,
            OpManagerState::Detached => loop {
                std::future::pending::<()>().await;
            },
            OpManagerState::NotAttached => {
                tokio::select! {
                    _ = shutdown.cancelled() => {}
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                }
                continue;
            }
        };

        let tree = op_manager.broadcast_tree.clone();
        let now = ring.time_source.now();
        let more_repairs = tree.drain_pending_repair_contracts(&op_manager, now);
        let more_heals = tree.drain_deferred_graft_heals(&op_manager);
        let (drained, next_wake, has_deferred_due) = flush_due_lazy_offers_once(&op_manager, now);
        drop(op_manager);

        let paced = drained >= MAX_LAZY_OFFERS_PER_TICK || has_deferred_due || more_repairs;
        let sleep_until = if paced {
            Some(now + LAZY_OFFER_TICK_INTERVAL)
        } else if more_heals {
            // Deferred graft heals wake via GraftHealPermit::drop; keep a
            // short backstop wake too.
            Some(now + LAZY_OFFER_TICK_INTERVAL)
        } else {
            next_wake
        };

        let sleep = async {
            match sleep_until {
                Some(at) => tokio::time::sleep_until(at).await,
                None => std::future::pending::<()>().await,
            }
        };

        if paced {
            tokio::select! {
                _ = shutdown.cancelled() => {}
                _ = sleep => {}
            }
        } else {
            tokio::select! {
                _ = shutdown.cancelled() => {}
                _ = tree.wake.notified() => {}
                _ = sleep => {}
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::wildcard_enum_match_arm)]
mod tests {
    use super::*;
    use crate::message::{NeighborHostingMessage, NetMessageV1};
    use crate::operations::test_utils::make_contract_key;
    use crate::ring::Location;
    use crate::transport::TransportKeypair;
    use freenet_stdlib::prelude::WrappedState;

    #[derive(Clone)]
    enum MockSnapshotBehavior {
        Ok(Vec<u8>, Vec<u8>),
    }

    #[derive(Clone)]
    enum MockDeltaBehavior {
        Empty,
        NonEmpty(Vec<u8>),
        Err,
    }

    struct TestNode {
        op_manager: Arc<OpManager>,
        notifications: crate::node::EventLoopNotificationsReceiver,
        _guard: Box<dyn std::any::Any>,
    }

    async fn build_test_node_with_max_connections(
        id: &str,
        max_connections: Option<usize>,
        snapshot_behavior: Arc<Mutex<MockSnapshotBehavior>>,
        delta_behavior: Arc<Mutex<MockDeltaBehavior>>,
    ) -> TestNode {
        let config_args = crate::config::ConfigArgs {
            id: Some(id.to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let mut node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        if let Some(max_conn) = max_connections {
            node_config.max_number_conn = Some(max_conn);
        }
        let (notifications, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, mut ch_channel, wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, result_router_rx) = tokio::sync::mpsc::channel(32);
        let task_monitor = crate::node::background_task_monitor::BackgroundTaskMonitor::new();
        let op_manager = Arc::new(
            OpManager::new(
                notification_tx,
                ops_ch_channel,
                &node_config,
                crate::tracing::DynamicRegister::new(vec![]),
                connection_manager,
                result_router_tx,
                &task_monitor,
            )
            .expect("build OpManager"),
        );
        op_manager.ring.attach_op_manager(&op_manager);

        let handler = tokio::spawn(async move {
            while let Ok((req_id, ev, _priority)) = ch_channel.recv_from_sender().await {
                #[allow(
                    clippy::wildcard_enum_match_arm,
                    reason = "test handler only expects state/summary/delta queries"
                )]
                match ev {
                    ContractHandlerEvent::GetStateAndSummaryQuery { key } => {
                        let resp = match snapshot_behavior.lock().clone() {
                            MockSnapshotBehavior::Ok(state, summary) => {
                                ContractHandlerEvent::GetStateAndSummaryResponse {
                                    key,
                                    snapshot: Ok((
                                        WrappedState::new(state),
                                        StateSummary::from(summary),
                                    )),
                                }
                            }
                        };
                        if ch_channel.send_to_sender(req_id, resp).await.is_err() {
                            break;
                        }
                    }
                    ContractHandlerEvent::GetDeltaQuery { key, .. } => {
                        let delta = match delta_behavior.lock().clone() {
                            MockDeltaBehavior::Empty => {
                                Ok(freenet_stdlib::prelude::StateDelta::from(Vec::new()))
                            }
                            MockDeltaBehavior::NonEmpty(bytes) => {
                                Ok(freenet_stdlib::prelude::StateDelta::from(bytes))
                            }
                            MockDeltaBehavior::Err => Err(crate::contract::ExecutorError::other(
                                crate::contract::ContractQueueFull,
                            )),
                        };
                        let resp = ContractHandlerEvent::GetDeltaResponse { key, delta };
                        if ch_channel.send_to_sender(req_id, resp).await.is_err() {
                            break;
                        }
                    }
                    other => panic!("unexpected handler event in broadcast_tree test: {other:?}"),
                }
            }
        });

        let guard: Box<dyn std::any::Any> =
            Box::new((handler, result_router_rx, task_monitor, wait_for_event));
        TestNode {
            op_manager,
            notifications,
            _guard: guard,
        }
    }

    async fn build_test_node(
        id: &str,
        snapshot_behavior: Arc<Mutex<MockSnapshotBehavior>>,
        delta_behavior: Arc<Mutex<MockDeltaBehavior>>,
    ) -> TestNode {
        build_test_node_with_max_connections(id, None, snapshot_behavior, delta_behavior).await
    }

    async fn build_simple_node(id: &str) -> TestNode {
        build_test_node(
            id,
            Arc::new(Mutex::new(MockSnapshotBehavior::Ok(
                vec![0xAA; 64],
                vec![0x11; 16],
            ))),
            Arc::new(Mutex::new(MockDeltaBehavior::NonEmpty(vec![0x22; 8]))),
        )
        .await
    }

    fn host_locally(op_manager: &OpManager, key: &ContractKey) {
        let _ = op_manager.ring.host_contract(
            *key,
            128,
            crate::ring::AccessType::Put,
            crate::ring::HostingCause::Other,
        );
        let _ = op_manager.neighbor_hosting.on_contract_hosted(key);
    }

    fn add_connected_peer(
        op_manager: &OpManager,
        port: u16,
        loc: f64,
        version: Option<(u8, u8, u16)>,
    ) -> (TransportPublicKey, SocketAddr, PeerKeyLocation) {
        let kp = TransportKeypair::new();
        let pk = kp.public().clone();
        let addr = SocketAddr::from(([127, 0, 0, 1], port));
        let pkl = PeerKeyLocation::new(pk.clone(), addr);
        op_manager.ring.connection_manager.add_connection(
            Location::new(loc),
            addr,
            pk.clone(),
            false,
        );
        op_manager
            .ring
            .connection_manager
            .record_remote_version(addr, version);
        (pk, addr, pkl)
    }

    fn advertise_cohost(op_manager: &OpManager, pk: &TransportPublicKey, key: &ContractKey) {
        let _ = op_manager.neighbor_hosting.handle_message_at(
            pk,
            NeighborHostingMessage::HostingAnnounce {
                added: vec![*key.id()],
                removed: vec![],
                is_response: false,
            },
            op_manager.interest_manager.now().into_std(),
        );
    }

    fn drain_node_events(
        notifications: &mut crate::node::EventLoopNotificationsReceiver,
    ) -> Vec<NodeEvent> {
        let mut out = Vec::new();
        while let Ok(ev) = notifications.notifications_receiver.try_recv() {
            if let either::Either::Right(node_ev) = ev {
                out.push(node_ev);
            }
        }
        out
    }

    fn count_update_msgs<F>(events: &[NodeEvent], pred: F) -> usize
    where
        F: Fn(SocketAddr, &UpdateMsg) -> bool,
    {
        events
            .iter()
            .filter(|ev| match ev {
                NodeEvent::SendNetMessage { target, msg } => match msg.as_ref() {
                    NetMessage::V1(NetMessageV1::Update(u)) => pred(*target, u),
                    _ => false,
                },
                #[allow(
                    clippy::wildcard_enum_match_arm,
                    reason = "test counter inspects only SendNetMessage(UpdateMsg)"
                )]
                _ => false,
            })
            .count()
    }

    #[tokio::test(start_paused = true)]
    async fn prune_demotes_peer_and_enforces_min_eager_floor() {
        let node = build_simple_node("pt-prune-floor").await;
        let key = make_contract_key(1);
        host_locally(&node.op_manager, &key);
        let (pk_a, addr_a, pkl_a) = add_connected_peer(
            &node.op_manager,
            28101,
            0.1,
            Some(crate::node::PLUMTREE_MIN_VERSION),
        );
        let (pk_b, addr_b, pkl_b) = add_connected_peer(
            &node.op_manager,
            28102,
            0.2,
            Some(crate::node::PLUMTREE_MIN_VERSION),
        );
        advertise_cohost(&node.op_manager, &pk_a, &key);
        advertise_cohost(&node.op_manager, &pk_b, &key);

        node.op_manager
            .broadcast_tree
            .handle_inbound_broadcast_prune(&node.op_manager, key, addr_a);
        assert!(node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk_a));
        assert!(!node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk_b));

        // Pruning B is refused because MIN_EAGER_PEERS = 1 over connected co-hosts.
        node.op_manager
            .broadcast_tree
            .handle_inbound_broadcast_prune(&node.op_manager, key, addr_b);
        assert!(
            !node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk_b),
            "last eager co-host must never be pruned"
        );

        let now = node.op_manager.ring.time_source.now();
        let (eager, lazy) = node.op_manager.broadcast_tree.partition_targets(
            key.id(),
            &[pkl_a.clone(), pkl_b.clone()],
            &node.op_manager.ring.connection_manager,
            now,
        );
        assert_eq!(eager.len(), 1);
        assert_eq!(eager[0].pub_key(), &pk_b);
        assert_eq!(lazy.len(), 1);
        assert_eq!(lazy[0].pub_key(), &pk_a);

        // Leaf-in-cycle invariant: partition_targets on [A] alone must NOT auto-promote A.
        let (eager_leaf, lazy_leaf) = node.op_manager.broadcast_tree.partition_targets(
            key.id(),
            &[pkl_a],
            &node.op_manager.ring.connection_manager,
            now,
        );
        assert!(eager_leaf.is_empty());
        assert_eq!(lazy_leaf.len(), 1);
        assert!(node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk_a));
    }

    /// #7074: a leaf gets updates from this node but passes none on, so it does
    /// not count as the eager co-host that must remain in the ring.
    #[tokio::test(start_paused = true)]
    async fn a_leaf_is_not_the_eager_cohost_that_a_prune_must_leave() {
        let node = build_simple_node("pt-prune-leaf").await;
        let key = make_contract_key(1);
        host_locally(&node.op_manager, &key);
        let (pk, addr, _) = add_connected_peer(
            &node.op_manager,
            28103,
            0.1,
            Some(crate::node::PLUMTREE_MIN_VERSION),
        );
        let leaf = TransportKeypair::new().public().clone();
        let leaf_addr = "[2001:db8:7078::1]:28104".parse().unwrap();
        let connections = &node.op_manager.ring.connection_manager;
        connections.add_leaf(leaf_addr, leaf.clone()).unwrap();
        connections.record_remote_version(leaf_addr, Some(crate::node::PLUMTREE_MIN_VERSION));
        advertise_cohost(&node.op_manager, &pk, &key);
        advertise_cohost(&node.op_manager, &leaf, &key);
        assert_eq!(connected_cohosts_for(&node.op_manager, key.id()).len(), 2);

        node.op_manager
            .broadcast_tree
            .handle_inbound_broadcast_prune(&node.op_manager, key, addr);
        assert!(!node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk));
    }

    #[tokio::test(start_paused = true)]
    async fn graft_promotes_peer_and_grants_30s_immunity() {
        let mut node = build_simple_node("pt-graft-immunity").await;
        let key = make_contract_key(2);
        host_locally(&node.op_manager, &key);
        let (pk_a, addr_a, pkl_a) = add_connected_peer(
            &node.op_manager,
            28111,
            0.1,
            Some(crate::node::PLUMTREE_MIN_VERSION),
        );
        let (pk_b, _addr_b, _pkl_b) = add_connected_peer(
            &node.op_manager,
            28112,
            0.2,
            Some(crate::node::PLUMTREE_MIN_VERSION),
        );
        advertise_cohost(&node.op_manager, &pk_a, &key);
        advertise_cohost(&node.op_manager, &pk_b, &key);

        node.op_manager
            .broadcast_tree
            .handle_inbound_broadcast_prune(&node.op_manager, key, addr_a);
        assert!(node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk_a));

        let now = node.op_manager.ring.time_source.now();
        let gen1 = node.op_manager.broadcast_tree.alloc_write_gen();
        let overflow = node
            .op_manager
            .broadcast_tree
            .schedule_lazy_offers(key, [0xAB; 32], 128, gen1, &[pkl_a], now)
            .overflow;
        assert!(overflow.is_empty());
        assert_eq!(node.op_manager.broadcast_tree.scheduled_offer_count(), 1);

        // Graft promotes A to eager AND expedites the withheld scheduled lazy
        // offer (rather than deleting it) so the withheld update is delivered!
        node.op_manager
            .broadcast_tree
            .handle_inbound_broadcast_graft(&node.op_manager, key, addr_a);
        assert!(!node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk_a));
        tokio::task::yield_now().await;
        assert_eq!(
            node.op_manager.broadcast_tree.scheduled_offer_count(),
            0,
            "expedited scheduled offer must flush promptly after passive BroadcastGraft"
        );
        assert_eq!(node.op_manager.broadcast_tree.pending_offer_count(), 1);

        // Consume the expedited OfferState reply so 5s pending expiry does not
        // re-arm graft immunity while testing the exact 30s BroadcastGraft window.
        let flushed = drain_node_events(&mut node.notifications);
        let offer_tx = flushed
            .iter()
            .find_map(|ev| match ev {
                NodeEvent::SendNetMessage { msg, .. } => match msg.as_ref() {
                    NetMessage::V1(NetMessageV1::Update(UpdateMsg::OfferState { id, .. })) => {
                        Some(*id)
                    }
                    _ => None,
                },
                _ => None,
            })
            .expect("expedited OfferState must be emitted");
        handle_inbound_lazy_offer_response(
            node.op_manager.clone(),
            offer_tx,
            key,
            addr_a,
            &OfferDecision::AlreadyHave,
        );
        assert_eq!(node.op_manager.broadcast_tree.pending_offer_count(), 0);

        // Prune during 30s immunity window is ignored.
        tokio::time::advance(Duration::from_secs(15)).await;
        node.op_manager
            .broadcast_tree
            .handle_inbound_broadcast_prune(&node.op_manager, key, addr_a);
        assert!(
            !node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk_a),
            "graft immunity must block immediate re-pruning"
        );

        // Once immunity expires (> 30s), prune succeeds again.
        tokio::time::advance(Duration::from_secs(16)).await;
        node.op_manager
            .broadcast_tree
            .handle_inbound_broadcast_prune(&node.op_manager, key, addr_a);
        assert!(node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk_a));
    }

    #[tokio::test(start_paused = true)]
    async fn duplicate_streak_self_resend_guard_and_cooldown() {
        let mut node = build_simple_node("pt-dup-streak").await;
        let key = make_contract_key(3);
        host_locally(&node.op_manager, &key);
        let (pk_a, addr_a, _) = add_connected_peer(
            &node.op_manager,
            28121,
            0.1,
            Some(crate::node::PLUMTREE_MIN_VERSION),
        );
        let (pk_b, addr_b, _) = add_connected_peer(
            &node.op_manager,
            28122,
            0.2,
            Some(crate::node::PLUMTREE_MIN_VERSION),
        );
        advertise_cohost(&node.op_manager, &pk_a, &key);
        advertise_cohost(&node.op_manager, &pk_b, &key);

        let t0 = node.op_manager.ring.time_source.now();
        node.op_manager
            .broadcast_tree
            .record_first_arrival(key.id(), 1001, addr_a, t0);

        // Self-resend from A (even streaming) must NEVER emit BroadcastPrune.
        node.op_manager
            .broadcast_tree
            .maybe_send_prune_on_duplicate(&node.op_manager, key, addr_a, 1001, true);
        assert!(drain_node_events(&mut node.notifications).is_empty());

        // Inline duplicate 1 from B: below streak threshold (2) -> no prune.
        node.op_manager
            .broadcast_tree
            .maybe_send_prune_on_duplicate(&node.op_manager, key, addr_b, 1001, false);
        assert!(drain_node_events(&mut node.notifications).is_empty());

        // Fresh delivery from B resets streak.
        node.op_manager
            .broadcast_tree
            .record_fresh_delivery(&node.op_manager, key.id(), addr_b);
        node.op_manager
            .broadcast_tree
            .maybe_send_prune_on_duplicate(&node.op_manager, key, addr_b, 1001, false);
        assert!(drain_node_events(&mut node.notifications).is_empty());

        // Second consecutive inline duplicate from B -> emits BroadcastPrune to B.
        node.op_manager.broadcast_tree.record_first_arrival(
            key.id(),
            1002,
            addr_a,
            node.op_manager.ring.time_source.now(),
        );
        node.op_manager
            .broadcast_tree
            .maybe_send_prune_on_duplicate(&node.op_manager, key, addr_b, 1002, false);
        let events = drain_node_events(&mut node.notifications);
        assert_eq!(
            count_update_msgs(&events, |t, m| {
                t == addr_b && matches!(m, UpdateMsg::BroadcastPrune { key: k, .. } if *k == key)
            }),
            1,
            "second consecutive inline duplicate must emit BroadcastPrune"
        );
        assert!(
            node.op_manager
                .broadcast_tree
                .is_outbound_pruned(key.id(), &pk_b)
        );

        // Duplicate from B inside 10s cooldown -> suppressed even for streaming.
        node.op_manager.broadcast_tree.record_first_arrival(
            key.id(),
            1003,
            addr_a,
            node.op_manager.ring.time_source.now(),
        );
        node.op_manager
            .broadcast_tree
            .maybe_send_prune_on_duplicate(&node.op_manager, key, addr_b, 1003, true);
        assert!(drain_node_events(&mut node.notifications).is_empty());

        // Receiver-side safety floor: B is already pruned, so A is our ONLY
        // active co-host. A duplicate from A must NOT prune A.
        let (_, addr_c, _) = add_connected_peer(
            &node.op_manager,
            28123,
            0.3,
            Some(crate::node::PLUMTREE_MIN_VERSION),
        );
        node.op_manager.broadcast_tree.record_first_arrival(
            key.id(),
            1004,
            addr_c,
            node.op_manager.ring.time_source.now(),
        );
        node.op_manager
            .broadcast_tree
            .maybe_send_prune_on_duplicate(&node.op_manager, key, addr_a, 1004, true);
        assert!(
            drain_node_events(&mut node.notifications).is_empty(),
            "must never prune the last remaining active co-host"
        );

        // After cooldown elapses, a fresh delivery from B clears stale outbound_pruned!
        tokio::time::advance(PRUNE_SEND_COOLDOWN + Duration::from_secs(1)).await;
        node.op_manager
            .broadcast_tree
            .record_fresh_delivery(&node.op_manager, key.id(), addr_b);
        assert!(
            !node
                .op_manager
                .broadcast_tree
                .is_outbound_pruned(key.id(), &pk_b),
            "fresh delivery past cooldown must clear stale outbound_pruned entry"
        );

        // Streaming duplicate from B emits on streak = 1.
        node.op_manager
            .broadcast_tree
            .maybe_send_prune_on_duplicate(&node.op_manager, key, addr_b, 1004, true);
        let events_after = drain_node_events(&mut node.notifications);
        assert_eq!(
            count_update_msgs(&events_after, |t, m| {
                t == addr_b && matches!(m, UpdateMsg::BroadcastPrune { .. })
            }),
            1,
            "streaming duplicate must prune on streak = 1"
        );
    }

    /// Async hashes can finish out of order, and two writes need not have the
    /// same lazy targets. An older write must still be offered to a peer the
    /// newer one did not cover, and must never displace, repeat after, or be
    /// pushed eagerly after a newer write that did cover the peer.
    #[tokio::test(start_paused = true)]
    async fn older_write_is_offered_only_to_peers_the_newer_write_did_not_cover() {
        let node = build_simple_node("pt-lazy-per-peer-gen").await;
        let tree = &node.op_manager.broadcast_tree;
        let key = make_contract_key(6);
        host_locally(&node.op_manager, &key);
        let version = Some(crate::node::PLUMTREE_MIN_VERSION);
        let (pk_a, _, pkl_a) = add_connected_peer(&node.op_manager, 28141, 0.1, version);
        let (pk_b, _, pkl_b) = add_connected_peer(&node.op_manager, 28142, 0.2, version);
        advertise_cohost(&node.op_manager, &pk_a, &key);
        advertise_cohost(&node.op_manager, &pk_b, &key);
        let offered_hash = |pk: &TransportPublicKey| {
            tree.state
                .lock()
                .scheduled_lazy_offers
                .get(&(ContractIdKey::from(key.id()), pk.clone()))
                .map(|offer| offer.state_hash)
        };

        let (old, new) = ([0x11; 32], [0x22; 32]);
        let old_gen = tree.alloc_write_gen();
        let new_gen = tree.alloc_write_gen();
        let both = [pkl_a, pkl_b.clone()];
        let only_b = std::slice::from_ref(&pkl_b);
        let t0 = node.op_manager.ring.time_source.now();

        let newer = tree.schedule_lazy_offers(key, new, 100, new_gen, only_b, t0);
        assert_eq!((newer.scheduled, newer.overflow.len()), (1, 0));

        let older = tree.schedule_lazy_offers(key, old, 100, old_gen, &both, t0);
        assert_eq!(
            offered_hash(&pk_a),
            Some(old),
            "A was not a target of the newer write, so it needs the older offer"
        );
        assert_eq!(
            offered_hash(&pk_b),
            Some(new),
            "B must keep the newer offer"
        );
        assert_eq!(
            (older.scheduled, older.superseded, older.overflow.len()),
            (1, 1, 0),
            "only A was scheduled; B was superseded, not scheduled or overflowed"
        );

        // Once B's newer offer has left the scheduler, the older write must
        // still not be offered to B.
        tokio::time::advance(LAZY_OFFER_DELAY).await;
        tokio::task::yield_now().await;
        assert_eq!(tree.scheduled_offer_count(), 0);
        let t1 = node.op_manager.ring.time_source.now();
        let late = tree.schedule_lazy_offers(key, old, 100, old_gen, only_b, t1);
        assert_eq!((late.superseded, late.overflow.len()), (1, 0));
        assert_eq!(tree.scheduled_offer_count(), 0);

        // A newer write that overflowed goes out eagerly, so it also covers B:
        // the older one must not overflow into a second, stale eager push.
        for i in 0..MAX_SCHEDULED_LAZY_OFFERS_PER_PEER {
            let filler = make_contract_key((100 + i) as u8);
            let g = tree.alloc_write_gen();
            let filled = tree.schedule_lazy_offers(filler, new, 100, g, only_b, t1);
            assert_eq!(filled.scheduled, 1);
        }
        let old_gen = tree.alloc_write_gen();
        let new_gen = tree.alloc_write_gen();
        let newer = tree.schedule_lazy_offers(key, new, 100, new_gen, only_b, t1);
        assert_eq!((newer.scheduled, newer.overflow.len()), (0, 1));
        let older = tree.schedule_lazy_offers(key, old, 100, old_gen, only_b, t1);
        assert_eq!((older.superseded, older.overflow.len()), (1, 0));

        // An offer still waiting is protected even if its LRU entry was evicted.
        let (filler, filler_gen) = {
            let mut state = tree.state.lock();
            state.latest_write_gen.clear();
            let offer = state.scheduled_lazy_offers.values().next().unwrap();
            (offer.key, offer.write_gen)
        };
        let stale = tree.schedule_lazy_offers(filler, old, 100, filler_gen - 1, only_b, t1);
        assert_eq!((stale.scheduled, stale.superseded), (0, 1));
    }

    #[tokio::test(start_paused = true)]
    async fn lazy_offer_coalescing_stale_gen_pacing_and_cap_failsafe() {
        let mut node = build_simple_node("pt-lazy-coalesce").await;
        let key = make_contract_key(4);
        host_locally(&node.op_manager, &key);
        let (pk_a, addr_a, pkl_a) = add_connected_peer(
            &node.op_manager,
            28131,
            0.1,
            Some(crate::node::PLUMTREE_MIN_VERSION),
        );
        advertise_cohost(&node.op_manager, &pk_a, &key);

        let t0 = node.op_manager.ring.time_source.now();
        let h1 = [0x11; 32];
        let h2 = [0x22; 32];
        let h_stale = [0x99; 32];
        let gen1 = node.op_manager.broadcast_tree.alloc_write_gen();
        let gen2 = node.op_manager.broadcast_tree.alloc_write_gen();
        let gen3 = node.op_manager.broadcast_tree.alloc_write_gen();

        assert!(
            node.op_manager
                .broadcast_tree
                .schedule_lazy_offers(key, h1, 100, gen2, std::slice::from_ref(&pkl_a), t0)
                .overflow
                .is_empty()
        );

        // Stale out-of-order async completion (gen1 < gen2) must NOT overwrite h1.
        assert!(
            node.op_manager
                .broadcast_tree
                .schedule_lazy_offers(key, h_stale, 999, gen1, std::slice::from_ref(&pkl_a), t0)
                .overflow
                .is_empty()
        );

        // Newer write at t0 + 100ms coalesces in-place while preserving due_at = t0 + 250ms.
        tokio::time::advance(Duration::from_millis(100)).await;
        let t1 = node.op_manager.ring.time_source.now();
        assert!(
            node.op_manager
                .broadcast_tree
                .schedule_lazy_offers(key, h2, 200, gen3, std::slice::from_ref(&pkl_a), t1)
                .overflow
                .is_empty()
        );
        assert_eq!(node.op_manager.broadcast_tree.scheduled_offer_count(), 1);

        // Not due yet at t0 + 249ms.
        tokio::time::advance(Duration::from_millis(149)).await;
        tokio::task::yield_now().await;
        assert_eq!(node.op_manager.broadcast_tree.scheduled_offer_count(), 1);
        assert!(drain_node_events(&mut node.notifications).is_empty());

        // Due at t0 + 250ms: background flusher emits ONE OfferState carrying h2.
        tokio::time::advance(Duration::from_millis(1)).await;
        tokio::task::yield_now().await;
        assert_eq!(node.op_manager.broadcast_tree.scheduled_offer_count(), 0);
        assert_eq!(node.op_manager.broadcast_tree.pending_offer_count(), 1);

        let events = drain_node_events(&mut node.notifications);
        assert_eq!(
            count_update_msgs(&events, |t, m| {
                t == addr_a
                    && matches!(
                        m,
                        UpdateMsg::OfferState {
                            key: k,
                            state_hash,
                            total_size,
                            ..
                        } if *k == key && *state_hash == h2 && *total_size == 200
                    )
            }),
            1
        );

        // Let the first offer's pending slot & rate window expire cleanly.
        tokio::time::advance(PENDING_LAZY_OFFER_TTL + Duration::from_secs(1)).await;

        // Per-peer scheduler cap fail-safe: 69 contracts -> 64 scheduled, 5 overflow.
        let t_cap = node.op_manager.ring.time_source.now();
        let mut overflow_total = 0usize;
        for i in 0..(MAX_SCHEDULED_LAZY_OFFERS_PER_PEER + 5) {
            let ck = make_contract_key((100 + i) as u8);
            advertise_cohost(&node.op_manager, &pk_a, &ck);
            let g = node.op_manager.broadcast_tree.alloc_write_gen();
            let ov = node
                .op_manager
                .broadcast_tree
                .schedule_lazy_offers(
                    ck,
                    [i as u8; 32],
                    50,
                    g,
                    std::slice::from_ref(&pkl_a),
                    t_cap,
                )
                .overflow;
            overflow_total += ov.len();
        }
        assert_eq!(overflow_total, 5);
        assert_eq!(
            node.op_manager.broadcast_tree.scheduled_offer_count(),
            MAX_SCHEDULED_LAZY_OFFERS_PER_PEER
        );

        // Per-peer pending/rate pacing (16/peer) keeps the other 48 in
        // scheduled_lazy_offers (NEVER silently dropped!) until pending slots free.
        tokio::time::advance(LAZY_OFFER_DELAY).await;
        tokio::task::yield_now().await;
        assert_eq!(
            node.op_manager.broadcast_tree.pending_offer_count(),
            MAX_PENDING_LAZY_OFFERS_PER_PEER
        );
        assert_eq!(
            node.op_manager.broadcast_tree.scheduled_offer_count(),
            MAX_SCHEDULED_LAZY_OFFERS_PER_PEER - MAX_PENDING_LAZY_OFFERS_PER_PEER
        );
    }

    #[tokio::test(start_paused = true)]
    async fn pending_offer_ttl_expiry_fails_open_to_eager() {
        let mut node = build_simple_node("pt-pending-expiry").await;
        let key = make_contract_key(20);
        host_locally(&node.op_manager, &key);
        let (pk_a, addr_a, pkl_a) = add_connected_peer(
            &node.op_manager,
            28135,
            0.1,
            Some(crate::node::PLUMTREE_MIN_VERSION),
        );
        let (pk_b, _addr_b, _) = add_connected_peer(
            &node.op_manager,
            28136,
            0.2,
            Some(crate::node::PLUMTREE_MIN_VERSION),
        );
        advertise_cohost(&node.op_manager, &pk_a, &key);
        advertise_cohost(&node.op_manager, &pk_b, &key);

        node.op_manager
            .broadcast_tree
            .handle_inbound_broadcast_prune(&node.op_manager, key, addr_a);
        assert!(node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk_a));

        let g = node.op_manager.broadcast_tree.alloc_write_gen();
        let now = node.op_manager.ring.time_source.now();
        assert!(
            node.op_manager
                .broadcast_tree
                .schedule_lazy_offers(key, [0x44; 32], 100, g, &[pkl_a], now)
                .overflow
                .is_empty()
        );
        tokio::time::advance(LAZY_OFFER_DELAY).await;
        tokio::task::yield_now().await;
        assert_eq!(node.op_manager.broadcast_tree.pending_offer_count(), 1);
        let events = drain_node_events(&mut node.notifications);
        assert_eq!(
            count_update_msgs(&events, |t, m| {
                t == addr_a && matches!(m, UpdateMsg::OfferState { .. })
            }),
            1
        );

        // Advance past PENDING_LAZY_OFFER_TTL with ZERO manual calls: the live
        // background run_lazy_offer_flusher must wake automatically at 5s,
        // expire the unanswered pending offer, and promote A back to eager!
        tokio::time::advance(PENDING_LAZY_OFFER_TTL).await;
        tokio::task::yield_now().await;
        assert_eq!(node.op_manager.broadcast_tree.pending_offer_count(), 0);
        assert!(
            !node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk_a),
            "background flusher must wake at 5s TTL and promote peer to eager"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn lazy_offer_response_already_have_and_spoof_rejection() {
        let mut node = build_simple_node("pt-already-have").await;
        let key = make_contract_key(5);
        let wrong_key = make_contract_key(55);
        host_locally(&node.op_manager, &key);
        let (pk_a, addr_a, pkl_a) = add_connected_peer(
            &node.op_manager,
            28141,
            0.1,
            Some(crate::node::PLUMTREE_MIN_VERSION),
        );
        let (pk_b, addr_b, _) = add_connected_peer(
            &node.op_manager,
            28142,
            0.2,
            Some(crate::node::PLUMTREE_MIN_VERSION),
        );
        advertise_cohost(&node.op_manager, &pk_a, &key);
        advertise_cohost(&node.op_manager, &pk_b, &key);

        node.op_manager
            .broadcast_tree
            .handle_inbound_broadcast_prune(&node.op_manager, key, addr_a);
        assert!(node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk_a));

        let t0 = node.op_manager.ring.time_source.now();
        let g = node.op_manager.broadcast_tree.alloc_write_gen();
        assert!(
            node.op_manager
                .broadcast_tree
                .schedule_lazy_offers(key, [0x33; 32], 256, g, &[pkl_a], t0)
                .overflow
                .is_empty()
        );
        tokio::time::advance(LAZY_OFFER_DELAY).await;
        tokio::task::yield_now().await;
        assert_eq!(node.op_manager.broadcast_tree.scheduled_offer_count(), 0);
        assert_eq!(node.op_manager.broadcast_tree.pending_offer_count(), 1);

        let events = drain_node_events(&mut node.notifications);
        let offer_tx = events
            .iter()
            .find_map(|ev| match ev {
                NodeEvent::SendNetMessage { msg, .. } => match msg.as_ref() {
                    NetMessage::V1(NetMessageV1::Update(UpdateMsg::OfferState { id, .. })) => {
                        Some(*id)
                    }
                    _ => None,
                },
                #[allow(
                    clippy::wildcard_enum_match_arm,
                    reason = "test helper extracts OfferState tx"
                )]
                _ => None,
            })
            .expect("OfferState must be emitted");

        // Spoofed response from wrong peer must NOT consume the pending entry.
        handle_inbound_lazy_offer_response(
            node.op_manager.clone(),
            offer_tx,
            key,
            addr_b,
            &OfferDecision::AlreadyHave,
        );
        assert_eq!(node.op_manager.broadcast_tree.pending_offer_count(), 1);

        // Spoofed response with wrong key must NOT consume the pending entry.
        handle_inbound_lazy_offer_response(
            node.op_manager.clone(),
            offer_tx,
            wrong_key,
            addr_a,
            &OfferDecision::AlreadyHave,
        );
        assert_eq!(node.op_manager.broadcast_tree.pending_offer_count(), 1);

        // Matching AlreadyHave consumes entry, keeps peer lazy, emits no sync.
        handle_inbound_lazy_offer_response(
            node.op_manager.clone(),
            offer_tx,
            key,
            addr_a,
            &OfferDecision::AlreadyHave,
        );
        assert_eq!(node.op_manager.broadcast_tree.pending_offer_count(), 0);
        assert!(node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk_a));
        assert!(drain_node_events(&mut node.notifications).is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn lazy_offer_want_state_crdt_guard_vs_genuine_miss_and_deferred_heal() {
        let our_state = vec![0x77; 128];
        let our_summary = vec![0x55; 16];
        let snap = Arc::new(Mutex::new(MockSnapshotBehavior::Ok(
            our_state.clone(),
            our_summary.clone(),
        )));
        let delta = Arc::new(Mutex::new(MockDeltaBehavior::Empty));
        let mut node = build_test_node("pt-want-state", snap, Arc::clone(&delta)).await;

        let key = make_contract_key(6);
        host_locally(&node.op_manager, &key);

        let (pk_a, addr_a, _pkl_a) = add_connected_peer(
            &node.op_manager,
            28151,
            0.1,
            Some(crate::node::PLUMTREE_MIN_VERSION),
        );
        let (pk_b, _addr_b, _pkl_b) = add_connected_peer(
            &node.op_manager,
            28152,
            0.2,
            Some(crate::node::PLUMTREE_MIN_VERSION),
        );
        advertise_cohost(&node.op_manager, &pk_a, &key);
        advertise_cohost(&node.op_manager, &pk_b, &key);

        node.op_manager
            .broadcast_tree
            .handle_inbound_broadcast_prune(&node.op_manager, key, addr_a);
        assert!(node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk_a));

        // Case A: WantState with equal summary -> stays lazy, zero SyncStateToPeer.
        let tx_a = Transaction::new::<UpdateMsg>();
        assert!(node.op_manager.broadcast_tree.register_pending_lazy_offer(
            tx_a,
            key,
            pk_a.clone(),
            addr_a,
            node.op_manager.ring.time_source.now()
        ));
        handle_inbound_lazy_offer_response(
            node.op_manager.clone(),
            tx_a,
            key,
            addr_a,
            &OfferDecision::WantState {
                receiver_summary: Some(our_summary.clone()),
            },
        );
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(10)).await;
        assert!(node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk_a));
        assert!(drain_node_events(&mut node.notifications).is_empty());

        // Case B: WantState with different summary yielding empty CRDT delta -> stays lazy!
        let tx_b = Transaction::new::<UpdateMsg>();
        assert!(node.op_manager.broadcast_tree.register_pending_lazy_offer(
            tx_b,
            key,
            pk_a.clone(),
            addr_a,
            node.op_manager.ring.time_source.now()
        ));
        handle_inbound_lazy_offer_response(
            node.op_manager.clone(),
            tx_b,
            key,
            addr_a,
            &OfferDecision::WantState {
                receiver_summary: Some(vec![0x99; 16]),
            },
        );
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(10)).await;
        assert!(node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk_a));
        assert!(drain_node_events(&mut node.notifications).is_empty());

        // Case C: Concurrency saturation (> 2 per peer) queues deferred heal
        // rather than dropping it, then drains & heals once permits release!
        *delta.lock() = MockDeltaBehavior::NonEmpty(vec![0x42; 12]);
        let p1 = node
            .op_manager
            .broadcast_tree
            .try_acquire_graft_heal_permit(&pk_a)
            .expect("permit 1");
        let p2 = node
            .op_manager
            .broadcast_tree
            .try_acquire_graft_heal_permit(&pk_a)
            .expect("permit 2");
        assert!(
            node.op_manager
                .broadcast_tree
                .try_acquire_graft_heal_permit(&pk_a)
                .is_none(),
            "3rd concurrent heal for one peer must hit per-peer cap"
        );
        let tx_def = Transaction::new::<UpdateMsg>();
        assert!(node.op_manager.broadcast_tree.register_pending_lazy_offer(
            tx_def,
            key,
            pk_a.clone(),
            addr_a,
            node.op_manager.ring.time_source.now()
        ));
        handle_inbound_lazy_offer_response(
            node.op_manager.clone(),
            tx_def,
            key,
            addr_a,
            &OfferDecision::WantState {
                receiver_summary: Some(vec![0x88; 16]),
            },
        );
        assert_eq!(
            node.op_manager.broadcast_tree.deferred_graft_heal_count(),
            1
        );
        drop(p1);
        drop(p2);

        let ev = tokio::time::timeout(
            Duration::from_secs(2),
            node.notifications.notifications_receiver.recv(),
        )
        .await
        .expect("deferred graft heal must emit SyncStateToPeer once permits release")
        .expect("channel open");
        match ev {
            either::Either::Right(NodeEvent::SyncStateToPeer {
                key: ev_key,
                target,
                ..
            }) => {
                assert_eq!(ev_key, key);
                assert_eq!(target, addr_a);
            }
            #[allow(
                clippy::wildcard_enum_match_arm,
                reason = "test asserts exact targeted SyncStateToPeer event"
            )]
            other => panic!("expected targeted SyncStateToPeer, got {other:?}"),
        }
        assert!(!node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk_a));
        assert_eq!(
            node.op_manager.broadcast_tree.deferred_graft_heal_count(),
            0
        );

        // Case D: Delta error fails open to graft + heal as well.
        tokio::time::advance(GRAFT_IMMUNITY_DURATION + Duration::from_secs(1)).await;
        node.op_manager
            .broadcast_tree
            .handle_inbound_broadcast_prune(&node.op_manager, key, addr_a);
        assert!(node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk_a));
        *delta.lock() = MockDeltaBehavior::Err;
        let tx_err = Transaction::new::<UpdateMsg>();
        assert!(node.op_manager.broadcast_tree.register_pending_lazy_offer(
            tx_err,
            key,
            pk_a.clone(),
            addr_a,
            node.op_manager.ring.time_source.now()
        ));
        handle_inbound_lazy_offer_response(
            node.op_manager.clone(),
            tx_err,
            key,
            addr_a,
            &OfferDecision::WantState {
                receiver_summary: Some(vec![0x88; 16]),
            },
        );
        let ev_err = tokio::time::timeout(
            Duration::from_secs(2),
            node.notifications.notifications_receiver.recv(),
        )
        .await
        .expect("delta err must emit SyncStateToPeer")
        .expect("channel open");
        assert!(matches!(
            ev_err,
            either::Either::Right(NodeEvent::SyncStateToPeer {
                key: ev_key,
                target,
                ..
            }) if ev_key == key && target == addr_a
        ));
        assert!(!node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk_a));
    }

    #[tokio::test(start_paused = true)]
    async fn disconnect_repairs_sender_and_receiver_sides_and_continues_past_64() {
        let mut node = build_simple_node("pt-disconnect-repair").await;
        let key_sender = make_contract_key(7);
        let key_recv = make_contract_key(8);
        host_locally(&node.op_manager, &key_sender);
        host_locally(&node.op_manager, &key_recv);

        let (pk_a, addr_a, _) = add_connected_peer(
            &node.op_manager,
            28161,
            0.1,
            Some(crate::node::PLUMTREE_MIN_VERSION),
        );
        let (pk_b, addr_b, _) = add_connected_peer(
            &node.op_manager,
            28162,
            0.2,
            Some(crate::node::PLUMTREE_MIN_VERSION),
        );
        let (pk_c, addr_c, _) = add_connected_peer(
            &node.op_manager,
            28163,
            0.3,
            Some(crate::node::PLUMTREE_MIN_VERSION),
        );
        for k in [&key_sender, &key_recv] {
            advertise_cohost(&node.op_manager, &pk_a, k);
            advertise_cohost(&node.op_manager, &pk_b, k);
            advertise_cohost(&node.op_manager, &pk_c, k);
        }

        // Also seed 70 extra receiver-side pruned contracts so disconnect
        // exercises MAX_GRAFTS_PER_DISCONNECT (64) + paced continuation (7 more)!
        let mut extra_keys = Vec::new();
        for i in 0..70u8 {
            let ck = make_contract_key(120 + i);
            host_locally(&node.op_manager, &ck);
            advertise_cohost(&node.op_manager, &pk_a, &ck);
            advertise_cohost(&node.op_manager, &pk_b, &ck);
            node.op_manager.broadcast_tree.record_first_arrival(
                ck.id(),
                8000 + i as u64,
                addr_a,
                node.op_manager.ring.time_source.now(),
            );
            node.op_manager
                .broadcast_tree
                .maybe_send_prune_on_duplicate(&node.op_manager, ck, addr_b, 8000 + i as u64, true);
            extra_keys.push(ck);
        }

        // Sender side on key_sender: A eager, B & C lazy.
        node.op_manager
            .broadcast_tree
            .handle_inbound_broadcast_prune(&node.op_manager, key_sender, addr_b);
        node.op_manager
            .broadcast_tree
            .handle_inbound_broadcast_prune(&node.op_manager, key_sender, addr_c);

        // Receiver side on key_recv: A active, B & C outbound-pruned.
        node.op_manager.broadcast_tree.record_first_arrival(
            key_recv.id(),
            7001,
            addr_a,
            node.op_manager.ring.time_source.now(),
        );
        node.op_manager
            .broadcast_tree
            .maybe_send_prune_on_duplicate(&node.op_manager, key_recv, addr_b, 7001, true);
        node.op_manager
            .broadcast_tree
            .maybe_send_prune_on_duplicate(&node.op_manager, key_recv, addr_c, 7001, true);
        let _ = drain_node_events(&mut node.notifications);

        // Disconnect A.
        let _ = node
            .op_manager
            .ring
            .prune_connection(
                crate::node::PeerId::new(pk_a.clone(), addr_a),
                crate::tracing::DisconnectReason::RemoteDropped,
            )
            .await;
        node.op_manager.on_ring_connection_lost(&pk_a);

        // First pass must have capped grafts at 64 and queued the remainder!
        let batch1 = drain_node_events(&mut node.notifications);
        let grafts1 = count_update_msgs(&batch1, |_, m| {
            matches!(m, UpdateMsg::BroadcastGraft { .. })
        });
        assert_eq!(grafts1, MAX_GRAFTS_PER_DISCONNECT);
        assert!(
            node.op_manager.broadcast_tree.pending_repair_count() > 0,
            "contracts beyond 64 must be queued for continuation repair"
        );

        // Advance one pacing tick -> flusher repairs the remaining 7 contracts!
        tokio::time::advance(LAZY_OFFER_TICK_INTERVAL).await;
        tokio::task::yield_now().await;
        tokio::time::advance(LAZY_OFFER_TICK_INTERVAL).await;
        tokio::task::yield_now().await;
        let batch2 = drain_node_events(&mut node.notifications);
        let grafts2 = count_update_msgs(&batch2, |_, m| {
            matches!(m, UpdateMsg::BroadcastGraft { .. })
        });
        assert_eq!(grafts1 + grafts2, 71);
        assert_eq!(node.op_manager.broadcast_tree.pending_repair_count(), 0);

        let expected_winner = if pk_b < pk_c { &pk_b } else { &pk_c };
        let expected_other = if pk_b < pk_c { &pk_c } else { &pk_b };
        assert!(
            !node
                .op_manager
                .broadcast_tree
                .is_peer_lazy(key_sender.id(), expected_winner)
        );
        assert!(
            node.op_manager
                .broadcast_tree
                .is_peer_lazy(key_sender.id(), expected_other)
        );
        assert!(
            !node
                .op_manager
                .broadcast_tree
                .is_outbound_pruned(key_recv.id(), expected_winner)
        );
        for ck in &extra_keys {
            assert!(
                !node
                    .op_manager
                    .broadcast_tree
                    .is_outbound_pruned(ck.id(), &pk_b)
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn hosting_changes_and_mid_message_disconnect_race_maintain_invariants() {
        let node = build_simple_node("pt-hosting-churn").await;
        let key = make_contract_key(9);
        host_locally(&node.op_manager, &key);
        let (pk_a, addr_a, _) = add_connected_peer(
            &node.op_manager,
            28171,
            0.1,
            Some(crate::node::PLUMTREE_MIN_VERSION),
        );
        let (pk_b, addr_b, _) = add_connected_peer(
            &node.op_manager,
            28172,
            0.2,
            Some(crate::node::PLUMTREE_MIN_VERSION),
        );
        advertise_cohost(&node.op_manager, &pk_a, &key);
        advertise_cohost(&node.op_manager, &pk_b, &key);

        node.op_manager
            .broadcast_tree
            .handle_inbound_broadcast_prune(&node.op_manager, key, addr_b);
        assert!(node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk_b));

        // Re-announcing an ALREADY-hosted contract produces newly_added = []
        // and must NOT wipe B's lazy state (prevents control-rate-limit bypass).
        let res_dup_add = node.op_manager.neighbor_hosting.handle_message_at(
            &pk_b,
            NeighborHostingMessage::HostingAnnounce {
                added: vec![*key.id()],
                removed: vec![],
                is_response: true,
            },
            node.op_manager.interest_manager.now().into_std(),
        );
        assert!(res_dup_add.newly_added.is_empty());
        assert!(res_dup_add.actually_removed.is_empty());
        node.op_manager.broadcast_tree.on_peer_hosting_changes(
            &node.op_manager,
            &pk_b,
            &res_dup_add.newly_added,
            &res_dup_add.actually_removed,
        );
        assert!(
            node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk_b),
            "re-announcing an already-hosted contract must not wipe lazy state"
        );

        // A retracts via HostingAnnounce -> actually_removed = [key] -> B promoted!
        let res_retract = node.op_manager.neighbor_hosting.handle_message_at(
            &pk_a,
            NeighborHostingMessage::HostingAnnounce {
                added: vec![],
                removed: vec![*key.id()],
                is_response: false,
            },
            node.op_manager.interest_manager.now().into_std(),
        );
        assert_eq!(res_retract.actually_removed, vec![*key.id()]);
        node.op_manager.broadcast_tree.on_peer_hosting_changes(
            &node.op_manager,
            &pk_a,
            &res_retract.newly_added,
            &res_retract.actually_removed,
        );
        assert!(
            !node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk_b),
            "retraction of sole eager peer must promote remaining lazy peer"
        );

        // Re-add A, prune A, then B sends empty HostingStateResponse -> A promoted!
        advertise_cohost(&node.op_manager, &pk_a, &key);
        tokio::time::advance(GRAFT_IMMUNITY_DURATION + Duration::from_secs(1)).await;
        node.op_manager
            .broadcast_tree
            .handle_inbound_broadcast_prune(&node.op_manager, key, addr_a);
        assert!(node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk_a));
        let res_snap = node.op_manager.neighbor_hosting.handle_message_at(
            &pk_b,
            NeighborHostingMessage::HostingStateResponse { contracts: vec![] },
            node.op_manager.interest_manager.now().into_std(),
        );
        assert_eq!(res_snap.actually_removed, vec![*key.id()]);
        node.op_manager.broadcast_tree.on_peer_hosting_changes(
            &node.op_manager,
            &pk_b,
            &res_snap.newly_added,
            &res_snap.actually_removed,
        );
        assert!(
            !node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk_a),
            "snapshot dropping sole eager peer must promote remaining lazy peer"
        );

        // Mid-message disconnect race: B re-adds key, prune A, then B's
        // retraction races with B's disconnect (`on_peer_disconnected_reconcile_tracked`).
        advertise_cohost(&node.op_manager, &pk_b, &key);
        tokio::time::advance(GRAFT_IMMUNITY_DURATION + Duration::from_secs(1)).await;
        node.op_manager
            .broadcast_tree
            .handle_inbound_broadcast_prune(&node.op_manager, key, addr_a);
        assert!(node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk_a));
        let _ = node
            .op_manager
            .ring
            .prune_connection(
                crate::node::PeerId::new(pk_b.clone(), addr_b),
                crate::tracing::DisconnectReason::RemoteDropped,
            )
            .await;
        node.op_manager.neighbor_hosting.on_peer_disconnected(&pk_b);
        node.op_manager
            .broadcast_tree
            .on_peer_disconnected_reconcile_tracked(&node.op_manager, &pk_b);
        assert!(
            !node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk_a),
            "mid-message disconnect reconciliation must restore MIN_EAGER_PEERS = 1"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn spoofed_non_cohost_unhosted_and_rate_limit_rejected() {
        let node = build_simple_node("pt-security-gates").await;
        let hosted_key = make_contract_key(10);
        let unhosted_key = make_contract_key(19);
        host_locally(&node.op_manager, &hosted_key);

        let (pk_honest, _addr_honest, _) = add_connected_peer(
            &node.op_manager,
            28181,
            0.1,
            Some(crate::node::PLUMTREE_MIN_VERSION),
        );
        let (pk_attacker, addr_attacker, _) = add_connected_peer(
            &node.op_manager,
            28182,
            0.2,
            Some(crate::node::PLUMTREE_MIN_VERSION),
        );
        advertise_cohost(&node.op_manager, &pk_honest, &hosted_key);
        advertise_cohost(&node.op_manager, &pk_honest, &unhosted_key);
        advertise_cohost(&node.op_manager, &pk_attacker, &unhosted_key);

        // Non-co-host prune on hosted_key is dropped.
        node.op_manager
            .broadcast_tree
            .handle_inbound_broadcast_prune(&node.op_manager, hosted_key, addr_attacker);
        assert!(
            !node
                .op_manager
                .broadcast_tree
                .is_peer_lazy(hosted_key.id(), &pk_attacker)
        );

        // Unhosted contract prune is dropped (blocks lazy_peers LRU eviction DoS).
        node.op_manager
            .broadcast_tree
            .handle_inbound_broadcast_prune(&node.op_manager, unhosted_key, addr_attacker);
        assert!(
            !node
                .op_manager
                .broadcast_tree
                .is_peer_lazy(unhosted_key.id(), &pk_attacker),
            "unhosted contract prune must be dropped"
        );

        // Advance past control rate window, then verify 64/s cap on hosted contracts.
        tokio::time::advance(CONTROL_RATE_WINDOW + Duration::from_millis(10)).await;
        for i in 0..70u8 {
            let ck = make_contract_key(100 + i);
            host_locally(&node.op_manager, &ck);
            advertise_cohost(&node.op_manager, &pk_honest, &ck);
            advertise_cohost(&node.op_manager, &pk_attacker, &ck);
            node.op_manager
                .broadcast_tree
                .handle_inbound_broadcast_prune(&node.op_manager, ck, addr_attacker);
        }
        let mut lazy_count = 0usize;
        for i in 0..70u8 {
            let ck = make_contract_key(100 + i);
            if node
                .op_manager
                .broadcast_tree
                .is_peer_lazy(ck.id(), &pk_attacker)
            {
                lazy_count += 1;
            }
        }
        assert_eq!(
            lazy_count, MAX_CONTROL_MSGS_PER_PEER_PER_SEC as usize,
            "inbound control rate limit must cap prunes at 64/s per peer"
        );

        // cancel_peer_addr scrubs pending offers, scheduled offers, streaks, and recent_first_senders.
        node.op_manager.broadcast_tree.record_first_arrival(
            hosted_key.id(),
            5555,
            addr_attacker,
            node.op_manager.ring.time_source.now(),
        );
        node.op_manager
            .broadcast_tree
            .cancel_peer_addr(addr_attacker);
        assert!(
            node.op_manager
                .broadcast_tree
                .state
                .lock()
                .recent_first_senders
                .is_empty()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn mixed_version_interop_pre_floor_stays_eager() {
        let mut node = build_simple_node("pt-mixed-version").await;
        let key = make_contract_key(11);
        host_locally(&node.op_manager, &key);
        let pre_floor_version = (
            crate::node::PLUMTREE_MIN_VERSION.0,
            crate::node::PLUMTREE_MIN_VERSION.1,
            crate::node::PLUMTREE_MIN_VERSION.2 - 1,
        );
        let (pk_old, addr_old, pkl_old) =
            add_connected_peer(&node.op_manager, 28191, 0.1, Some(pre_floor_version));
        let (pk_new, addr_new, pkl_new) = add_connected_peer(
            &node.op_manager,
            28192,
            0.2,
            Some(crate::node::PLUMTREE_MIN_VERSION),
        );
        advertise_cohost(&node.op_manager, &pk_old, &key);
        advertise_cohost(&node.op_manager, &pk_new, &key);

        node.op_manager.broadcast_tree.record_first_arrival(
            key.id(),
            9001,
            addr_new,
            node.op_manager.ring.time_source.now(),
        );
        node.op_manager
            .broadcast_tree
            .maybe_send_prune_on_duplicate(&node.op_manager, key, addr_old, 9001, true);
        assert!(drain_node_events(&mut node.notifications).is_empty());

        node.op_manager
            .broadcast_tree
            .handle_inbound_broadcast_prune(&node.op_manager, key, addr_old);
        assert!(
            !node
                .op_manager
                .broadcast_tree
                .is_peer_lazy(key.id(), &pk_old)
        );

        let now = node.op_manager.ring.time_source.now();
        let (eager, lazy) = node.op_manager.broadcast_tree.partition_targets(
            key.id(),
            &[pkl_old, pkl_new],
            &node.op_manager.ring.connection_manager,
            now,
        );
        assert_eq!(eager.len(), 2);
        assert!(lazy.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn lazy_entry_expires_after_idle_ttl() {
        let node = build_simple_node("pt-idle-ttl").await;
        let key = make_contract_key(12);
        host_locally(&node.op_manager, &key);
        let (pk_a, addr_a, pkl_a) = add_connected_peer(
            &node.op_manager,
            28201,
            0.1,
            Some(crate::node::PLUMTREE_MIN_VERSION),
        );
        let (pk_b, _addr_b, pkl_b) = add_connected_peer(
            &node.op_manager,
            28202,
            0.2,
            Some(crate::node::PLUMTREE_MIN_VERSION),
        );
        advertise_cohost(&node.op_manager, &pk_a, &key);
        advertise_cohost(&node.op_manager, &pk_b, &key);

        node.op_manager
            .broadcast_tree
            .handle_inbound_broadcast_prune(&node.op_manager, key, addr_a);
        assert!(node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk_a));

        tokio::time::advance(LAZY_ENTRY_IDLE_TTL + Duration::from_secs(1)).await;
        let now = node.op_manager.ring.time_source.now();
        let (eager, lazy) = node.op_manager.broadcast_tree.partition_targets(
            key.id(),
            &[pkl_a, pkl_b],
            &node.op_manager.ring.connection_manager,
            now,
        );
        assert_eq!(eager.len(), 2);
        assert!(lazy.is_empty());
        assert!(!node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk_a));
    }

    #[tokio::test(start_paused = true)]
    async fn verify_soon_stale_verdict_promotes_lazy_peer() {
        let node = build_simple_node("pt-verify-soon").await;
        let key = make_contract_key(15);
        host_locally(&node.op_manager, &key);
        let (pk_a, addr_a, _) = add_connected_peer(
            &node.op_manager,
            28205,
            0.1,
            Some(crate::node::PLUMTREE_MIN_VERSION),
        );
        let (pk_b, _addr_b, _) = add_connected_peer(
            &node.op_manager,
            28206,
            0.2,
            Some(crate::node::PLUMTREE_MIN_VERSION),
        );
        advertise_cohost(&node.op_manager, &pk_a, &key);
        advertise_cohost(&node.op_manager, &pk_b, &key);

        node.op_manager
            .broadcast_tree
            .handle_inbound_broadcast_prune(&node.op_manager, key, addr_a);
        assert!(node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk_a));

        crate::operations::update::verify_soon::on_summary_comparison(
            &node.op_manager,
            &key,
            &PeerKey::from(pk_a.clone()),
            true,
            crate::ring::futile_repair::OutcomeEvidence::Verdict,
            &[1, 2, 3],
        );
        assert!(
            !node.op_manager.broadcast_tree.is_peer_lazy(key.id(), &pk_a),
            "stale Verdict comparison must promote lazy peer back to eager"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn four_node_cycle_converges_and_link_kill_repairs() {
        let mut nodes = vec![
            build_simple_node("pt-cycle-0").await,
            build_simple_node("pt-cycle-1").await,
            build_simple_node("pt-cycle-2").await,
            build_simple_node("pt-cycle-3").await,
        ];
        let key = make_contract_key(13);
        for n in &nodes {
            host_locally(&n.op_manager, &key);
        }
        let keypairs: Vec<TransportKeypair> = (0..4).map(|_| TransportKeypair::new()).collect();
        let addrs: Vec<SocketAddr> = (0..4)
            .map(|i| SocketAddr::from(([127, 0, 0, 1], 28210 + i as u16)))
            .collect();
        let locs = [0.1, 0.35, 0.6, 0.85];

        let edges = [(0, 1), (1, 2), (2, 3), (3, 0)];
        for &(u, v) in &edges {
            for (src, dst) in [(u, v), (v, u)] {
                let dst_pk = keypairs[dst].public().clone();
                nodes[src]
                    .op_manager
                    .ring
                    .connection_manager
                    .add_connection(Location::new(locs[dst]), addrs[dst], dst_pk.clone(), false);
                nodes[src]
                    .op_manager
                    .ring
                    .connection_manager
                    .record_remote_version(addrs[dst], Some(crate::node::PLUMTREE_MIN_VERSION));
                advertise_cohost(&nodes[src].op_manager, &dst_pk, &key);
            }
        }

        // N2 receives first from N1, then duplicate streaming broadcast from N3 -> prunes N3.
        nodes[2].op_manager.broadcast_tree.record_first_arrival(
            key.id(),
            4001,
            addrs[1],
            nodes[2].op_manager.ring.time_source.now(),
        );
        nodes[2]
            .op_manager
            .broadcast_tree
            .maybe_send_prune_on_duplicate(&nodes[2].op_manager, key, addrs[3], 4001, true);
        let n2_events = drain_node_events(&mut nodes[2].notifications);
        assert_eq!(
            count_update_msgs(&n2_events, |t, m| {
                t == addrs[3] && matches!(m, UpdateMsg::BroadcastPrune { .. })
            }),
            1,
            "N2 must prune redundant edge from N3"
        );

        // Deliver N2's BroadcastPrune to N3.
        nodes[3]
            .op_manager
            .broadcast_tree
            .handle_inbound_broadcast_prune(&nodes[3].op_manager, key, addrs[2]);
        assert!(
            nodes[3]
                .op_manager
                .broadcast_tree
                .is_peer_lazy(key.id(), keypairs[2].public()),
            "N3 must demote N2 to lazy"
        );

        // Verify N3's fan-out pushes eagerly to N0 and schedules lazy OfferState for N2.
        let pkl_n0 = PeerKeyLocation::new(keypairs[0].public().clone(), addrs[0]);
        let pkl_n2 = PeerKeyLocation::new(keypairs[2].public().clone(), addrs[2]);
        let (eager, lazy) = nodes[3].op_manager.broadcast_tree.partition_targets(
            key.id(),
            &[pkl_n0, pkl_n2],
            &nodes[3].op_manager.ring.connection_manager,
            nodes[3].op_manager.ring.time_source.now(),
        );
        assert_eq!(eager.len(), 1);
        assert_eq!(eager[0].pub_key(), keypairs[0].public());
        assert_eq!(lazy.len(), 1);
        assert_eq!(lazy[0].pub_key(), keypairs[2].public());

        // Kill link N1-N2 -> N2 emits BroadcastGraft to N3.
        let _ = nodes[2]
            .op_manager
            .ring
            .prune_connection(
                crate::node::PeerId::new(keypairs[1].public().clone(), addrs[1]),
                crate::tracing::DisconnectReason::RemoteDropped,
            )
            .await;
        nodes[2]
            .op_manager
            .on_ring_connection_lost(keypairs[1].public());
        let graft_events = drain_node_events(&mut nodes[2].notifications);
        assert_eq!(
            count_update_msgs(&graft_events, |t, m| {
                t == addrs[3] && matches!(m, UpdateMsg::BroadcastGraft { key: k, .. } if *k == key)
            }),
            1,
            "N2 must graft N3 when eager parent N1 disconnects"
        );

        nodes[3]
            .op_manager
            .broadcast_tree
            .handle_inbound_broadcast_graft(&nodes[3].op_manager, key, addrs[2]);
        assert!(
            !nodes[3]
                .op_manager
                .broadcast_tree
                .is_peer_lazy(key.id(), keypairs[2].public()),
            "N3 must promote N2 back to eager on BroadcastGraft"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn scale_200_peer_hub_bounds_and_deterministic_partition() {
        let mut node = build_test_node_with_max_connections(
            "pt-scale-200",
            Some(256),
            Arc::new(Mutex::new(MockSnapshotBehavior::Ok(
                vec![0xAA; 64],
                vec![0x11; 16],
            ))),
            Arc::new(Mutex::new(MockDeltaBehavior::NonEmpty(vec![0x22; 8]))),
        )
        .await;
        let key = make_contract_key(14);
        host_locally(&node.op_manager, &key);
        let mut targets = Vec::with_capacity(200);
        let mut addrs = Vec::with_capacity(200);
        let mut pks = Vec::with_capacity(200);

        for i in 0..200u16 {
            let (pk, addr, pkl) = add_connected_peer(
                &node.op_manager,
                28300 + i,
                (i as f64) / 200.0,
                Some(crate::node::PLUMTREE_MIN_VERSION),
            );
            advertise_cohost(&node.op_manager, &pk, &key);
            pks.push(pk);
            addrs.push(addr);
            targets.push(pkl);
        }

        // Prune all 200 peers: first 199 accepted, 200th refused by MIN_EAGER_PEERS = 1.
        for addr in &addrs {
            node.op_manager
                .broadcast_tree
                .handle_inbound_broadcast_prune(&node.op_manager, key, *addr);
        }
        let now = node.op_manager.ring.time_source.now();
        let (eager, lazy) = node.op_manager.broadcast_tree.partition_targets(
            key.id(),
            &targets,
            &node.op_manager.ring.connection_manager,
            now,
        );
        assert_eq!(eager.len(), 1);
        assert_eq!(eager[0].pub_key(), &pks[199]);
        assert_eq!(lazy.len(), 199);

        // Schedule lazy offers for all 199 distinct peers, then verify the live
        // background flusher drains in bounded 64-offer ticks (64+64+64+7).
        let state = WrappedState::new(vec![0x5A; 512]);
        let state_hash = crate::operations::update::stream_offer::state_blake3_hash(state.as_ref());
        let g = node.op_manager.broadcast_tree.alloc_write_gen();
        let overflow = node
            .op_manager
            .broadcast_tree
            .schedule_lazy_offers(key, state_hash, state.as_ref().len() as u64, g, &lazy, now)
            .overflow;
        assert!(overflow.is_empty());
        assert_eq!(node.op_manager.broadcast_tree.scheduled_offer_count(), 199);

        tokio::time::advance(LAZY_OFFER_DELAY).await;
        tokio::task::yield_now().await;
        assert_eq!(node.op_manager.broadcast_tree.scheduled_offer_count(), 135);

        tokio::time::advance(LAZY_OFFER_TICK_INTERVAL).await;
        tokio::task::yield_now().await;
        assert_eq!(node.op_manager.broadcast_tree.scheduled_offer_count(), 71);

        tokio::time::advance(LAZY_OFFER_TICK_INTERVAL).await;
        tokio::task::yield_now().await;
        assert_eq!(node.op_manager.broadcast_tree.scheduled_offer_count(), 7);

        tokio::time::advance(LAZY_OFFER_TICK_INTERVAL).await;
        tokio::task::yield_now().await;
        assert_eq!(node.op_manager.broadcast_tree.scheduled_offer_count(), 0);

        let events = drain_node_events(&mut node.notifications);
        assert_eq!(
            count_update_msgs(&events, |_, m| matches!(m, UpdateMsg::OfferState { .. })),
            199
        );
    }

    #[tokio::test(start_paused = true)]
    async fn due_time_ordering_and_graft_security_gates() {
        let node = build_simple_node("pt-fairness-graft-gates").await;
        let key_low = make_contract_key(1);
        let key_high = make_contract_key(250);
        host_locally(&node.op_manager, &key_low);
        host_locally(&node.op_manager, &key_high);

        let (pk_a, addr_a, pkl_a) = add_connected_peer(
            &node.op_manager,
            28401,
            0.1,
            Some(crate::node::PLUMTREE_MIN_VERSION),
        );
        let pre_floor_version = (
            crate::node::PLUMTREE_MIN_VERSION.0,
            crate::node::PLUMTREE_MIN_VERSION.1,
            crate::node::PLUMTREE_MIN_VERSION.2 - 1,
        );
        let (pk_old, addr_old, _) =
            add_connected_peer(&node.op_manager, 28402, 0.2, Some(pre_floor_version));
        advertise_cohost(&node.op_manager, &pk_a, &key_low);
        advertise_cohost(&node.op_manager, &pk_a, &key_high);
        advertise_cohost(&node.op_manager, &pk_old, &key_low);

        // Schedule key_high FIRST (earlier due_at), then key_low 50ms later.
        let t0 = node.op_manager.ring.time_source.now();
        let g1 = node.op_manager.broadcast_tree.alloc_write_gen();
        let g2 = node.op_manager.broadcast_tree.alloc_write_gen();
        assert!(
            node.op_manager
                .broadcast_tree
                .schedule_lazy_offers(
                    key_high,
                    [0xAA; 32],
                    64,
                    g1,
                    std::slice::from_ref(&pkl_a),
                    t0
                )
                .overflow
                .is_empty()
        );
        let t1 = t0 + Duration::from_millis(50);
        assert!(
            node.op_manager
                .broadcast_tree
                .schedule_lazy_offers(key_low, [0xBB; 32], 64, g2, &[pkl_a], t1)
                .overflow
                .is_empty()
        );

        // At t1 + 250ms both are due; taking max_batch = 1 MUST pick key_high
        // (older due_at) rather than key_low (smaller key bytes).
        let (due, _, has_deferred) = node
            .op_manager
            .broadcast_tree
            .take_due_lazy_offers(t1 + LAZY_OFFER_DELAY, 1);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].key, key_high, "oldest due_at must drain first");
        assert!(has_deferred);

        // BroadcastGraft on an already-eager peer must NOT pollute graft_immunity LRU.
        node.op_manager
            .broadcast_tree
            .handle_inbound_broadcast_graft(&node.op_manager, key_low, addr_a);
        assert!(
            node.op_manager
                .broadcast_tree
                .state
                .lock()
                .graft_immunity
                .is_empty(),
            "graft on already-eager peer must not insert into graft_immunity"
        );

        // BroadcastGraft from pre-floor peer is dropped cleanly.
        node.op_manager
            .broadcast_tree
            .handle_inbound_broadcast_graft(&node.op_manager, key_low, addr_old);
        assert!(
            node.op_manager
                .broadcast_tree
                .state
                .lock()
                .graft_immunity
                .is_empty()
        );
    }
}
