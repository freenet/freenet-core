//! Priority-tiered, per-contract fair queuing for the WASM executor event loop.
//!
//! Prevents a single contract from monopolizing the sequential event loop, AND
//! prevents best-effort background work (placement-migration caching,
//! interest-sync summaries, renewal) from starving a node's own client requests
//! (issue #4534).
//!
//! # Design
//!
//! Two layers of fairness:
//!
//! 1. **Across priority classes** ([`Priority`]) — events are bucketed into one
//!    [`PriorityTier`] per class. [`FairEventQueue::pop`] serves `ClientLocal`
//!    before `NetworkRelay`, and `NetworkRelay` before `Background`, with a
//!    bounded anti-starvation floor for each lower tier. Admission
//!    ([`FairEventQueue::try_push`]) reserves `CLIENT_LOCAL_RESERVE` slots that
//!    only `ClientLocal` may use, and [`FairEventQueue::evict_background`] sheds
//!    queued background work to make room for higher-priority events, taking it
//!    first from the key with the most loop time charged.
//! 2. **Within a class** — each tier keeps one queue per key (a contract, the
//!    delegate a client request is addressed to, or a shared queue for events
//!    with neither, such as disconnects) and shares the loop's TIME between
//!    them: the loop charges the wall time it spent on each event to its key
//!    ([`FairEventQueue::charge_last_popped`], and
//!    [`FairEventQueue::charge_resumed`] for a resumed deferral) and the tier
//!    serves the key with the least time charged (see `PriorityTier`).
//!    Per-event round-robin gave a contract whose events each take a second the
//!    same number of turns as one whose events take a millisecond, and so
//!    nearly all of the loop's time. With equal charges the order is the
//!    per-event round-robin it replaced.
//!
//! Events are rejected with a [`RejectedEvent`] when:
//! - the per-key-per-tier queue has reached `MAX_QUEUED_PER_CONTRACT`,
//! - a sub-`ClientLocal` push would cross the soft cap
//!   (`MAX_TOTAL_FAIR_QUEUE - CLIENT_LOCAL_RESERVE`), or
//! - any push would cross the hard `MAX_TOTAL_FAIR_QUEUE` cap.
//!
//! The caller is responsible for sending an appropriate error response for
//! rejected events (see `send_queue_full_response` in `contract.rs`); a shed
//! `Background` event is a best-effort drop that re-emits on its next cycle.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use freenet_stdlib::prelude::{ContractInstanceId, DelegateKey};

use super::handler::{ContractHandlerEvent, EventId};

/// Maximum events queued per contract before rejection.
/// A legitimate contract under load might have 10-20 pending operations.
/// 100 allows burst headroom (5-10x) while catching abuse.
pub(super) const MAX_QUEUED_PER_CONTRACT: usize = 100;

// The per-contract merge budget (#6190) charges after the merge, so merges
// admitted on the last token run up a debt it carries down to minus its burst.
// Keep this per-tier queue bound well under the burst so queued-but-uncharged
// debt cannot reach the floor. Work admitted but not yet queued (a streamed
// broadcast still assembling) is not bounded by this.
const _: () = assert!(
    MAX_QUEUED_PER_CONTRACT < crate::ring::contract_merge_budget::MERGE_BUDGET_BURST as usize
);

/// Maximum total events across all queues.
/// Global backpressure to bound total memory usage. What waits upstream of
/// this queue is bounded separately, by the capacities of the bounded
/// admission lanes (`handler::Lane`).
pub(super) const MAX_TOTAL_FAIR_QUEUE: usize = 5_000;

/// Admission capacity reserved for [`Priority::ClientLocal`] events.
///
/// Once `total_queued` reaches `MAX_TOTAL_FAIR_QUEUE - CLIENT_LOCAL_RESERVE`,
/// `NetworkRelay` and `Background` pushes are refused (after a Background-shed
/// attempt), but `ClientLocal` pushes keep being admitted into the reserve up
/// to the hard `MAX_TOTAL_FAIR_QUEUE` cap. This guarantees a locally-originated
/// client request on THIS node is never rejected with "contract queue full"
/// merely because background placement-migration / summarize churn (issue
/// #4534) has filled the queue. Sized to comfortably hold an interactive
/// client's in-flight working set without materially shrinking the shared cap.
pub(super) const CLIENT_LOCAL_RESERVE: usize = 256;

/// Maximum events `contract_handling` moves from the client lane, and from the
/// relay lane, into this queue per loop iteration (`handler::Lane`). Prevents
/// the drain from blocking delegate notifications too long.
pub(super) const MAX_DRAIN_BATCH: usize = 256;

/// The same for the background lane, which is smaller because background
/// work is shed first anyway and re-runs on its next cycle.
pub(super) const MAX_BACKGROUND_DRAIN_BATCH: usize = 64;

/// Scheduling/admission priority class for a contract-handler event (#4534).
///
/// The contract event loop is single-threaded, so a flood of best-effort
/// background work (placement-migration caching, interest-sync summaries,
/// renewal) can starve a node's own client requests. Tagging events with a
/// priority class lets [`FairEventQueue`] (a) drain higher classes first,
/// (b) reserve admission capacity for client requests, and (c) shed/evict
/// background work to make room.
///
/// Ordered low → high so `>=`/`cmp` reflect precedence
/// (`ClientLocal > NetworkRelay > Background`).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub(crate) enum Priority {
    /// Best-effort, node-internal background work (summarize for interest-sync,
    /// placement-migration caching, renewal). Shed FIRST under pressure; never
    /// surfaces a client-facing error when dropped.
    Background,
    /// Serving a remote peer's relayed operation. Normal precedence. Also disk
    /// reclamation of evicted contracts (`EvictContract`): the relayed writes
    /// that fill the disk must not outrun the work that frees it.
    NetworkRelay,
    /// Originated by a WS/HTTP client connected to THIS node. Highest
    /// precedence; admitted into the reserved lane so it is never rejected
    /// because background/relay work filled the queue.
    ClientLocal,
}

impl Priority {
    /// The class that untagged / legacy callers default to. `NetworkRelay` is
    /// the safe middle: it never starves clients more than today's flat queue
    /// did, and it is not silently sheddable like `Background`.
    pub(crate) const DEFAULT: Priority = Priority::NetworkRelay;

    /// The class client delegate requests are admitted at
    /// (`client_events.rs`), and so the tier delegate work done outside the
    /// queue is charged in when no other tier is known
    /// ([`FairEventQueue::charge_delegate`]).
    pub(crate) const DELEGATE_REQUEST: Priority = Priority::ClientLocal;
}

/// Key identifying which queue an event belongs to.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum QueueKey {
    /// Event associated with a specific contract.
    Contract(ContractInstanceId),
    /// A client request to one delegate, keyed by the delegate key's hash, so
    /// one delegate's execution time is charged to that delegate alone and not
    /// to other delegates or to the node's bookkeeping events.
    Delegate([u8; DELEGATE_KEY_HASH_LEN]),
    /// Event with no contract or delegate identity (client disconnects,
    /// responses, etc.).
    Default,
}

/// Length of a delegate key's hash (`DelegateKey::bytes`).
const DELEGATE_KEY_HASH_LEN: usize = 32;

/// Why an event was refused admission. Lets the caller decide whether shedding
/// `Background` could help: it can only free space for a *global-capacity*
/// rejection, never a *per-contract* one (#4534 review).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum RejectReason {
    /// The hard `MAX_TOTAL_FAIR_QUEUE` cap, or the soft
    /// `MAX_TOTAL_FAIR_QUEUE - CLIENT_LOCAL_RESERVE` cap for a sub-`ClientLocal`
    /// class. Evicting `Background` can let a retry succeed if enough of it is
    /// queued (see [`FairEventQueue::background_to_evict`]).
    GlobalCapacity,
    /// This event's own per-contract-per-tier queue is at
    /// `MAX_QUEUED_PER_CONTRACT`. Evicting `Background` (a different tier and/or
    /// contract) cannot help; a retry would fail identically. Reported even
    /// when the whole queue is full too.
    PerContract,
    /// An event evicted from the queue (not an admission failure). Carried so a
    /// shed `Background` event flows through the same response path.
    Evicted,
}

/// An event that was rejected (admission refused) or evicted (dropped after
/// being queued) to protect higher-priority capacity.
pub(super) struct RejectedEvent {
    pub id: EventId,
    pub event: ContractHandlerEvent,
    /// Priority class of the rejected/evicted event — lets the caller log the
    /// shed tier and decide whether a client-facing error is warranted
    /// (`Background` sheds are silent best-effort drops).
    pub priority: Priority,
    /// Why this event was rejected (or that it was evicted).
    pub reason: RejectReason,
}

impl std::fmt::Debug for RejectedEvent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RejectedEvent")
            .field("id", &self.id.id)
            .field("event", &self.event)
            .field("priority", &self.priority)
            .field("reason", &self.reason)
            .finish()
    }
}

/// One queued event together with its priority class.
type QueuedItem = (EventId, ContractHandlerEvent, Priority);

/// Most idle keys a tier remembers a scheduling debt for.
///
/// A key with no queued events that still owes loop time keeps its virtual
/// time here, so it cannot clear the debt by draining and re-queuing. Such a
/// debt comes from a popped event that emptied its key's queue, from time
/// charged outside `pop` (a resumed deferral, delegate work), or from a key
/// shed by eviction. A debt matters only while it is ahead of the tier's virtual clock
/// (`PriorityTier::virtual_now`), so entries are dropped as soon as the clock
/// passes them; this cap bounds the rest. Sized to the global queue cap: no
/// more keys than that can be active at once, so a burst of that many distinct
/// keys each leaving a debt is remembered in full. Past the cap the SMALLEST
/// debt is dropped, which is the one closest to expiring anyway.
const MAX_REMEMBERED_IDLE_DEBTS: usize = MAX_TOTAL_FAIR_QUEUE;

/// A tier's scheduling position for a key: its virtual time (loop time
/// charged to it, in fixed point, see [`VT_FRACTION_BITS`]) and a sequence
/// number that breaks ties in first-come order. `(vt, seq)` is unique within
/// a tier.
type SchedSlot = (u64, u64);

/// Fractional bits of a tier's virtual times: they count microseconds
/// shifted left by this many bits.
///
/// The clock advances by `cost / n` per served event. In whole microseconds
/// that division is inexact: rounded down, it freezes the clock when an event
/// costs fewer microseconds than there are active keys, and rounded up, the
/// clock pulls ahead of keys that stay queued, so a key that drains and
/// returns starts further behind each time. With 16 fractional bits the share
/// is at least 13 units for any cost of 1 µs or more at the 5000-key cap, and
/// the rounding left over is under one unit (1/65536 µs) per event. A u64
/// holds about 8.9 years of charged time before saturating.
const VT_FRACTION_BITS: u32 = 16;

/// Microseconds to fixed-point virtual time, saturating.
fn vt_from_us(us: u64) -> u64 {
    us.saturating_mul(1 << VT_FRACTION_BITS)
}

/// Fixed-point virtual time to whole microseconds, rounded down.
fn vt_to_us(vt: u64) -> u64 {
    vt >> VT_FRACTION_BITS
}

/// A single priority tier: per-key time-fair scheduling within the tier.
///
/// Each tier is self-contained (its own per-key queues, schedule and count),
/// so the parent [`FairEventQueue`] can drain higher tiers to exhaustion before
/// lower ones and evict from one tier without disturbing the others.
///
/// # Scheduling within the tier
///
/// Self-clocked fair queuing over loop time. Each key with queued events (a
/// contract, a delegate, or [`QueueKey::Default`]) has a virtual time: the
/// loop time charged to it ([`FairEventQueue::charge_last_popped`],
/// [`FairEventQueue::charge_resumed`]). `pop` serves the key with the smallest
/// virtual time, so a contract whose events each hold the loop for a second is
/// served once for every thousand events of a contract whose events take a
/// millisecond, and over time both get the same share of the loop.
///
/// The share is fair over time, not per event: the charge is applied after
/// the event ran, so one event can still hold the loop for as long as a single
/// call is allowed to run, and the others wait that long.
///
/// Ties are broken by `seq`, assigned when a key joins the schedule and again
/// each time it is served and still has work (it goes to the back of the
/// line). For equal charges this is exactly per-event round-robin.
///
/// The tier keeps a system virtual time `virtual_now` (V) that advances by
/// each served event's fair share: charging `c` to an event popped while `n`
/// keys were active (the served one included) sets `V = max(V + c / n, the
/// smallest virtual time still scheduled)`. Virtual times are fixed point
/// ([`VT_FRACTION_BITS`]), so `c / n` is exact to 1/65536 µs: over a round
/// of `n` pops V moves by about `c`, as each key that stays queued does.
/// Loop time charged outside `pop` does not move V. A key that becomes
/// active starts at `max(its remembered debt, V)`. So:
///
/// - an idle key cannot bank credit, and a key that drains cannot shed its
///   debt;
/// - under equal costs, a key that drains and returns, such as a client
///   with one request outstanding at a time, starts level with the keys
///   that stayed queued, so it is served once per round, every time (see
///   the last paragraph for unequal costs);
/// - a stream of new keys cannot hold back a key that owes time: every event
///   served moves V by its share, so a key owing `d` is reached once V
///   passes `d`, after about `n * d / c` pops of cost `c`, plus up to `n`
///   pops for keys that started just below it;
/// - V never falls behind the least-charged scheduled key, and one event of
///   cost `C` moves it by only `C / n`. A key that becomes active just after
///   such an event waits while each of the other `n - 1` keys gets up to
///   `C / n` more loop time: about `C` of loop time per slow event, and
///   after `k` slow events since it last ran, about `k * C * (n - k) / n`.
///
/// Fairness is per key, so `n` keys with cheap queued events hold a key with
/// expensive events to about `1 / (n + 1)` of the loop's time, where
/// per-event round-robin gave it one turn per `n` cheap events. That is the
/// accepted trade: no key can take most of the loop's time.
///
/// That share holds while the cheap keys stay queued. Each expensive event
/// of cost `C` moves V by `C / n` past the cheap keys' virtual times; a key
/// that stays queued keeps its own virtual time, but a key that drains and
/// returns restarts at V and so gives up that `C / n` on every expensive
/// event. Against `n` cheap keys that each drain and return, the expensive
/// key gets about `(n + 1) / (n^2 + n + 1)` of the loop instead of
/// `1 / (n + 1)`: about 28% over its fair share at `n = 2`, 22% at `n = 3`
/// and 8% at `n = 10`. At `n = 1` the order falls back to per-event
/// round-robin: the cheap key is the only other key, so V jumps to the
/// expensive key's virtual time and the returning key ties behind it. The
/// excess stays well below what per-event round-robin gave the expensive key
/// (about 0.98 of the loop at `n = 2` for 100 ms against 1 ms events), and
/// each cheap key still waits about one expensive event per turn.
#[derive(Default)]
struct PriorityTier {
    contract_queues: HashMap<ContractInstanceId, VecDeque<QueuedItem>>,
    delegate_queues: HashMap<[u8; DELEGATE_KEY_HASH_LEN], VecDeque<QueuedItem>>,
    default_queue: VecDeque<QueuedItem>,
    /// Keys with queued events, in service order: smallest virtual time first.
    schedule: BTreeMap<SchedSlot, QueueKey>,
    /// Slot of each key in `schedule`.
    active: HashMap<QueueKey, SchedSlot>,
    /// Debts of keys with no queued events whose virtual time is ahead of
    /// `virtual_now`, ordered by virtual time. Bounded by
    /// [`MAX_REMEMBERED_IDLE_DEBTS`].
    idle_by_vt: BTreeMap<SchedSlot, QueueKey>,
    /// Slot of each key in `idle_by_vt`.
    idle: HashMap<QueueKey, SchedSlot>,
    /// System virtual time (see the type's docs). Never decreases. New keys
    /// start here, and remembered debts at or below it are forgotten.
    virtual_now: u64,
    next_seq: u64,
    /// Idle debts dropped at the cap, exported as
    /// `freenet.contract.queue.idle_debts_dropped`.
    idle_debts_dropped: u64,
    queued: usize,
}

impl PriorityTier {
    /// Per-key length for the routing key of `event`.
    fn len_for(&self, event: &ContractHandlerEvent) -> usize {
        match queue_key(event) {
            QueueKey::Contract(cid) => self.contract_queues.get(&cid).map_or(0, VecDeque::len),
            QueueKey::Delegate(d) => self.delegate_queues.get(&d).map_or(0, VecDeque::len),
            QueueKey::Default => self.default_queue.len(),
        }
    }

    fn take_seq(&mut self) -> u64 {
        let seq = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1);
        seq
    }

    /// Enqueue, adding the routing key to the schedule when its queue
    /// transitions from empty. Caller has already enforced capacity.
    fn push(&mut self, item: QueuedItem) {
        let key = queue_key(&item.1);
        let queue = match key {
            QueueKey::Contract(cid) => self.contract_queues.entry(cid).or_default(),
            QueueKey::Delegate(d) => self.delegate_queues.entry(d).or_default(),
            QueueKey::Default => &mut self.default_queue,
        };
        let was_empty = queue.is_empty();
        queue.push_back(item);
        self.queued += 1;
        if was_empty {
            self.activate(key);
        }
    }

    /// Take the oldest event of `key`'s queue. Returns the event (if any) and
    /// whether the queue still has events; an emptied map entry is removed.
    fn take_front(&mut self, key: QueueKey) -> (Option<QueuedItem>, bool) {
        fn take<K: std::hash::Hash + Eq>(
            map: &mut HashMap<K, VecDeque<QueuedItem>>,
            k: K,
        ) -> (Option<QueuedItem>, bool) {
            let Some(queue) = map.get_mut(&k) else {
                return (None, false);
            };
            let item = queue.pop_front();
            let more = !queue.is_empty();
            if !more {
                map.remove(&k);
            }
            (item, more)
        }
        let (item, more) = match key {
            QueueKey::Contract(cid) => take(&mut self.contract_queues, cid),
            QueueKey::Delegate(d) => take(&mut self.delegate_queues, d),
            QueueKey::Default => {
                let item = self.default_queue.pop_front();
                (item, !self.default_queue.is_empty())
            }
        };
        if item.is_some() {
            self.queued = self.queued.saturating_sub(1);
        }
        (item, more)
    }

    /// Put a key whose queue just became non-empty into the schedule.
    fn activate(&mut self, key: QueueKey) {
        debug_assert!(!self.active.contains_key(&key));
        let debt = self.forget_idle(key).unwrap_or(0);
        let slot = (debt.max(self.virtual_now), self.take_seq());
        self.schedule.insert(slot, key);
        self.active.insert(key, slot);
    }

    /// Remove and return a key's remembered idle debt.
    fn forget_idle(&mut self, key: QueueKey) -> Option<u64> {
        let slot = self.idle.remove(&key)?;
        self.idle_by_vt.remove(&slot);
        Some(slot.0)
    }

    /// Remember that an idle key owes `vt`, if that is still ahead of the
    /// tier's virtual clock, dropping the smallest debts past the cap.
    fn remember_idle(&mut self, key: QueueKey, vt: u64) {
        let vt = self.forget_idle(key).map_or(vt, |old| old.max(vt));
        if vt <= self.virtual_now {
            return;
        }
        let slot = (vt, self.take_seq());
        self.idle_by_vt.insert(slot, key);
        self.idle.insert(key, slot);
        while self.idle.len() > MAX_REMEMBERED_IDLE_DEBTS {
            let Some((_, dropped)) = self.idle_by_vt.pop_first() else {
                break;
            };
            self.idle.remove(&dropped);
            self.idle_debts_dropped = self.idle_debts_dropped.saturating_add(1);
            if self.idle_debts_dropped % 1024 == 1 {
                tracing::info!(
                    dropped_total = self.idle_debts_dropped,
                    cap = MAX_REMEMBERED_IDLE_DEBTS,
                    "contract-handler fair queue dropped remembered loop-time \
                     debts at its cap"
                );
            }
        }
    }

    /// Pop one event from the key with the least loop time charged, returning
    /// it with its key, the key's virtual time when served, and how many keys
    /// were active then (the served one included).
    fn pop(&mut self) -> Option<(QueuedItem, QueueKey, u64, u64)> {
        loop {
            let active_keys = u64::try_from(self.active.len()).unwrap_or(u64::MAX);
            let ((vt, _), key) = self.schedule.pop_first()?;
            self.active.remove(&key);
            self.advance_clock(vt);
            let (item, more) = self.take_front(key);
            if more {
                let slot = (vt, self.take_seq());
                self.schedule.insert(slot, key);
                self.active.insert(key, slot);
            }
            if let Some(item) = item {
                return Some((item, key, vt, active_keys));
            }
        }
    }

    /// Move the system virtual time up to `to` (never down), forgetting the
    /// remembered debts it passes: they can no longer delay anyone.
    fn advance_clock(&mut self, to: u64) {
        self.virtual_now = self.virtual_now.max(to);
        while let Some(entry) = self.idle_by_vt.first_entry() {
            if entry.key().0 > self.virtual_now {
                break;
            }
            let stale = entry.remove();
            self.idle.remove(&stale);
        }
    }

    /// Remove the oldest event of the key with the MOST loop time charged, for
    /// shedding. Keys tied at that virtual time take turns. Nothing is charged
    /// and the virtual clock does not move: the event never ran.
    fn evict_one(&mut self) -> Option<QueuedItem> {
        loop {
            let (&(max_vt, _), _) = self.schedule.last_key_value()?;
            // The first slot at the largest virtual time: the tied key that has
            // waited longest since its last turn, served or shed.
            let (&slot, &key) = self.schedule.range((max_vt, 0)..).next()?;
            self.schedule.remove(&slot);
            self.active.remove(&key);
            let (item, more) = self.take_front(key);
            if more {
                let slot = (max_vt, self.take_seq());
                self.schedule.insert(slot, key);
                self.active.insert(key, slot);
            } else {
                // Its queue is gone, but a debt it already had stays.
                self.remember_idle(key, max_vt);
            }
            if let Some(item) = item {
                return Some(item);
            }
        }
    }

    /// Add `cost` (fixed point) to an active key's virtual time, keeping its
    /// place among keys at the same virtual time. Returns `false` if `key` is
    /// not active.
    fn charge_active(&mut self, key: QueueKey, cost: u64) -> bool {
        let Some(slot) = self.active.get(&key).copied() else {
            return false;
        };
        self.schedule.remove(&slot);
        let moved = (slot.0.saturating_add(cost), slot.1);
        self.schedule.insert(moved, key);
        self.active.insert(key, moved);
        true
    }

    /// Charge `cost_us` to `key`, which was served by `pop` at virtual time
    /// `served_at` while `active_keys` keys were active, and advance the
    /// system virtual time by that event's fair share (see the type's docs).
    fn charge(&mut self, key: QueueKey, served_at: u64, cost_us: u64, active_keys: u64) {
        if cost_us == 0 {
            return;
        }
        let cost = vt_from_us(cost_us);
        let still_active = self.charge_active(key, cost);
        // In fixed point, so the share neither rounds to 0 (freezing the
        // clock) nor up (running it ahead of the keys that stay queued).
        let share = cost / active_keys.max(1);
        let least_scheduled = self.schedule.keys().next().map_or(0, |&(vt, _)| vt);
        self.advance_clock(self.virtual_now.saturating_add(share).max(least_scheduled));
        if !still_active {
            self.remember_idle(key, served_at.saturating_add(cost));
        }
    }

    /// Charge `cost_us` to `key` for work that ran without being popped from
    /// this tier (a resumed deferral). An idle key's debt grows from whichever
    /// is later, its remembered debt or the tier's virtual clock. The clock
    /// itself does not move: this work was not a turn in the schedule, and
    /// moving the clock to this key's new debt would cancel that debt for
    /// every key activated afterwards.
    fn charge_unscheduled(&mut self, key: QueueKey, cost_us: u64) {
        let cost = vt_from_us(cost_us);
        if cost == 0 || self.charge_active(key, cost) {
            return;
        }
        let base = self.forget_idle(key).unwrap_or(0).max(self.virtual_now);
        self.remember_idle(key, base.saturating_add(cost));
    }

    /// Virtual time of `key` in whole microseconds, active or idle.
    #[cfg(test)]
    fn charged_us(&self, key: QueueKey) -> Option<u64> {
        self.active
            .get(&key)
            .or_else(|| self.idle.get(&key))
            .map(|s| vt_to_us(s.0))
    }

    /// Whether `key` is active in this tier or has a remembered debt here.
    fn holds(&self, key: QueueKey, active: bool) -> bool {
        if active {
            self.active.contains_key(&key)
        } else {
            self.idle.contains_key(&key)
        }
    }

    /// Virtual-time spread of the active keys: how far the most-charged key
    /// is ahead of the least-charged one, in microseconds.
    fn virtual_time_spread(&self) -> u64 {
        match (
            self.schedule.first_key_value(),
            self.schedule.last_key_value(),
        ) {
            (Some((&(min, _), _)), Some((&(max, _), _))) => vt_to_us(max - min),
            _ => 0,
        }
    }
}

/// Per-contract fair event queue with priority tiering (#4534).
///
/// Two layers of fairness:
/// 1. **Across priority classes** — [`Priority::ClientLocal`] drains before
///    `NetworkRelay`, which drains before `Background`. A locally-originated
///    client request is never head-of-line-blocked by background migration /
///    summarize churn, and gets a reserved admission lane plus the ability to
///    evict queued `Background` work to make room.
/// 2. **Within a class** — per-contract sharing of execution time (see
///    `PriorityTier`), so no single contract monopolizes the sequential
///    executor loop, however expensive its events.
pub(super) struct FairEventQueue {
    /// One tier per `Priority`, indexed by `priority as usize`
    /// (`Background`=0, `NetworkRelay`=1, `ClientLocal`=2).
    tiers: [PriorityTier; 3],
    /// Total events across all tiers (global backpressure bound).
    total_queued: usize,
    /// Consecutive `pop()`s that served `ClientLocal` while a lower tier had
    /// work waiting. Drives the anti-starvation floor (see `pop`): once this
    /// reaches `RELAY_STARVATION_FLOOR`, the next `pop` force-serves the highest
    /// non-empty lower tier so sustained client load cannot indefinitely starve
    /// remote relay / background execution (#4534 review).
    client_streak: usize,
    /// Consecutive `pop()`s that served a higher tier while `Background` had
    /// work waiting. Drives the `Background` anti-starvation floor (see `pop`):
    /// once this reaches `BACKGROUND_STARVATION_FLOOR`, the next `pop` serves
    /// one `Background` event, so sustained `NetworkRelay` load — the tier
    /// remote peers feed — cannot indefinitely postpone interest-sync
    /// summaries and the rest of the `Background` work.
    background_passed_over: usize,
    /// Observability counters (#4917). Instance-scoped on purpose: a purely
    /// process-global counter would make every gauge assertion race other
    /// tests sharing the binary, which is the #4918 flake. [`Self::publish`]
    /// mirrors these into the process-global gauge for the status snapshot;
    /// tests assert on [`Self::stats`], which reads only this instance.
    counters: FairQueueCounters,
    /// The tier the last `pop` served from.
    last_popped: Option<Priority>,
    /// The tier, key, virtual time and active-key count of the event the last
    /// `pop` returned, until [`Self::charge_last_popped`] charges its
    /// execution time.
    in_service: Option<(Priority, QueueKey, u64, u64)>,
}

/// Instance-scoped observability counters for a [`FairEventQueue`].
#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct FairQueueCounters {
    /// Highest `total_queued` this instance has reached.
    pub high_water: usize,
    /// Admission rejections that the global (or soft) cap caused. This is the
    /// systemic-backpressure signal: the queue as a whole could not keep up.
    pub rejected_global_capacity: u64,
    /// Admission rejections from a single contract's per-tier cap. Distinct
    /// from the above: one noisy contract, not node-wide saturation.
    pub rejected_per_contract: u64,
    /// `Background` events shed to make room for higher-priority work.
    pub background_shed: u64,
}

/// A point-in-time view of queue occupancy plus cumulative admission
/// outcomes (#4917).
///
/// The depth fields answer "is the executor backed up right now"; `high_water`
/// answers "was it ever backed up", which a periodic sampler would otherwise
/// miss between polls. Both were unavailable while diagnosing #4912, where a
/// client PUT sat ~2 minutes behind this queue and the backlog had to be
/// inferred from rejection *rates* over a whole hour.
#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FairQueueStats {
    pub depth_total: usize,
    pub depth_client_local: usize,
    pub depth_network_relay: usize,
    pub depth_background: usize,
    pub high_water: usize,
    pub rejected_global_capacity: u64,
    pub rejected_per_contract: u64,
    pub background_shed: u64,
    /// Remembered loop-time debts forgotten at `MAX_REMEMBERED_IDLE_DEBTS`,
    /// summed over tiers.
    pub idle_debts_dropped: u64,
    /// Per tier, the difference in charged loop time (microseconds) between
    /// the most- and least-charged keys with queued events.
    pub vt_spread_client_local_us: u64,
    pub vt_spread_network_relay_us: u64,
    pub vt_spread_background_us: u64,
}

/// Process-global mirror of the live queue's [`FairQueueStats`].
///
/// Written by [`FairEventQueue::publish`] from the single-threaded
/// `contract_handling` loop, read by the status snapshot on demand. Relaxed
/// ordering throughout: these are diagnostics, and a reader that observes a
/// slightly-torn set of fields sees a state the queue passed through
/// microseconds earlier. Same shape as the transport layer's
/// `shadow_demand` gauges — cheap atomic writes on the hot path, all reads in
/// the consumer — but kept here rather than there because `shadow_demand` is
/// transport-scoped and carries a "never read from the production data path"
/// rule that does not apply to a contract-layer diagnostic.
///
/// No production code reads these back; they exist only to be reported.
mod gauge {
    use super::*;

    pub(super) static DEPTH_TOTAL: AtomicUsize = AtomicUsize::new(0);
    pub(super) static DEPTH_CLIENT_LOCAL: AtomicUsize = AtomicUsize::new(0);
    pub(super) static DEPTH_NETWORK_RELAY: AtomicUsize = AtomicUsize::new(0);
    pub(super) static DEPTH_BACKGROUND: AtomicUsize = AtomicUsize::new(0);
    pub(super) static HIGH_WATER: AtomicUsize = AtomicUsize::new(0);
    pub(super) static REJECTED_GLOBAL_CAPACITY: AtomicU64 = AtomicU64::new(0);
    pub(super) static REJECTED_PER_CONTRACT: AtomicU64 = AtomicU64::new(0);
    pub(super) static BACKGROUND_SHED: AtomicU64 = AtomicU64::new(0);
    pub(super) static IDLE_DEBTS_DROPPED: AtomicU64 = AtomicU64::new(0);
    pub(super) static VT_SPREAD_CLIENT_LOCAL_US: AtomicU64 = AtomicU64::new(0);
    pub(super) static VT_SPREAD_NETWORK_RELAY_US: AtomicU64 = AtomicU64::new(0);
    pub(super) static VT_SPREAD_BACKGROUND_US: AtomicU64 = AtomicU64::new(0);
}

/// Read the process-global fair-queue gauge for the status snapshot (#4917).
///
/// Returns zeroes before the contract-handling loop has run, which is
/// indistinguishable from "an idle queue that has never been used" — the
/// distinction does not matter to a reader of this diagnostic.
pub(crate) fn global_stats() -> FairQueueStats {
    FairQueueStats {
        depth_total: gauge::DEPTH_TOTAL.load(Ordering::Relaxed),
        depth_client_local: gauge::DEPTH_CLIENT_LOCAL.load(Ordering::Relaxed),
        depth_network_relay: gauge::DEPTH_NETWORK_RELAY.load(Ordering::Relaxed),
        depth_background: gauge::DEPTH_BACKGROUND.load(Ordering::Relaxed),
        high_water: gauge::HIGH_WATER.load(Ordering::Relaxed),
        rejected_global_capacity: gauge::REJECTED_GLOBAL_CAPACITY.load(Ordering::Relaxed),
        rejected_per_contract: gauge::REJECTED_PER_CONTRACT.load(Ordering::Relaxed),
        background_shed: gauge::BACKGROUND_SHED.load(Ordering::Relaxed),
        idle_debts_dropped: gauge::IDLE_DEBTS_DROPPED.load(Ordering::Relaxed),
        vt_spread_client_local_us: gauge::VT_SPREAD_CLIENT_LOCAL_US.load(Ordering::Relaxed),
        vt_spread_network_relay_us: gauge::VT_SPREAD_NETWORK_RELAY_US.load(Ordering::Relaxed),
        vt_spread_background_us: gauge::VT_SPREAD_BACKGROUND_US.load(Ordering::Relaxed),
    }
}

/// Occupancy fractions (of [`MAX_TOTAL_FAIR_QUEUE`]) at which crossing the
/// high-water mark emits one WARN.
///
/// Edge-triggered against a monotonic high-water mark, so each band logs at
/// most once for the lifetime of the process — deliberately not level-triggered,
/// because this loop's log already runs to several MB/hour and a per-event or
/// per-sample line would be pure noise. The point is a single breadcrumb of the
/// form "the client-dispatch queue got deep", which is precisely what #4912's
/// logs could not show.
const DEPTH_WARN_BANDS: [usize; 2] = [BACKLOG_WARN_DEPTH, MAX_TOTAL_FAIR_QUEUE * 9 / 10];

/// The first [`DEPTH_WARN_BANDS`] threshold. The dashboard says the queue is
/// backed up from this CURRENT depth, so the page and the log agree.
pub(crate) const BACKLOG_WARN_DEPTH: usize = MAX_TOTAL_FAIR_QUEUE / 2;

/// After this many consecutive `ClientLocal` pops (while lower-tier work is
/// waiting), `pop()` serves one lower-tier event regardless of pending
/// `ClientLocal`. Bounds relay/background starvation latency to roughly one in
/// `RELAY_STARVATION_FLOOR + 1` pops while still strongly favouring client work.
pub(super) const RELAY_STARVATION_FLOOR: usize = 16;

/// After this many consecutive pops that passed over waiting `Background` work
/// (whichever higher tier they served), `pop()` serves one `Background` event
/// regardless of pending `ClientLocal` / `NetworkRelay`. `RELAY_STARVATION_FLOOR`
/// alone does not bound `Background` latency: it only fires under `ClientLocal`
/// load and prefers `NetworkRelay`, so a `NetworkRelay` tier that never runs
/// empty would otherwise starve `Background` forever.
pub(super) const BACKGROUND_STARVATION_FLOOR: usize = 16;

impl FairEventQueue {
    /// Create a new, empty fair event queue.
    pub(super) fn new() -> Self {
        Self {
            tiers: Default::default(),
            total_queued: 0,
            client_streak: 0,
            background_passed_over: 0,
            counters: FairQueueCounters::default(),
            last_popped: None,
            in_service: None,
        }
    }

    fn tier(&mut self, priority: Priority) -> &mut PriorityTier {
        &mut self.tiers[priority as usize]
    }

    /// This instance's occupancy and cumulative admission outcomes (#4917).
    ///
    /// Reads only `self`, so tests can assert on it without touching (or
    /// racing on) the process-global mirror.
    pub(super) fn stats(&self) -> FairQueueStats {
        FairQueueStats {
            depth_total: self.total_queued,
            depth_client_local: self.tiers[Priority::ClientLocal as usize].queued,
            depth_network_relay: self.tiers[Priority::NetworkRelay as usize].queued,
            depth_background: self.tiers[Priority::Background as usize].queued,
            high_water: self.counters.high_water,
            rejected_global_capacity: self.counters.rejected_global_capacity,
            rejected_per_contract: self.counters.rejected_per_contract,
            background_shed: self.counters.background_shed,
            idle_debts_dropped: self
                .tiers
                .iter()
                .map(|t| t.idle_debts_dropped)
                .fold(0, u64::saturating_add),
            vt_spread_client_local_us: self.tiers[Priority::ClientLocal as usize]
                .virtual_time_spread(),
            vt_spread_network_relay_us: self.tiers[Priority::NetworkRelay as usize]
                .virtual_time_spread(),
            vt_spread_background_us: self.tiers[Priority::Background as usize]
                .virtual_time_spread(),
        }
    }

    /// Count an admission failure that the caller could NOT recover from, i.e.
    /// one that actually sent the client a queue-full response.
    ///
    /// Deliberately separate from [`Self::try_push`]: a `GlobalCapacity`
    /// failure there is often recoverable — `push_with_background_eviction`
    /// sheds `Background` work and retries, and the event is admitted. Counting
    /// at the `try_push` failure would report a "reject" for an operation that
    /// in fact succeeded, overstating client-visible failures on the dashboard.
    /// Only the caller knows which failures were terminal, so it says so.
    ///
    /// `Evicted` is not an admission failure — a shed `Background` event is
    /// counted by [`Self::evict_background`] and re-emits on its next cycle.
    pub(super) fn record_terminal_rejection(&mut self, reason: RejectReason) {
        match reason {
            RejectReason::GlobalCapacity => {
                self.counters.rejected_global_capacity =
                    self.counters.rejected_global_capacity.saturating_add(1);
            }
            RejectReason::PerContract => {
                self.counters.rejected_per_contract =
                    self.counters.rejected_per_contract.saturating_add(1);
            }
            RejectReason::Evicted => return,
        }
        self.publish();
    }

    /// Mirror [`Self::stats`] into the process-global gauge, and emit one WARN
    /// the first time occupancy crosses each [`DEPTH_WARN_BANDS`] threshold.
    ///
    /// MUST be called by every method that changes `total_queued`; the pin test
    /// `every_total_queued_mutation_publishes` enforces that. Without it the
    /// gauge silently rots, which is the failure mode
    /// `.claude/rules/bug-prevention-patterns.md` records for manually-mirrored
    /// telemetry (#4009 / #4010).
    fn publish(&mut self) {
        let previous_high_water = self.counters.high_water;
        self.counters.high_water = self.counters.high_water.max(self.total_queued);
        let s = self.stats();

        gauge::DEPTH_TOTAL.store(s.depth_total, Ordering::Relaxed);
        gauge::DEPTH_CLIENT_LOCAL.store(s.depth_client_local, Ordering::Relaxed);
        gauge::DEPTH_NETWORK_RELAY.store(s.depth_network_relay, Ordering::Relaxed);
        gauge::DEPTH_BACKGROUND.store(s.depth_background, Ordering::Relaxed);
        // `fetch_max`, not `store`, for the same reason as HIGH_WATER: of
        // these four, the three `REJECTED_*`/`BACKGROUND_SHED` are exported as
        // OTel observable *counters* and HIGH_WATER as a gauge
        // (`tracing::otel::register_queue_metrics`); for the counters a value
        // that ever decreases is read as a counter reset. `self.counters` only grows, so
        // this is equivalent today — there is one `FairEventQueue` per process
        // — but a second queue, or a respawned `contract_handling` loop, would
        // publish its own counters from zero and drag the global series
        // backwards.
        gauge::HIGH_WATER.fetch_max(s.high_water, Ordering::Relaxed);
        gauge::REJECTED_GLOBAL_CAPACITY.fetch_max(s.rejected_global_capacity, Ordering::Relaxed);
        gauge::REJECTED_PER_CONTRACT.fetch_max(s.rejected_per_contract, Ordering::Relaxed);
        gauge::BACKGROUND_SHED.fetch_max(s.background_shed, Ordering::Relaxed);
        gauge::IDLE_DEBTS_DROPPED.fetch_max(s.idle_debts_dropped, Ordering::Relaxed);
        gauge::VT_SPREAD_CLIENT_LOCAL_US.store(s.vt_spread_client_local_us, Ordering::Relaxed);
        gauge::VT_SPREAD_NETWORK_RELAY_US.store(s.vt_spread_network_relay_us, Ordering::Relaxed);
        gauge::VT_SPREAD_BACKGROUND_US.store(s.vt_spread_background_us, Ordering::Relaxed);

        for band in DEPTH_WARN_BANDS {
            if previous_high_water < band && s.high_water >= band {
                tracing::warn!(
                    depth_total = s.depth_total,
                    depth_client_local = s.depth_client_local,
                    depth_network_relay = s.depth_network_relay,
                    depth_background = s.depth_background,
                    high_water = s.high_water,
                    capacity = MAX_TOTAL_FAIR_QUEUE,
                    "contract-handler queue depth crossed {band}; client \
                     operations may be queueing behind the executor"
                );
            }
        }
    }

    /// Attempt to enqueue an event at the given priority.
    ///
    /// Admission rules (issue #4534):
    /// - The per-contract-per-tier cap `MAX_QUEUED_PER_CONTRACT` always applies.
    /// - `ClientLocal` is admitted up to the hard `MAX_TOTAL_FAIR_QUEUE` cap —
    ///   it may use the `CLIENT_LOCAL_RESERVE` headroom that lower classes
    ///   cannot, so a client request is never refused because background/relay
    ///   work filled the queue.
    /// - `NetworkRelay` / `Background` are refused once
    ///   `total_queued >= MAX_TOTAL_FAIR_QUEUE - CLIENT_LOCAL_RESERVE`.
    ///
    /// This never evicts. After a refusal the caller asks
    /// [`Self::background_to_evict`] whether shedding `Background` would make
    /// room, and if so sheds it and retries.
    ///
    /// Returns `Err(Box<RejectedEvent>)` (tagged with `priority`) when the event
    /// cannot be admitted.
    pub(super) fn try_push(
        &mut self,
        id: EventId,
        event: ContractHandlerEvent,
        priority: Priority,
    ) -> Result<(), Box<RejectedEvent>> {
        // Per-contract-per-tier cap (DoS protection, preserved from the
        // original flat queue but now scoped to the tier). Evicting Background
        // cannot help here, so this is flagged PerContract, and it is checked
        // before the global cap: a contract at its own cap must not make the
        // caller shed Background when the queue is full as well.
        if self.tier(priority).len_for(&event) >= MAX_QUEUED_PER_CONTRACT {
            return Err(Box::new(RejectedEvent {
                id,
                event,
                priority,
                reason: RejectReason::PerContract,
            }));
        }

        // Global cap for this class. A foreground push refused here may be
        // admitted after the caller sheds Background.
        if self.total_queued >= Self::admission_cap(priority) {
            return Err(Box::new(RejectedEvent {
                id,
                event,
                priority,
                reason: RejectReason::GlobalCapacity,
            }));
        }

        self.tier(priority).push((id, event, priority));
        self.total_queued += 1;
        self.publish();
        Ok(())
    }

    /// Total queue length at which a push of this class is refused: the hard
    /// cap for `ClientLocal`, and for the classes below it the soft cap that
    /// leaves `CLIENT_LOCAL_RESERVE` free.
    fn admission_cap(priority: Priority) -> usize {
        if priority == Priority::ClientLocal {
            MAX_TOTAL_FAIR_QUEUE
        } else {
            MAX_TOTAL_FAIR_QUEUE - CLIENT_LOCAL_RESERVE
        }
    }

    /// How many `Background` events to evict so that a retry of this refused
    /// push is admitted, or `None` if evicting cannot achieve that: the event
    /// is itself `Background`, its contract is at its own cap, or fewer
    /// `Background` events are queued than must go.
    ///
    /// Asks for at least `CLIENT_LOCAL_RESERVE`, so that a burst of foreground
    /// pushes does not evict once per event; `evict_background` stops early if
    /// fewer are queued.
    pub(super) fn background_to_evict(
        &self,
        priority: Priority,
        reason: RejectReason,
    ) -> Option<usize> {
        if priority == Priority::Background || reason != RejectReason::GlobalCapacity {
            return None;
        }
        // The queue can be over a relay's cap, by up to the client reserve.
        let needed = (self.total_queued + 1).saturating_sub(Self::admission_cap(priority));
        (self.background_queued() >= needed).then_some(needed.max(CLIENT_LOCAL_RESERVE))
    }

    /// Evict up to `max` oldest `Background` events to free admission capacity
    /// for higher-priority work (#4534). Returns the evicted events so the
    /// caller can fire best-effort "queue full" responses for them — a shed
    /// `Background` task (summarize / migration caching / renewal) is
    /// re-emitted on its next cycle, so dropping it is non-fatal.
    pub(super) fn evict_background(&mut self, max: usize) -> Vec<RejectedEvent> {
        let mut evicted = Vec::new();
        for _ in 0..max {
            // Shed from the key with the most loop time charged, so the
            // contract using the most time loses its background work first.
            // Nothing is charged for an evicted event: it never ran.
            match self.tiers[Priority::Background as usize].evict_one() {
                Some((id, event, priority)) => {
                    self.total_queued = self.total_queued.saturating_sub(1);
                    evicted.push(RejectedEvent {
                        id,
                        event,
                        priority,
                        reason: RejectReason::Evicted,
                    });
                }
                None => break,
            }
        }
        self.counters.background_shed = self
            .counters
            .background_shed
            .saturating_add(evicted.len() as u64);
        self.publish();
        evicted
    }

    /// Number of queued `Background`-tier events (for shed/admission decisions).
    fn background_queued(&self) -> usize {
        self.tiers[Priority::Background as usize].queued
    }

    /// Pop the next event, strongly favouring higher priority classes but with a
    /// bounded anti-starvation floor (#4534 + review).
    ///
    /// Normally serves the highest non-empty tier (`ClientLocal` → `NetworkRelay`
    /// → `Background`), time-fair within the tier (see [`PriorityTier`]), so
    /// newly-arrived background work never head-of-line-blocks a pending client
    /// request ("don't START new background ahead of a client"; an
    /// already-running WASM compile still finishes).
    ///
    /// To avoid the strict-priority failure mode where sustained `ClientLocal`
    /// load indefinitely starves remote relay/background execution, after
    /// `RELAY_STARVATION_FLOOR` consecutive `ClientLocal` pops *with lower-tier
    /// work waiting*, one lower-tier event is served instead. This bounds
    /// relay/background latency while keeping the overwhelming majority of slots
    /// for client work.
    ///
    /// That floor serves `NetworkRelay` ahead of `Background` and never fires
    /// without `ClientLocal` load, so `Background` has a floor of its own: after
    /// `BACKGROUND_STARVATION_FLOOR` consecutive pops that served a higher tier
    /// *with `Background` work waiting*, one `Background` event is served.
    /// Without it a `NetworkRelay` tier that never runs empty (a busy node, or a
    /// remote peer that keeps one event queued) suspends `Background` work for
    /// as long as it lasts.
    ///
    /// Returns `None` if all tiers are empty.
    pub(super) fn pop(&mut self) -> Option<(EventId, ContractHandlerEvent)> {
        let client_nonempty = self.tiers[Priority::ClientLocal as usize].queued > 0;
        let relay_nonempty = self.tiers[Priority::NetworkRelay as usize].queued > 0;
        let background_nonempty = self.tiers[Priority::Background as usize].queued > 0;
        let lower_nonempty = relay_nonempty || background_nonempty;

        // Anti-starvation: if ClientLocal has monopolized the last
        // RELAY_STARVATION_FLOOR pops and a lower tier is waiting, serve the
        // highest non-empty lower tier this round and reset the streak.
        let force_lower =
            client_nonempty && lower_nonempty && self.client_streak >= RELAY_STARVATION_FLOOR;

        // The same floor for the lowest tier: higher tiers have been served
        // BACKGROUND_STARVATION_FLOOR times in a row over waiting Background
        // work. `force_lower` goes first when both are due; the NetworkRelay
        // event it serves passes Background over once more, so Background
        // follows on the next pop.
        let force_background =
            background_nonempty && self.background_passed_over >= BACKGROUND_STARVATION_FLOOR;

        let order: [Priority; 3] = if force_lower {
            // Skip ClientLocal this round; drain NetworkRelay then Background.
            [
                Priority::NetworkRelay,
                Priority::Background,
                // ClientLocal last as a safety net (only reached if both lower
                // tiers raced to empty between the check and the pop).
                Priority::ClientLocal,
            ]
        } else if force_background {
            // One Background event, then back to the normal order.
            [
                Priority::Background,
                Priority::ClientLocal,
                Priority::NetworkRelay,
            ]
        } else {
            [
                Priority::ClientLocal,
                Priority::NetworkRelay,
                Priority::Background,
            ]
        };

        for priority in order {
            if let Some(((id, event, _), key, served_at, active_keys)) =
                self.tiers[priority as usize].pop()
            {
                debug_assert!(self.total_queued > 0);
                self.total_queued = self.total_queued.saturating_sub(1);
                // Track the ClientLocal streak only while lower work waits — an
                // uncontested client burst should not trip the floor. A
                // floor-forced Background pop (the only way Background is
                // served ahead of waiting NetworkRelay work) does not end the
                // streak: NetworkRelay is still owed its turn.
                let forced_background = priority == Priority::Background && relay_nonempty;
                if priority == Priority::ClientLocal && lower_nonempty {
                    self.client_streak += 1;
                } else if !forced_background {
                    self.client_streak = 0;
                }
                // Likewise count the pops that pass over waiting Background.
                if priority != Priority::Background && background_nonempty {
                    self.background_passed_over += 1;
                } else {
                    self.background_passed_over = 0;
                }
                self.publish();
                self.last_popped = Some(priority);
                self.in_service = Some((priority, key, served_at, active_keys));
                return Some((id, event));
            }
        }
        None
    }

    /// Charge the loop time of the event the last [`Self::pop`] returned to
    /// its key in the tier it came from.
    ///
    /// This is what makes scheduling within a tier fair in time rather than in
    /// turns: see [`PriorityTier`]. The caller measures wall time from just
    /// before it starts handling the event to when handling returns. Applies
    /// once per pop; a second call, or a call before any pop, does nothing.
    pub(super) fn charge_last_popped(&mut self, elapsed: std::time::Duration) {
        let Some((priority, key, served_at, active_keys)) = self.in_service.take() else {
            return;
        };
        self.tiers[priority as usize].charge(key, served_at, micros(elapsed), active_keys);
        self.publish();
    }

    /// Charge loop time spent on `contract` outside [`Self::pop`]: a resumed
    /// deferral, which re-runs the PUT/UPDATE on the loop after its off-loop
    /// fetch, so that work counts toward the contract's share like any event.
    ///
    /// The tier is the one the deferred event was popped from, when the caller
    /// recorded it. Otherwise it is the tier where the contract has queued
    /// events, else the tier where it already owes time (highest tier first in
    /// both cases), so the time lands where the contract is being scheduled.
    /// A contract with neither is charged in [`Priority::DEFAULT`], the class
    /// relayed PUTs and UPDATEs (the usual source of deferrals) run in; that
    /// debt only delays it if it queues there before the clock passes it.
    pub(super) fn charge_resumed(
        &mut self,
        contract: ContractInstanceId,
        recorded: Option<Priority>,
        elapsed: std::time::Duration,
    ) {
        self.charge_unpopped(
            QueueKey::Contract(contract),
            recorded,
            Priority::DEFAULT,
            elapsed,
        );
    }

    /// Charge loop time spent on `delegate` outside [`Self::pop`]: a delegate
    /// notification, a parked delegate's resume, or a unit the delegate lane
    /// handed to the loop, each of which runs the delegate, and the contract
    /// requests it makes, on the loop. The time is charged to the key the
    /// delegate's own requests are queued under, in `recorded`'s tier if the
    /// caller knows the request's tier, else the tier where the delegate has
    /// queued requests, else where it owes time, else
    /// [`Priority::DELEGATE_REQUEST`], the tier client delegate requests are
    /// admitted at.
    ///
    /// The paths charged here run ahead of `pop`, each capped by a count per
    /// loop iteration, so this charge does not slow them: it only delays the
    /// delegate's later requests that queue in the fair queue. A delegate's
    /// notification debt therefore grows with the rate of notifications it
    /// is sent, and its own later client requests wait by up to that much;
    /// no other key is delayed by it. That is accepted because the
    /// notification paths are already bounded by their per-iteration count
    /// caps.
    pub(super) fn charge_delegate(
        &mut self,
        delegate: &DelegateKey,
        recorded: Option<Priority>,
        elapsed: std::time::Duration,
    ) {
        self.charge_unpopped(
            delegate_queue_key(delegate),
            recorded,
            Priority::DELEGATE_REQUEST,
            elapsed,
        );
    }

    /// Charge `key` for loop time spent outside [`Self::pop`], in `recorded`'s
    /// tier if given, else the tier where `key` is queued, else where it owes
    /// time (highest tier first in both cases), else `fallback`.
    fn charge_unpopped(
        &mut self,
        key: QueueKey,
        recorded: Option<Priority>,
        fallback: Priority,
        elapsed: std::time::Duration,
    ) {
        const HIGHEST_FIRST: [Priority; 3] = [
            Priority::ClientLocal,
            Priority::NetworkRelay,
            Priority::Background,
        ];
        let tier = recorded
            .or_else(|| {
                HIGHEST_FIRST
                    .into_iter()
                    .find(|p| self.tiers[*p as usize].holds(key, true))
            })
            .or_else(|| {
                HIGHEST_FIRST
                    .into_iter()
                    .find(|p| self.tiers[*p as usize].holds(key, false))
            })
            .unwrap_or(fallback);
        self.tiers[tier as usize].charge_unscheduled(key, micros(elapsed));
        self.publish();
    }

    /// The tier the last `pop` served an event from.
    pub(super) fn last_popped_priority(&self) -> Option<Priority> {
        self.last_popped
    }

    /// Loop time charged to `contract` in `priority`'s tier, whether it is
    /// queued there or only owes time there.
    #[cfg(test)]
    pub(super) fn charged_us(
        &self,
        contract: ContractInstanceId,
        priority: Priority,
    ) -> Option<u64> {
        let tier = &self.tiers[priority as usize];
        let key = QueueKey::Contract(contract);
        tier.charged_us(key)
    }

    /// Returns `true` if all queues are empty.
    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.total_queued == 0
    }

    /// Returns the total number of queued events across all contracts.
    #[cfg(test)]
    pub(super) fn total_queued(&self) -> usize {
        self.total_queued
    }
}

/// Loop time in whole microseconds, saturating.
fn micros(elapsed: std::time::Duration) -> u64 {
    u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX)
}

/// The queue an event is scheduled under: its contract, the delegate a client
/// request is addressed to, or the shared no-identity queue.
fn queue_key(event: &ContractHandlerEvent) -> QueueKey {
    if let ContractHandlerEvent::DelegateRequest { req, .. } = event {
        return delegate_queue_key(req.key());
    }
    match extract_contract_id(event) {
        Some(cid) => QueueKey::Contract(cid),
        None => QueueKey::Default,
    }
}

/// The scheduling key for a delegate: its key hash, or the shared
/// no-identity key if the hash is not the expected length.
fn delegate_queue_key(delegate: &DelegateKey) -> QueueKey {
    match <[u8; DELEGATE_KEY_HASH_LEN]>::try_from(delegate.bytes()) {
        Ok(hash) => QueueKey::Delegate(hash),
        Err(_) => QueueKey::Default,
    }
}

/// Extract the contract identity from an event for queue routing.
///
/// Returns `Some(ContractInstanceId)` for events associated with a specific contract,
/// or `None` for events with no contract identity (delegate requests, disconnects, etc.).
fn extract_contract_id(event: &ContractHandlerEvent) -> Option<ContractInstanceId> {
    match event {
        ContractHandlerEvent::PutQuery { key, .. }
        | ContractHandlerEvent::UpdateQuery { key, .. }
        | ContractHandlerEvent::GetSummaryQuery { key, .. }
        | ContractHandlerEvent::GetDeltaQuery { key, .. }
        | ContractHandlerEvent::GetStateAndSummaryQuery { key }
        // EvictContract is routed to its contract's per-key queue so disk
        // reclamation is serialized with any other in-flight ops on that
        // key (e.g. a concurrent GET/PUT touching the same contract).
        | ContractHandlerEvent::EvictContract { key, .. } => Some(*key.id()),
        ContractHandlerEvent::GetQuery { instance_id, .. }
        | ContractHandlerEvent::RegisterSubscriberListener {
            key: instance_id, ..
        }
        // Same per-contract queue as the registration it undoes: it touches
        // the same executor state, which that queue serialises.
        | ContractHandlerEvent::UnregisterSubscriberListener {
            key: instance_id, ..
        } => Some(*instance_id),
        // These events have no contract identity and are routed to the default queue.
        ContractHandlerEvent::DelegateRequest { .. }
        | ContractHandlerEvent::DelegateResponse(_)
        | ContractHandlerEvent::ExportUserSecrets { .. }
        | ContractHandlerEvent::ExportUserSecretsResponse(_)
        | ContractHandlerEvent::ImportSecrets { .. }
        | ContractHandlerEvent::ImportSecretsResponse(_)
        | ContractHandlerEvent::PutResponse { .. }
        | ContractHandlerEvent::GetResponse { .. }
        | ContractHandlerEvent::UpdateResponse { .. }
        | ContractHandlerEvent::UpdateNoChange { .. }
        | ContractHandlerEvent::RegisterSubscriberListenerResponse { .. }
        | ContractHandlerEvent::UnregisterSubscriberListenerResponse { .. }
        | ContractHandlerEvent::QuerySubscriptions { .. }
        | ContractHandlerEvent::QuerySubscriptionsResponse
        | ContractHandlerEvent::GetSummaryResponse { .. }
        | ContractHandlerEvent::GetDeltaResponse { .. }
        | ContractHandlerEvent::GetStateAndSummaryResponse { .. }
        | ContractHandlerEvent::ClientDisconnect { .. }
        | ContractHandlerEvent::FetchCodeByHash { .. }
        | ContractHandlerEvent::FetchCodeByHashResponse { .. } => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    use freenet_stdlib::prelude::{
        ContractCode, ContractKey, Parameters, RelatedContracts, WrappedState,
    };

    use crate::contract::handler::EventId;

    fn make_contract_id(seed: u8) -> ContractInstanceId {
        make_contract_id_u32(seed as u32)
    }

    fn make_contract_id_u32(seed: u32) -> ContractInstanceId {
        let bytes = seed.to_le_bytes();
        let code = ContractCode::from(bytes.repeat(8)); // 32 bytes
        let params = Parameters::from(bytes.repeat(2)); // 8 bytes
        let key = ContractKey::from_params_and_code(&params, &code);
        *key.id()
    }

    fn make_event_id(id: u64) -> EventId {
        EventId { id }
    }

    fn make_get_event(contract_id: ContractInstanceId) -> ContractHandlerEvent {
        ContractHandlerEvent::GetQuery {
            instance_id: contract_id,
            return_contract_code: false,
        }
    }

    /// Extract the routed contract id from a `GetQuery` test event.
    fn get_cid(event: ContractHandlerEvent) -> ContractInstanceId {
        let ContractHandlerEvent::GetQuery { instance_id, .. } = event else {
            panic!("expected GetQuery event");
        };
        instance_id
    }

    fn make_delegate_event() -> ContractHandlerEvent {
        ContractHandlerEvent::ClientDisconnect {
            client_id: crate::client_events::ClientId::next(),
        }
    }

    impl FairEventQueue {
        /// Test shim: push at the default (`NetworkRelay`) priority.
        fn try_push_default(
            &mut self,
            id: EventId,
            event: ContractHandlerEvent,
        ) -> Result<(), Box<RejectedEvent>> {
            self.try_push(id, event, Priority::DEFAULT)
        }

        /// Test helper: total events queued in the given tier.
        fn tier_queued(&self, priority: Priority) -> usize {
            self.tiers[priority as usize].queued
        }
    }

    #[test]
    fn test_round_robin_fairness() {
        let mut queue = FairEventQueue::new();
        let a = make_contract_id(1);
        let b = make_contract_id(2);

        // Push 10 events for A, then 10 for B
        for i in 0..10u64 {
            queue
                .try_push_default(make_event_id(i), make_get_event(a))
                .expect("push should succeed");
        }
        for i in 10..20u64 {
            queue
                .try_push_default(make_event_id(i), make_get_event(b))
                .expect("push should succeed");
        }

        // Pop all — should interleave: A, B, A, B, ...
        let mut results = Vec::new();
        while let Some((_, event)) = queue.pop() {
            let ContractHandlerEvent::GetQuery { instance_id, .. } = event else {
                panic!("unexpected event type");
            };
            results.push(instance_id);
        }

        assert_eq!(results.len(), 20);
        for i in 0..10 {
            assert_eq!(results[i * 2], a, "expected A at position {}", i * 2);
            assert_eq!(
                results[i * 2 + 1],
                b,
                "expected B at position {}",
                i * 2 + 1
            );
        }
    }

    #[test]
    fn test_per_contract_limit() {
        let mut queue = FairEventQueue::new();
        let contract_id = make_contract_id(1);

        // Fill to the limit
        for i in 0..MAX_QUEUED_PER_CONTRACT as u64 {
            queue
                .try_push_default(make_event_id(i), make_get_event(contract_id))
                .expect("should succeed within limit");
        }

        // One more should be rejected
        let result = queue.try_push_default(
            make_event_id(MAX_QUEUED_PER_CONTRACT as u64),
            make_get_event(contract_id),
        );
        assert!(
            result.is_err(),
            "should reject when per-contract limit exceeded"
        );
    }

    /// Fill the queue with `priority` events across many contracts up to `target`
    /// total. Each contract holds at most `MAX_QUEUED_PER_CONTRACT`. Returns the
    /// next unused event id.
    fn fill_to(queue: &mut FairEventQueue, priority: Priority, target: usize) -> u64 {
        let mut pushed = queue.total_queued();
        // Start high so fill_to's synthetic contracts never collide with the
        // small hand-picked seeds individual tests use.
        let mut contract_seed = 1_000_000u32;
        let mut event_id = 1_000_000u64;
        while pushed < target {
            let batch = (target - pushed).min(MAX_QUEUED_PER_CONTRACT);
            // Vary the contract id by seed so we never hit the per-contract cap.
            let contract_id = make_contract_id_u32(contract_seed);
            for _ in 0..batch {
                queue
                    .try_push(
                        make_event_id(event_id),
                        make_get_event(contract_id),
                        priority,
                    )
                    .expect("should succeed below the relevant cap");
                event_id += 1;
                pushed += 1;
            }
            contract_seed = contract_seed.wrapping_add(1);
        }
        event_id
    }

    #[test]
    fn test_foreground_soft_cap_then_client_reserve_then_hard_cap() {
        let mut queue = FairEventQueue::new();
        let soft_cap = MAX_TOTAL_FAIR_QUEUE - CLIENT_LOCAL_RESERVE;

        // Foreground (NetworkRelay) fills to the soft cap, then is refused —
        // the CLIENT_LOCAL_RESERVE headroom stays free for client work.
        let mut event_id = fill_to(&mut queue, Priority::NetworkRelay, soft_cap);
        assert_eq!(queue.total_queued(), soft_cap);
        let relay_over = queue.try_push(
            make_event_id(event_id),
            make_get_event(make_contract_id_u32(9_999)),
            Priority::NetworkRelay,
        );
        assert!(
            relay_over.is_err(),
            "NetworkRelay must be refused once the soft cap (reserve) is reached"
        );
        event_id += 1;

        // ClientLocal keeps being admitted into the reserve, up to the hard cap.
        event_id = fill_to(&mut queue, Priority::ClientLocal, MAX_TOTAL_FAIR_QUEUE).max(event_id);
        assert_eq!(queue.total_queued(), MAX_TOTAL_FAIR_QUEUE);

        // Even ClientLocal is refused at the hard cap.
        let client_over = queue.try_push(
            make_event_id(event_id),
            make_get_event(make_contract_id_u32(8_888)),
            Priority::ClientLocal,
        );
        assert!(
            client_over.is_err(),
            "ClientLocal must still be refused at the hard MAX_TOTAL_FAIR_QUEUE cap"
        );
    }

    #[test]
    fn test_default_queue_participates() {
        let mut queue = FairEventQueue::new();
        let contract_id = make_contract_id(1);

        // Push one delegate (default) event and one contract event
        queue
            .try_push_default(make_event_id(0), make_delegate_event())
            .expect("push should succeed");
        queue
            .try_push_default(make_event_id(1), make_get_event(contract_id))
            .expect("push should succeed");

        assert_eq!(queue.total_queued(), 2);

        // Both should be popped
        let first = queue.pop();
        let second = queue.pop();
        let third = queue.pop();

        assert!(first.is_some(), "first pop should return an event");
        assert!(second.is_some(), "second pop should return an event");
        assert!(third.is_none(), "third pop should be empty");
    }

    #[test]
    fn test_empty_queue_removal() {
        let mut queue = FairEventQueue::new();
        let contract_id = make_contract_id(1);

        queue
            .try_push_default(make_event_id(0), make_get_event(contract_id))
            .expect("push should succeed");
        queue
            .try_push_default(make_event_id(1), make_get_event(contract_id))
            .expect("push should succeed");

        // Pop both events
        queue.pop().expect("first pop should succeed");
        queue.pop().expect("second pop should succeed");

        // Queue should be empty, and every tier's internal maps fully drained.
        assert!(queue.is_empty());
        for tier in &queue.tiers {
            assert!(
                tier.contract_queues.is_empty(),
                "contract queue map should be empty"
            );
            assert!(tier.schedule.is_empty(), "schedule should be empty");
            assert!(tier.active.is_empty(), "no key should be active");
            assert_eq!(tier.queued, 0, "tier count should be zero");
        }
    }

    #[test]
    fn test_single_contract_preserves_order() {
        let mut queue = FairEventQueue::new();
        let contract_id = make_contract_id(1);

        // Push events with distinct IDs to track ordering
        for i in 0..5u64 {
            queue
                .try_push_default(make_event_id(i), make_get_event(contract_id))
                .expect("push should succeed");
        }

        // Pop all and verify order matches insertion order
        let mut popped_ids = Vec::new();
        while let Some((id, _)) = queue.pop() {
            popped_ids.push(id.id);
        }

        assert_eq!(popped_ids, vec![0, 1, 2, 3, 4]);
    }

    #[test]
    fn test_stress_many_contracts() {
        let mut queue = FairEventQueue::new();
        // Stay within the NetworkRelay soft cap (MAX_TOTAL - reserve = 4744):
        // 47 * 100 = 4700 fits; the reserve stays free for ClientLocal.
        let num_contracts = 47usize;
        let events_per_contract = MAX_QUEUED_PER_CONTRACT;

        // Push exactly events_per_contract events for each of num_contracts contracts
        let mut event_id = 0u64;
        for seed in 0..num_contracts as u8 {
            let contract_id = make_contract_id(seed);
            for _ in 0..events_per_contract {
                queue
                    .try_push_default(make_event_id(event_id), make_get_event(contract_id))
                    .expect("push should succeed");
                event_id += 1;
            }
        }

        assert_eq!(queue.total_queued(), num_contracts * events_per_contract);

        // Pop all events and count per-contract
        let mut per_contract_counts: HashMap<ContractInstanceId, usize> = HashMap::new();
        while let Some((_, event)) = queue.pop() {
            let ContractHandlerEvent::GetQuery { instance_id, .. } = event else {
                panic!("unexpected event type");
            };
            *per_contract_counts.entry(instance_id).or_insert(0) += 1;
        }

        // Each contract should have exactly events_per_contract events processed
        assert_eq!(per_contract_counts.len(), num_contracts);
        for count in per_contract_counts.values() {
            assert_eq!(*count, events_per_contract);
        }

        assert!(queue.is_empty());
    }

    #[test]
    fn test_stress_mixed_load() {
        let mut queue = FairEventQueue::new();
        let hot_contract = make_contract_id(0);
        let num_cold = 99usize;

        // Push MAX_QUEUED_PER_CONTRACT events for hot contract
        for i in 0..MAX_QUEUED_PER_CONTRACT as u64 {
            queue
                .try_push_default(make_event_id(i), make_get_event(hot_contract))
                .expect("push should succeed");
        }

        // Push 1 event each for cold contracts
        for (event_id, seed) in (MAX_QUEUED_PER_CONTRACT as u64..).zip(1..=num_cold as u8) {
            let contract_id = make_contract_id(seed);
            queue
                .try_push_default(make_event_id(event_id), make_get_event(contract_id))
                .expect("push should succeed");
        }

        let total = MAX_QUEUED_PER_CONTRACT + num_cold;
        assert_eq!(queue.total_queued(), total);

        // Pop all events — cold contracts should not be starved
        // In round-robin: hot gets 1 slot per rotation, cold contracts get 1 slot each
        // After all cold contracts are served (99 pops), the hot contract gets 99 of its 100 events
        // processed as part of the rotation. The final 1 hot event comes last.
        let mut hot_positions = Vec::new();
        let mut cold_positions = Vec::new();

        let mut position = 0;
        while let Some((_, event)) = queue.pop() {
            let ContractHandlerEvent::GetQuery { instance_id, .. } = event else {
                panic!("unexpected event type");
            };
            if instance_id == hot_contract {
                hot_positions.push(position);
            } else {
                cold_positions.push(position);
            }
            position += 1;
        }

        assert_eq!(hot_positions.len(), MAX_QUEUED_PER_CONTRACT);
        assert_eq!(cold_positions.len(), num_cold);

        // The hot contract should not have all its events processed before any cold events.
        // With round-robin, hot events are interleaved with cold events.
        // At least some cold contracts should appear before the hot contract's last event.
        let last_cold = cold_positions.iter().max().copied().unwrap_or(0);
        let first_hot = hot_positions.iter().min().copied().unwrap_or(usize::MAX);

        // Hot contract's first event should appear before some cold events (they interleave)
        assert!(
            first_hot < last_cold,
            "hot contract events should interleave with cold contract events"
        );

        // The hot contract should not dominate: its events should be spread out
        // (not all consecutive). Verify by checking that cold contracts appear
        // before hot contract exhausts its queue.
        assert_eq!(position, total, "all events should be popped");
    }

    #[test]
    fn test_is_empty() {
        let mut queue = FairEventQueue::new();
        assert!(queue.is_empty());

        let contract_id = make_contract_id(1);
        queue
            .try_push_default(make_event_id(0), make_get_event(contract_id))
            .expect("push should succeed");
        assert!(!queue.is_empty());

        queue.pop();
        assert!(queue.is_empty());
    }

    #[test]
    fn test_put_event_routing() {
        let mut queue = FairEventQueue::new();
        let code = ContractCode::from(vec![42u8; 32]);
        let params = Parameters::from(vec![7u8; 8]);
        let key = ContractKey::from_params_and_code(&params, &code);
        let contract_id = *key.id();

        // PutQuery should be routed to the contract's queue
        let event = ContractHandlerEvent::PutQuery {
            key,
            state: WrappedState::new(vec![1, 2, 3]),
            related_contracts: RelatedContracts::default(),
            contract: None,
            origin: crate::contract::PutOrigin::LocalClient,
        };

        queue
            .try_push_default(make_event_id(0), event)
            .expect("push should succeed");

        assert_eq!(queue.total_queued(), 1);
        // Default tier (NetworkRelay) holds it under the routed contract key.
        assert!(
            queue.tiers[Priority::DEFAULT as usize]
                .contract_queues
                .contains_key(&contract_id)
        );
    }

    #[test]
    fn test_default_queue_per_slot_limit() {
        let mut queue = FairEventQueue::new();

        // Fill default queue to per-slot limit with ClientDisconnect events
        for i in 0..MAX_QUEUED_PER_CONTRACT as u64 {
            queue
                .try_push_default(make_event_id(i), make_delegate_event())
                .expect("should succeed within limit");
        }

        // One more should be rejected
        let result = queue.try_push_default(
            make_event_id(MAX_QUEUED_PER_CONTRACT as u64),
            make_delegate_event(),
        );
        assert!(
            result.is_err(),
            "should reject when default queue per-slot limit exceeded"
        );
    }

    #[test]
    fn test_interleaved_push_pop() {
        let mut queue = FairEventQueue::new();
        let a = make_contract_id(1);
        let b = make_contract_id(2);

        // Push event for A, pop (gets A)
        queue
            .try_push_default(make_event_id(0), make_get_event(a))
            .unwrap();
        let (id0, _) = queue.pop().expect("should pop A");
        assert_eq!(id0.id, 0);

        // Push events for B and A
        queue
            .try_push_default(make_event_id(1), make_get_event(b))
            .unwrap();
        queue
            .try_push_default(make_event_id(2), make_get_event(a))
            .unwrap();

        // Round-robin should give B first (B was added after A was drained,
        // so B is ahead of A in the schedule)
        let (id1, ev1) = queue.pop().expect("should pop B");
        let ContractHandlerEvent::GetQuery { instance_id, .. } = ev1 else {
            panic!("unexpected event type");
        };
        assert_eq!(instance_id, b, "expected B (id={})", id1.id);

        // Then A
        let (id2, ev2) = queue.pop().expect("should pop A");
        let ContractHandlerEvent::GetQuery { instance_id, .. } = ev2 else {
            panic!("unexpected event type");
        };
        assert_eq!(instance_id, a, "expected A (id={})", id2.id);

        assert!(queue.pop().is_none());
    }

    #[test]
    fn test_interleaved_three_contracts() {
        let mut queue = FairEventQueue::new();
        let a = make_contract_id(1);
        let b = make_contract_id(2);
        let c = make_contract_id(3);

        // Fill: A(3), B(2), C(1)
        for i in 0..3u64 {
            queue
                .try_push_default(make_event_id(i), make_get_event(a))
                .unwrap();
        }
        for i in 3..5u64 {
            queue
                .try_push_default(make_event_id(i), make_get_event(b))
                .unwrap();
        }
        queue
            .try_push_default(make_event_id(5), make_get_event(c))
            .unwrap();

        // Pop 3 — should be one from each (A, B, C in round-robin)
        let mut first_round = Vec::new();
        for _ in 0..3 {
            let (_, ev) = queue.pop().unwrap();
            let ContractHandlerEvent::GetQuery { instance_id, .. } = ev else {
                panic!("unexpected");
            };
            first_round.push(instance_id);
        }
        assert_eq!(first_round, vec![a, b, c]);

        // C is now drained, so second round is A, B
        let mut second_round = Vec::new();
        for _ in 0..2 {
            let (_, ev) = queue.pop().unwrap();
            let ContractHandlerEvent::GetQuery { instance_id, .. } = ev else {
                panic!("unexpected");
            };
            second_round.push(instance_id);
        }
        assert_eq!(second_round, vec![a, b]);

        // Third round: only A remains
        let (_, ev) = queue.pop().unwrap();
        let ContractHandlerEvent::GetQuery { instance_id, .. } = ev else {
            panic!("unexpected");
        };
        assert_eq!(instance_id, a);

        assert!(queue.pop().is_none());
    }

    /// Test that extract_contract_id correctly routes all event variants.
    #[test]
    fn test_extract_contract_id_all_variants() {
        use freenet_stdlib::prelude::UpdateData;
        use tokio::sync::mpsc;

        let code = ContractCode::from(vec![99u8; 32]);
        let params = Parameters::from(vec![88u8; 8]);
        let key = ContractKey::from_params_and_code(&params, &code);
        let contract_id = *key.id();

        // Events that SHOULD map to a contract queue (Some)
        let contract_events: Vec<(&str, ContractHandlerEvent)> = vec![
            (
                "PutQuery",
                ContractHandlerEvent::PutQuery {
                    key,
                    state: WrappedState::new(vec![1]),
                    related_contracts: RelatedContracts::default(),
                    contract: None,
                    origin: crate::contract::PutOrigin::LocalClient,
                },
            ),
            (
                "UpdateQuery",
                ContractHandlerEvent::UpdateQuery {
                    key,
                    data: UpdateData::Delta(freenet_stdlib::prelude::StateDelta::from(vec![2]))
                        .into(),
                    related_contracts: RelatedContracts::default(),
                },
            ),
            (
                "GetQuery",
                ContractHandlerEvent::GetQuery {
                    instance_id: contract_id,
                    return_contract_code: false,
                },
            ),
            (
                "GetSummaryQuery",
                ContractHandlerEvent::GetSummaryQuery { key },
            ),
            (
                "GetDeltaQuery",
                ContractHandlerEvent::GetDeltaQuery {
                    key,
                    their_summary: freenet_stdlib::prelude::StateSummary::from(vec![3]),
                },
            ),
            (
                "RegisterSubscriberListener",
                ContractHandlerEvent::RegisterSubscriberListener {
                    key: contract_id,
                    client_id: crate::client_events::ClientId::next(),
                    summary: None,
                    subscriber_listener: mpsc::channel(64).0,
                    user: None,
                },
            ),
            // Same per-key queue as the registration it undoes (#6685).
            (
                "UnregisterSubscriberListener",
                ContractHandlerEvent::UnregisterSubscriberListener {
                    key: contract_id,
                    client_id: crate::client_events::ClientId::next(),
                },
            ),
            // EvictContract must route to the contract's per-key queue so
            // disk reclamation is serialized with other ops on that key.
            (
                "EvictContract",
                ContractHandlerEvent::EvictContract {
                    key,
                    expected_generation: 0,
                },
            ),
        ];

        for (name, event) in &contract_events {
            let result = extract_contract_id(event);
            assert_eq!(
                result,
                Some(contract_id),
                "{name} should route to contract queue"
            );
        }

        // Events that SHOULD map to the default queue (None)
        let default_events: Vec<(&str, ContractHandlerEvent)> = vec![
            (
                "DelegateRequest",
                ContractHandlerEvent::DelegateRequest {
                    req: freenet_stdlib::client_api::DelegateRequest::ApplicationMessages {
                        key: freenet_stdlib::prelude::DelegateKey::new(
                            [1u8; 32],
                            freenet_stdlib::prelude::CodeHash::new([0u8; 32]),
                        ),
                        params: Parameters::from(vec![]),
                        inbound: vec![],
                    },
                    origin_contract: None,
                    connection_scope: crate::client_events::ConnectionScope::Local,
                    user_context: None,
                    lane_ticket: Default::default(),
                },
            ),
            (
                "DelegateResponse",
                ContractHandlerEvent::DelegateResponse(Ok(vec![])),
            ),
            (
                "ClientDisconnect",
                ContractHandlerEvent::ClientDisconnect {
                    client_id: crate::client_events::ClientId::next(),
                },
            ),
            (
                "PutResponse",
                ContractHandlerEvent::PutResponse {
                    new_value: Ok(WrappedState::new(vec![])),
                    state_changed: false,
                },
            ),
            (
                "GetResponse",
                ContractHandlerEvent::GetResponse {
                    key: None,
                    response: Ok(crate::contract::handler::StoreResponse {
                        state: None,
                        contract: None,
                    }),
                },
            ),
            (
                "UpdateResponse",
                ContractHandlerEvent::UpdateResponse {
                    new_value: Ok(WrappedState::new(vec![])),
                    state_changed: false,
                },
            ),
            (
                "UpdateNoChange",
                ContractHandlerEvent::UpdateNoChange { key },
            ),
            (
                "RegisterSubscriberListenerResponse",
                ContractHandlerEvent::RegisterSubscriberListenerResponse { result: Ok(()) },
            ),
            (
                "UnregisterSubscriberListenerResponse",
                ContractHandlerEvent::UnregisterSubscriberListenerResponse {
                    was_subscribed: true,
                },
            ),
            (
                "QuerySubscriptionsResponse",
                ContractHandlerEvent::QuerySubscriptionsResponse,
            ),
            (
                "GetSummaryResponse",
                ContractHandlerEvent::GetSummaryResponse {
                    key,
                    summary: Ok(freenet_stdlib::prelude::StateSummary::from(vec![])),
                },
            ),
            (
                "GetDeltaResponse",
                ContractHandlerEvent::GetDeltaResponse {
                    key,
                    delta: Ok(freenet_stdlib::prelude::StateDelta::from(vec![])),
                },
            ),
            (
                "QuerySubscriptions",
                ContractHandlerEvent::QuerySubscriptions {
                    callback: mpsc::channel::<crate::message::QueryResult>(1).0,
                },
            ),
        ];

        for (name, event) in &default_events {
            let result = extract_contract_id(event);
            assert_eq!(result, None, "{name} should route to default queue");
        }
    }

    // ── Priority tiering (#4534) ──────────────────────────────────────────

    /// The tier an event was served from is reported after the `pop`, so the
    /// loop can tell the node's own client's events from every other.
    ///
    /// FALSIFY: drop the `self.last_popped = Some(priority);` in `pop`.
    #[test]
    fn last_popped_priority_reports_the_tier_served() {
        let mut queue = FairEventQueue::new();
        assert_eq!(queue.last_popped_priority(), None);
        queue
            .try_push(
                make_event_id(0),
                make_get_event(make_contract_id_u32(1)),
                Priority::NetworkRelay,
            )
            .unwrap();
        queue
            .try_push(
                make_event_id(1),
                make_get_event(make_contract_id_u32(2)),
                Priority::ClientLocal,
            )
            .unwrap();
        queue.pop().expect("an event");
        assert_eq!(queue.last_popped_priority(), Some(Priority::ClientLocal));
        queue.pop().expect("an event");
        assert_eq!(queue.last_popped_priority(), Some(Priority::NetworkRelay));
    }

    #[test]
    fn pop_drains_higher_priority_first() {
        let mut queue = FairEventQueue::new();
        let bg = make_contract_id_u32(1);
        let relay = make_contract_id_u32(2);
        let client = make_contract_id_u32(3);

        // Interleave the push order so ordering can't come from insertion order.
        queue
            .try_push(make_event_id(0), make_get_event(bg), Priority::Background)
            .unwrap();
        queue
            .try_push(
                make_event_id(1),
                make_get_event(relay),
                Priority::NetworkRelay,
            )
            .unwrap();
        queue
            .try_push(
                make_event_id(2),
                make_get_event(client),
                Priority::ClientLocal,
            )
            .unwrap();

        let order: Vec<ContractInstanceId> = std::iter::from_fn(|| queue.pop())
            .map(|(_, ev)| get_cid(ev))
            .collect();
        assert_eq!(
            order,
            vec![client, relay, bg],
            "must drain ClientLocal, then NetworkRelay, then Background"
        );
    }

    #[test]
    fn client_local_admitted_when_queue_full_of_background() {
        let mut queue = FairEventQueue::new();
        // Background, like any sub-ClientLocal class, is admission-capped at the
        // soft cap (it must leave the reserve free). So the most Background the
        // queue can hold is `soft_cap`.
        let soft_cap = MAX_TOTAL_FAIR_QUEUE - CLIENT_LOCAL_RESERVE;
        fill_to(&mut queue, Priority::Background, soft_cap);
        assert_eq!(queue.total_queued(), soft_cap);

        // ClientLocal is admitted straight into the reserve even with the queue
        // full of background — no eviction needed below the hard cap. Spread
        // across several contracts to stay under the per-contract-per-tier cap.
        for i in 0..CLIENT_LOCAL_RESERVE as u64 {
            let client = make_contract_id_u32(7000 + (i / MAX_QUEUED_PER_CONTRACT as u64) as u32);
            queue
                .try_push(
                    make_event_id(100_000 + i),
                    make_get_event(client),
                    Priority::ClientLocal,
                )
                .expect("ClientLocal must use the reserved lane past the soft cap");
        }
        assert_eq!(queue.total_queued(), MAX_TOTAL_FAIR_QUEUE);

        // Now the reserve is exhausted: a further ClientLocal needs room, which
        // eviction of Background provides (the loop's helper does evict→retry).
        let evicted = queue.evict_background(CLIENT_LOCAL_RESERVE);
        assert_eq!(evicted.len(), CLIENT_LOCAL_RESERVE);
        assert!(evicted.iter().all(|e| e.priority == Priority::Background));
        queue
            .try_push(
                make_event_id(999_999),
                make_get_event(make_contract_id_u32(7777)),
                Priority::ClientLocal,
            )
            .expect("ClientLocal admitted after Background eviction frees space");
    }

    #[test]
    fn evict_background_only_touches_background_tier() {
        let mut queue = FairEventQueue::new();
        let relay = make_contract_id_u32(2);
        let client = make_contract_id_u32(3);
        queue
            .try_push(
                make_event_id(0),
                make_get_event(relay),
                Priority::NetworkRelay,
            )
            .unwrap();
        queue
            .try_push(
                make_event_id(1),
                make_get_event(client),
                Priority::ClientLocal,
            )
            .unwrap();
        // 5 background events.
        for i in 0..5u64 {
            queue
                .try_push(
                    make_event_id(10 + i),
                    make_get_event(make_contract_id_u32(100 + i as u32)),
                    Priority::Background,
                )
                .unwrap();
        }
        assert_eq!(queue.background_queued(), 5);

        // Evicting more than present drains only background; foreground untouched.
        let evicted = queue.evict_background(100);
        assert_eq!(evicted.len(), 5);
        assert_eq!(queue.background_queued(), 0);
        assert_eq!(
            queue.tier_queued(Priority::NetworkRelay),
            1,
            "relay event must survive background eviction"
        );
        assert_eq!(
            queue.tier_queued(Priority::ClientLocal),
            1,
            "client event must survive background eviction"
        );
        assert_eq!(queue.total_queued(), 2);
    }

    #[test]
    fn per_contract_cap_is_per_tier() {
        // A contract saturated with Background must not block a ClientLocal op
        // on the SAME contract — the per-contract cap is scoped to the tier.
        let mut queue = FairEventQueue::new();
        let key = make_contract_id_u32(42);
        for i in 0..MAX_QUEUED_PER_CONTRACT as u64 {
            queue
                .try_push(make_event_id(i), make_get_event(key), Priority::Background)
                .expect("background fills its own per-contract slot");
        }
        // Same contract, ClientLocal tier — still has its own fresh slot.
        queue
            .try_push(
                make_event_id(9999),
                make_get_event(key),
                Priority::ClientLocal,
            )
            .expect("ClientLocal on a Background-saturated contract must still be admitted");

        // And ClientLocal drains first despite being pushed last.
        let (_, ev) = queue.pop().unwrap();
        assert_eq!(get_cid(ev), key);
        assert_eq!(queue.tier_queued(Priority::ClientLocal), 0);
        assert_eq!(
            queue.tier_queued(Priority::Background),
            MAX_QUEUED_PER_CONTRACT
        );
    }

    #[test]
    fn within_tier_round_robin_preserved() {
        // Two contracts in the SAME tier interleave fairly (the original
        // guarantee, now scoped per tier).
        let mut queue = FairEventQueue::new();
        let a = make_contract_id_u32(1);
        let b = make_contract_id_u32(2);
        for i in 0..4u64 {
            queue
                .try_push(make_event_id(i), make_get_event(a), Priority::NetworkRelay)
                .unwrap();
        }
        for i in 4..8u64 {
            queue
                .try_push(make_event_id(i), make_get_event(b), Priority::NetworkRelay)
                .unwrap();
        }
        let order: Vec<ContractInstanceId> = std::iter::from_fn(|| queue.pop())
            .map(|(_, ev)| get_cid(ev))
            .collect();
        assert_eq!(order, vec![a, b, a, b, a, b, a, b]);
    }

    #[test]
    fn relay_not_starved_by_sustained_client_load() {
        // With a permanent backlog of both ClientLocal and NetworkRelay work,
        // the anti-starvation floor must serve a NetworkRelay event at least
        // once every (RELAY_STARVATION_FLOOR + 1) pops (#4534 review).
        let mut queue = FairEventQueue::new();
        let client = make_contract_id_u32(1);
        let relay = make_contract_id_u32(2);

        // Saturate both tiers (spread across contracts to dodge per-contract cap).
        for i in 0..1000u64 {
            queue
                .try_push(
                    make_event_id(i),
                    make_get_event(make_contract_id_u32(1000 + (i / 50) as u32)),
                    Priority::ClientLocal,
                )
                .unwrap();
        }
        for i in 0..1000u64 {
            queue
                .try_push(
                    make_event_id(10_000 + i),
                    make_get_event(make_contract_id_u32(2000 + (i / 50) as u32)),
                    Priority::NetworkRelay,
                )
                .unwrap();
        }
        let _ = (client, relay);

        // Pop a long run and assert NetworkRelay is served on a bounded cadence:
        // no window of (FLOOR + 1) consecutive pops is all-ClientLocal.
        let mut gap = 0usize; // pops since last NetworkRelay
        let mut max_gap = 0usize;
        let mut relay_served = 0usize;
        for _ in 0..400 {
            let (_, ev) = queue.pop().unwrap();
            let cid = get_cid(ev);
            // relay contracts are the 2000.. series
            let is_relay = (2000..3000).any(|s| make_contract_id_u32(s) == cid);
            if is_relay {
                relay_served += 1;
                max_gap = max_gap.max(gap);
                gap = 0;
            } else {
                gap += 1;
            }
        }
        max_gap = max_gap.max(gap);
        assert!(relay_served > 0, "NetworkRelay must not be fully starved");
        assert!(
            max_gap <= RELAY_STARVATION_FLOOR,
            "gap between relay pops ({max_gap}) must not exceed the floor ({RELAY_STARVATION_FLOOR})"
        );
        // Client work still dominates: vastly more client than relay served.
        assert!(
            relay_served < 400 / 2,
            "client work should still dominate scheduling"
        );
    }

    #[test]
    fn uncontested_client_burst_does_not_trip_floor() {
        // With NO lower-tier work waiting, a long ClientLocal burst is served
        // back-to-back — the floor only applies when lower work is starved.
        let mut queue = FairEventQueue::new();
        for i in 0..200u64 {
            queue
                .try_push(
                    make_event_id(i),
                    make_get_event(make_contract_id_u32(1000 + (i / 50) as u32)),
                    Priority::ClientLocal,
                )
                .unwrap();
        }
        // All 200 pops are ClientLocal (no relay/background to divert to).
        for _ in 0..200 {
            assert!(queue.pop().is_some());
        }
        assert!(queue.is_empty());
    }

    /// Pop `n` events and report the tier each one was served from.
    fn pop_tiers(queue: &mut FairEventQueue, n: usize) -> Vec<Priority> {
        (0..n)
            .map(|_| {
                let before = queue.stats();
                queue.pop().expect("queue must not run empty");
                let after = queue.stats();
                if after.depth_client_local < before.depth_client_local {
                    Priority::ClientLocal
                } else if after.depth_network_relay < before.depth_network_relay {
                    Priority::NetworkRelay
                } else {
                    Priority::Background
                }
            })
            .collect()
    }

    /// Longest run of consecutive pops in `served` that did not serve `tier`.
    fn max_gap(served: &[Priority], tier: Priority) -> usize {
        served
            .split(|p| *p == tier)
            .map(<[Priority]>::len)
            .max()
            .unwrap_or(0)
    }

    #[test]
    fn background_not_starved_by_sustained_relay_load() {
        // Regression: with a permanent NetworkRelay backlog (the tier remote
        // peers feed) and NO ClientLocal load, Background used to be shut out
        // completely — the relay floor never fires without client load, and it
        // serves NetworkRelay first anyway. That suspended all Background work
        // (at the time including EvictContract disk reclamation) for as long as
        // a peer kept one relay event queued. Background must be served once
        // every (BACKGROUND_STARVATION_FLOOR + 1) pops.
        let mut queue = FairEventQueue::new();
        fill_to(&mut queue, Priority::NetworkRelay, 1000);
        fill_to(&mut queue, Priority::Background, 2000);

        let served = pop_tiers(&mut queue, 400);
        let background_served = served
            .iter()
            .filter(|p| **p == Priority::Background)
            .count();
        assert_eq!(
            background_served,
            400 / (BACKGROUND_STARVATION_FLOOR + 1),
            "Background must get exactly its floor share under sustained relay load"
        );
        assert!(
            max_gap(&served, Priority::Background) <= BACKGROUND_STARVATION_FLOOR,
            "gap between background pops must not exceed the floor ({BACKGROUND_STARVATION_FLOOR})"
        );
    }

    #[test]
    fn background_floor_counts_only_pops_that_passed_background_over() {
        // A long NetworkRelay burst with NO Background waiting must not bank
        // credit towards the floor: a Background event that arrives afterwards
        // still yields to the relay work queued with it.
        let mut queue = FairEventQueue::new();
        fill_to(&mut queue, Priority::NetworkRelay, 200);
        assert_eq!(
            pop_tiers(&mut queue, 200),
            vec![Priority::NetworkRelay; 200]
        );
        assert!(queue.is_empty());

        queue
            .try_push(
                make_event_id(0),
                make_get_event(make_contract_id_u32(1)),
                Priority::Background,
            )
            .unwrap();
        for i in 0..5u64 {
            queue
                .try_push(
                    make_event_id(1 + i),
                    make_get_event(make_contract_id_u32(2)),
                    Priority::NetworkRelay,
                )
                .unwrap();
        }
        let mut expected = vec![Priority::NetworkRelay; 5];
        expected.push(Priority::Background);
        assert_eq!(pop_tiers(&mut queue, 6), expected);
        assert!(queue.is_empty());
    }

    #[test]
    fn both_floors_hold_with_all_tiers_saturated() {
        // With a permanent backlog in all three tiers each floor keeps its own
        // bound, one extra pop apart: every round is RELAY_STARVATION_FLOOR
        // ClientLocal pops, one NetworkRelay, one Background.
        let mut queue = FairEventQueue::new();
        fill_to(&mut queue, Priority::ClientLocal, 1000);
        fill_to(&mut queue, Priority::NetworkRelay, 2000);
        fill_to(&mut queue, Priority::Background, 3000);

        let served = pop_tiers(&mut queue, 600);
        assert!(
            max_gap(&served, Priority::NetworkRelay) <= RELAY_STARVATION_FLOOR + 1,
            "relay gap must stay within its floor plus one forced Background pop"
        );
        assert!(
            max_gap(&served, Priority::Background) <= BACKGROUND_STARVATION_FLOOR + 1,
            "background gap must stay within its floor plus one forced relay pop"
        );
        // Client work still dominates.
        let client_served = served
            .iter()
            .filter(|p| **p == Priority::ClientLocal)
            .count();
        assert!(
            client_served > 600 * 3 / 4,
            "client work should still dominate scheduling, got {client_served}/600"
        );
    }

    #[test]
    fn forced_background_pop_does_not_restart_relay_floor() {
        // Background has already been passed over by relay work when client
        // load arrives, so its floor comes due in the middle of a ClientLocal
        // streak. Serving it must not reset that streak, or NetworkRelay would
        // wait a full RELAY_STARVATION_FLOOR again on top of the pops it has
        // already sat out.
        let mut queue = FairEventQueue::new();
        fill_to(&mut queue, Priority::NetworkRelay, 1000);
        fill_to(&mut queue, Priority::Background, 2000);
        assert_eq!(pop_tiers(&mut queue, 10), vec![Priority::NetworkRelay; 10]);
        fill_to(&mut queue, Priority::ClientLocal, 2990);

        let served = pop_tiers(&mut queue, 200);
        let first_background = BACKGROUND_STARVATION_FLOOR - 10;
        assert_eq!(
            served[first_background],
            Priority::Background,
            "Background floor must fire mid-streak"
        );
        assert!(
            max_gap(&served, Priority::NetworkRelay) <= RELAY_STARVATION_FLOOR + 1,
            "a forced Background pop must not push the relay floor back"
        );
    }

    #[test]
    fn client_and_background_only_serve_one_background_per_floor() {
        // No NetworkRelay work: both floors come due on the same pop (the
        // relay floor falls through to Background). Exactly one Background
        // event is served per RELAY_STARVATION_FLOOR ClientLocal pops — the
        // two floors must not add up.
        let mut queue = FairEventQueue::new();
        fill_to(&mut queue, Priority::ClientLocal, 1000);
        fill_to(&mut queue, Priority::Background, 2000);

        let served = pop_tiers(&mut queue, 4 * (RELAY_STARVATION_FLOOR + 1));
        let mut round = vec![Priority::ClientLocal; RELAY_STARVATION_FLOOR];
        round.push(Priority::Background);
        assert_eq!(served, round.repeat(4));
    }

    #[test]
    fn per_contract_rejection_keeps_reason() {
        // A per-contract-cap rejection is flagged PerContract (so the loop skips
        // the futile Background eviction); a global-cap rejection is
        // GlobalCapacity.
        let mut queue = FairEventQueue::new();
        let key = make_contract_id_u32(1);
        for i in 0..MAX_QUEUED_PER_CONTRACT as u64 {
            queue
                .try_push(
                    make_event_id(i),
                    make_get_event(key),
                    Priority::NetworkRelay,
                )
                .unwrap();
        }
        let rejected = queue
            .try_push(
                make_event_id(999),
                make_get_event(key),
                Priority::NetworkRelay,
            )
            .expect_err("should reject at per-contract cap");
        assert_eq!(rejected.reason, RejectReason::PerContract);

        // Fill the rest of the queue to the soft cap with other contracts, then
        // a NetworkRelay push is refused for GlobalCapacity.
        let soft_cap = MAX_TOTAL_FAIR_QUEUE - CLIENT_LOCAL_RESERVE;
        fill_to(&mut queue, Priority::NetworkRelay, soft_cap);
        let rejected = queue
            .try_push(
                make_event_id(1000),
                make_get_event(make_contract_id_u32(55555)),
                Priority::NetworkRelay,
            )
            .expect_err("should reject at soft cap");
        assert_eq!(rejected.reason, RejectReason::GlobalCapacity);
    }

    #[test]
    fn evict_then_retry_can_still_fail_per_contract() {
        // Evicting Background frees GLOBAL capacity only: a ClientLocal push
        // to a key whose ClientLocal tier is already at the per-contract cap
        // still fails, and is flagged PerContract, NOT GlobalCapacity, which is
        // why `background_to_evict` never evicts for it.
        let mut queue = FairEventQueue::new();
        let hot = make_contract_id_u32(1);

        // Saturate the hot key's ClientLocal per-contract queue.
        for i in 0..MAX_QUEUED_PER_CONTRACT as u64 {
            queue
                .try_push(make_event_id(i), make_get_event(hot), Priority::ClientLocal)
                .unwrap();
        }
        // Add some evictable Background on other contracts.
        for i in 0..10u64 {
            queue
                .try_push(
                    make_event_id(1000 + i),
                    make_get_event(make_contract_id_u32(2000 + i as u32)),
                    Priority::Background,
                )
                .unwrap();
        }

        // Evicting Background frees global slots...
        let before = queue.total_queued();
        let evicted = queue.evict_background(CLIENT_LOCAL_RESERVE);
        assert_eq!(evicted.len(), 10);
        assert_eq!(queue.total_queued(), before - 10);

        // ...but a retry on the hot key still fails on the per-contract cap.
        let rejected = queue
            .try_push(
                make_event_id(9999),
                make_get_event(hot),
                Priority::ClientLocal,
            )
            .expect_err("hot key is at its ClientLocal per-contract cap");
        assert_eq!(
            rejected.reason,
            RejectReason::PerContract,
            "post-eviction retry failure must be PerContract, not GlobalCapacity"
        );
    }

    // ============ observability (#4917) ============
    //
    // These assert on `queue.stats()`, which reads only the instance. They
    // deliberately never touch the process-global `gauge` statics: several
    // tests share the binary, so asserting on a process-global would make them
    // race each other — the #4918 flake.

    #[test]
    fn stats_track_depth_per_tier() {
        let mut queue = FairEventQueue::new();
        let cid = make_contract_id(1);
        assert_eq!(queue.stats(), FairQueueStats::default(), "fresh queue");

        queue
            .try_push(make_event_id(1), make_get_event(cid), Priority::ClientLocal)
            .expect("push client");
        queue
            .try_push(
                make_event_id(2),
                make_get_event(cid),
                Priority::NetworkRelay,
            )
            .expect("push relay");
        queue
            .try_push(make_event_id(3), make_get_event(cid), Priority::Background)
            .expect("push background");

        let s = queue.stats();
        assert_eq!(s.depth_total, 3);
        assert_eq!(s.depth_client_local, 1);
        assert_eq!(s.depth_network_relay, 1);
        assert_eq!(s.depth_background, 1);
        assert_eq!(s.high_water, 3);

        queue.pop().expect("pop one");
        let s = queue.stats();
        assert_eq!(s.depth_total, 2, "depth follows pops");
        assert_eq!(s.depth_client_local, 0, "ClientLocal drains first");
        assert_eq!(
            s.high_water, 3,
            "high_water is monotonic — it must survive the queue draining, \
             which is the whole point of recording it"
        );
    }

    #[test]
    fn stats_distinguish_rejection_reasons() {
        // Per-contract cap: one noisy contract, NOT node-wide saturation.
        let mut queue = FairEventQueue::new();
        let hot = make_contract_id(7);
        for i in 0..MAX_QUEUED_PER_CONTRACT {
            queue
                .try_push(
                    make_event_id(i as u64),
                    make_get_event(hot),
                    Priority::NetworkRelay,
                )
                .expect("under per-contract cap");
        }
        let rejected = queue
            .try_push(
                make_event_id(9999),
                make_get_event(hot),
                Priority::NetworkRelay,
            )
            .expect_err("at per-contract cap");
        assert_eq!(
            queue.stats().rejected_per_contract,
            0,
            "try_push alone must not count: only the caller knows whether the \
             failure was terminal"
        );

        // The caller finds eviction cannot help a per-contract cap, so this is
        // terminal and a queue-full response goes to the client.
        queue.record_terminal_rejection(rejected.reason);

        let s = queue.stats();
        assert_eq!(s.rejected_per_contract, 1);
        assert_eq!(
            s.rejected_global_capacity, 0,
            "a single contract hitting its own cap is not global backpressure; \
             conflating the two would misdiagnose the node as saturated"
        );
    }

    #[test]
    fn recovered_capacity_hit_is_not_counted_as_a_rejection() {
        // The `push_with_background_eviction` flow: a foreground push hits the
        // soft cap, Background is shed, the retry succeeds. The client never
        // saw an error, so the dashboard must not report a reject — that would
        // overstate client-visible failures.
        let mut queue = FairEventQueue::new();
        let soft_cap = MAX_TOTAL_FAIR_QUEUE - CLIENT_LOCAL_RESERVE;
        let mut pushed = 0usize;
        let mut seed = 0u32;
        while pushed < soft_cap {
            let cid = make_contract_id_u32(seed);
            seed += 1;
            for _ in 0..MAX_QUEUED_PER_CONTRACT.min(soft_cap - pushed) {
                queue
                    .try_push(
                        make_event_id(pushed as u64),
                        make_get_event(cid),
                        Priority::Background,
                    )
                    .expect("under soft cap");
                pushed += 1;
            }
        }

        let fresh = make_contract_id_u32(seed);
        let rejected = queue
            .try_push(
                make_event_id(u64::MAX),
                make_get_event(fresh),
                Priority::NetworkRelay,
            )
            .expect_err("soft cap reached");
        assert_eq!(rejected.reason, RejectReason::GlobalCapacity);

        // Caller sheds Background and retries — the recovery path.
        let shed = queue.evict_background(CLIENT_LOCAL_RESERVE);
        assert!(!shed.is_empty(), "Background was available to shed");
        queue
            .try_push(rejected.id, rejected.event, rejected.priority)
            .expect("retry succeeds after eviction");

        assert_eq!(
            queue.stats().rejected_global_capacity,
            0,
            "a capacity hit the caller recovered from is NOT a rejection: the \
             event was admitted and no queue-full response was sent"
        );
        assert_eq!(
            queue.stats().background_shed,
            shed.len() as u64,
            "the shed Background work IS counted, under its own name"
        );
    }

    #[test]
    fn stats_count_global_capacity_rejections_and_background_sheds() {
        let mut queue = FairEventQueue::new();
        // Fill past the soft cap with Background spread over many contracts so
        // no per-contract cap trips first.
        let soft_cap = MAX_TOTAL_FAIR_QUEUE - CLIENT_LOCAL_RESERVE;
        let mut pushed = 0usize;
        let mut seed = 0u32;
        while pushed < soft_cap {
            let cid = make_contract_id_u32(seed);
            seed += 1;
            for _ in 0..MAX_QUEUED_PER_CONTRACT.min(soft_cap - pushed) {
                queue
                    .try_push(
                        make_event_id(pushed as u64),
                        make_get_event(cid),
                        Priority::Background,
                    )
                    .expect("under soft cap");
                pushed += 1;
            }
        }
        assert_eq!(queue.stats().depth_total, soft_cap);

        // A sub-ClientLocal push now crosses the soft cap.
        queue
            .try_push(
                make_event_id(u64::MAX),
                make_get_event(make_contract_id_u32(seed)),
                Priority::NetworkRelay,
            )
            .expect_err("soft cap reached");
        // Terminal in this scenario: the caller does not retry.
        queue.record_terminal_rejection(RejectReason::GlobalCapacity);
        assert_eq!(queue.stats().rejected_global_capacity, 1);

        let shed = queue.evict_background(10);
        assert_eq!(shed.len(), 10);
        assert_eq!(queue.stats().background_shed, 10);
        assert_eq!(queue.stats().depth_total, soft_cap - 10);
    }

    /// Anti-rot pin: every method that changes `total_queued` must call
    /// `publish`, or the gauge silently stops tracking the queue.
    ///
    /// This is the failure mode `.claude/rules/bug-prevention-patterns.md`
    /// records for manually-mirrored telemetry (#4009 / #4010): the mirror is
    /// correct when written, then a later change adds a path that forgets it
    /// and the counter quietly flatlines in production.
    #[test]
    fn every_total_queued_mutation_publishes() {
        const SRC: &str = include_str!("fair_queue.rs");
        // Only the impl block, so the test module's own text can't satisfy it.
        let impl_start = SRC
            .find("impl FairEventQueue {")
            .expect("FairEventQueue impl must exist");
        let impl_end = SRC[impl_start..]
            .find("\n#[cfg(test)]")
            .map(|o| impl_start + o)
            .unwrap_or(SRC.len());
        let body = &SRC[impl_start..impl_end];

        for method in ["fn try_push(", "fn evict_background(", "fn pop("] {
            let start = body
                .find(method)
                .unwrap_or_else(|| panic!("{method} must exist in the impl"));
            // Bound each method at the next one so the search cannot leak into
            // a neighbour that does publish.
            let rest = &body[start + method.len()..];
            let end = rest
                .find("\n    pub(super) fn ")
                .or_else(|| rest.find("\n    fn "))
                .map(|o| start + method.len() + o)
                .unwrap_or(body.len());
            let method_body = &body[start..end];
            assert!(
                method_body.contains("self.publish()"),
                "{method} mutates total_queued but does not call self.publish(); \
                 the #4917 gauge would stop tracking the queue. See \
                 bug-prevention-patterns.md on mirrored telemetry."
            );
        }
    }

    // ---- Time-fair scheduling within a tier -------------------------------

    /// Pop one event, charge it `cost_of(contract)` microseconds of execution
    /// time, and return the contract it belonged to.
    fn pop_and_charge(
        queue: &mut FairEventQueue,
        cost_of: impl Fn(ContractInstanceId) -> u64,
    ) -> ContractInstanceId {
        let (_, ev) = queue.pop().expect("queue should not be empty");
        let cid = get_cid(ev);
        queue.charge_last_popped(Duration::from_micros(cost_of(cid)));
        cid
    }

    /// A contract whose events each take ~1 s must get the same share of
    /// execution TIME as one whose events take ~1 ms, not the same number of
    /// turns. Under per-event round-robin the heavy contract held 99.9% of the
    /// loop's time.
    ///
    /// FALSIFY: make `PriorityTier::pop` serve in arrival order regardless of
    /// virtual time; the heavy contract then gets every other turn.
    #[test]
    fn heavy_and_light_contracts_get_equal_execution_time() {
        const HEAVY_US: u64 = 1_000_000;
        const LIGHT_US: u64 = 1_000;
        let mut queue = FairEventQueue::new();
        let heavy = make_contract_id_u32(1);
        let light = make_contract_id_u32(2);
        let cost_of = |cid| if cid == heavy { HEAVY_US } else { LIGHT_US };
        let mut next_id = 0u64;
        for _ in 0..MAX_QUEUED_PER_CONTRACT {
            for cid in [heavy, light] {
                queue
                    .try_push(
                        make_event_id(next_id),
                        make_get_event(cid),
                        Priority::NetworkRelay,
                    )
                    .unwrap();
                next_id += 1;
            }
        }

        let (mut heavy_time, mut light_time) = (0u64, 0u64);
        let (mut heavy_turns, mut light_turns) = (0u64, 0u64);
        for _ in 0..20_000 {
            let cid = pop_and_charge(&mut queue, cost_of);
            if cid == heavy {
                heavy_time += HEAVY_US;
                heavy_turns += 1;
            } else {
                light_time += LIGHT_US;
                light_turns += 1;
            }
            // Keep both contracts backlogged for the whole window.
            queue
                .try_push(
                    make_event_id(next_id),
                    make_get_event(cid),
                    Priority::NetworkRelay,
                )
                .unwrap();
            next_id += 1;
        }

        let ratio = heavy_time as f64 / light_time as f64;
        assert!(
            (0.8..=1.25).contains(&ratio),
            "execution time should be shared equally: heavy {heavy_time} us over \
             {heavy_turns} turns, light {light_time} us over {light_turns} turns"
        );
        assert!(
            light_turns >= 500 * heavy_turns,
            "the light contract should be served many times per heavy event: \
             heavy {heavy_turns}, light {light_turns}"
        );
    }

    /// With equal charges (including zero, which is what paused simulation
    /// time measures) the order is exactly the per-event round-robin, the
    /// no-contract queue included.
    #[test]
    fn equal_charges_keep_the_round_robin_order() {
        for cost in [0u64, 5_000] {
            let mut queue = FairEventQueue::new();
            let a = make_contract_id(1);
            let b = make_contract_id(2);
            let c = make_contract_id(3);
            for _ in 0..3 {
                queue
                    .try_push_default(make_event_id(0), make_get_event(a))
                    .unwrap();
            }
            for _ in 0..2 {
                queue
                    .try_push_default(make_event_id(0), make_get_event(b))
                    .unwrap();
            }
            queue
                .try_push_default(make_event_id(0), make_get_event(c))
                .unwrap();
            queue
                .try_push_default(make_event_id(99), make_delegate_event())
                .unwrap();

            let mut order = Vec::new();
            while let Some((id, ev)) = queue.pop() {
                queue.charge_last_popped(Duration::from_micros(cost));
                if let ContractHandlerEvent::GetQuery { instance_id, .. } = ev {
                    order.push(Some(instance_id));
                } else {
                    assert_eq!(id.id, 99);
                    order.push(None);
                }
            }
            assert_eq!(
                order,
                vec![Some(a), Some(b), Some(c), None, Some(a), Some(b), Some(a)],
                "cost {cost}"
            );
        }
    }

    /// A contract that arrives, or returns, while another has been running
    /// alone does not get a burst of consecutive turns for the time it was
    /// absent: it starts level with the contracts already queued.
    ///
    /// FALSIFY: start a newly active contract at its remembered virtual time
    /// (or 0) without raising it to the tier's virtual time `virtual_now`; it
    /// then gets several turns in a row.
    #[test]
    fn a_newly_active_contract_gets_no_burst_from_banked_credit() {
        const COST_US: u64 = 1_000_000;
        let mut queue = FairEventQueue::new();
        let a = make_contract_id_u32(1);
        let b = make_contract_id_u32(2);
        // B runs once, then goes idle.
        queue
            .try_push_default(make_event_id(0), make_get_event(b))
            .unwrap();
        assert_eq!(pop_and_charge(&mut queue, |_| COST_US), b);
        // A runs alone for six events.
        for i in 0..20u64 {
            queue
                .try_push_default(make_event_id(i), make_get_event(a))
                .unwrap();
        }
        for _ in 0..6 {
            assert_eq!(pop_and_charge(&mut queue, |_| COST_US), a);
        }
        // B returns with a backlog: the two must now alternate.
        for i in 0..20u64 {
            queue
                .try_push_default(make_event_id(i), make_get_event(b))
                .unwrap();
        }
        let order: Vec<_> = (0..10)
            .map(|_| pop_and_charge(&mut queue, |_| COST_US))
            .collect();
        assert_eq!(order, vec![a, b, a, b, a, b, a, b, a, b]);
    }

    /// A heavy contract cannot clear its debt by letting its queue run empty:
    /// returning a few pops later, it still waits until the others have caught
    /// up. Under per-event round-robin it was served next.
    ///
    /// FALSIFY: forget a contract's virtual time as soon as its queue empties
    /// (skip `remember_idle` in `PriorityTier::charge`). Its debt is ahead of
    /// the tier's clock here because the clock advances by only each event's
    /// share of the cost.
    #[test]
    fn a_heavy_contract_that_drains_keeps_its_debt() {
        const HEAVY_US: u64 = 1_000_000;
        const LIGHT_US: u64 = 1_000;
        let mut queue = FairEventQueue::new();
        let heavy = make_contract_id_u32(1);
        let light = make_contract_id_u32(2);
        let cost_of = |cid| if cid == heavy { HEAVY_US } else { LIGHT_US };
        queue
            .try_push_default(make_event_id(0), make_get_event(heavy))
            .unwrap();
        for i in 0..50u64 {
            queue
                .try_push_default(make_event_id(i), make_get_event(light))
                .unwrap();
        }
        assert_eq!(pop_and_charge(&mut queue, cost_of), heavy);
        // Heavy is now idle. Ten light events run, then heavy re-queues.
        for _ in 0..10 {
            assert_eq!(pop_and_charge(&mut queue, cost_of), light);
            queue
                .try_push_default(make_event_id(1), make_get_event(light))
                .unwrap();
        }
        queue
            .try_push_default(make_event_id(2), make_get_event(heavy))
            .unwrap();
        let mut light_before_heavy = 10u64;
        loop {
            let cid = pop_and_charge(&mut queue, cost_of);
            if cid == heavy {
                break;
            }
            light_before_heavy += 1;
            queue
                .try_push_default(make_event_id(1), make_get_event(light))
                .unwrap();
            assert!(light_before_heavy < 2_000, "heavy was never served again");
        }
        assert!(
            (990..=1_010).contains(&light_before_heavy),
            "heavy should wait for ~{} light events (its 1 s debt), waited {light_before_heavy}",
            HEAVY_US / LIGHT_US
        );
    }

    /// Idle keys' remembered debts are capped, the smallest dropped first, and
    /// forgotten once the tier's virtual clock passes them, so a node that has
    /// seen many contracts keeps no state for the ones it no longer serves.
    ///
    /// The debts come from loop time charged outside `pop` (resumed
    /// deferrals): a popped charge also moves the clock to the event's finish,
    /// so it never leaves a debt ahead of the clock.
    ///
    /// FALSIFY: remove the cap loop in `remember_idle`, or the pruning loop in
    /// `PriorityTier::advance_clock`.
    #[test]
    fn idle_debts_are_bounded_and_forgotten() {
        let mut queue = FairEventQueue::new();
        let tier = Priority::NetworkRelay as usize;
        let extra = 50u32;
        let n = MAX_REMEMBERED_IDLE_DEBTS as u32 + extra;
        // Each contract is charged 1 s plus its index in µs for a resumed
        // deferral, leaving a debt ahead of the tier's clock.
        for i in 0..n {
            queue.charge_resumed(
                make_contract_id_u32(i),
                Some(Priority::NetworkRelay),
                Duration::from_micros(1_000_000 + u64::from(i)),
            );
        }
        let t = &queue.tiers[tier];
        assert_eq!(t.idle.len(), MAX_REMEMBERED_IDLE_DEBTS);
        assert_eq!(t.idle_by_vt.len(), MAX_REMEMBERED_IDLE_DEBTS);
        assert_eq!(t.idle_debts_dropped, u64::from(extra));
        assert_eq!(
            queue.stats().idle_debts_dropped,
            u64::from(extra),
            "the drops must reach the exported stats"
        );
        // The smallest debts were the ones dropped.
        for i in 0..extra {
            assert!(
                !t.idle
                    .contains_key(&QueueKey::Contract(make_contract_id_u32(i)))
            );
        }
        assert!(
            t.idle
                .contains_key(&QueueKey::Contract(make_contract_id_u32(n - 1)))
        );

        // Move the clock past every debt: one contract served at 2 s.
        let x = make_contract_id_u32(n + 1);
        queue
            .try_push_default(make_event_id(0), make_get_event(x))
            .unwrap();
        queue.pop().unwrap();
        queue.charge_last_popped(Duration::from_secs(2));
        queue
            .try_push_default(make_event_id(0), make_get_event(x))
            .unwrap();
        queue.pop().unwrap();
        queue.charge_last_popped(Duration::ZERO);
        let t = &queue.tiers[tier];
        assert!(t.idle.is_empty(), "{} debts survived", t.idle.len());
        assert!(t.idle_by_vt.is_empty());
        assert!(t.active.is_empty());
        assert!(t.schedule.is_empty());
        assert!(t.contract_queues.is_empty());
    }

    /// A charge applies once, to the event the last `pop` returned.
    #[test]
    fn a_charge_applies_once_per_pop() {
        let mut queue = FairEventQueue::new();
        let a = make_contract_id_u32(1);
        let b = make_contract_id_u32(2);
        for i in 0..10u64 {
            queue
                .try_push_default(make_event_id(i), make_get_event(a))
                .unwrap();
            queue
                .try_push_default(make_event_id(i), make_get_event(b))
                .unwrap();
        }
        // Charging before any pop does nothing.
        queue.charge_last_popped(Duration::from_secs(5));
        assert_eq!(get_cid(queue.pop().unwrap().1), a);
        queue.charge_last_popped(Duration::from_micros(3_000));
        // A second charge for the same pop is ignored.
        queue.charge_last_popped(Duration::from_secs(5));
        let order: Vec<_> = (0..4)
            .map(|_| pop_and_charge(&mut queue, |_| 1_000))
            .collect();
        assert_eq!(order, vec![b, b, b, a]);
    }

    fn make_delegate_request(seed: u8) -> ContractHandlerEvent {
        ContractHandlerEvent::DelegateRequest {
            req: freenet_stdlib::client_api::DelegateRequest::ApplicationMessages {
                key: freenet_stdlib::prelude::DelegateKey::new(
                    [seed; 32],
                    freenet_stdlib::prelude::CodeHash::new([0u8; 32]),
                ),
                params: Parameters::from(vec![]),
                inbound: vec![],
            },
            origin_contract: None,
            connection_scope: crate::client_events::ConnectionScope::Local,
            user_context: None,
            lane_ticket: Default::default(),
        }
    }

    /// Shedding takes background work from the contract that has used the
    /// most loop time first, and rotates among contracts tied at the top.
    ///
    /// FALSIFY: make `PriorityTier::evict_one` take the least-charged key
    /// (`first_key_value`) instead of the most-charged one.
    #[test]
    fn eviction_sheds_the_most_charged_contract_first() {
        let mut queue = FairEventQueue::new();
        let heavy = make_contract_id_u32(1);
        let light_a = make_contract_id_u32(2);
        let light_b = make_contract_id_u32(3);
        for cid in [heavy, light_a, light_b] {
            for i in 0..5u64 {
                queue
                    .try_push(make_event_id(i), make_get_event(cid), Priority::Background)
                    .unwrap();
            }
        }
        // One turn each: heavy costs 1 s, the light ones 1 ms.
        for _ in 0..3 {
            pop_and_charge(
                &mut queue,
                |cid| if cid == heavy { 1_000_000 } else { 1_000 },
            );
        }
        // Heavy has 4 events left; all four go before any light one.
        let shed: Vec<_> = queue
            .evict_background(6)
            .into_iter()
            .map(|r| get_cid(r.event))
            .collect();
        assert_eq!(shed, vec![heavy, heavy, heavy, heavy, light_a, light_b]);
    }

    /// An eviction between a pop and its charge does not disturb the charge,
    /// and an evicted event leaves no debt behind.
    #[test]
    fn eviction_between_pop_and_charge_neither_clobbers_nor_charges() {
        let mut queue = FairEventQueue::new();
        let served = make_contract_id_u32(1);
        let shed = make_contract_id_u32(2);
        for i in 0..3u64 {
            queue
                .try_push(
                    make_event_id(i),
                    make_get_event(served),
                    Priority::NetworkRelay,
                )
                .unwrap();
        }
        queue
            .try_push(make_event_id(9), make_get_event(shed), Priority::Background)
            .unwrap();
        assert_eq!(get_cid(queue.pop().unwrap().1), served);
        let evicted = queue.evict_background(1);
        assert_eq!(evicted.len(), 1);
        queue.charge_last_popped(Duration::from_micros(7_000));

        let relay = &queue.tiers[Priority::NetworkRelay as usize];
        assert_eq!(
            relay.charged_us(QueueKey::Contract(served)),
            Some(7_000),
            "the charge must land on the event that was popped"
        );
        let background = &queue.tiers[Priority::Background as usize];
        assert!(background.idle.is_empty(), "an evicted event owes nothing");
        assert!(background.active.is_empty());
    }

    /// A pop forced into a lower tier by the starvation floor is charged in
    /// the tier that served it, not the highest non-empty one.
    #[test]
    fn a_floor_forced_pop_is_charged_in_the_tier_that_served_it() {
        let mut queue = FairEventQueue::new();
        let client = make_contract_id_u32(1);
        let relay = make_contract_id_u32(2);
        for i in 0..MAX_QUEUED_PER_CONTRACT as u64 {
            queue
                .try_push(
                    make_event_id(i),
                    make_get_event(client),
                    Priority::ClientLocal,
                )
                .unwrap();
        }
        queue
            .try_push(
                make_event_id(999),
                make_get_event(relay),
                Priority::NetworkRelay,
            )
            .unwrap();
        queue
            .try_push(
                make_event_id(1000),
                make_get_event(relay),
                Priority::NetworkRelay,
            )
            .unwrap();
        for _ in 0..RELAY_STARVATION_FLOOR {
            assert_eq!(pop_and_charge(&mut queue, |_| 0), client);
        }
        assert_eq!(pop_and_charge(&mut queue, |_| 5_000), relay);
        assert_eq!(queue.last_popped_priority(), Some(Priority::NetworkRelay));

        let relay_tier = &queue.tiers[Priority::NetworkRelay as usize];
        assert_eq!(
            relay_tier.charged_us(QueueKey::Contract(relay)),
            Some(5_000)
        );
        let client_tier = &queue.tiers[Priority::ClientLocal as usize];
        assert_eq!(
            client_tier.charged_us(QueueKey::Contract(client)),
            Some(0),
            "the client tier must not be charged for the relay event"
        );
    }

    /// Time charged near the top of the range saturates instead of wrapping,
    /// so a very large charge never makes a heavily charged key the cheapest.
    #[test]
    fn charges_saturate_at_the_top_of_the_range() {
        let mut queue = FairEventQueue::new();
        let a = make_contract_id_u32(1);
        let b = make_contract_id_u32(2);
        for i in 0..4u64 {
            queue
                .try_push_default(make_event_id(i), make_get_event(a))
                .unwrap();
            queue
                .try_push_default(make_event_id(i), make_get_event(b))
                .unwrap();
        }
        assert_eq!(get_cid(queue.pop().unwrap().1), a);
        queue.charge_last_popped(Duration::MAX);
        assert_eq!(get_cid(queue.pop().unwrap().1), b);
        queue.charge_last_popped(Duration::from_micros(1));
        // B saturates at the top too; tied there, the key waiting longer goes.
        assert_eq!(pop_and_charge(&mut queue, |_| u64::MAX), b);
        assert_eq!(pop_and_charge(&mut queue, |_| 1), a);
        let relay = &queue.tiers[Priority::NetworkRelay as usize];
        assert_eq!(
            relay.active.get(&QueueKey::Contract(a)).map(|s| s.0),
            Some(u64::MAX),
            "the fixed-point virtual time saturates at the top of its range"
        );
    }

    /// A resumed deferral is charged to its contract: in the tier recorded for
    /// it, else where the contract is queued, else where it owes time, else in
    /// the default tier.
    ///
    /// FALSIFY: make `charge_resumed` a no-op, or ignore `recorded`.
    #[test]
    fn a_resumed_deferral_is_charged_to_its_contract() {
        let resumed = make_contract_id_u32(1);
        let other = make_contract_id_u32(2);
        let key = QueueKey::Contract(resumed);
        let vt = |q: &FairEventQueue, p: Priority| {
            let t = &q.tiers[p as usize];
            t.charged_us(key)
        };

        // Recorded tier wins, even where the contract is queued elsewhere.
        let mut queue = FairEventQueue::new();
        queue
            .try_push(
                make_event_id(0),
                make_get_event(resumed),
                Priority::Background,
            )
            .unwrap();
        queue.charge_resumed(
            resumed,
            Some(Priority::ClientLocal),
            Duration::from_micros(4_000),
        );
        assert_eq!(vt(&queue, Priority::ClientLocal), Some(4_000));
        assert_eq!(vt(&queue, Priority::Background), Some(0));

        // No record: the tier where it is queued, and the debt delays it there.
        let mut queue = FairEventQueue::new();
        for i in 0..5u64 {
            queue
                .try_push_default(make_event_id(i), make_get_event(resumed))
                .unwrap();
            queue
                .try_push_default(make_event_id(i), make_get_event(other))
                .unwrap();
        }
        queue.charge_resumed(resumed, None, Duration::from_micros(3_000));
        assert_eq!(vt(&queue, Priority::NetworkRelay), Some(3_000));
        let order: Vec<_> = (0..4)
            .map(|_| pop_and_charge(&mut queue, |_| 1_000))
            .collect();
        assert_eq!(order, vec![other, other, other, resumed]);

        // No record, nothing queued, but a debt in Background: charged there.
        let mut queue = FairEventQueue::new();
        queue.charge_resumed(
            resumed,
            Some(Priority::Background),
            Duration::from_micros(2_000),
        );
        queue.charge_resumed(resumed, None, Duration::from_micros(500));
        assert_eq!(vt(&queue, Priority::Background), Some(2_500));

        // Nothing anywhere: the default tier, as a debt ahead of its clock.
        let mut queue = FairEventQueue::new();
        queue.charge_resumed(resumed, None, Duration::from_micros(800));
        assert_eq!(vt(&queue, Priority::DEFAULT), Some(800));
    }

    /// Each delegate is its own key: one delegate's expensive requests are not
    /// charged to another delegate or to the shared no-identity queue.
    ///
    /// FALSIFY: route `DelegateRequest` to `QueueKey::Default` in `queue_key`.
    #[test]
    fn an_expensive_delegate_does_not_charge_other_delegates_or_disconnects() {
        let mut queue = FairEventQueue::new();
        for i in 0..4u64 {
            queue
                .try_push_default(make_event_id(i), make_delegate_request(1))
                .unwrap();
        }
        for i in 10..13u64 {
            queue
                .try_push_default(make_event_id(i), make_delegate_request(2))
                .unwrap();
        }
        for i in 20..23u64 {
            queue
                .try_push_default(make_event_id(i), make_delegate_event())
                .unwrap();
        }
        // Delegate 1's first request costs a second; everything else 1 ms.
        let mut served = Vec::new();
        for n in 0..7 {
            let (id, _) = queue.pop().unwrap();
            let cost = if n == 0 { 1_000_000 } else { 1_000 };
            queue.charge_last_popped(Duration::from_micros(cost));
            served.push(id.id);
        }
        assert_eq!(served, vec![0, 10, 20, 11, 21, 12, 22]);
        assert_eq!(queue.pop().map(|(id, _)| id.id), Some(1));
    }

    /// The exported spread is the charged-time gap between the most- and
    /// least-charged keys queued in that tier, and 0 for tiers with no gap.
    #[test]
    fn stats_report_the_virtual_time_spread_per_tier() {
        let mut queue = FairEventQueue::new();
        let heavy = make_contract_id_u32(1);
        let light = make_contract_id_u32(2);
        for i in 0..3u64 {
            queue
                .try_push(
                    make_event_id(i),
                    make_get_event(heavy),
                    Priority::NetworkRelay,
                )
                .unwrap();
            queue
                .try_push(
                    make_event_id(i),
                    make_get_event(light),
                    Priority::NetworkRelay,
                )
                .unwrap();
        }
        queue
            .try_push(
                make_event_id(9),
                make_get_event(heavy),
                Priority::Background,
            )
            .unwrap();
        assert_eq!(pop_and_charge(&mut queue, |_| 5_000), heavy);
        assert_eq!(pop_and_charge(&mut queue, |_| 1_000), light);
        let stats = queue.stats();
        assert_eq!(stats.vt_spread_network_relay_us, 4_000);
        assert_eq!(stats.vt_spread_client_local_us, 0);
        assert_eq!(stats.vt_spread_background_us, 0);
    }

    /// Loop time a delegate spends outside `pop` (a notification or a park
    /// resume) is charged to the key its own requests are queued under, so
    /// those requests wait behind other delegates' and the shared key's
    /// events until the clock passes that time.
    ///
    /// FALSIFY: make `charge_delegate` charge `QueueKey::Default`, or nothing.
    #[test]
    fn delegate_work_outside_pop_is_charged_to_that_delegate() {
        let mut queue = FairEventQueue::new();
        for i in 0..2u64 {
            queue
                .try_push_default(make_event_id(i), make_delegate_request(1))
                .unwrap();
            queue
                .try_push_default(make_event_id(10 + i), make_delegate_request(2))
                .unwrap();
            queue
                .try_push_default(make_event_id(20 + i), make_delegate_event())
                .unwrap();
        }
        let ContractHandlerEvent::DelegateRequest { req, .. } = make_delegate_request(1) else {
            unreachable!("make_delegate_request builds a DelegateRequest");
        };
        queue.charge_delegate(req.key(), None, Duration::from_micros(1_000_000));
        let mut served = Vec::new();
        for _ in 0..5 {
            let (id, _) = queue.pop().unwrap();
            queue.charge_last_popped(Duration::from_micros(1_000));
            served.push(id.id);
        }
        assert_eq!(served, vec![10, 20, 11, 21, 0]);
    }

    /// Scenario (c), mixed costs. After one slow event, a key that becomes
    /// active waits about one slow event's worth of loop time, not a slow
    /// event per incumbent. 20 keys each have 50 queued 2 ms events and one
    /// key runs a 500 ms event while 21 keys are active: the clock moves by
    /// 500 ms / 21 = 23_809.5 µs (exact in fixed point), so the newcomer
    /// starts there. Each 2 ms key is served while its virtual time is below
    /// that, `ceil(23_809.5 / 2_000)` = 12 events each, 240 pops, and the
    /// newcomer is the 241st. No slack: every quantity here is exact.
    ///
    /// FALSIFY: advance the clock to the served event's finish tag
    /// (`max(V, start + cost)`): the newcomer starts at 500 ms, behind every
    /// queued 2 ms event (1000 pops, then the slow key). Or start new keys at
    /// the smallest scheduled virtual time without advancing the clock: the
    /// newcomer goes straight after the 20 incumbents' current events
    /// (21 pops); that rule's defect is scenario (a), and this
    /// assertion is exact so that it distinguishes the rules.
    #[test]
    fn a_new_key_waits_one_slow_events_share_not_one_per_incumbent() {
        const SLOW_US: u64 = 500_000;
        const FAST_US: u64 = 2_000;
        const INCUMBENTS: u32 = 20;
        const QUEUED_EACH: u64 = 50;
        let mut queue = FairEventQueue::new();
        let slow = make_contract_id_u32(1);
        for i in 0..2u64 {
            queue
                .try_push(
                    make_event_id(i),
                    make_get_event(slow),
                    Priority::ClientLocal,
                )
                .unwrap();
        }
        for k in 0..INCUMBENTS {
            for i in 0..QUEUED_EACH {
                queue
                    .try_push(
                        make_event_id(i),
                        make_get_event(make_contract_id_u32(100 + k)),
                        Priority::ClientLocal,
                    )
                    .unwrap();
            }
        }
        let cost_of = |cid: ContractInstanceId| if cid == slow { SLOW_US } else { FAST_US };
        assert_eq!(pop_and_charge(&mut queue, cost_of), slow);

        let newcomer = make_contract_id_u32(999);
        queue
            .try_push(
                make_event_id(0),
                make_get_event(newcomer),
                Priority::ClientLocal,
            )
            .unwrap();
        let start_fp = vt_from_us(SLOW_US) / (u64::from(INCUMBENTS) + 1);
        let events_each = start_fp.div_ceil(vt_from_us(FAST_US));
        let expected = u64::from(INCUMBENTS) * events_each + 1;
        assert_eq!(expected, 241);
        let mut served_after = None;
        for n in 1..=u64::from(INCUMBENTS) * QUEUED_EACH + 2 {
            if pop_and_charge(&mut queue, cost_of) == newcomer {
                served_after = Some(n);
                break;
            }
        }
        assert_eq!(
            served_after,
            Some(expected),
            "a new key after one slow event must wait one share of it per incumbent"
        );
    }

    /// Delegate work charged while the delegate has nothing queued lands in
    /// the tier its requests are admitted at, so the debt delays its next
    /// request there, behind another delegate's.
    ///
    /// FALSIFY: make `charge_delegate` fall back to `Priority::DEFAULT`
    /// (NetworkRelay), where the delegate's requests never queue.
    #[test]
    fn delegate_debt_with_nothing_queued_delays_its_next_request() {
        let mut queue = FairEventQueue::new();
        let ContractHandlerEvent::DelegateRequest { req, .. } = make_delegate_request(1) else {
            unreachable!("make_delegate_request builds a DelegateRequest");
        };
        queue.charge_delegate(req.key(), None, Duration::from_micros(10_000));
        for i in 0..20u64 {
            queue
                .try_push(
                    make_event_id(10 + i),
                    make_delegate_request(2),
                    Priority::DELEGATE_REQUEST,
                )
                .unwrap();
        }
        queue
            .try_push(
                make_event_id(0),
                make_delegate_request(1),
                Priority::DELEGATE_REQUEST,
            )
            .unwrap();
        let mut served = Vec::new();
        for _ in 0..12 {
            let (id, _) = queue.pop().unwrap();
            queue.charge_last_popped(Duration::from_micros(1_000));
            served.push(id.id);
        }
        // Delegate 2's events cost 1 ms each; delegate 1 starts at its 10 ms
        // debt, so it is served once delegate 2 has had 10 ms: 11th.
        assert_eq!(
            served.iter().position(|&id| id == 0),
            Some(10),
            "the delegate's debt must delay its next request: {served:?}"
        );
    }

    // ---- Scenarios: the tier's clock against fair-share arithmetic --------
    //
    // Each scenario drives the real queue through `pop` and
    // `charge_last_popped` with a simulated cost per event, and checks a bound
    // derived from fair-share arithmetic, with the slack stated. Together they
    // rule out the clock rules tried before this one: a whole-microsecond share
    // rounded down (the clock freezes when an event costs fewer microseconds
    // than there are active keys), rounded up (the clock runs ahead of keys
    // that stay queued), the served event's finish tag (`V = max(V, start +
    // cost)`), and starting new keys at the smallest scheduled virtual time
    // without advancing the clock. Each test's FALSIFY line names the rules
    // that turn it red.

    /// Queue one event of a key never seen before, in the relay tier.
    fn push_fresh_key(queue: &mut FairEventQueue, next_key: &mut u32) {
        *next_key += 1;
        queue
            .try_push(
                make_event_id(u64::from(*next_key)),
                make_get_event(make_contract_id_u32(*next_key)),
                Priority::NetworkRelay,
            )
            .unwrap();
    }

    /// Run scenario (a): a key owing `debt_us` among a stream of one-event
    /// fresh keys, `n` keys active at every pop, every event costing
    /// `cost_us`. Returns the pop at which the indebted key is served.
    fn churn_pops_until_served(n: u32, cost_us: u64, debt_us: u64) -> Option<u64> {
        let mut queue = FairEventQueue::new();
        let indebted = make_contract_id_u32(1);
        queue
            .try_push(
                make_event_id(0),
                make_get_event(indebted),
                Priority::NetworkRelay,
            )
            .unwrap();
        queue.charge_resumed(indebted, None, Duration::from_micros(debt_us));
        let mut next_key = 100u32;
        for _ in 1..n {
            push_fresh_key(&mut queue, &mut next_key);
        }
        let limit = 4 * (u64::from(n) * debt_us / cost_us + u64::from(n));
        for pop in 1..=limit {
            if pop_and_charge(&mut queue, |_| cost_us) == indebted {
                return Some(pop);
            }
            push_fresh_key(&mut queue, &mut next_key);
        }
        None
    }

    /// Scenario (a), churn: a key that owes time is served at its fair share
    /// while fresh one-event keys keep arriving, whether events cost more or
    /// fewer microseconds than there are active keys. Holds for `n >= 3`: at
    /// `n = 2` the indebted key is the only key scheduled when an event is
    /// charged, so the clock jumps to its debt and it is served at pop 2.
    ///
    /// Derivation: `n` keys are active at every pop (the indebted key plus
    /// `n - 1` fresh ones; each fresh key served is replaced by another), so
    /// each pop moves the clock by `c / n` and it reaches the debt `d` after
    /// `n * d / c` pops. Fresh keys start at the clock, so the `n - 1` keys
    /// queued at that moment started below `d` and go first: the indebted key
    /// is served at pop `n * d / c + n - 1`.
    ///
    /// Slack: the fixed-point share is rounded down by under one unit
    /// (1/65536 µs) per pop, and the shortfall accumulates. Over the
    /// `n * d / c` pops the clock lags by under `n * d / c / 65536` µs, which
    /// is under `n^2 * d / (65536 * c^2)` pops of `c / n` each, so the key can
    /// only be late, by at most that rounded up, plus one pop for where the
    /// boundary falls. One pop early is allowed for the same boundary. At the
    /// tested points this is 2, 3 and 2 pops; at `n = 7`, `c = 3` µs,
    /// `d = 100_000` µs it would be 10, against a measured 8.
    ///
    /// FALSIFY: whole-microsecond share rounded down (at n = 301, c = 50 the
    /// share is 0 and the key is never served); rounded up (served early, at
    /// 3300 and 2499 pops in the last two cases); finish-tag clock (served at
    /// 3001 in the first case); start-only clock (served at pop 1 in every
    /// case).
    #[test]
    fn scenario_churn_serves_an_indebted_key_at_its_fair_share() {
        for (n, cost_us, debt_us) in [
            (4u32, 1_000u64, 1_000_000u64),
            (301, 50, 3_000),
            (1_000, 1_500, 3_000),
        ] {
            let n64 = u64::from(n);
            let expected = n64 * debt_us / cost_us + n64 - 1;
            let late =
                (n64 * n64 * debt_us).div_ceil((1 << VT_FRACTION_BITS) * cost_us * cost_us) + 1;
            let served = churn_pops_until_served(n, cost_us, debt_us);
            assert!(
                served.is_some_and(|pop| (expected - 1..=expected + late).contains(&pop)),
                "n = {n}, c = {cost_us} us, d = {debt_us} us: served at {served:?}, \
                 expected pop {expected}, 1 early to {late} late"
            );
        }
    }

    /// Run `k` always-queued keys and one key with a single event outstanding
    /// that is re-queued right after each turn (a client with one request in
    /// flight), every event costing `cost_us`. Returns the service order for
    /// `pops` pops, the returning key as `None`.
    fn backlog_with_returning_key(k: u32, cost_us: u64, pops: usize) -> Vec<Option<u32>> {
        let mut queue = FairEventQueue::new();
        let returning = make_contract_id_u32(0);
        let push = |queue: &mut FairEventQueue, cid| {
            queue
                .try_push(
                    make_event_id(0),
                    make_get_event(cid),
                    Priority::NetworkRelay,
                )
                .unwrap();
        };
        for key in 1..=k {
            push(&mut queue, make_contract_id_u32(key));
            push(&mut queue, make_contract_id_u32(key));
        }
        push(&mut queue, returning);
        (0..pops)
            .map(|_| {
                let cid = pop_and_charge(&mut queue, |_| cost_us);
                push(&mut queue, cid);
                (cid != returning).then(|| {
                    (1..=k)
                        .find(|&key| make_contract_id_u32(key) == cid)
                        .expect("served key is one of the queued keys")
                })
            })
            .collect()
    }

    /// Scenario (b), steady backlog: a key that drains and returns every turn
    /// is served once per round, every round; its wait does not grow.
    ///
    /// Derivation: with equal costs each always-queued key's virtual time
    /// moves by `c` per round of `k + 1` pops, and the clock by `c / (k + 1)`
    /// per pop, also `c` per round. The returning key comes back at
    /// `max(its own finish, clock)`, which is its finish, level with the keys
    /// that stayed queued, so every turn waits `k + 1` pops. Slack 1 for the
    /// fixed-point rounding.
    ///
    /// FALSIFY: whole-microsecond share rounded up. At k = 300, c = 50 the
    /// clock moves 301 µs per 50 µs round, so the key restarts further behind
    /// each turn: waits of 301, 1801, 10801, and so on.
    #[test]
    fn scenario_backlog_a_returning_key_waits_one_round_every_turn() {
        const TURNS: usize = 10;
        const SLACK: u64 = 1;
        for (k, cost_us) in [(300u32, 50u64), (1_000, 1_500)] {
            let round = u64::from(k) + 1;
            let order = backlog_with_returning_key(k, cost_us, TURNS * (k as usize + 1) + 1);
            let served_at: Vec<u64> = (1u64..)
                .zip(&order)
                .filter_map(|(pop, key)| key.is_none().then_some(pop))
                .collect();
            let waits: Vec<u64> = std::iter::once(0)
                .chain(served_at.iter().copied())
                .zip(&served_at)
                .map(|(prev, at)| at - prev)
                .collect();
            assert!(
                waits.len() >= TURNS && waits.iter().all(|w| w.abs_diff(round) <= SLACK),
                "k = {k}, c = {cost_us} us: waits per turn {waits:?}, expected {round} \
                 +/- {SLACK} for each of {TURNS} turns"
            );
        }
    }

    /// Scenario (d), equal costs: with every event costing the same (zero
    /// included, as under paused simulation time), service is exactly
    /// per-event round-robin, a key that drains and returns every turn
    /// included: the same cycle of `k + 1` keys, every key once per cycle.
    ///
    /// FALSIFY: whole-microsecond share rounded up (at k = 300, c = 50 the
    /// returning key falls out of the cycle on its second turn).
    #[test]
    fn scenario_equal_costs_are_exact_round_robin() {
        for (k, cost_us) in [(4u32, 1_000u64), (300, 50), (7, 0)] {
            let cycle = k as usize + 1;
            let order = backlog_with_returning_key(k, cost_us, 10 * cycle);
            let first = &order[..cycle];
            let mut keys: Vec<_> = first.to_vec();
            keys.sort();
            keys.dedup();
            assert_eq!(keys.len(), cycle, "k = {k}: a key repeats in {first:?}");
            for (i, key) in order.iter().enumerate() {
                assert_eq!(
                    *key,
                    first[i % cycle],
                    "k = {k}, c = {cost_us} us: pop {} breaks the round-robin cycle",
                    i + 1
                );
            }
        }
    }

    /// Scenario (e), long-run share: one key with expensive events, always
    /// queued, against `n` = 10 or 50 keys with cheap ones gets within 20%
    /// of `1 / (n + 1)` of the loop's time, whether the cheap keys stay
    /// queued or drain and return after each turn. The claim is for these
    /// `n` only: against keys that drain and return the expensive key's share
    /// is about `(n + 1) / (n^2 + n + 1)` (see `PriorityTier`), 28% over the
    /// fair share at `n = 2` and 22% at `n = 3`.
    ///
    /// Derivation: fair sharing gives each of the `n + 1` keys `1 / (n + 1)`;
    /// with draining keys the expected share is `(n + 1) / (n^2 + n + 1)`,
    /// 0.0991 at `n = 10` and 0.0200 at `n = 50`. Slack: within 20% of the
    /// fair share. Measured: 0.0909 for n = 10 when the cheap keys stay
    /// queued and 0.0983 when they drain and return (fair 0.0909), and
    /// 0.0196 both ways for n = 50 (fair 0.0196).
    ///
    /// FALSIFY: finish-tag clock (the expensive key gets about 0.91 of the
    /// loop for n = 10).
    #[test]
    fn scenario_an_expensive_key_gets_one_share_of_the_loop() {
        for (n, cheap_us, heavy_us, drains) in [
            (10u32, 1_000u64, 100_000u64, false),
            (10, 1_000, 100_000, true),
            (50, 1_000, 10_000, false),
            (50, 1_000, 10_000, true),
        ] {
            let mut queue = FairEventQueue::new();
            let heavy = make_contract_id_u32(0);
            let push = |queue: &mut FairEventQueue, cid| {
                queue
                    .try_push(
                        make_event_id(0),
                        make_get_event(cid),
                        Priority::NetworkRelay,
                    )
                    .unwrap();
            };
            push(&mut queue, heavy);
            push(&mut queue, heavy);
            for key in 1..=n {
                push(&mut queue, make_contract_id_u32(key));
                if !drains {
                    push(&mut queue, make_contract_id_u32(key));
                }
            }
            let cost_of = |cid| if cid == heavy { heavy_us } else { cheap_us };
            let pops = 100 * (u64::from(n) * heavy_us / cheap_us + 1);
            let (mut heavy_time, mut total) = (0u64, 0u64);
            for _ in 0..pops {
                let cid = pop_and_charge(&mut queue, cost_of);
                total += cost_of(cid);
                if cid == heavy {
                    heavy_time += heavy_us;
                }
                push(&mut queue, cid);
            }
            let share = heavy_time as f64 / total as f64;
            let fair = 1.0 / f64::from(n + 1);
            assert!(
                (0.8 * fair..=1.2 * fair).contains(&share),
                "n = {n}, drains = {drains}: the expensive key got {share:.4} of the \
                 loop, fair share {fair:.4} +/- 20%"
            );
        }
    }
}
