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
//!    queued background work to make room for higher-priority events.
//! 2. **Within a class** — each tier keeps the original per-contract round-robin:
//!    a `HashMap` of per-contract queues, a default queue for events with no
//!    contract identity (delegates, disconnects), and a `VecDeque<QueueKey>`
//!    round-robin order.
//!
//! Events are rejected with a [`RejectedEvent`] when:
//! - the per-contract-per-tier queue has reached `MAX_QUEUED_PER_CONTRACT`,
//! - a sub-`ClientLocal` push would cross the soft cap
//!   (`MAX_TOTAL_FAIR_QUEUE - CLIENT_LOCAL_RESERVE`), or
//! - any push would cross the hard `MAX_TOTAL_FAIR_QUEUE` cap.
//!
//! The caller is responsible for sending an appropriate error response for
//! rejected events (see `send_queue_full_response` in `contract.rs`); a shed
//! `Background` event is a best-effort drop that re-emits on its next cycle.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use freenet_stdlib::prelude::ContractInstanceId;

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
}

/// Key identifying which queue an event belongs to.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum QueueKey {
    /// Event associated with a specific contract.
    Contract(ContractInstanceId),
    /// Event with no contract identity (delegate requests, client disconnects, etc.).
    Default,
}

/// Why an event was refused admission. Lets the caller decide whether shedding
/// `Background` could help: it can only free space for a *global-capacity*
/// rejection, never a *per-contract* one (#4534 review).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum RejectReason {
    /// The hard `MAX_TOTAL_FAIR_QUEUE` cap, or the soft
    /// `MAX_TOTAL_FAIR_QUEUE - CLIENT_LOCAL_RESERVE` cap for a sub-`ClientLocal`
    /// class. Evicting `Background` can free a slot and let a retry succeed.
    GlobalCapacity,
    /// This event's own per-contract-per-tier queue is at
    /// `MAX_QUEUED_PER_CONTRACT`. Evicting `Background` (a different tier and/or
    /// contract) cannot help; a retry would fail identically.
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

/// A single priority tier: per-contract round-robin scheduling within the tier.
///
/// Each tier is self-contained — its own per-contract queues, default queue,
/// round-robin order, and count — so the parent [`FairEventQueue`] can drain
/// higher tiers to exhaustion before lower ones and evict a whole tier without
/// disturbing the others.
#[derive(Default)]
struct PriorityTier {
    contract_queues: HashMap<ContractInstanceId, VecDeque<QueuedItem>>,
    default_queue: VecDeque<QueuedItem>,
    round_robin: VecDeque<QueueKey>,
    queued: usize,
}

impl PriorityTier {
    /// Per-contract (or default) length for the routing key of `event`.
    fn len_for(&self, event: &ContractHandlerEvent) -> usize {
        match extract_contract_id(event) {
            Some(cid) => self.contract_queues.get(&cid).map_or(0, VecDeque::len),
            None => self.default_queue.len(),
        }
    }

    /// Enqueue, registering the routing key in the round-robin when its queue
    /// transitions from empty. Caller has already enforced capacity.
    fn push(&mut self, item: QueuedItem) {
        match extract_contract_id(&item.1) {
            Some(cid) => {
                let queue = self.contract_queues.entry(cid).or_default();
                if queue.is_empty() {
                    self.round_robin.push_back(QueueKey::Contract(cid));
                }
                queue.push_back(item);
            }
            None => {
                if self.default_queue.is_empty() {
                    self.round_robin.push_back(QueueKey::Default);
                }
                self.default_queue.push_back(item);
            }
        }
        self.queued += 1;
    }

    /// Pop one event in round-robin order across this tier's contracts.
    fn pop(&mut self) -> Option<QueuedItem> {
        loop {
            let key = self.round_robin.pop_front()?;
            match key {
                QueueKey::Contract(cid) => {
                    if let Some(queue) = self.contract_queues.get_mut(&cid) {
                        if let Some(item) = queue.pop_front() {
                            self.queued = self.queued.saturating_sub(1);
                            if queue.is_empty() {
                                self.contract_queues.remove(&cid);
                            } else {
                                self.round_robin.push_back(key);
                            }
                            return Some(item);
                        }
                        self.contract_queues.remove(&cid);
                    }
                }
                QueueKey::Default => {
                    if let Some(item) = self.default_queue.pop_front() {
                        self.queued = self.queued.saturating_sub(1);
                        if !self.default_queue.is_empty() {
                            self.round_robin.push_back(QueueKey::Default);
                        }
                        return Some(item);
                    }
                }
            }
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
/// 2. **Within a class** — the original per-contract round-robin, so no single
///    contract monopolizes the sequential executor loop.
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
const DEPTH_WARN_BANDS: [usize; 2] = [MAX_TOTAL_FAIR_QUEUE / 2, MAX_TOTAL_FAIR_QUEUE * 9 / 10];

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
    ///   `total_queued >= MAX_TOTAL_FAIR_QUEUE - CLIENT_LOCAL_RESERVE`. Before
    ///   refusing, the caller-facing [`try_push`] first tries to evict queued
    ///   `Background` to make room (see [`evict_background`]).
    ///
    /// Returns `Err(Box<RejectedEvent>)` (tagged with `priority`) when the event
    /// cannot be admitted.
    pub(super) fn try_push(
        &mut self,
        id: EventId,
        event: ContractHandlerEvent,
        priority: Priority,
    ) -> Result<(), Box<RejectedEvent>> {
        // Hard global cap — never exceeded by any class.
        if self.total_queued >= MAX_TOTAL_FAIR_QUEUE {
            return Err(Box::new(RejectedEvent {
                id,
                event,
                priority,
                reason: RejectReason::GlobalCapacity,
            }));
        }

        // Soft cap: classes below ClientLocal must leave the reserve free. If a
        // foreground push (ClientLocal/NetworkRelay) would cross the soft cap,
        // the caller can first try to reclaim space by shedding already-queued
        // Background (a GlobalCapacity rejection is eviction-recoverable).
        let soft_cap = MAX_TOTAL_FAIR_QUEUE - CLIENT_LOCAL_RESERVE;
        if priority < Priority::ClientLocal && self.total_queued >= soft_cap {
            return Err(Box::new(RejectedEvent {
                id,
                event,
                priority,
                reason: RejectReason::GlobalCapacity,
            }));
        }

        // Per-contract-per-tier cap (DoS protection, preserved from the
        // original flat queue but now scoped to the tier). Evicting Background
        // cannot help here, so this is flagged PerContract.
        if self.tier(priority).len_for(&event) >= MAX_QUEUED_PER_CONTRACT {
            return Err(Box::new(RejectedEvent {
                id,
                event,
                priority,
                reason: RejectReason::PerContract,
            }));
        }

        self.tier(priority).push((id, event, priority));
        self.total_queued += 1;
        self.publish();
        Ok(())
    }

    /// Evict up to `max` oldest `Background` events to free admission capacity
    /// for higher-priority work (#4534). Returns the evicted events so the
    /// caller can fire best-effort "queue full" responses for them — a shed
    /// `Background` task (summarize / migration caching / renewal) is
    /// re-emitted on its next cycle, so dropping it is non-fatal.
    pub(super) fn evict_background(&mut self, max: usize) -> Vec<RejectedEvent> {
        let mut evicted = Vec::new();
        for _ in 0..max {
            match self.tiers[Priority::Background as usize].pop() {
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
    pub(super) fn background_queued(&self) -> usize {
        self.tiers[Priority::Background as usize].queued
    }

    /// Pop one event in round-robin order.
    ///
    /// Takes the front key from the round-robin, pops one event from that queue.
    /// If the queue still has items, the key is moved to the back (round-robin).
    /// If the queue is now empty, the key is removed.
    ///
    /// Pop the next event, strongly favouring higher priority classes but with a
    /// bounded anti-starvation floor (#4534 + review).
    ///
    /// Normally serves the highest non-empty tier (`ClientLocal` → `NetworkRelay`
    /// → `Background`), round-robin within the tier — so newly-arrived background
    /// work never head-of-line-blocks a pending client request ("don't START new
    /// background ahead of a client"; an already-running WASM compile still
    /// finishes).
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
            if let Some((id, event, _)) = self.tiers[priority as usize].pop() {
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
                return Some((id, event));
            }
        }
        None
    }

    /// The tier the last `pop` served an event from.
    pub(super) fn last_popped_priority(&self) -> Option<Priority> {
        self.last_popped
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
            assert!(tier.round_robin.is_empty(), "round_robin should be empty");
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
        // so B is at front of round_robin)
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
                    data: UpdateData::Delta(freenet_stdlib::prelude::StateDelta::from(vec![2])),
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
        // Models the `still_rejected` arm of `push_with_background_eviction`:
        // even after Background is evicted (freeing GLOBAL capacity), a
        // ClientLocal push to a key whose ClientLocal tier is already at the
        // per-contract cap still fails — and is flagged PerContract, NOT
        // GlobalCapacity, so the loop does not loop on a futile re-evict.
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
}
