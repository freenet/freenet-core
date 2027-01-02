//! Global broadcast queue for serializing outbound state-change broadcasts.
//!
//! When a contract state update triggers `BroadcastStateChange`, the node broadcasts
//! to all hosting peers. Without throttling, N concurrent streams each rate-limited
//! to ~1.25 MB/s saturate typical residential uplinks (5-10 MB/s), causing packet
//! loss and stream stalls. The FixedRate congestion controller ignores loss, so
//! senders never back off.
//!
//! `BroadcastQueue` limits the number of concurrent outbound broadcast streams
//! via a semaphore, deduplicates entries per (contract, peer), and replaces
//! older entries with newer state when a duplicate is enqueued.
//!
//! The limit is two pools — 12 concurrent small payloads, 2 concurrent large
//! ones — and each pool has its OWN FIFO and its OWN drain worker, so a queued
//! send waiting for large-payload capacity cannot delay small sends behind it.
//! The pool is chosen from the PREDICTED wire payload (a large-state contract
//! sends a small delta to any peer whose summary we hold), and corrected
//! against the real payload before any bytes go out. See #4961 for the
//! measurements that drove all three of those; before it, one worker drained
//! one FIFO and picked the pool from the full contract STATE size.
//!
//! The correction is the one remaining cross-lane coupling. A send that was
//! queued small and turns out to be full state keeps its small-lane slot for
//! [`UPGRADE_SLOT_HOLD_WINDOW`] while it waits for large-lane capacity, then
//! moves into a bounded parking area ([`MAX_PARKED_LANE_UPGRADES`]) and waits
//! there holding no slot at all. It never puts large payloads on the wire
//! outside the large-payload limit.
//!
//! Stated plainly, because it is the one guarantee this module gives up: while
//! parking has room, a misprediction costs unrelated small broadcasts at most
//! `UPGRADE_SLOT_HOLD_WINDOW`. Once parking is full — sustained misprediction
//! against a saturated large lane — sends wait for a parking slot while still
//! holding their small-lane slots, and the small lane applies backpressure at
//! the large lane's drain rate. That is deliberate: the alternative is an
//! unbounded set of parked sends each retaining a serialized payload, and
//! bounded work beats unbounded memory.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use freenet_stdlib::prelude::{ContractKey, WrappedState};

use crate::node::OpManager;
use crate::operations::update::propagation_stats::{
    PropagationEvent, record_propagation_event, record_propagation_stream_fate,
};
use crate::operations::update::stream_offer::full_state_allowed_when_handler_busy;
use crate::ring::PeerKeyLocation;
use crate::ring::interest::SummaryUnavailable;
use crate::transport::StreamSendOutcome;

use super::broadcast_payload_mix::PayloadArm;
use super::p2p_protoc::P2pBridge;

/// The public keys of every peer one fan-out is going to (#5147).
///
/// Shared by `Arc` because `handle_broadcast_state_change` splits a single
/// fan-out into one queue entry per target, and each entry needs the whole set
/// to build the list it attaches. At the p90 fan-out of 58 (max 138 observed)
/// cloning the `Vec` per leg would be O(targets^2) key clones per broadcast.
pub(super) type FanoutTargets = Arc<Vec<crate::transport::TransportPublicKey>>;

/// The list attached to a send with no fan-out context.
pub(super) fn no_fanout() -> FanoutTargets {
    Arc::new(Vec::new())
}

/// How long a streamed broadcast of `stream_bytes` waits for its completion.
///
/// `stream_bytes` is the stream's declared length (`total_size`, the serialized
/// `BroadcastStreamingPayload`: state plus sender summary plus framing), the
/// same number the receiver sizes its age limit from. The wait is that limit
/// (`streaming::max_inbound_stream_age`: the stream at 32 KiB/s, and at least
/// 5 minutes) minus a margin of a tenth of it, and at least
/// [`STREAM_WAIT_MIN_MARGIN`]. A flat 120 s missed large broadcasts on slow or
/// lossy uplinks on any transport: a 31 MiB broadcast needs about 271 KB/s to
/// finish in 120 s.
///
/// On UDP that limit is the receiver's whole age limit. On a QUIC path it is
/// the stream's first age, which the receiver extends while the connection
/// reads at 32 KiB/s or more (up to 2 h), so a stream it keeps past this wait
/// can still complete after the wait counted it undelivered; that costs one
/// full-state resend, as any timed-out wait does. Either way the wait is no
/// longer than the receiver's limit, which is what the margin is for.
///
/// The margin keeps the sender from recording a delivery the receiver may
/// already have dropped. On UDP the completion fires when the last fragment is
/// first handed to the socket, and lost fragments are resent after that; and
/// the sender's clock starts at dispatch, before any queueing behind other
/// streams to the peer, while the receiver's starts at the first fragment. A
/// stream reported delivered right at the limit could cross it on the receiver,
/// be evicted there, and still be recorded here as delivered, with no repair.
/// The margin is a judgment, not a measurement: retransmit tails are seconds,
/// and a tenth of the limit (30 s at the 5 minute floor) leaves room for them
/// and for queueing behind one other stream.
///
/// A timed-out wait does not stop the stream. It makes the send count as not
/// delivered: the peer's summary is not cached and its interest is not
/// refreshed, so the next update or repair sends the whole state again. The
/// wait ends early on any completion signal, so its length matters only for a
/// stream still in progress or one whose task never reports. The lane permit is
/// held for at most [`STREAM_PERMIT_HOLD`] of it (see
/// [`await_stream_completion_releasing_permit`]).
///
/// The interest refresh after a late completion can find the peer's interest
/// already expired: `INTEREST_TTL` is 20 minutes, below the longest wait. That
/// costs one full-state resend on the next update, which is what a timed-out
/// wait would have cost anyway.
pub(super) fn stream_completion_timeout(stream_bytes: u64) -> Duration {
    let limit = crate::transport::peer_connection::streaming::max_inbound_stream_age(stream_bytes);
    limit.saturating_sub((limit / 10).max(STREAM_WAIT_MIN_MARGIN))
}

/// The smallest margin [`stream_completion_timeout`] leaves below the
/// receiver's age limit.
const STREAM_WAIT_MIN_MARGIN: Duration = Duration::from_secs(30);

/// How long a streamed broadcast holds its lane permit while it waits for the
/// stream to complete. After that the permit goes back to the queue and the
/// send keeps waiting without it, up to [`stream_completion_timeout`].
///
/// 120 s is the flat wait this replaced: before, a stream still running at
/// 120 s also released its permit (by timing out) and kept sending. So the
/// permit bounds how many large streams START at once, not how many are on the
/// uplink: on a slow uplink with large states, streams past their hold still
/// share it, before this change and after. The large lane has 2 permits per
/// node; holding them
/// for the full scaled wait (about 15 minutes for 31 MiB, over 24 for the
/// largest stream) would stall every other full-state broadcast on the node
/// behind two slow subscribers, and the mispredicted small sends that upgrade
/// to it.
pub(super) const STREAM_PERMIT_HOLD: Duration = Duration::from_secs(120);

/// Wait up to `timeout` for a stream's completion signal.
async fn await_stream_completion<T>(
    completion_rx: tokio::sync::oneshot::Receiver<T>,
    timeout: Duration,
) -> Result<Result<T, tokio::sync::oneshot::error::RecvError>, tokio::time::error::Elapsed> {
    tokio::time::timeout(timeout, completion_rx).await
}

/// [`await_stream_completion`] holding `lane_permit` for at most
/// [`STREAM_PERMIT_HOLD`] of the wait, then dropping it and waiting out the
/// rest without it.
///
/// The caller keeps running for the whole wait, so whatever it holds besides
/// the permit (in the queue, the `ActiveSendGuard` claim on the
/// `(contract, peer)` pair, #5842) stays held until the delivery bookkeeping is
/// done. Only the lane's concurrency slot comes back early.
pub(super) async fn await_stream_completion_releasing_permit<T>(
    mut completion_rx: tokio::sync::oneshot::Receiver<T>,
    mut lane_permit: Option<SendLanePermit>,
    timeout: Duration,
) -> Result<Result<T, tokio::sync::oneshot::error::RecvError>, tokio::time::error::Elapsed> {
    if let Some(slot) = lane_permit.as_mut().and_then(|p| p.idle_slot.as_mut()) {
        slot.stream_started();
    }
    let hold = STREAM_PERMIT_HOLD.min(timeout);
    if let Ok(done) = tokio::time::timeout(hold, &mut completion_rx).await {
        return Ok(done);
    }
    drop(lane_permit);
    await_stream_completion(completion_rx, timeout - hold).await
}

/// Payload size, in bytes, at or above which a send is rate-limited by the
/// narrow large-payload pool instead of the wide small-payload pool.
///
/// Applied to the PREDICTED wire payload at enqueue time (see
/// `queue::classify_payload_lane`) and again to the selected payload — the
/// delta or the full state — once it is known (see
/// [`SendLanePermit::ensure_capacity_for`]). It used to be applied to the full
/// contract STATE size, which is not what goes on the wire whenever a delta is
/// sent — the classification half of #4961.
///
/// "Selected payload" is not quite the byte count on the wire: the sender's own
/// summary and the message framing ride along with it, so a small payload with
/// a large summary is under-counted here. That blind spot is pre-existing (the
/// old state-size classification had it too) and is not what #4961 was about.
const BROADCAST_QUEUE_PAYLOAD_SIZE_THRESHOLD: usize = 64 * 1024;

/// State size, in bytes, at or above which a broadcast is queued in the large
/// lane even when a delta is expected.
///
/// The delta prediction only says that a summary is cached for the target, not
/// how big the delta will be, and a contract's delta against a peer that holds
/// little of its state is about the size of the state. For a small state a
/// wrong prediction costs one large payload, corrected by
/// [`SendLanePermit::ensure_capacity_for`]. For a multi-megabyte state it does
/// not: every leg of the fan-out runs the summarize and delta work and builds
/// its payload under one of the 12 small-lane permits before the correction
/// applies, so a whole fan-out builds state-sized payloads at once. Queueing
/// these legs in the large lane from the start means a leg does no work at all
/// until it holds one of the large lane's permits.
///
/// The cost is that the small deltas of a state this large share the large
/// lane's two permits. That is the pre-#4961 behaviour, kept only for states
/// this size.
pub(super) const LARGE_STATE_LANE_THRESHOLD: usize = 4 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
// The simulation feature replaces the production queue, but keeps the shared
// payload-selection path and its public signature compiled.
#[cfg_attr(feature = "simulation_tests", allow(dead_code))]
pub(super) enum QueuedPayloadClass {
    Small,
    Large,
}

/// The concurrency permit a dispatched broadcast holds while its payload is on
/// the wire, together with the lane that permit came from.
///
/// The queue picks a lane from a PREDICTION of the wire payload (a large-state
/// contract whose target has a cached summary sends a small delta, not the
/// state). A prediction can be wrong in the expensive direction — the contract
/// may refuse a delta (`DeltaUnavailable::NotEfficient`) and send full state
/// after all — and 12 concurrent full-state streams saturate a residential
/// uplink, which is the exact failure this queue exists to prevent. So the
/// permit is upgraded to the large lane at the point the real payload size
/// becomes known; see [`Self::ensure_capacity_for`].
// Constructed only by the production queue, which is cfg'd out under
// `simulation_tests`; the type stays compiled because `broadcast_to_single_peer`
// (shared with the sim fan-out) takes it.
#[cfg_attr(feature = "simulation_tests", allow(dead_code))]
pub(super) struct SendLanePermit {
    /// The permit currently held. Dropping `self` releases it.
    ///
    /// `None` only while parked waiting out a congested large lane — see
    /// [`Self::ensure_capacity_for`]. Nothing is on the wire during that
    /// window, so an absent permit never means unmetered bytes. (The one
    /// exception is a large pool that CLOSES during that wait — reachable only
    /// via [`LaneGroup::shutdown`], i.e. after a drain has already stopped; the
    /// send then proceeds unmetered rather than hanging forever. Every send
    /// inside `ensure_capacity_for` takes that exit at once, so a shutdown can
    /// release a one-off burst of up to `MAX_PARKED_LANE_UPGRADES` +
    /// small-pool-width sends outside the large-payload limit. That is bounded,
    /// one-off, and only on an already-broken node. See
    /// [`Self::large_pool_closed`].)
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
    /// The node's one idle slot, for a send admitted on the idle share
    /// (#6854). Kept while the send is parked, released with `self`.
    idle_slot: Option<super::broadcast_budget::IdleSlot>,
    /// Which pool `permit` came from.
    lane: QueuedPayloadClass,
    /// The small-payload pool, for restoring a small-lane permit after an
    /// offer negotiation downgrades a large-queued leg to an inline delta.
    small_pool: Arc<tokio::sync::Semaphore>,
    /// The large-payload pool, for the upgrade path.
    large_pool: Arc<tokio::sync::Semaphore>,
    /// Parking permits for sends waiting out a congested large lane. Bounds
    /// how many can be in flight holding no pool capacity — see
    /// [`Self::ensure_capacity_for`] phase 2.
    upgrade_slots: Arc<tokio::sync::Semaphore>,
}

/// How long a mispredicted send keeps its small-lane slot while waiting for
/// large-lane capacity, before parking without one.
///
/// The two failure modes this sits between: hold the slot for the whole wait and
/// enough simultaneous mispredictions tie up all 12 small permits, stalling
/// unrelated small broadcasts — the very head-of-line failure this module was
/// changed to remove. Give it up immediately and the drain dispatches a
/// replacement at once, so parked senders pile up holding serialized payloads —
/// and the queue depth cap does NOT bound them, because an entry leaves
/// `entries` when it is popped, so that cap bounds QUEUED work rather than
/// dispatched-and-parked senders. That was #5118, fixed by the parking area
/// below; this window is the other half of the answer.
///
/// This is NOT sized to cover a typical large-lane occupancy: the ~1 MB states
/// this path exists for take the better part of a second at the ~1.25 MB/s a
/// rate-limited stream gets, so a large-lane slot usually takes longer than this
/// to turn over and phase 2 is a normal outcome, not an exceptional one. Its job
/// is narrower — absorb momentary contention, and cap what a misprediction costs
/// an unrelated small broadcast at this much FOR AS LONG AS the parking area has
/// room (see [`MAX_PARKED_LANE_UPGRADES`], which is where that cap ends).
const UPGRADE_SLOT_HOLD_WINDOW: Duration = Duration::from_millis(250);

/// How many mispredicted sends may be parked at once waiting for large-lane
/// capacity while holding no pool permit (phase 2 of
/// [`SendLanePermit::ensure_capacity_for`]).
///
/// This is the bound on in-flight sends that the pools otherwise provide.
/// Parked sends hold no permit, so without a cap the small drain keeps
/// dispatching replacements and the parked set grows at the enqueue rate while
/// draining at the large lane's — one serialized payload (>= 64 KiB, and ~1 MB
/// for the large-state contracts this path exists for) retained per parked
/// send, unbounded. That is reachable in steady state, not just in a burst: a
/// contract whose deltas are never smaller than its state mispredicts on every
/// send to every peer, forever.
///
/// Sized at one full turnover of the small pool
/// (`queue::DEFAULT_SMALL_PAYLOAD_CONCURRENCY`, kept in step by
/// `parking_matches_one_small_pool_turnover`). Past that, upgraders keep their
/// small-lane slots and the small lane applies backpressure — which is the
/// correct response to an uplink genuinely saturated with full-state sends, and
/// is bounded work rather than unbounded memory.
///
/// Not derived from that constant directly because the pool sizes live in the
/// `queue` submodule, which is cfg'd out under `simulation_tests` while this
/// type stays compiled.
// Only referenced from the production queue, which is cfg'd out under
// `simulation_tests`; the doc-links from `SendLanePermit` do not count as uses.
#[cfg_attr(feature = "simulation_tests", allow(dead_code))]
const MAX_PARKED_LANE_UPGRADES: usize = 12;

#[cfg_attr(feature = "simulation_tests", allow(dead_code))]
impl SendLanePermit {
    fn new(
        lane: QueuedPayloadClass,
        permit: tokio::sync::OwnedSemaphorePermit,
        small_pool: Arc<tokio::sync::Semaphore>,
        large_pool: Arc<tokio::sync::Semaphore>,
        upgrade_slots: Arc<tokio::sync::Semaphore>,
    ) -> Self {
        Self {
            permit: Some(permit),
            lane,
            small_pool,
            large_pool,
            upgrade_slots,
            idle_slot: None,
        }
    }

    /// Make sure this send holds a LARGE-lane permit before putting
    /// `payload_size` bytes on the wire, if the payload turned out to be large
    /// while the queue had predicted small.
    ///
    /// This is what keeps the uplink guarantee independent of the prediction's
    /// accuracy: the small pool's 12 permits may only ever admit small
    /// payloads, so a mispredicted send waits here until large-lane capacity
    /// exists, exactly as if it had been queued as large. It is a no-op for a
    /// correctly-classified send and for anything already in the large lane —
    /// without that second guard a large-lane send would wait for a SECOND
    /// large permit while holding one, and two of them would wedge the pool
    /// permanently.
    ///
    /// The wait is in two phases (see [`UPGRADE_SLOT_HOLD_WINDOW`]): first
    /// briefly holding the small-lane slot, then — if the large lane is
    /// genuinely congested — in a bounded parking area, after handing that slot
    /// back. A burst of mispredictions therefore cannot occupy the wide pool.
    /// Mispredictions ARE bursty, and worse: they come from conditions that hit
    /// every peer of a contract at once (a `get_contract_summary` timeout, an
    /// `Interests` full-replace wiping cached summaries, the delta-incompat memo
    /// arming), and one of them — a contract whose deltas are never smaller than
    /// its state — mispredicts on every send to every peer permanently. So
    /// treating them as independent events would be wrong.
    ///
    /// Past the parking area's capacity the small-lane slot is held until a
    /// parking slot frees and only then given up, so while parking stays full
    /// the small lane applies backpressure; see the module header, that is the
    /// deliberate end of the hold-window bound.
    ///
    /// A parked send holds no pool capacity and is putting nothing on the wire,
    /// so the pools alone do not bound how many sends are in flight — that is
    /// what [`MAX_PARKED_LANE_UPGRADES`] is for (#5118). Parking slots are taken
    /// BEFORE the small-lane slot is given up, so when they run out the send
    /// simply keeps its small-lane slot and waits, and the small lane applies
    /// backpressure instead of the node accumulating payloads.
    ///
    /// Nothing else bounds it. `track_active` reporting full does NOT stop the
    /// drain loop dispatching — it only sets `tracked: false` for untrack
    /// bookkeeping, so it is not an admission gate. Parked senders also contend
    /// with the large drain worker on the same FIFO-fair semaphore, which is why
    /// the bound matters for fan-out eviction and not just for memory; the
    /// consequence for the #5062 fan-out multiplier is written up in
    /// `broadcast_payload_mix`'s module docs.
    ///
    /// Cancellation: this is awaited inline by the send that OWNS the
    /// `SendLanePermit`, so dropping that send drops the permit too — mid-wait
    /// or mid-send, whichever permit is currently held is released exactly
    /// once, and a dropped `acquire_owned` future consumes nothing. Neither
    /// pool can leak a slot or be double-charged.
    async fn ensure_capacity_for(&mut self, payload_size: usize) {
        if payload_size < BROADCAST_QUEUE_PAYLOAD_SIZE_THRESHOLD
            || matches!(self.lane, QueuedPayloadClass::Large)
        {
            return;
        }
        // Phase 1: hold the small-lane slot across a brief wait. Giving it up
        // for a large lane that is about to free a permit anyway would let the
        // drain dispatch more concurrent sends than the pools are sized for.
        let acquire = self.large_pool.clone().acquire_owned();
        match tokio::time::timeout(UPGRADE_SLOT_HOLD_WINDOW, acquire).await {
            Ok(Ok(large)) => return self.take_large(large),
            Ok(Err(_)) => return self.large_pool_closed(payload_size),
            Err(_elapsed) => {}
        }
        // Phase 2: the large lane is genuinely congested. Take a parking slot
        // FIRST — only then is it safe to give up the small-lane slot, because
        // the drain will immediately dispatch a replacement send and nothing
        // else bounds how many of those can accumulate. With no parking slot
        // free we keep the small-lane slot and wait under it: the small lane
        // applies backpressure, which is bounded work, rather than the node
        // accumulating unbounded parked payloads.
        //
        // This WAITS for a slot rather than sampling once. A one-shot
        // `try_acquire` would pin the small-lane slot for the whole remaining
        // wait of any send that merely happened to arrive while parking was
        // full, even if a slot freed a millisecond later. Waiting cannot
        // deadlock: slots are released by sends that already hold a large permit
        // and are waiting on nothing else, so parking always drains at the large
        // lane's rate.
        let _parked = match self.upgrade_slots.clone().acquire_owned().await {
            Ok(slot) => {
                // Assigning `None` drops the permit; the send is now holding no
                // pool capacity and sending nothing.
                self.permit = None;
                Some(slot)
            }
            // Closed parking (only `LaneGroup::shutdown` does that): keep the
            // small-lane slot rather than parking unbounded.
            Err(_) => None,
        };
        match self.large_pool.clone().acquire_owned().await {
            Ok(large) => self.take_large(large),
            Err(_) => self.large_pool_closed(payload_size),
        }
        // `_parked` is released here, as the send leaves the parking area.
    }

    /// Adopt `large` as the held permit. Assigning drops whatever was held
    /// before, so the small-lane slot (if still held) is released only AFTER
    /// large-lane capacity is in hand.
    fn take_large(&mut self, large: tokio::sync::OwnedSemaphorePermit) {
        self.permit = Some(large);
        self.lane = QueuedPayloadClass::Large;
    }

    /// Reserve a bounded `upgrade_slots` parking permit BEFORE releasing the
    /// held lane permit (large or small) across a hash-before-stream RTT wait.
    ///
    /// Returns `None` without releasing the held permit when parking is full,
    /// preserving `#5118` backpressure so `drain_lane` cannot accumulate
    /// unbounded parked sends retaining state snapshots.
    fn try_park_for_offer(&mut self) -> Option<tokio::sync::OwnedSemaphorePermit> {
        let park_slot = self.upgrade_slots.clone().try_acquire_owned().ok()?;
        self.permit = None;
        self.lane = QueuedPayloadClass::Small;
        Some(park_slot)
    }

    /// Re-acquire a lane permit matching `payload_size` after a parked offer
    /// negotiation decides to send (either a downgraded inline delta or the
    /// original full-state stream).
    ///
    /// Lock ordering & `#5118` bound:
    /// - `park_slot` is NEVER dropped before a real lane permit is acquired, so
    ///   tasks cannot accumulate in an unbounded zero-permit wait state.
    /// - Large payload (`>= BROADCAST_QUEUE_PAYLOAD_SIZE_THRESHOLD`): holds
    ///   `park_slot` while awaiting `large_pool`, matching `ensure_capacity_for`
    ///   Phase 2 (`upgrade_slots` -> `large_pool`).
    /// - Small payload (`< BROADCAST_QUEUE_PAYLOAD_SIZE_THRESHOLD`): tries a
    ///   non-blocking `small_pool.try_acquire_owned()` first while holding
    ///   `park_slot` (cannot deadlock because it never blocks on `small_pool`).
    ///   If `small_pool` is currently saturated, falls back to awaiting
    ///   `large_pool` while still holding `park_slot` (`upgrade_slots` ->
    ///   `large_pool`, matching Phase 2).
    async fn restore_after_offer(
        &mut self,
        payload_size: usize,
        park_slot: tokio::sync::OwnedSemaphorePermit,
    ) {
        if payload_size < BROADCAST_QUEUE_PAYLOAD_SIZE_THRESHOLD
            && let Ok(small) = self.small_pool.clone().try_acquire_owned()
        {
            self.permit = Some(small);
            self.lane = QueuedPayloadClass::Small;
            drop(park_slot);
            return;
        }
        match self.large_pool.clone().acquire_owned().await {
            Ok(large) => self.take_large(large),
            Err(_) => self.large_pool_closed(payload_size),
        }
        drop(park_slot);
    }

    /// The large pool is closed. Let the send proceed under whatever it still
    /// holds — possibly nothing, if it had already parked — rather than
    /// stalling forever.
    ///
    /// Reachable only via [`LaneGroup::shutdown`], which fires when a lane
    /// drain stops — and a drain only stops on an already-closed pool or a
    /// panic. So in a healthy node this never runs; after a drain panics it
    /// can, which is why it releases the send rather than stranding it. It exists so that adding a real
    /// shutdown path later cannot silently strand in-flight sends, and it is
    /// the one documented way a large payload can reach the wire without
    /// large-lane capacity.
    fn large_pool_closed(&self, payload_size: usize) {
        tracing::debug!(
            payload_size,
            "Large broadcast pool closed; sending mispredicted payload without \
             large-lane capacity"
        );
    }
}

/// Everything the production queue hands to one dispatched send.
///
/// The two fields must co-occur: a queued class without a permit would put
/// bytes on the wire outside the concurrency limit, and a permit without the
/// class would silently stop feeding the classification-accuracy counters
/// (`queued_large_actual_small` / `queued_small_actual_large`). Bundling them
/// bundles two fields that must co-occur, so a caller cannot supply one
/// without the other — the sim fan-out passes `None` for the whole bundle, so
/// it cannot pass one half.
#[cfg_attr(feature = "simulation_tests", allow(dead_code))]
pub(super) struct QueueScheduling {
    /// The lane the entry was CLASSIFIED into at enqueue time. Immutable — the
    /// mismatch counters compare it against the real payload, so it must not
    /// track [`SendLanePermit::lane`] across an upgrade.
    queued_class: QueuedPayloadClass,
    /// The concurrency permit gating this send's bytes onto the wire.
    permit: SendLanePermit,
    /// Per-contract outbound byte budget claim (#5057). Debited when bytes
    /// commit to the transport, or released undebited on early skip/error.
    budget_claim: super::broadcast_budget::BudgetClaim,
}

/// Process-global UPDATE-broadcast stream-assembly telemetry (#4440).
///
/// The streaming broadcast path (`broadcast_to_single_peer`'s `use_streaming`
/// branch) sends a multi-fragment state transfer to one subscriber peer. Each
/// invocation records exactly one attempt, and a failure on any of its three
/// exits is counted: the initial metadata send returning `Err` (the stream
/// never landed), `send_stream_with_completion` returning `Err` (dispatch
/// failed before any fragment), or a post-dispatch non-`Delivered`
/// `StreamSendOutcome` (explicit `Dropped`, a dropped completion oneshot,
/// or a timed-out `stream_completion_timeout` wait). All three are stream-assembly / transfer
/// failures — the exact signal that flagged the v0.2.73 incident, where
/// nova/vega saw ~1500-2300 broadcast stream-assembly failures/hr against a ~0
/// baseline and central telemetry had no gauge for it. (The two early-send
/// exits are the congestion failure mode that would otherwise bias the gauge
/// LOW precisely when it matters most.)
///
/// These broadcast tasks are spawned per (contract, peer) from the global
/// `BroadcastQueue` worker, unreachable from the `Ring` telemetry-snapshot task
/// that emits `router_snapshot`. Like [`TRANSPORT_METRICS`], the failure site
/// therefore *publishes* into this process-global and the snapshot task *reads*
/// it on the existing ~5-minute cadence — no per-failure event is emitted. (The
/// analogous module-cache telemetry was likewise a process-global until #4488
/// threaded it as a per-node `Arc`; this static still mirrors `TRANSPORT_METRICS`.)
///
/// Both counters are monotonic; the snapshot task differences them across the
/// cadence to derive a per-window failure rate (see
/// `Ring::emit_router_snapshot_telemetry`).
///
/// Per-node meaning holds only in single-node-per-process production. In a
/// multi-node simulation every node shares this process-global, so the snapshot
/// reads the aggregate across all in-process nodes (the same caveat that drove
/// #4488 for the module-cache metrics).
///
/// [`TRANSPORT_METRICS`]: crate::transport::metrics::TRANSPORT_METRICS
pub(crate) static BROADCAST_STREAM_METRICS: BroadcastStreamMetrics = BroadcastStreamMetrics::new();

/// Monotonic counters for UPDATE-broadcast streaming transfers. See
/// [`BROADCAST_STREAM_METRICS`].
pub(crate) struct BroadcastStreamMetrics {
    /// Total streaming broadcast transfers attempted (one per peer that took the
    /// streaming branch and reached the completion-await point).
    streaming_attempts_total: AtomicU64,
    /// Total streaming broadcast transfers that did NOT reach `Delivered`
    /// (dropped, oneshot dropped, or completion timeout).
    streaming_failures_total: AtomicU64,
}

/// A point-in-time read of [`BROADCAST_STREAM_METRICS`] for telemetry emission.
#[derive(Debug, Clone, Copy)]
pub(crate) struct BroadcastStreamMetricsSnapshot {
    pub streaming_attempts_total: u64,
    pub streaming_failures_total: u64,
}

impl BroadcastStreamMetrics {
    const fn new() -> Self {
        Self {
            streaming_attempts_total: AtomicU64::new(0),
            streaming_failures_total: AtomicU64::new(0),
        }
    }

    /// Record one completed streaming broadcast attempt. `delivered == false`
    /// means a stream-assembly / transfer failure. Cheap `Relaxed` atomics — the
    /// counters are summed/differenced by the collector, not used for ordering.
    fn record_attempt(&self, delivered: bool) {
        self.streaming_attempts_total
            .fetch_add(1, Ordering::Relaxed);
        if !delivered {
            self.streaming_failures_total
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Read both counters for telemetry.
    pub(crate) fn snapshot(&self) -> BroadcastStreamMetricsSnapshot {
        BroadcastStreamMetricsSnapshot {
            streaming_attempts_total: self.streaming_attempts_total.load(Ordering::Relaxed),
            streaming_failures_total: self.streaming_failures_total.load(Ordering::Relaxed),
        }
    }
}

/// Whether we should broadcast a state change for `key` at all: only if we
/// host it or are actively serving it (a live local-client or downstream
/// subscriber). Mirrors `node.rs::summary_if_hosted_or_in_use` (#4475) for the
/// broadcast fan-out path.
///
/// A node can be driven into `broadcast_state_to_peers` /
/// `broadcast_to_single_peer` for a contract it neither hosts nor serves —
/// "phantom" contracts it holds no local state for. For such a contract the
/// per-peer body would call `get_contract_summary` (→
/// `InterestManager::summarize_contract_state`), which issues a
/// `GetSummaryQuery` round-trip on the single-threaded contract-handling loop
/// that returns "Contract state not found in store" every time, and would then
/// fall through to "send full state" with nothing real to send. #4475 gated the
/// interest-sync summarize sites (path A); this is the residual path-B caller
/// that drove the plateaued ~100k/hr summarize WARNs observed on nova after the
/// #4475 rollout (#4473). With no local state there is nothing to broadcast to
/// the peer, so skipping is the correct behavior, not just a throttle.
///
/// Gating on `(is_hosting_contract || contract_in_use)` alone proved
/// insufficient (#4610): the inbound relay-SUBSCRIBE / placement-migration path
/// marks a contract hosted / in-use (a downstream subscriber renewal) WITHOUT
/// its state ever being fetched and stored, so "phantom"
/// (interested-but-stateless) contracts still passed and drove the residual
/// `summarize_contract_state` storm. The fix delegates to the single composed
/// predicate `Ring::should_summarize_or_broadcast` —
/// `(is_hosting_contract || contract_in_use) && contract_state_present` — which
/// is shared with `node.rs::summary_if_hosted_or_in_use` so the two paths cannot
/// drift. The `contract_state_present` term asks the STATE store (on redb its
/// in-memory index, NOT the hosting cache), so a phantom with no stored state is skipped
/// while an evicted-but-in-use contract whose state is still on disk keeps
/// broadcasting. See `HostingManager::should_summarize_or_broadcast`.
///
/// NOTE: it is surprising the broadcast/interest path runs at all for a contract
/// we hold no state for — that points at a routing/subscription leak upstream
/// (the inbound relay-SUBSCRIBE registering downstream-subscriber + interest
/// without state, tracked separately on #4440/#4610). This gate stops the storm
/// symptom; it does not fix that upstream question.
pub(super) fn should_broadcast_contract(op_manager: &Arc<OpManager>, key: &ContractKey) -> bool {
    op_manager.ring.should_summarize_or_broadcast(key)
}

/// The stored state of `key` and a summary that describes exactly that state
/// (#5842). On an error the caller must not record a summary for the state it
/// sends, if it sends one.
///
/// Answered without the contract handler when `queued`, the state this leg was
/// queued with, is still the stored state and its summary is cached. Otherwise
/// the handler reads both in one turn.
pub(super) async fn get_contract_snapshot(
    op_manager: &OpManager,
    key: &ContractKey,
    queued: &WrappedState,
) -> Result<(WrappedState, freenet_stdlib::prelude::StateSummary<'static>), SummaryUnavailable> {
    use crate::contract::ContractHandlerEvent;
    use crate::operations::update::stream_offer::ASYNC_HASH_OFFLOAD_THRESHOLD;

    if let Some((stored_hash, summary)) = op_manager.cached_stored_summary(key) {
        let queued_hash = if queued.size() <= ASYNC_HASH_OFFLOAD_THRESHOLD {
            Some(crate::wasm_runtime::state_hash(queued))
        } else {
            let state = queued.clone();
            crate::util::blocking::offload_blocking(move || crate::wasm_runtime::state_hash(&state))
                .await
                .ok()
        };
        if queued_hash == Some(stored_hash) {
            return Ok((queued.clone(), summary));
        }
    }
    match op_manager
        .notify_contract_handler_with_timeout(
            ContractHandlerEvent::GetStateAndSummaryQuery { key: *key },
            crate::ring::interest::BROADCAST_CH_TIMEOUT,
        )
        .await
    {
        Ok(ContractHandlerEvent::GetStateAndSummaryResponse {
            snapshot: Ok(snapshot),
            ..
        }) => Ok(snapshot),
        Ok(ContractHandlerEvent::GetStateAndSummaryResponse {
            snapshot: Err(error),
            ..
        }) => {
            tracing::debug!(
                contract = %key,
                %error,
                "Broadcast: could not read a state+summary snapshot"
            );
            Err(if error.is_handler_busy() {
                SummaryUnavailable::HandlerBusy
            } else {
                SummaryUnavailable::Failed
            })
        }
        Ok(other) => {
            tracing::warn!(
                contract = %key,
                response = %other,
                "Unexpected response to GetStateAndSummaryQuery"
            );
            Err(SummaryUnavailable::Failed)
        }
        Err(error) => {
            tracing::debug!(
                contract = %key,
                %error,
                "Broadcast: state+summary snapshot request failed"
            );
            Err(SummaryUnavailable::HandlerBusy)
        }
    }
}

/// Decision for one (contract, peer) fan-out send, derived WITHOUT any WASM
/// call — a byte comparison plus the shared in-memory delta cache. See
/// [`plan_fanout_send`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FanoutSendPlan {
    /// The peer already has our state: byte-identical summaries, or a cached
    /// EMPTY delta proving logical convergence despite differing summary
    /// bytes. Nothing to send.
    Skip,
    /// The peer needs our state: a cached NON-EMPTY delta (genuine
    /// divergence), or byte-differing summaries with no semantic verdict
    /// available and no probe budget left (the conservative pre-#4894
    /// fallback — never silently skip a possible real divergence).
    Send,
    /// Byte-differing summaries, no cached verdict, probe budget remaining:
    /// the caller should run the bounded WASM `get_state_delta` probe
    /// ([`InterestManager::peer_summary_has_pending_state`]) and decide from
    /// its verdict. Callers without an async context must treat this as
    /// `Send` (conservative).
    ///
    /// [`InterestManager::peer_summary_has_pending_state`]:
    /// crate::ring::interest::InterestManager::peer_summary_has_pending_state
    Probe,
}

/// The two summaries a fan-out send decision compares, bundled with NAMED
/// fields so call sites cannot positionally transpose them.
///
/// The underlying probe API takes the pair POSITIONALLY in the OPPOSITE order
/// to how the fan-out naturally reads
/// (`peer_summary_has_pending_state(.., their_summary, our_summary)`,
/// interest.rs), and so does the delta cache
/// (`cached_staleness_verdict(key, theirs, ours)`). A transposed positional
/// call site would compile, pass every unit test and source-scrape pin, and
/// compute `delta(our_state vs our OWN summary)` — always empty — wrongly
/// skipping nearly every broadcast (a network-wide update blackout). Bundling
/// the pair in a sub-struct makes the two impossible to supply separately: the only
/// positional-order decisions left live INSIDE [`plan_fanout_send`] /
/// [`fanout_send_needed`], directly next to the APIs they map onto, and every
/// call site names the fields (`SummaryPair { ours, theirs }`), so a swap
/// requires explicitly writing `ours: theirs, theirs: ours`.
#[derive(Clone, Copy)]
pub(super) struct SummaryPair<'a> {
    /// OUR current summary for the contract (the sender's local state).
    pub ours: &'a freenet_stdlib::prelude::StateSummary<'static>,
    /// The PEER's cached summary (what we believe the receiver holds).
    pub theirs: &'a freenet_stdlib::prelude::StateSummary<'static>,
}

/// Cache-only layer of the fan-out's semantic staleness decision (#4894's
/// fan-out counterpart).
///
/// The live broadcast fan-out used to skip a peer only when its cached summary
/// was BYTE-identical to ours. That is wrong for the same reason the
/// InterestSync `Summaries` byte-compare was wrong (#4894 / #4857 secondary
/// finding): a contract whose `summarize_state` serializes
/// non-deterministically (HashMap/HashSet iteration order, per-process
/// `RandomState`) yields different summary bytes for the SAME logical state on
/// different peers. The byte compare then never skips, and `compute_delta`
/// either returned an empty delta (which the pre-fix arm "fell back" from by
/// sending FULL STATE) or — before #4923 removed the pre-compute
/// `is_delta_efficient` gate — was refused outright on big-summary contracts,
/// so a fully-converged pair re-flooded full state on every heartbeat-driven
/// sync and every fan-out (the nondeterministic-summary heal storm; e.g. the
/// `Eumk9HNQ` contract that "healed" hard while its state never changed).
///
/// This helper reuses the #4894 machinery: byte-equal summaries short-circuit
/// to [`FanoutSendPlan::Skip`]; byte-differing summaries consult the shared
/// delta cache ([`InterestManager::cached_staleness_verdict`]) under the same
/// probe rationing (`plan_staleness_probe`, budget mirroring
/// `MAX_STALENESS_PROBES_PER_SUMMARIES`). Pure/sync so it is unit-testable
/// with a bare [`InterestManager`]; the async probe half lives in
/// [`fanout_send_needed`].
///
/// Convergence safety: identical to #4894 — the skip set is a strict SUBSET of
/// the pre-fix byte-compare skip set plus exactly those pairs whose
/// contract-computed delta is EMPTY (copies that already hold our state, for
/// which the removed send would have transferred nothing). A genuinely
/// diverged pair yields a non-empty delta and still sends; an unavailable
/// verdict falls back to the conservative byte-differ ⇒ send behavior.
///
/// [`InterestManager`]: crate::ring::interest::InterestManager
/// [`InterestManager::cached_staleness_verdict`]:
/// crate::ring::interest::InterestManager::cached_staleness_verdict
pub(super) fn plan_fanout_send<T: crate::util::time_source::TimeSource + Sync>(
    interest_manager: &crate::ring::interest::InterestManager<T>,
    key: &ContractKey,
    summaries: SummaryPair<'_>,
    probes_used: usize,
) -> FanoutSendPlan {
    use crate::node::{StalenessProbeAction, plan_staleness_probe};

    let SummaryPair { ours, theirs } = summaries;

    // Byte-identical summaries are trivially converged (the pre-existing skip).
    if ours.as_ref() == theirs.as_ref() {
        return FanoutSendPlan::Skip;
    }
    // Bytes differ: ask the shared delta cache before trusting the bytes.
    // Cache key order matches `compute_delta` / the Summaries arm:
    // (contract, THEIR summary, OUR summary). This is one of the two
    // positional mappings `SummaryPair` exists to confine here.
    let cached = interest_manager.cached_staleness_verdict(key, theirs.as_ref(), ours.as_ref());
    match plan_staleness_probe(cached, probes_used) {
        StalenessProbeAction::UseCached(true) => FanoutSendPlan::Send,
        StalenessProbeAction::UseCached(false) => FanoutSendPlan::Skip,
        StalenessProbeAction::RunProbe => FanoutSendPlan::Probe,
        // Budget spent: conservative pre-fix behavior (differing bytes ⇒
        // send). Re-evaluated on the next fan-out once the cache warms.
        StalenessProbeAction::BudgetExhaustedFallBack => FanoutSendPlan::Send,
    }
}

/// Outcome of [`fanout_send_needed`]: send, or skip and why (#6143).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FanoutDecision {
    Send,
    /// Skip. The event names which check decided the peer is converged:
    /// byte-equal summaries, a cached empty delta, or the WASM probe.
    Skip(PropagationEvent),
    /// Unknown: the contract handler was too busy to run the probe.
    HandlerBusy,
}

/// Full semantic staleness decision for one (contract, peer) fan-out send:
/// [`plan_fanout_send`] plus the bounded WASM `get_state_delta` probe on a
/// cache miss. Returns [`FanoutDecision::Send`] when the peer needs our state,
/// [`FanoutDecision::Skip`] naming the deciding check when it is converged, and
/// [`FanoutDecision::HandlerBusy`] when the probe got no answer in time.
///
/// `probe` is whether to run that probe. Pass `false` when the caller goes on to
/// `compute_delta`: it asks the contract the same question and reports an empty
/// delta, so probing first would only make a busy contract handler time out
/// twice. Pass `true` when it will not, because deltas are suppressed
/// for the contract: the probe is then all that stops a full-state send to a
/// converged peer. Results land in the shared delta cache either way, so
/// repeated fan-outs for an unchanged pair cost no further WASM.
///
/// Note the probe deliberately has no notion of delta SIZE (see
/// `peer_summary_has_pending_state`): staleness detection wants only the
/// semantic answer (empty vs non-empty delta), because the alternative it
/// replaces is a spurious FULL-STATE send on every fan-out — strictly more
/// expensive than one delta computation. (`compute_delta` shares the same
/// always-compute behavior since #4923; it additionally refuses to RETURN a
/// delta that is not smaller than full state.)
pub(super) async fn fanout_send_needed(
    op_manager: &OpManager,
    key: &ContractKey,
    summaries: SummaryPair<'_>,
    probe: bool,
) -> FanoutDecision {
    // At most one probe per call, so always within the probe budget.
    match plan_fanout_send(&op_manager.interest_manager, key, summaries, 0) {
        FanoutSendPlan::Send => FanoutDecision::Send,
        FanoutSendPlan::Skip => {
            // #5147 diagnostic: the pre-existing summary-match skip is the
            // OTHER mechanism suppressing fan-out legs, and it is fed by the
            // `sender_summary_bytes` that rides on the very sends the target
            // list removes. Counting it is what makes an interaction between
            // the two visible instead of showing up as an unexplained rise in
            // total sends.
            crate::config::GlobalTestMetrics::record_fanout_summary_skip();
            // `plan_fanout_send` skips on byte-equal summaries first and on a
            // cached empty delta otherwise; re-deriving which is one memcmp.
            if summaries.ours.as_ref() == summaries.theirs.as_ref() {
                FanoutDecision::Skip(PropagationEvent::SkipSummaryEqual)
            } else {
                FanoutDecision::Skip(PropagationEvent::SkipCachedConverged)
            }
        }
        FanoutSendPlan::Probe if !probe => FanoutDecision::Send,
        FanoutSendPlan::Probe => {
            let SummaryPair { ours, theirs } = summaries;
            // The probe API takes the pair positionally as (their, our) — the
            // other mapping `SummaryPair` exists to confine here. Transposing
            // these would compute delta(our state vs our OWN summary) =
            // always empty = wrongful skip of every broadcast.
            let verdict = op_manager
                .interest_manager
                .peer_summary_has_pending_state(op_manager, key, theirs, ours)
                .await;
            if matches!(
                verdict,
                Err(crate::ring::interest::DeltaUnavailable::HandlerBusy(_))
            ) {
                return FanoutDecision::HandlerBusy;
            }
            let verdict = verdict.ok();
            if crate::ring::interest::summary_indicates_stale_peer(ours, theirs, verdict) {
                FanoutDecision::Send
            } else {
                FanoutDecision::Skip(PropagationEvent::SkipProbeConverged)
            }
        }
    }
}

/// The connected peer a targeted heal (`SyncStateToPeer`) for `key` goes
/// to, `None` when no connection has `target_addr`. A resolved heal counts
/// its leg (`HealTarget`, #6143), as a fan-out counts its resolved targets,
/// so a heal's skip or send can be read against the heal legs that produced
/// it rather than against a fan-out's targets.
pub(super) fn resolve_heal_target(
    op_manager: &OpManager,
    key: &ContractKey,
    target_addr: std::net::SocketAddr,
) -> Option<PeerKeyLocation> {
    let target = op_manager
        .ring
        .connection_manager
        .get_peer_by_addr(target_addr)?;
    record_propagation_event(op_manager, key.id(), PropagationEvent::HealTarget);
    Some(target)
}

// The `BroadcastQueue` struct (constants, types, impl) is only used in the
// production `p2p_protoc` path. Under `simulation_tests` the code routes
// through `broadcast_to_single_peer` directly (see p2p_protoc.rs), so the
// queue itself is dead code in that build. Gate it out to keep
// `cargo clippy --features simulation_tests -- -D warnings` clean.
#[cfg(not(feature = "simulation_tests"))]
mod queue {
    use std::collections::{BTreeMap, HashMap};
    use std::future::Future;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Instant;

    use freenet_stdlib::prelude::{ContractInstanceId, ContractKey, WrappedState};
    use tokio::sync::{Mutex, Notify, Semaphore};

    use crate::node::OpManager;
    use crate::operations::update::propagation_stats::{PropagationEvent, PropagationSink};
    use crate::ring::{PeerKey, PeerKeyLocation};

    use super::super::broadcast_budget::{
        BroadcastBudget, BudgetCheck, BudgetDecision, IdleCandidacy, IdleCheck, SMALL_LEG_BYTES,
    };
    use super::super::broadcast_spacing::BroadcastSpacing;
    use super::super::p2p_protoc::P2pBridge;
    use super::FanoutTargets;
    use super::{QueueScheduling, QueuedPayloadClass, SendLanePermit, broadcast_to_single_peer};

    /// Maximum concurrent outbound broadcast streams for small payloads (< 64KB).
    /// Small payloads (deltas, chat messages) can fan out aggressively without
    /// saturating the uplink since they finish quickly.
    const DEFAULT_SMALL_PAYLOAD_CONCURRENCY: usize = 12;

    /// Maximum concurrent outbound broadcast streams for large payloads (>= 64KB).
    /// Large payloads (full state) are rate-limited to avoid uplink saturation.
    pub(super) const DEFAULT_LARGE_PAYLOAD_CONCURRENCY: usize = 2;

    /// Minimum (and regular-node default) queue depth before oldest entries are dropped.
    const DEFAULT_MAX_QUEUE_DEPTH: usize = 256;

    /// Upper bound on connection-scaled queue depth so an unusually large
    /// `max_connections` configuration cannot grow the queue unboundedly.
    const MAX_SCALED_QUEUE_DEPTH: usize = 2048;

    /// Derive queue depth from `max_connections`: four full-neighborhood
    /// fan-outs fit without capacity eviction (`64 * 4 = 256` for regular
    /// peers, `200 * 4 = 800` for default gateways), floored at
    /// [`DEFAULT_MAX_QUEUE_DEPTH`] (256) and capped at
    /// [`MAX_SCALED_QUEUE_DEPTH`] (2048).
    pub(crate) const fn max_queue_depth_for_connections(max_connections: usize) -> usize {
        let scaled = max_connections.saturating_mul(4);
        if scaled < DEFAULT_MAX_QUEUE_DEPTH {
            DEFAULT_MAX_QUEUE_DEPTH
        } else if scaled > MAX_SCALED_QUEUE_DEPTH {
            MAX_SCALED_QUEUE_DEPTH
        } else {
            scaled
        }
    }

    /// Key for deduplicating broadcast entries: (contract, peer identity).
    type DedupeKey = (ContractKey, PeerKeyLocation);

    /// Choose the concurrency pool for one queued broadcast.
    ///
    /// `delta_expected` says whether the send is expected to put a DELTA on the
    /// wire rather than the whole state — see [`delta_send_expected`]. That is
    /// the whole point of this function: the lane must be chosen from the
    /// predicted WIRE payload, not from the contract state, because a contract
    /// whose state exceeds the threshold still sends ~1 KB deltas to every peer
    /// whose summary we hold. Classifying those as large squeezed two thirds of
    /// LARGE-LANE traffic through a 2-permit pool (#4961; measured on the
    /// 0.2.118 fleet as 29,661 of 45,982 large-lane items per node-day having an
    /// actual payload below the threshold, averaging ~950 bytes).
    ///
    /// A prediction is not a guarantee — the contract can refuse the delta and
    /// send full state anyway — so it decides SCHEDULING only. The uplink bound
    /// is enforced against the real payload by
    /// [`SendLanePermit::ensure_capacity_for`].
    ///
    /// A state at or above [`super::LARGE_STATE_LANE_THRESHOLD`] is queued
    /// large whatever the prediction; see that constant.
    pub(super) fn classify_payload_lane(
        state_size: usize,
        delta_expected: bool,
    ) -> QueuedPayloadClass {
        if state_size < super::BROADCAST_QUEUE_PAYLOAD_SIZE_THRESHOLD
            || (delta_expected && state_size < super::LARGE_STATE_LANE_THRESHOLD)
        {
            QueuedPayloadClass::Small
        } else {
            QueuedPayloadClass::Large
        }
    }

    /// Whether the send for `(key, target)` is expected to carry a delta.
    ///
    /// Mirrors TWO OF the conditions `broadcast_to_single_peer` applies before
    /// it can compute a delta: we must hold a cached summary for the target,
    /// and deltas must not be suppressed for the contract by the delta-incompat
    /// memo. Both are in-memory reads (a DashMap lookup with no summary clone,
    /// and a NON-counting peek at the memo — using the counting
    /// `suppress_deltas` here would inflate `suppressed_total` with predictions
    /// that never became sends).
    ///
    /// It deliberately does NOT mirror the third condition — that OUR OWN
    /// summary is available. It normally is, but on a cache miss it takes a
    /// contract-handler round trip that can time out under load, so it is
    /// neither knowable at enqueue time nor affordable per target. The
    /// prediction is therefore optimistic by construction, and every gap is
    /// caught downstream by [`SendLanePermit::ensure_capacity_for`].
    ///
    /// Takes the two collections rather than `&OpManager` so the truth table is
    /// unit-testable without standing up a node.
    fn delta_send_expected(
        interest_manager: &crate::ring::interest::InterestManager<
            crate::util::time_source::DynTimeSource,
        >,
        delta_incompat: &crate::ring::delta_incompat::DeltaIncompat,
        key: &ContractKey,
        target: &PeerKeyLocation,
    ) -> bool {
        let peer_key = PeerKey::from(target.pub_key().clone());
        interest_manager.has_peer_summary(key, &peer_key)
            && !delta_incompat.deltas_suppressed_peek(key.id())
    }

    /// The whole enqueue-time lane decision: predict the payload shape, then
    /// classify. Exists as one function so the COMPOSITION is testable —
    /// `classify_payload_lane` and `delta_send_expected` are each pinned
    /// separately, but wiring them together wrongly (a dropped `!`, a hard-coded
    /// term) is what would silently restore #4961 in production, and that lives
    /// in neither of them.
    fn lane_for(
        interest_manager: &crate::ring::interest::InterestManager<
            crate::util::time_source::DynTimeSource,
        >,
        delta_incompat: &crate::ring::delta_incompat::DeltaIncompat,
        key: &ContractKey,
        target: &PeerKeyLocation,
        state_size: usize,
    ) -> QueuedPayloadClass {
        classify_payload_lane(
            state_size,
            delta_send_expected(interest_manager, delta_incompat, key, target),
        )
    }

    /// What [`QueueState::pop_ready`] found for a lane.
    enum PopReady {
        Ready {
            entry: Box<BroadcastEntry>,
            newly_paced: Vec<ContractInstanceId>,
        },
        /// Entries are queued but none may be sent yet. `wake_in` is the
        /// shortest remaining spacing or budget wait among them; `None` means
        /// every blocked entry waits on an in-flight send, whose completion
        /// wakes the lane.
        ///
        /// `in_debt` is set if a contract's byte budget held any of them back,
        /// so [`QueueState::pop_idle`] may find one to send.
        Blocked {
            wake_in: Option<std::time::Duration>,
            newly_paced: Vec<ContractInstanceId>,
            in_debt: bool,
        },
        Empty,
    }

    /// What [`QueueState::pop_idle`] found for a lane.
    enum PopIdle {
        Ready(Box<BroadcastEntry>),
        /// `wake_in` is when the idle share may open, if a timer can tell.
        NotNow {
            wake_in: Option<std::time::Duration>,
        },
    }

    /// A pending broadcast entry in the queue.
    struct BroadcastEntry {
        key: ContractKey,
        target: PeerKeyLocation,
        new_state: WrappedState,
        /// The whole fan-out this entry is one leg of (#5147), shared by `Arc`
        /// across every leg so a 138-target broadcast clones a pointer rather
        /// than 138 public keys per leg.
        ///
        /// Carried through the queue because the full target set does not
        /// otherwise survive to the send site: `handle_broadcast_state_change`
        /// resolves it, then immediately splits it into independent per-peer
        /// entries, and `broadcast_to_single_peer` sees only its own target.
        fanout: FanoutTargets,
        /// Contract STATE size in bytes. Feeds the `scheduled_*_state_bytes`
        /// counters only — it is deliberately NOT what picks the lane (see
        /// [`classify_payload_lane`]).
        state_size: usize,
        /// The pool this entry is queued for. Recomputed on dedup replacement,
        /// so a state that crosses the threshold (or a peer whose summary
        /// appears/disappears) re-lanes the entry instead of going stale.
        lane: QueuedPayloadClass,
        /// Global enqueue order, and this entry's key in its lane's order map.
        seq: u64,
    }

    /// Internal queue state: per-lane FIFO ordering + HashMap for dedup lookup.
    ///
    /// The lanes are separate FIFOs so a large entry waiting for large-lane
    /// capacity cannot stall small entries behind it: each lane is drained by
    /// its own worker, and a blocked worker only ever blocks its own lane. With
    /// one shared FIFO the single worker awaited the large semaphore INLINE, so
    /// it could not `pop` anything at all while waiting — the head-of-line half
    /// of #4961 (1,887 incidents and a 7,260 s small-entry wait integral per
    /// node-day on the 0.2.118 fleet). (A dispatched send correcting a
    /// mispredicted lane can still hold a small-lane permit — for
    /// [`UPGRADE_SLOT_HOLD_WINDOW`] while parking has room, and until a parking
    /// slot frees once it does not. See `SendLanePermit`.)
    ///
    /// Ordering is by a global monotonic sequence number so the two FIFOs stay
    /// comparable: capacity eviction still drops the globally oldest entry, and
    /// re-laning an entry on dedup replacement preserves its original position.
    /// `entries` and the two order maps are always mutated together, so an order
    /// map never names a key `entries` lacks.
    struct QueueState {
        /// Small-lane order: enqueue sequence -> dedup key.
        small_order: BTreeMap<u64, DedupeKey>,
        /// Large-lane order: enqueue sequence -> dedup key.
        large_order: BTreeMap<u64, DedupeKey>,
        /// Sequence assigned to the next NEW entry.
        next_seq: u64,
        /// Actual entries, keyed by (contract, peer). Dedup replaces the state in-place.
        entries: HashMap<DedupeKey, BroadcastEntry>,
        /// Pairs already removed from the queue but waiting for a permit or
        /// actively sending. Since #5842 this also BLOCKS: `pop_ready` will not
        /// start a second send for a pair while one is in flight, so a queued
        /// newer state for it waits (and keeps being replaced) until the first
        /// finishes and the spacing interval passes. Best-effort: a pair that
        /// `track_active` refuses (the map at `DEFAULT_MAX_QUEUE_DEPTH`) is not
        /// blocked while in flight; it is still stamped when it finishes.
        active: HashMap<DedupeKey, u64>,
        /// Number of entries queued in the small lane. Maintained under the
        /// queue lock so head-of-line observation is O(1).
        small_queued: usize,
        /// Time integral for the LARGE-lane worker waiting at a large-payload
        /// permit. Updated on every small-queue population change, so arrivals
        /// during the wait are included rather than sampled away.
        ///
        /// Recorded at exactly the pre-#4961 condition, so the counters it
        /// feeds keep their definitions across the fix. What changes is the
        /// consequence, not the measurement: with a drain per lane those small
        /// entries are being scheduled concurrently, so
        /// `small_entry_millis_blocked` becomes an OVERLAP integral rather than
        /// a blockage, and collapsing toward zero is the fix landing.
        ///
        /// It does NOT observe the small lane's own stalls — a small entry
        /// waiting on a small-lane permit, including one held by a
        /// lane-correction wait, opens no observation here. So a zero reading
        /// is evidence about cross-lane blocking only. See `router.rs`.
        hol_block: Option<HolBlockHandle>,
    }

    /// Lock ordering, now that TWO workers can touch an observation
    /// concurrently (the large lane owns the handle, the small lane mutates the
    /// queue population it integrates over): the tokio queue mutex is always
    /// taken BEFORE this inner `std::sync::Mutex`, and never the other way —
    /// `finish_now` holds only the inner one, and nothing reaches for the queue
    /// lock while holding it. So the two lanes cannot invert.
    #[derive(Clone)]
    struct HolBlockHandle(Arc<HolBlockState>);

    struct HolBlockState {
        finished: AtomicBool,
        observation: std::sync::Mutex<HolBlockObservation>,
    }

    struct HolBlockObservation {
        started: Instant,
        last_updated: Instant,
        small_queued: usize,
        small_entry_millis: u128,
        observed_small: bool,
    }

    impl HolBlockHandle {
        fn is_finished(&self) -> bool {
            self.0.finished.load(Ordering::Acquire)
        }

        fn set_small_queued(&self, next: usize, now: Instant) {
            if self.is_finished() {
                return;
            }
            let mut block = self.0.observation.lock().unwrap();
            // `finish_now` may have won the mutex after the fast-path load.
            if self.is_finished() {
                return;
            }
            block.advance(now);
            block.small_queued = next;
            block.observed_small |= next > 0;
        }

        /// Freeze the integral and its end timestamp as one linearized action.
        /// Capturing `now` only after taking the same mutex used by queue-size
        /// updates prevents a later-timestamp update from being incorporated
        /// before an older semaphore-acquisition cutoff can be applied.
        fn finish_now(&self) -> Option<(u64, u64)> {
            let mut block = self.0.observation.lock().unwrap();
            if self.is_finished() {
                return None;
            }
            let now = Instant::now();
            self.finish_locked(&mut block, now)
        }

        #[cfg(test)]
        fn finish_at(&self, now: Instant) -> Option<(u64, u64)> {
            let mut block = self.0.observation.lock().unwrap();
            if self.is_finished() {
                return None;
            }
            self.finish_locked(&mut block, now)
        }

        fn finish_locked(
            &self,
            block: &mut HolBlockObservation,
            now: Instant,
        ) -> Option<(u64, u64)> {
            block.advance(now);
            let result = block.observed_small.then(|| {
                let blocked_millis = now
                    .saturating_duration_since(block.started)
                    .as_millis()
                    .min(u128::from(u64::MAX)) as u64;
                let small_entry_millis = block.small_entry_millis.min(u128::from(u64::MAX)) as u64;
                (blocked_millis, small_entry_millis)
            });
            self.0.finished.store(true, Ordering::Release);
            result
        }
    }

    impl HolBlockObservation {
        fn advance(&mut self, now: Instant) {
            if now <= self.last_updated {
                return;
            }
            let millis = now.saturating_duration_since(self.last_updated).as_millis();
            self.small_entry_millis = self
                .small_entry_millis
                .saturating_add(millis.saturating_mul(self.small_queued as u128));
            self.last_updated = now;
        }
    }

    impl QueueState {
        fn new() -> Self {
            Self {
                small_order: BTreeMap::new(),
                large_order: BTreeMap::new(),
                next_seq: 0,
                entries: HashMap::new(),
                active: HashMap::new(),
                small_queued: 0,
                hol_block: None,
            }
        }

        fn len(&self) -> usize {
            self.entries.len()
        }

        fn order_mut(&mut self, lane: QueuedPayloadClass) -> &mut BTreeMap<u64, DedupeKey> {
            match lane {
                QueuedPayloadClass::Small => &mut self.small_order,
                QueuedPayloadClass::Large => &mut self.large_order,
            }
        }

        /// Pop the oldest entry queued for `lane`, or `None` if that lane is
        /// empty. A busy OTHER lane is invisible here — that is the point.
        fn pop_lane(&mut self, lane: QueuedPayloadClass, now: Instant) -> Option<BroadcastEntry> {
            let (_, key) = self.order_mut(lane).pop_first()?;
            let entry = self
                .entries
                .remove(&key)
                .expect("order maps and entries are mutated together");
            debug_assert_eq!(entry.lane, lane, "entry popped from the wrong lane");
            if matches!(lane, QueuedPayloadClass::Small) {
                self.set_small_queued(self.small_queued.saturating_sub(1), now);
            }
            Some(entry)
        }

        /// Pop the oldest entry queued for `lane` that may be SENT now (#5842,
        /// #5057): no send for its `(contract, peer)` is in flight, the
        /// previous one finished at least `BROADCAST_PEER_SPACING` ago, and
        /// its contract's outbound byte budget admits another leg. An entry
        /// that is not ready stays queued, so a newer state for the pair still
        /// replaces it (`SkipSuperseded`).
        fn pop_ready(
            &mut self,
            lane: QueuedPayloadClass,
            now: Instant,
            spacing: &BroadcastSpacing,
            budget: &BroadcastBudget,
        ) -> PopReady {
            let order = match lane {
                QueuedPayloadClass::Small => &self.small_order,
                QueuedPayloadClass::Large => &self.large_order,
            };
            let (budget_now, budget_rate, budget_burst) = budget.snapshot();
            let mut blocked = false;
            let mut wake_in: Option<std::time::Duration> = None;
            let mut ready: Option<u64> = None;
            let mut newly_paced = Vec::new();
            let mut in_debt = false;
            // Maps a budget-blocked contract to the minimum `state_size` known
            // to be blocked during this scan, so entries of that contract at
            // least that size are skipped without re-hitting DashMap. A
            // deferred large leg blocks only legs above `SMALL_LEG_BYTES`
            // (smaller ones may take the #6841 fast path).
            let mut skipped_contracts: Option<HashMap<ContractInstanceId, usize>> = None;
            for (seq, key) in order {
                if self.active.contains_key(key) {
                    // Woken when that send finishes; see `ActiveSendGuard`.
                    blocked = true;
                    continue;
                }
                let estimated_bytes = self.entries.get(key).map_or(0, |e| e.state_size);
                if skipped_contracts
                    .as_ref()
                    .and_then(|map| map.get(key.0.id()))
                    .is_some_and(|&min_blocked| estimated_bytes >= min_blocked)
                {
                    blocked = true;
                    continue;
                }
                let peer = PeerKey::from(key.1.pub_key().clone());
                if let Some(wait) = spacing.remaining(key.0.id(), &peer) {
                    blocked = true;
                    wake_in = Some(wake_in.map_or(wait, |w| w.min(wait)));
                    continue;
                }
                match budget.check_ready_at(
                    key.0.id(),
                    estimated_bytes,
                    budget_now,
                    budget_rate,
                    budget_burst,
                ) {
                    BudgetCheck::Ready => {
                        ready = Some(*seq);
                        break;
                    }
                    BudgetCheck::Deferred {
                        wake_in: wait,
                        newly_paced: first_in_episode,
                    } => {
                        blocked = true;
                        in_debt = true;
                        wake_in = Some(wake_in.map_or(wait, |w| w.min(wait)));
                        if first_in_episode {
                            newly_paced.push(*key.0.id());
                        }
                        // A deferred large leg still leaves the small-leg fast
                        // path (#6841) open for this contract's smaller legs; a
                        // deferred small leg blocks every leg at least its size.
                        let min_blocked = if estimated_bytes > SMALL_LEG_BYTES {
                            SMALL_LEG_BYTES + 1
                        } else {
                            estimated_bytes
                        };
                        let entry_min = skipped_contracts
                            .get_or_insert_with(HashMap::new)
                            .entry(*key.0.id())
                            .or_insert(min_blocked);
                        *entry_min = (*entry_min).min(min_blocked);
                        continue;
                    }
                    BudgetCheck::InFlightSerialized => {
                        // Woken when the probing leg's BudgetClaim commits or drops.
                        blocked = true;
                        if estimated_bytes <= SMALL_LEG_BYTES {
                            // Possibly a small leg serialized behind a #6841
                            // fast-path leg: do not let it hide the contract's
                            // larger legs, which must still be checked (and
                            // get their own debt wake timer) in this scan.
                            continue;
                        }
                        let entry_min = skipped_contracts
                            .get_or_insert_with(HashMap::new)
                            .entry(*key.0.id())
                            .or_insert(estimated_bytes);
                        *entry_min = (*entry_min).min(estimated_bytes);
                        continue;
                    }
                }
            }
            let Some(seq) = ready else {
                return if blocked {
                    PopReady::Blocked {
                        wake_in,
                        newly_paced,
                        in_debt,
                    }
                } else {
                    PopReady::Empty
                };
            };
            PopReady::Ready {
                entry: Box::new(self.take(lane, seq, now)),
                newly_paced,
            }
        }

        /// Remove the entry queued in `lane` under `seq`, which the caller
        /// just read from that lane's order map.
        fn take(&mut self, lane: QueuedPayloadClass, seq: u64, now: Instant) -> BroadcastEntry {
            let key = self
                .order_mut(lane)
                .remove(&seq)
                .expect("seq was read from this order map under the same lock");
            let entry = self
                .entries
                .remove(&key)
                .expect("order maps and entries are mutated together");
            debug_assert_eq!(entry.lane, lane, "entry popped from the wrong lane");
            if matches!(lane, QueuedPayloadClass::Small) {
                self.set_small_queued(self.small_queued.saturating_sub(1), now);
            }
            entry
        }

        /// Pop an entry of `lane` whose contract is in debt, to be sent on the
        /// node's idle share (#6854). Called after [`Self::pop_ready`] found
        /// nothing in `lane`.
        ///
        /// Yields to any entry of EITHER lane that may be sent within its own
        /// contract's budget. Otherwise the turn goes to the contract that
        /// has used the fewest bytes of the idle share
        /// ([`IdleCandidacy::InDebt`]), oldest entry first, over both lanes:
        /// if that entry is in the other lane, that lane's drain takes it at
        /// its next poll. `has_permit` says whether a lane could start a
        /// send now; a lane that could not does not hold the turn, so the
        /// drain does not wait for a permit with an idle entry in hand (unless
        /// a parked send takes the last one just then).
        fn pop_idle(
            &mut self,
            lane: QueuedPayloadClass,
            now: Instant,
            spacing: &BroadcastSpacing,
            budget: &BroadcastBudget,
            has_permit: impl Fn(QueuedPayloadClass) -> bool,
        ) -> PopIdle {
            if let IdleCheck::NotYet { wake_in } = budget.idle_check() {
                return PopIdle::NotNow { wake_in };
            }
            let (budget_now, budget_rate, budget_burst) = budget.snapshot();
            let mut next: Option<(u64, u64, QueuedPayloadClass)> = None;
            for (entry_lane, order) in [
                (QueuedPayloadClass::Small, &self.small_order),
                (QueuedPayloadClass::Large, &self.large_order),
            ] {
                let may_start = has_permit(entry_lane);
                for (seq, key) in order {
                    if self.active.contains_key(key)
                        || spacing
                            .remaining(key.0.id(), &PeerKey::from(key.1.pub_key().clone()))
                            .is_some()
                    {
                        continue;
                    }
                    let estimated_bytes = self.entries.get(key).map_or(0, |e| e.state_size);
                    match budget.idle_candidacy(
                        key.0.id(),
                        estimated_bytes,
                        budget_now,
                        budget_rate,
                        budget_burst,
                    ) {
                        IdleCandidacy::WithinBudget => return PopIdle::NotNow { wake_in: None },
                        IdleCandidacy::InDebt { idle_start } => {
                            if may_start
                                && next.is_none_or(|(start, oldest, _)| {
                                    (idle_start, *seq) < (start, oldest)
                                })
                            {
                                next = Some((idle_start, *seq, entry_lane));
                            }
                        }
                        IdleCandidacy::Serialized => {}
                    }
                }
            }
            match next {
                Some((_, seq, entry_lane)) if entry_lane == lane => {
                    PopIdle::Ready(Box::new(self.take(lane, seq, now)))
                }
                _ => PopIdle::NotNow { wake_in: None },
            }
        }

        /// Re-insert an entry whose post-permit `try_acquire` found that its
        /// contract entered debt or serialized while waiting for the lane
        /// permit. Drops the entry if a newer state for `(key, target)` was
        /// already enqueued (free coalescing) or if the queue is already at
        /// capacity.
        fn reinsert_unsent(
            &mut self,
            entry: BroadcastEntry,
            max_depth: usize,
            now: Instant,
        ) -> ReinsertOutcome {
            let key = (entry.key, entry.target.clone());
            if self.entries.contains_key(&key) {
                return ReinsertOutcome::Superseded;
            }
            if self.entries.len() >= max_depth {
                return ReinsertOutcome::Evicted;
            }
            let lane = entry.lane;
            self.push_new(key, entry);
            if matches!(lane, QueuedPayloadClass::Small) {
                self.set_small_queued(self.small_queued + 1, now);
            }
            ReinsertOutcome::Reinserted
        }

        /// Drop the globally oldest entry across both lanes (capacity eviction).
        ///
        /// Eviction priority:
        /// 1. Oldest entry held back by its contract's #5057 byte budget (not
        ///    in flight), so a runaway contract's deferred backlog is shed
        ///    before crowding out healthy contracts. Small entries that may go
        ///    despite the debt (#6841) are not held back, up to what the
        ///    contract's small allowance covers in total.
        /// 2. Oldest unheld entry (neither in flight nor held by #5842
        ///    spacing), so 150ms spacing does not turn a receiver-side drop
        ///    into a sender-side one.
        /// 3. Globally oldest entry across both lanes (fallback when every
        ///    queued entry is held).
        fn evict_oldest(
            &mut self,
            now: Instant,
            spacing: &BroadcastSpacing,
            budget: &BroadcastBudget,
        ) -> Option<BroadcastEntry> {
            let (budget_now, budget_rate, budget_burst) = budget.snapshot();
            let mut budget_paced: Option<(u64, QueuedPayloadClass)> = None;
            // Bytes of each contract's small legs seen so far. Without this, a
            // contract with allowance for one leg would protect its whole
            // fan-out. Legs this small always queue in the Small lane, so the
            // scan meets them oldest first.
            let mut small_bytes_ahead: HashMap<ContractInstanceId, usize> = HashMap::new();
            for (lane, order) in [
                (QueuedPayloadClass::Small, &self.small_order),
                (QueuedPayloadClass::Large, &self.large_order),
            ] {
                let first_paced = order.iter().find(|(_, key)| {
                    if self.active.contains_key(key) {
                        return false;
                    }
                    let estimated_bytes = self.entries.get(key).map_or(0, |e| e.state_size);
                    let ahead = small_bytes_ahead.entry(*key.0.id()).or_default();
                    let deferred = budget.is_deferred_at(
                        key.0.id(),
                        estimated_bytes,
                        *ahead,
                        budget_now,
                        budget_rate,
                        budget_burst,
                    );
                    if estimated_bytes <= SMALL_LEG_BYTES {
                        *ahead += estimated_bytes;
                    }
                    deferred
                });
                if let Some((seq, _)) = first_paced
                    && budget_paced.is_none_or(|(best, _)| *seq < best)
                {
                    budget_paced = Some((*seq, lane));
                }
            }
            let chosen = budget_paced.or_else(|| {
                let mut unheld: Option<(u64, QueuedPayloadClass)> = None;
                for (lane, order) in [
                    (QueuedPayloadClass::Small, &self.small_order),
                    (QueuedPayloadClass::Large, &self.large_order),
                ] {
                    let first_unheld = order.iter().find(|(_, key)| {
                        !self.active.contains_key(key)
                            && spacing
                                .remaining(key.0.id(), &PeerKey::from(key.1.pub_key().clone()))
                                .is_none()
                    });
                    if let Some((seq, _)) = first_unheld
                        && unheld.is_none_or(|(best, _)| *seq < best)
                    {
                        unheld = Some((*seq, lane));
                    }
                }
                unheld
            });
            if let Some((seq, lane)) = chosen {
                let key = self
                    .order_mut(lane)
                    .remove(&seq)
                    .expect("seq was read from this order map under the same lock");
                let entry = self
                    .entries
                    .remove(&key)
                    .expect("order maps and entries are mutated together");
                if matches!(lane, QueuedPayloadClass::Small) {
                    self.set_small_queued(self.small_queued.saturating_sub(1), now);
                }
                return Some(entry);
            }
            let oldest_small = self.small_order.keys().next().copied();
            let oldest_large = self.large_order.keys().next().copied();
            let lane = match (oldest_small, oldest_large) {
                (Some(small), Some(large)) if large < small => QueuedPayloadClass::Large,
                (Some(_), _) => QueuedPayloadClass::Small,
                (None, Some(_)) => QueuedPayloadClass::Large,
                (None, None) => return None,
            };
            self.pop_lane(lane, now)
        }

        /// Insert a brand-new entry at the tail of its lane.
        fn push_new(&mut self, key: DedupeKey, entry: BroadcastEntry) {
            self.order_mut(entry.lane).insert(entry.seq, key.clone());
            self.entries.insert(key, entry);
        }

        /// Move an already-queued entry to a different lane, keeping its
        /// original sequence (and therefore its FIFO position).
        fn relane(&mut self, key: &DedupeKey, from: QueuedPayloadClass, to: QueuedPayloadClass) {
            let Some(seq) = self.entries.get(key).map(|entry| entry.seq) else {
                return;
            };
            self.order_mut(from).remove(&seq);
            self.order_mut(to).insert(seq, key.clone());
        }

        fn set_small_queued(&mut self, next: usize, now: Instant) {
            self.small_queued = next;
            if self
                .hol_block
                .as_ref()
                .is_some_and(HolBlockHandle::is_finished)
            {
                self.hol_block = None;
            }
            if let Some(block) = &self.hol_block {
                block.set_small_queued(next, now);
            }
        }

        fn start_hol(&mut self, now: Instant) -> HolBlockHandle {
            let block = HolBlockHandle(Arc::new(HolBlockState {
                finished: AtomicBool::new(false),
                observation: std::sync::Mutex::new(HolBlockObservation {
                    started: now,
                    last_updated: now,
                    small_queued: self.small_queued,
                    small_entry_millis: 0,
                    observed_small: self.small_queued > 0,
                }),
            }));
            self.hol_block = Some(block.clone());
            block
        }

        fn track_active(&mut self, key: DedupeKey) -> bool {
            if let Some(count) = self.active.get_mut(&key) {
                *count = count.saturating_add(1);
                return true;
            }
            if self.active.len() >= DEFAULT_MAX_QUEUE_DEPTH {
                return false;
            }
            self.active.insert(key, 1);
            true
        }

        fn untrack_active(&mut self, key: &DedupeKey) {
            if let Some(count) = self.active.get_mut(key) {
                if *count > 1 {
                    *count -= 1;
                } else {
                    self.active.remove(key);
                }
            }
        }
    }

    enum ReinsertOutcome {
        Reinserted,
        Superseded,
        Evicted,
    }

    struct ActiveSendGuard {
        queue: Arc<Mutex<QueueState>>,
        key: DedupeKey,
        tracked: bool,
        /// Stamped and woken when the send ends, however it ends (#5842): the
        /// pair's next send must wait out the spacing from HERE, and a lane
        /// holding that next send has nothing else to wake it.
        group: LaneGroup,
        spaced: bool,
    }

    impl ActiveSendGuard {
        /// Start the pair's spacing interval. Must run BEFORE the pair leaves
        /// `active`: `pop_ready` treats a pair that is neither in flight nor
        /// stamped as sendable, so a lane that takes the queue lock between an
        /// untrack and a later stamp would send the next state back to back,
        /// which is the #5842 loss this exists to prevent.
        ///
        /// Stamped even when the send turned out to be a converged-peer skip:
        /// the queue cannot see that from here, and the cost is that the pair's
        /// next real send waits at most one spacing interval.
        fn stamp(&mut self) {
            if self.spaced {
                return;
            }
            self.spaced = true;
            let peer = PeerKey::from(self.key.1.pub_key().clone());
            self.group.spacing.record_sent(self.key.0.id(), &peer);
        }

        /// Wake both lanes. Must run AFTER the pair leaves `active`, or a woken
        /// lane still sees it in flight and parks with nothing left to wake it.
        fn wake(group: &LaneGroup) {
            group.small_notify.notify_one();
            group.large_notify.notify_one();
        }

        /// Normal completion path: update the refcount directly and disarm the
        /// cancellation fallback. The caller releases its semaphore permit
        /// first, so diagnostic cleanup never holds scheduler capacity idle.
        async fn finish(mut self) {
            self.stamp();
            if self.tracked {
                self.queue.lock().await.untrack_active(&self.key);
                self.tracked = false;
            }
            Self::wake(&self.group);
        }

        /// Re-queue an entry that was deferred by `#5057` after its lane
        /// permit was acquired. Untracks `active` and reinserts atomically
        /// without stamping `#5842` spacing since nothing was sent, then wakes
        /// the sibling lane so a newer update queued in the sibling lane while
        /// this pair was in `active` cannot stay stranded.
        async fn cancel_unsent_and_reinsert(
            mut self,
            entry: BroadcastEntry,
            max_depth: usize,
        ) -> ReinsertOutcome {
            let entry_lane = entry.lane;
            // Disarm `Drop` before awaiting the lock: even if cancelled, we
            // must not stamp `#5842` spacing for a send that never happened.
            self.spaced = true;
            let outcome = {
                let mut q = self.queue.lock().await;
                let now = Instant::now();
                if self.tracked {
                    q.untrack_active(&self.key);
                    self.tracked = false;
                }
                let outcome = q.reinsert_unsent(entry, max_depth, now);
                crate::transport::shadow_demand::record_broadcast_queue_depth(q.len());
                outcome
            };
            // Wake the sibling lane after dropping the queue lock: if a newer
            // entry for the same `(contract, peer)` arrived in the sibling lane
            // while this entry was in `active`, the sibling lane parked on
            // `active.contains_key` with `wake_in: None` and needs this notify.
            match entry_lane {
                QueuedPayloadClass::Small => self.group.large_notify.notify_one(),
                QueuedPayloadClass::Large => self.group.small_notify.notify_one(),
            }
            outcome
        }
    }

    impl Drop for ActiveSendGuard {
        fn drop(&mut self) {
            if self.spaced && !self.tracked {
                // `finish` already ran.
                return;
            }
            self.stamp();
            if !self.tracked {
                Self::wake(&self.group);
                return;
            }
            let untracked_now = match self.queue.try_lock() {
                Ok(mut queue) => {
                    queue.untrack_active(&self.key);
                    true
                }
                Err(_) => false,
            };
            if untracked_now {
                self.tracked = false;
                Self::wake(&self.group);
                return;
            }
            let queue = self.queue.clone();
            let key = self.key.clone();
            let group = self.group.clone();
            // With no runtime (process teardown) the pair stays in `active`.
            // Since #5842 that blocks the pair rather than only skewing a
            // metric, which is harmless only because nothing drains after
            // teardown.
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                runtime.spawn(async move {
                    queue.lock().await.untrack_active(&key);
                    Self::wake(&group);
                });
            }
        }
    }

    /// What [`BroadcastQueue::enqueue_in_lane`] did beside queuing the
    /// entry, for [`BroadcastQueue::enqueue`] to count (#6143).
    #[derive(Debug, Default)]
    struct EnqueueOutcome {
        /// The entry replaced a queued one for the same (contract, peer)
        /// pair.
        superseded: bool,
        /// The contracts of the entries evicted at capacity to make room,
        /// one per evicted leg.
        evicted: Vec<ContractKey>,
    }

    /// Global broadcast queue that serializes outbound broadcast streams
    /// with bounded concurrency and deduplication.
    ///
    /// Uses dual concurrency pools: sends whose wire payload is predicted small
    /// (< 64KB) get high concurrency (12 slots) for fast fan-out of
    /// deltas/chat messages, while predicted-large sends (>= 64KB, i.e. full
    /// state) get low concurrency (2 slots) to avoid saturating the uplink.
    /// Each pool has its OWN FIFO and its OWN drain worker, so a QUEUED send
    /// waiting for large-lane capacity never delays a small one. (A dispatched
    /// send correcting a mispredicted lane does hold a small-lane permit while
    /// it waits — bounded by [`UPGRADE_SLOT_HOLD_WINDOW`] only while the
    /// parking area has room; see `SendLanePermit`.)
    #[derive(Clone)]
    pub(crate) struct BroadcastQueue {
        queue: Arc<Mutex<QueueState>>,
        /// One wakeup per lane: with a single `Notify`, `notify_one` would wake
        /// an arbitrary lane worker, so an enqueue could wake the idle lane and
        /// leave its own entry unscheduled until the next enqueue.
        small_notify: Arc<Notify>,
        large_notify: Arc<Notify>,
        small_payload_concurrency: usize,
        large_payload_concurrency: usize,
        max_queue_depth: usize,
        /// Per-`(contract, peer)` send spacing (#5842). The node's instance
        /// (`OpManager::broadcast_spacing`) in production; see `with_spacing_and_budget`.
        spacing: Arc<BroadcastSpacing>,
        /// Per-contract outbound broadcast byte budget (#5057). The node's
        /// instance (`OpManager::broadcast_budget`) in production.
        budget: Arc<BroadcastBudget>,
    }

    impl BroadcastQueue {
        /// A queue with its own spacing and budget state, for tests. A node
        /// must use [`Self::with_spacing_and_budget`] so the queue and the
        /// rest of the node share one record.
        #[cfg(test)]
        pub(crate) fn new() -> Self {
            let clock: crate::util::time_source::DynTimeSource =
                Arc::new(crate::util::time_source::InstantTimeSrc::new());
            Self::with_spacing_and_budget(
                Arc::new(BroadcastSpacing::new(Arc::clone(&clock))),
                Arc::new(BroadcastBudget::new(clock)),
            )
        }

        /// Configure the maximum number of entries held in the queue before
        /// oldest entries are evicted. Production nodes derive this from
        /// `max_connections` via [`max_queue_depth_for_connections`].
        pub(crate) fn with_max_queue_depth(self, depth: usize) -> Self {
            Self {
                max_queue_depth: depth,
                ..self
            }
        }

        #[cfg(test)]
        pub(crate) fn max_queue_depth(&self) -> usize {
            self.max_queue_depth
        }

        /// Whether a leg for (`key`, `peer`) is queued, waiting for a permit or
        /// sending (#6143 verify-soon: such a pair is not lost, its leg is
        /// waiting). A contended queue lock answers `true`, the conservative
        /// side: the caller then does not force a resend.
        pub(crate) fn has_pending_for(
            &self,
            key: &ContractKey,
            peer: &crate::ring::PeerKey,
        ) -> bool {
            let Ok(state) = self.queue.try_lock() else {
                return true;
            };
            state
                .entries
                .keys()
                .chain(state.active.keys())
                .any(|(k, p)| k == key && p.pub_key() == &peer.0)
        }

        pub(crate) fn with_spacing_and_budget(
            spacing: Arc<BroadcastSpacing>,
            budget: Arc<BroadcastBudget>,
        ) -> Self {
            Self {
                queue: Arc::new(Mutex::new(QueueState::new())),
                small_notify: Arc::new(Notify::new()),
                large_notify: Arc::new(Notify::new()),
                small_payload_concurrency: DEFAULT_SMALL_PAYLOAD_CONCURRENCY,
                large_payload_concurrency: DEFAULT_LARGE_PAYLOAD_CONCURRENCY,
                max_queue_depth: DEFAULT_MAX_QUEUE_DEPTH,
                spacing,
                budget,
            }
        }

        fn notify_for(&self, lane: QueuedPayloadClass) -> &Arc<Notify> {
            match lane {
                QueuedPayloadClass::Small => &self.small_notify,
                QueuedPayloadClass::Large => &self.large_notify,
            }
        }

        /// Enqueue a broadcast for a single (contract, peer) pair.
        ///
        /// If an entry for the same contract+peer already exists, it is replaced
        /// with the newer state (the older state is stale and would be superseded
        /// anyway). If the queue is at capacity, the oldest entry is evicted.
        ///
        /// `op_manager` is read (in-memory only) to predict whether this send
        /// will carry a delta, which is what picks the lane — see
        /// [`classify_payload_lane`].
        pub(crate) async fn enqueue(
            &self,
            op_manager: &Arc<OpManager>,
            key: ContractKey,
            target: PeerKeyLocation,
            new_state: WrappedState,
            fanout: FanoutTargets,
        ) {
            let lane = lane_for(
                &op_manager.interest_manager,
                &op_manager.ring.delta_incompat,
                &key,
                &target,
                new_state.size(),
            );
            use crate::operations::update::propagation_stats::{
                PropagationEvent, record_propagation_event,
            };
            let outcome = self
                .enqueue_in_lane(lane, key, target, new_state, fanout)
                .await;
            if outcome.superseded {
                // #6143: the replaced leg ends here without a send of its own.
                // Its update rides on this newer leg, whose outcome decides
                // whether anything was sent. Each fan-out or heal registered
                // its own target, so without this the legs never add up.
                record_propagation_event(op_manager, key.id(), PropagationEvent::SkipSuperseded);
            }
            // #6143: a leg dropped to make room ends without a send, possibly
            // for another contract.
            for evicted in &outcome.evicted {
                record_propagation_event(op_manager, evicted.id(), PropagationEvent::SkipEvicted);
            }
        }

        /// The lane-agnostic half of [`Self::enqueue`], split out so tests can
        /// drive the real queue without standing up an `OpManager`.
        ///
        /// Returns whether the entry replaced a queued one for the same
        /// (contract, peer) pair, and the contracts of the entries evicted to
        /// make room for it, which [`Self::enqueue`] counts.
        async fn enqueue_in_lane(
            &self,
            lane: QueuedPayloadClass,
            key: ContractKey,
            target: PeerKeyLocation,
            new_state: WrappedState,
            fanout: FanoutTargets,
        ) -> EnqueueOutcome {
            let mut outcome = EnqueueOutcome::default();
            let dedup_key = (key, target.clone());
            let state_size = new_state.size();
            let mut queue = self.queue.lock().await;

            if queue.active.contains_key(&dedup_key) {
                crate::node::BROADCAST_QUEUE_EFFICIENCY_METRICS.record_enqueue_while_active();
            }

            // Replace-on-dedup: if same contract+peer exists, update state in-place
            let previous_lane = queue.entries.get(&dedup_key).map(|existing| existing.lane);
            if let Some(previous_lane) = previous_lane {
                if let Some(existing) = queue.entries.get_mut(&dedup_key) {
                    existing.new_state = new_state;
                    // Re-derive BOTH size-dependent fields from the replacement
                    // state. Leaving them at the superseded state's values made
                    // the lane (and the `scheduled_*_state_bytes` attribution)
                    // go stale the moment a state crossed the threshold.
                    existing.state_size = state_size;
                    existing.lane = lane;
                    // #5147: the target list belongs to the state it was
                    // computed for. A replacement is a DIFFERENT fan-out with a
                    // different (possibly smaller) target set, so keeping the
                    // superseded list would tell the recipient we delivered to
                    // peers this broadcast never touched — over-suppression, the
                    // one direction this design refuses. Refresh it in lockstep
                    // with `new_state`.
                    existing.fanout = fanout;
                }
                if previous_lane != lane {
                    let small_queued = match lane {
                        QueuedPayloadClass::Small => queue.small_queued.saturating_add(1),
                        QueuedPayloadClass::Large => queue.small_queued.saturating_sub(1),
                    };
                    queue.set_small_queued(small_queued, Instant::now());
                    queue.relane(&dedup_key, previous_lane, lane);
                }
                crate::node::BROADCAST_QUEUE_EFFICIENCY_METRICS.record_dedup_replacement();
                tracing::trace!(
                    contract = %dedup_key.0,
                    peer = ?target.socket_addr(),
                    "Broadcast queue: replaced stale entry with newer state"
                );
            } else {
                // Evict oldest if at capacity
                while queue.len() >= self.max_queue_depth {
                    if let Some(entry) =
                        queue.evict_oldest(Instant::now(), &self.spacing, &self.budget)
                    {
                        crate::node::BROADCAST_QUEUE_EFFICIENCY_METRICS.record_capacity_eviction();
                        outcome.evicted.push(entry.key);
                        tracing::warn!(
                            contract = %entry.key,
                            peer = ?entry.target.socket_addr(),
                            queue_depth = self.max_queue_depth,
                            "Broadcast queue full, evicted oldest entry"
                        );
                    } else {
                        break;
                    }
                }
                if matches!(lane, QueuedPayloadClass::Small) {
                    let next = queue.small_queued.saturating_add(1);
                    queue.set_small_queued(next, Instant::now());
                }
                let seq = queue.next_seq;
                queue.next_seq += 1;
                queue.push_new(
                    dedup_key.clone(),
                    BroadcastEntry {
                        key,
                        target,
                        new_state,
                        fanout,
                        state_size,
                        lane,
                        seq,
                    },
                );
            }

            // Phase 1.6 shadow telemetry (#4074): publish the post-mutation
            // depth while still under the lock so the depth gauge is exact;
            // the shadow demand aggregator reads it lock-free. Observation
            // only — see transport/shadow_demand.rs.
            crate::transport::shadow_demand::record_broadcast_queue_depth(queue.len());

            drop(queue);
            self.notify_for(lane).notify_one();
            outcome.superseded = previous_lane.is_some();
            outcome
        }

        /// Start the background workers that drain the queue with bounded
        /// concurrency — ONE PER LANE.
        ///
        /// Two workers is the structural half of the #4961 fix. A single worker
        /// awaited its entry's semaphore inline, before `tokio::spawn`, so
        /// while it waited for one of the 2 large-lane permits it could not
        /// `pop` anything at all — including small entries whose 12 permits
        /// were entirely free. Splitting the drain per lane makes QUEUED-entry
        /// head-of-line blocking impossible by construction rather than by
        /// scheduling luck; moving the acquire INSIDE the spawn would have
        /// fixed the stall too, but at the cost of unbounded spawned tasks and
        /// of the replace-on-dedup that keeps a hot contract from queueing a
        /// send per update.
        ///
        /// The workers run forever; they are spawned as background tasks. The
        /// handles are not registered with a monitor (pre-existing), and there
        /// are two of them now, so if one ever stopped the other would keep
        /// draining and only that lane would silently go quiet. Two ways it
        /// could: a closed semaphore (only `LaneGroup::shutdown` closes them),
        /// or a panic on `pop_lane`'s `.expect` if the order maps ever drifted
        /// from `entries`. Both are covered — `LaneDrainGuard` stops the
        /// sibling on any exit, panic included — so one lane cannot outlive the
        /// other and quietly carry half the traffic.
        pub(crate) fn start_worker(
            &self,
            bridge: P2pBridge,
            op_manager: Arc<OpManager>,
        ) -> [tokio::task::JoinHandle<()>; 2] {
            let small_semaphore = Arc::new(Semaphore::new(self.small_payload_concurrency));
            let large_semaphore = Arc::new(Semaphore::new(self.large_payload_concurrency));
            let upgrade_slots = Arc::new(Semaphore::new(super::MAX_PARKED_LANE_UPGRADES));
            let group = LaneGroup {
                small_pool: small_semaphore.clone(),
                large_pool: large_semaphore.clone(),
                upgrade_slots,
                small_notify: self.small_notify.clone(),
                large_notify: self.large_notify.clone(),
                spacing: self.spacing.clone(),
                budget: self.budget.clone(),
                propagation_sink: Some(PropagationSink::of(&op_manager)),
                max_queue_depth: self.max_queue_depth,
            };

            let spawn_lane = |lane| {
                let queue = self.queue.clone();
                let group = group.clone();
                let bridge = bridge.clone();
                let op_manager = op_manager.clone();
                tokio::spawn(drain_lane(
                    lane,
                    queue,
                    group,
                    move |entry: BroadcastEntry, scheduling: QueueScheduling| {
                        let bridge = bridge.clone();
                        let op_manager = op_manager.clone();
                        async move {
                            broadcast_to_single_peer(
                                &bridge,
                                &op_manager,
                                entry.key,
                                entry.new_state,
                                entry.target,
                                Some(scheduling),
                                entry.fanout,
                            )
                            .await;
                        }
                    },
                ))
            };

            [
                spawn_lane(QueuedPayloadClass::Small),
                spawn_lane(QueuedPayloadClass::Large),
            ]
        }
    }

    /// The pools and wakeups both lane drains share.
    ///
    /// Exists so that either drain exiting can stop the other. Before #4961 a
    /// single worker drained everything, so its exit stopped ALL broadcast
    /// draining — bad, but total and therefore noticeable. Splitting the drain
    /// in two must not convert that into half the broadcast traffic
    /// disappearing while the node otherwise looks healthy, which is strictly
    /// harder to notice than the failure it replaced. These handles are
    /// fire-and-forget (`p2p_protoc` discards them and holds no
    /// `BackgroundTaskMonitor` to register them with), so the drains have to
    /// enforce that themselves.
    #[derive(Clone)]
    struct LaneGroup {
        small_pool: Arc<Semaphore>,
        large_pool: Arc<Semaphore>,
        upgrade_slots: Arc<Semaphore>,
        small_notify: Arc<Notify>,
        large_notify: Arc<Notify>,
        /// Per-`(contract, peer)` send spacing (#5842), shared with the
        /// simulation fan-out through `OpManager::broadcast_spacing`.
        spacing: Arc<BroadcastSpacing>,
        /// Per-contract outbound broadcast byte budget (#5057).
        budget: Arc<BroadcastBudget>,
        /// Per-contract and node-wide propagation telemetry sink (`Some` in production).
        propagation_sink: Option<PropagationSink>,
        /// Queue capacity bound used when re-inserting post-permit deferred entries.
        max_queue_depth: usize,
    }

    impl LaneGroup {
        fn pool(&self, lane: QueuedPayloadClass) -> &Arc<Semaphore> {
            match lane {
                QueuedPayloadClass::Small => &self.small_pool,
                QueuedPayloadClass::Large => &self.large_pool,
            }
        }

        fn notify(&self, lane: QueuedPayloadClass) -> &Arc<Notify> {
            match lane {
                QueuedPayloadClass::Small => &self.small_notify,
                QueuedPayloadClass::Large => &self.large_notify,
            }
        }

        /// Stop BOTH drains. Closing every pool makes the sibling's next
        /// `acquire_owned` fail, and the notify wakes it if it is parked idle
        /// with an empty lane; it also re-checks closure after waking, so an
        /// idle sibling exits promptly rather than at its next entry.
        fn shutdown(&self) {
            self.small_pool.close();
            self.large_pool.close();
            self.upgrade_slots.close();
            self.small_notify.notify_one();
            self.large_notify.notify_one();
        }
    }

    /// Runs [`LaneGroup::shutdown`] when a drain stops for ANY reason.
    ///
    /// The two explicit `shutdown()` calls cover the semaphore-closed returns,
    /// but those are unreachable in production (nothing closes a pool except
    /// this mechanism). The exit that CAN happen is a panic — `pop_lane`'s
    /// `.expect`, or anything else unwinding — and a panic skips both of them,
    /// leaving the sibling draining and restoring exactly the half-silent
    /// asymmetry this exists to prevent. `p2p_protoc` discards the handles and
    /// holds no `BackgroundTaskMonitor`, so nothing else would notice either.
    /// A `Drop` guard covers panic, abort and normal return alike.
    struct LaneDrainGuard(LaneGroup);

    impl Drop for LaneDrainGuard {
        fn drop(&mut self) {
            self.0.shutdown();
        }
    }

    /// Drain loop for ONE lane: pop that lane's FIFO, take one of that lane's
    /// permits, and hand the entry to `dispatch` on a spawned task.
    ///
    /// `dispatch` is a parameter (rather than a direct
    /// `broadcast_to_single_peer` call) so the scheduling regression tests can
    /// drive this exact loop — the production ordering of pop / permit / spawn
    /// is what they are testing — without an `OpManager` or a live bridge.
    ///
    /// Cancellation safety: the only `.await`s are the queue mutex, the
    /// semaphore acquire, and the idle wait. The permit is moved into the
    /// spawned task before this loop yields again, and `ActiveSendGuard`
    /// releases the dedup refcount on drop, so aborting the worker cannot leak
    /// either.
    async fn drain_lane<D, F>(
        lane: QueuedPayloadClass,
        queue: Arc<Mutex<QueueState>>,
        group: LaneGroup,
        dispatch: D,
    ) where
        D: Fn(BroadcastEntry, QueueScheduling) -> F,
        F: Future<Output = ()> + Send + 'static,
    {
        // Stops the sibling however this drain ends — including a panic, which
        // skips the explicit `shutdown()` calls below.
        let _stop_sibling_on_exit = LaneDrainGuard(group.clone());
        let notify = group.notify(lane).clone();
        let semaphore = group.pool(lane).clone();
        let small_pool = group.small_pool.clone();
        let large_pool = group.large_pool.clone();
        let upgrade_slots = group.upgrade_slots.clone();
        let lane_is_large = matches!(lane, QueuedPayloadClass::Large);
        loop {
            // Register the notified future BEFORE checking the queue to avoid
            // a race where enqueue() calls notify_one() between our "queue empty"
            // check and the notified().await call.
            let notified = notify.notified();

            // Drain all available entries
            let mut drained_any = false;
            // Set when the lane still holds entries that may not be sent yet:
            // how long until the nearest one may (#5842).
            let mut wake_in: Option<std::time::Duration> = None;
            loop {
                // The entry is to go on the node's idle share (#6854).
                let mut on_idle_share = false;
                let (popped, active_tracked, newly_paced) = {
                    let mut q = queue.lock().await;
                    let (popped, newly_paced) =
                        match q.pop_ready(lane, Instant::now(), &group.spacing, &group.budget) {
                            PopReady::Ready { entry, newly_paced } => (Some(*entry), newly_paced),
                            PopReady::Blocked {
                                wake_in: next,
                                newly_paced,
                                in_debt,
                            } => {
                                wake_in = next;
                                let idle = if in_debt {
                                    q.pop_idle(
                                        lane,
                                        Instant::now(),
                                        &group.spacing,
                                        &group.budget,
                                        |lane| group.pool(lane).available_permits() > 0,
                                    )
                                } else {
                                    PopIdle::NotNow { wake_in: None }
                                };
                                let entry = match idle {
                                    PopIdle::Ready(entry) => {
                                        on_idle_share = true;
                                        Some(*entry)
                                    }
                                    PopIdle::NotNow { wake_in: idle_wait } => {
                                        wake_in = wake_in.into_iter().chain(idle_wait).min();
                                        None
                                    }
                                };
                                (entry, newly_paced)
                            }
                            PopReady::Empty => {
                                wake_in = None;
                                (None, Vec::new())
                            }
                        };
                    let active_tracked = popped.as_ref().is_none_or(|entry| {
                        let tracked = q.track_active((entry.key, entry.target.clone()));
                        if !tracked {
                            crate::node::BROADCAST_QUEUE_EFFICIENCY_METRICS
                                .record_active_tracking_overflow();
                        }
                        tracked
                    });
                    // Phase 1.6 (#4074): publish post-drain depth
                    // under the lock for the shadow demand gauge.
                    crate::transport::shadow_demand::record_broadcast_queue_depth(q.len());
                    (popped, active_tracked, newly_paced)
                };

                if let Some(sink) = &group.propagation_sink {
                    for cid in newly_paced {
                        sink.record(&cid, PropagationEvent::BudgetDeferred);
                    }
                }

                let Some(entry) = popped else {
                    break; // This lane is empty
                };

                // Acquire semaphore permit to limit concurrent streams.
                // This blocks until a slot is available — but only this lane's
                // entries wait behind it. We deliberately do NOT reserve
                // `BroadcastBudget` `in_flight` until AFTER the permit is held,
                // so a Large-lane permit wait cannot serialize Small-lane deltas
                // for the same contract (#5057).
                let blocked = lane_is_large && semaphore.available_permits() == 0;
                let hol_block = if blocked {
                    Some(queue.lock().await.start_hol(Instant::now()))
                } else {
                    None
                };
                let active_guard = ActiveSendGuard {
                    queue: queue.clone(),
                    key: (entry.key, entry.target.clone()),
                    tracked: active_tracked,
                    group: group.clone(),
                    spaced: false,
                };
                let permit = semaphore.clone().acquire_owned().await;
                let hol_metrics = hol_block.as_ref().and_then(HolBlockHandle::finish_now);
                let Ok(permit) = permit else {
                    if let Some((blocked_millis, small_entry_millis)) = hol_metrics {
                        crate::node::BROADCAST_QUEUE_EFFICIENCY_METRICS
                            .record_large_head_block(blocked_millis, small_entry_millis);
                    }
                    active_guard.finish().await;
                    tracing::error!(
                        ?lane,
                        "Broadcast queue semaphore closed unexpectedly; stopping BOTH \
                         lane drains so this cannot degrade into half the broadcast \
                         traffic silently disappearing"
                    );
                    group.shutdown();
                    return;
                };

                let (cid, bytes) = (entry.key.id(), entry.state_size);
                let (notify_small, notify_large) = (&group.small_notify, &group.large_notify);
                let decision = if on_idle_share {
                    group
                        .budget
                        .try_acquire_idle(cid, bytes, notify_small, notify_large)
                } else {
                    group
                        .budget
                        .try_acquire(cid, bytes, notify_small, notify_large)
                };
                let mut budget_claim = match decision {
                    BudgetDecision::Ready(claim) => claim,
                    BudgetDecision::Deferred { newly_paced, .. } => {
                        drop(permit);
                        let entry_cid = *entry.key.id();
                        if newly_paced && let Some(sink) = &group.propagation_sink {
                            sink.record(&entry_cid, PropagationEvent::BudgetDeferred);
                        }
                        if let Some((blocked_millis, small_entry_millis)) = hol_metrics {
                            crate::node::BROADCAST_QUEUE_EFFICIENCY_METRICS
                                .record_large_head_block(blocked_millis, small_entry_millis);
                        }
                        match active_guard
                            .cancel_unsent_and_reinsert(entry, group.max_queue_depth)
                            .await
                        {
                            ReinsertOutcome::Reinserted => {}
                            ReinsertOutcome::Superseded => {
                                crate::node::BROADCAST_QUEUE_EFFICIENCY_METRICS
                                    .record_dedup_replacement();
                                if let Some(sink) = &group.propagation_sink {
                                    sink.record(&entry_cid, PropagationEvent::SkipSuperseded);
                                }
                            }
                            ReinsertOutcome::Evicted => {
                                crate::node::BROADCAST_QUEUE_EFFICIENCY_METRICS
                                    .record_capacity_eviction();
                                if let Some(sink) = &group.propagation_sink {
                                    sink.record(&entry_cid, PropagationEvent::SkipEvicted);
                                }
                            }
                        }
                        continue;
                    }
                    BudgetDecision::InFlightSerialized => {
                        drop(permit);
                        let entry_cid = *entry.key.id();
                        if let Some((blocked_millis, small_entry_millis)) = hol_metrics {
                            crate::node::BROADCAST_QUEUE_EFFICIENCY_METRICS
                                .record_large_head_block(blocked_millis, small_entry_millis);
                        }
                        match active_guard
                            .cancel_unsent_and_reinsert(entry, group.max_queue_depth)
                            .await
                        {
                            ReinsertOutcome::Reinserted => {}
                            ReinsertOutcome::Superseded => {
                                crate::node::BROADCAST_QUEUE_EFFICIENCY_METRICS
                                    .record_dedup_replacement();
                                if let Some(sink) = &group.propagation_sink {
                                    sink.record(&entry_cid, PropagationEvent::SkipSuperseded);
                                }
                            }
                            ReinsertOutcome::Evicted => {
                                crate::node::BROADCAST_QUEUE_EFFICIENCY_METRICS
                                    .record_capacity_eviction();
                                if let Some(sink) = &group.propagation_sink {
                                    sink.record(&entry_cid, PropagationEvent::SkipEvicted);
                                }
                            }
                        }
                        continue;
                    }
                };

                drained_any = true;
                // The lane IS the concurrency pool: this worker only ever
                // drains entries classified for it, so no per-entry pool
                // selection happens here any more.
                crate::node::BROADCAST_QUEUE_EFFICIENCY_METRICS
                    .record_scheduled(lane_is_large, entry.state_size);

                let mut permit = SendLanePermit::new(
                    lane,
                    permit,
                    small_pool.clone(),
                    large_pool.clone(),
                    upgrade_slots.clone(),
                );
                permit.idle_slot = budget_claim.take_idle_slot();
                if permit.idle_slot.is_some()
                    && let Some(sink) = &group.propagation_sink
                {
                    sink.record(entry.key.id(), PropagationEvent::BudgetIdleSend);
                }
                let scheduling = QueueScheduling {
                    queued_class: lane,
                    permit,
                    budget_claim,
                };
                let send = dispatch(entry, scheduling);

                tokio::spawn(async move {
                    // The permit is owned by the `QueueScheduling` moved into
                    // the send, so scheduler capacity is released when the send
                    // returns — before diagnostic cleanup can wait on the queue
                    // lock, and on every early-return path inside the send too.
                    send.await;
                    active_guard.finish().await;
                });

                // The transfer is runnable before diagnostic counter
                // publication. `finish_now` already froze the exact
                // semaphore/HOL interval at permit acquisition.
                if let Some((blocked_millis, small_entry_millis)) = hol_metrics {
                    crate::node::BROADCAST_QUEUE_EFFICIENCY_METRICS
                        .record_large_head_block(blocked_millis, small_entry_millis);
                }
            }

            if !drained_any {
                // Nothing could be sent: wait for an enqueue, a finished send
                // (`ActiveSendGuard` wakes both lanes), or the end of the
                // nearest spacing interval. The timer is what sends a held
                // state when nothing else happens (#5842).
                match wake_in {
                    Some(wait) => {
                        tokio::select! {
                            () = notified => {}
                            () = tokio::time::sleep(wait) => {}
                        }
                    }
                    None => notified.await,
                }
                // ...which may have been the sibling drain shutting us down
                // rather than an enqueue. `LaneDrainGuard` would shut the
                // sibling down on the way out regardless; the explicit call
                // below is kept so the log names which lane stopped first.
                if semaphore.is_closed() {
                    tracing::error!(
                        ?lane,
                        "Broadcast lane drain stopping: pool closed; stopping BOTH lanes"
                    );
                    group.shutdown();
                    return;
                }
            }
            // If we drained entries, loop immediately to check for more
            // (the pre-registered notified future is dropped, which is fine)
        }
    }

    #[cfg(test)]
    mod observation_tests {
        use super::*;
        use std::time::Duration;

        fn test_spacing() -> Arc<BroadcastSpacing> {
            Arc::new(BroadcastSpacing::new(Arc::new(
                crate::util::time_source::InstantTimeSrc::new(),
            )))
        }

        fn test_budget() -> Arc<BroadcastBudget> {
            Arc::new(BroadcastBudget::new(Arc::new(
                crate::util::time_source::InstantTimeSrc::new(),
            )))
        }

        #[test]
        fn hol_integral_includes_small_entries_arriving_during_wait() {
            let start = Instant::now();
            let mut queue = QueueState::new();
            let hol = queue.start_hol(start);
            queue.set_small_queued(1, start + Duration::from_millis(10));
            queue.set_small_queued(2, start + Duration::from_millis(20));

            assert_eq!(
                hol.finish_at(start + Duration::from_millis(30)),
                Some((30, 30)),
                "integral is 0×10ms + 1×10ms + 2×10ms"
            );
            queue.set_small_queued(9, start + Duration::from_millis(40));
            assert!(hol.is_finished());
            assert!(
                queue.hol_block.is_none(),
                "first later mutation clears the handle"
            );
            assert_eq!(hol.finish_at(start + Duration::from_millis(40)), None);
        }

        /// The verify-soon pending-leg probe (#6143): a pair with a leg sending
        /// is busy, another pair is not, and a contended lock reads as busy.
        #[tokio::test]
        async fn has_pending_for_sees_sending_pairs_and_reads_contention_as_busy() {
            let queue = BroadcastQueue::new();
            let code = freenet_stdlib::prelude::ContractCode::from(vec![7]);
            let params = freenet_stdlib::prelude::Parameters::from(vec![9]);
            let key = ContractKey::from_params_and_code(&params, &code);
            let sending = PeerKeyLocation::random();
            let peer = crate::ring::PeerKey::from(sending.pub_key().clone());
            // Not `PeerKeyLocation::random()`: it reuses one key per thread.
            let other = crate::ring::PeerKey::from(
                crate::transport::TransportKeypair::new().public().clone(),
            );
            assert!(!queue.has_pending_for(&key, &peer));
            {
                let mut state = queue.queue.lock().await;
                assert!(state.track_active((key, sending)));
            }
            assert!(queue.has_pending_for(&key, &peer));
            assert!(!queue.has_pending_for(&key, &other));
            let held = queue.queue.lock().await;
            assert!(
                queue.has_pending_for(&key, &other),
                "a contended lock reads as busy"
            );
            drop(held);
        }

        #[test]
        fn active_refcount_survives_one_of_two_overlapping_completions() {
            let mut queue = QueueState::new();
            let code = freenet_stdlib::prelude::ContractCode::from(vec![7]);
            let params = freenet_stdlib::prelude::Parameters::from(vec![9]);
            let key = (
                ContractKey::from_params_and_code(&params, &code),
                PeerKeyLocation::random(),
            );
            assert!(queue.track_active(key.clone()));
            assert!(queue.track_active(key.clone()));
            queue.untrack_active(&key);
            assert_eq!(queue.active.get(&key), Some(&1));
            queue.untrack_active(&key);
            assert!(!queue.active.contains_key(&key));
        }

        #[test]
        fn worker_wires_hol_boundaries_and_direct_normal_cleanup() {
            let src = include_str!("broadcast_queue.rs");
            let start = src.find("    async fn drain_lane<D, F>(").unwrap();
            // Bound at the test module so the harness below (which also
            // acquires permits) cannot satisfy these assertions for it.
            let end = src[start..].find("mod observation_tests").unwrap() + start;
            let worker = &src[start..end];
            let hol_start = worker.find("start_hol(Instant::now())").unwrap();
            const ACQUIRE: &str = "semaphore.clone().acquire_owned().await";
            let acquire = worker.find(ACQUIRE).unwrap();
            assert!(
                hol_start < acquire,
                "HOL observation must start before waiting"
            );

            let freeze = worker.find("and_then(HolBlockHandle::finish_now)").unwrap();
            let permit_match = worker.find("let Ok(permit) = permit").unwrap();
            assert!(
                acquire < freeze && freeze < permit_match,
                "linearize the integral immediately after permit acquisition"
            );
            assert!(
                !worker[acquire + ACQUIRE.len()..freeze].contains(".await"),
                "no further await may separate permit acquisition from HOL linearization"
            );
            let success = &worker[permit_match..];
            let spawn = success.find("tokio::spawn(async move").unwrap();
            let task = &success[spawn..];
            // The permit now travels inside the `QueueScheduling` moved into
            // the send, so it is released when the send returns — which must
            // still be before the diagnostic cleanup takes the queue lock.
            assert!(
                task.find("send.await;").unwrap()
                    < task.find("active_guard.finish().await").unwrap(),
                "normal tracking cleanup must run directly after releasing capacity"
            );

            // The parking area must arrive here already shared, not be built
            // per dispatch — a per-send pool bounds nothing, and no behavioural
            // test drives two mispredicting dispatches through this loop.
            assert!(
                worker.contains("upgrade_slots.clone(),"),
                "each dispatched send must get a clone of the SHARED parking area"
            );
            assert!(
                !worker.contains("Semaphore::new("),
                "the drain loop must not construct a pool of its own"
            );
        }

        /// The structural half of #4961: one drain per lane. A single worker
        /// draining both lanes is what let a large entry's inline
        /// `acquire_owned().await` stall small entries it never even popped.
        #[test]
        fn start_worker_spawns_one_drain_per_lane() {
            let src = include_str!("broadcast_queue.rs");
            let start = src.find("pub(crate) fn start_worker(").unwrap();
            // Bound at the end of `start_worker` itself, NOT at `drain_lane`:
            // the wider slice would let the wiring literals below be satisfied
            // by `LaneGroup`/`LaneDrainGuard`, which sit between the two.
            let end = src[start..]
                .find("    /// The pools and wakeups both lane drains share.")
                .unwrap()
                + start;
            let body = &src[start..end];
            assert_eq!(
                body.matches("spawn_lane(QueuedPayloadClass::").count(),
                2,
                "start_worker must spawn exactly one drain per lane"
            );
            // Naming both lanes is load-bearing, not decoration: a count of two
            // is equally satisfied by spawning the SAME lane twice, which leaves
            // the other lane undrained until `evict_oldest` starts dropping its
            // entries. `start_worker` has no test caller, so nothing else would
            // notice. (The previous form of this pin carried the lane names
            // incidentally, inside the argument literals; removing the dead
            // argument removed them, which two reviewers caught.)
            for lane in ["Small", "Large"] {
                assert!(
                    body.contains(&format!("spawn_lane(QueuedPayloadClass::{lane})")),
                    "start_worker must spawn a drain for the {lane} lane"
                );
            }
            // Pin the lane→pool and lane→notify WIRING, which lives in the
            // `LaneGroup` literal. Transposing either pair here is a one-token
            // slip: swapping the pools caps small broadcasts at 2 concurrent —
            // #4961 at full strength — and swapping the notifies makes each
            // drain wait on the other lane's wakeup, so a lane silently stops
            // draining. Neither is caught behaviourally, because `start_worker`
            // has no test caller: every behavioural test builds its own
            // `LaneGroup`. (`LaneGroup::pool`/`notify` themselves ARE covered —
            // swapping their match arms fails the scheduling tests.)
            for wiring in [
                "small_pool: small_semaphore",
                "large_pool: large_semaphore",
                "small_notify: self.small_notify",
                "large_notify: self.large_notify",
                "propagation_sink: Some(PropagationSink::of(&op_manager))",
            ] {
                assert!(
                    body.contains(wiring),
                    "start_worker must wire the shared LaneGroup as `{wiring}`"
                );
            }
            // ONE parking pool for the node. Constructing it per dispatch
            // instead would make the parked set unbounded again while every
            // behavioural test stayed green — so pin BOTH halves: created once
            // at the top, and only CLONED per lane.
            assert_eq!(
                body.matches("Arc::new(Semaphore::new(super::MAX_PARKED_LANE_UPGRADES))")
                    .count(),
                1,
                "the parking area must be constructed exactly once in start_worker"
            );
            let created = body
                .find("let group = LaneGroup {")
                .expect("the shared pools must be bundled into one LaneGroup here");
            let per_lane = body
                .find("let group = group.clone();")
                .expect("each drain must CLONE the shared LaneGroup, not build its own");
            assert!(
                created < per_lane,
                "the shared LaneGroup must be created before the per-lane clone"
            );

            // And `enqueue` must still route through `lane_for`. Substituting a
            // constant there restores the whole classification defect; only a
            // dead-code lint on `lane_for` would notice, and only because its
            // other caller is a test.
            let enq = src
                .find("        pub(crate) async fn enqueue(")
                .expect("enqueue renamed or removed");
            let enq_end = src[enq..]
                .find("\n        /// The lane-agnostic half")
                .expect("end of enqueue not found")
                + enq;
            let enq_body = &src[enq..enq_end];
            assert!(
                enq_body.contains("let lane = lane_for("),
                "enqueue must derive its lane from lane_for — not merely mention it"
            );
            assert!(
                enq_body.contains(".enqueue_in_lane(lane,"),
                "...and must enqueue with THAT lane; deriving it and then passing a \
                 different one would pass the check above"
            );
        }

        // ---- scheduling regressions (#4961) ----

        /// A payload at or above the threshold; the state is what a large-state
        /// contract like a busy River room holds.
        const BIG: usize = super::super::BROADCAST_QUEUE_PAYLOAD_SIZE_THRESHOLD + 1;

        fn contract(seed: u8) -> ContractKey {
            let code = freenet_stdlib::prelude::ContractCode::from(vec![seed]);
            let params = freenet_stdlib::prelude::Parameters::from(vec![seed]);
            ContractKey::from_params_and_code(&params, &code)
        }

        fn lane_of(
            dispatched: Option<(QueuedPayloadClass, ContractKey)>,
        ) -> Option<QueuedPayloadClass> {
            dispatched.map(|(lane, _)| lane)
        }

        fn state(size: usize) -> WrappedState {
            WrappedState::new(vec![0u8; size])
        }

        /// Both production lane drains, wired to a dispatch that reports which
        /// lane ran each entry and then parks — holding its lane permit exactly
        /// like a real transfer — until the test releases it.
        struct Lanes {
            small_permits: Arc<Semaphore>,
            large_permits: Arc<Semaphore>,
            dispatched: tokio::sync::mpsc::UnboundedReceiver<(QueuedPayloadClass, ContractKey)>,
            workers: Vec<tokio::task::JoinHandle<()>>,
        }

        impl Lanes {
            /// The next dispatch, or `None` if none happens — the "still
            /// blocked" answer. Under `start_paused` the timeout fires as soon
            /// as the runtime is idle, so `None` is fast and deterministic.
            async fn next_dispatch(&mut self) -> Option<(QueuedPayloadClass, ContractKey)> {
                tokio::time::timeout(Duration::from_secs(5), self.dispatched.recv())
                    .await
                    .ok()
                    .flatten()
            }
        }

        impl Drop for Lanes {
            fn drop(&mut self) {
                for worker in &self.workers {
                    worker.abort();
                }
            }
        }

        fn spawn_lanes(queue: &BroadcastQueue, small: usize, large: usize) -> Lanes {
            let small_permits = Arc::new(Semaphore::new(small));
            let large_permits = Arc::new(Semaphore::new(large));
            let upgrade_slots = Arc::new(Semaphore::new(super::super::MAX_PARKED_LANE_UPGRADES));
            let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
            let group = LaneGroup {
                small_pool: small_permits.clone(),
                large_pool: large_permits.clone(),
                upgrade_slots,
                small_notify: queue.small_notify.clone(),
                large_notify: queue.large_notify.clone(),
                spacing: test_spacing(),
                budget: test_budget(),
                propagation_sink: None,
                max_queue_depth: DEFAULT_MAX_QUEUE_DEPTH,
            };
            let workers = [QueuedPayloadClass::Small, QueuedPayloadClass::Large]
                .into_iter()
                .map(|lane| {
                    let tx = tx.clone();
                    tokio::spawn(drain_lane(
                        lane,
                        queue.queue.clone(),
                        group.clone(),
                        move |entry: BroadcastEntry, scheduling: QueueScheduling| {
                            let tx = tx.clone();
                            async move {
                                // Hold the scheduling bundle (and therefore the
                                // lane permit) for the lifetime of the "send".
                                let _scheduling = scheduling;
                                // Observation channel; a dropped receiver is
                                // expected. Neither spelling is lint-clean here:
                                // `let _ =` trips the crate-wide deny on
                                // `let_underscore_must_use`, and `drop(...)`
                                // trips `dropping_copy_types` because this
                                // `Result` is `Copy`, so the drop does nothing.
                                // Allow the former per-site; see the note beside
                                // the lint declarations in crates/core/Cargo.toml.
                                #[allow(clippy::let_underscore_must_use)]
                                let _ = tx.send((lane, entry.key));
                                // Never completes: the permit stays held, so the
                                // test can saturate a lane deterministically.
                                std::future::pending::<()>().await;
                            }
                        },
                    ))
                })
                .collect();
            Lanes {
                small_permits,
                large_permits,
                dispatched: rx,
                workers,
            }
        }

        /// Review of #6127: a streamed broadcast waits up to its size-scaled
        /// timeout (about 15 minutes for 31 MiB), but holds its lane permit for
        /// at most `STREAM_PERMIT_HOLD` of that. Two slow full-state streams
        /// fill the 2-permit large lane. A small send keeps going out; after
        /// the hold, a third large send and a mispredicted small send that
        /// upgrades get large capacity. The slow sends keep their claim on
        /// their pairs (#5842) for the whole wait: a newer state for one of
        /// them, enqueued after the hold, goes out only once that wait ends,
        /// although large capacity is free long before.
        #[tokio::test(start_paused = true)]
        #[serial_test::serial(broadcast_queue_depth_gauge)]
        async fn slow_large_streams_return_their_permits_after_the_hold() {
            use super::super::{
                STREAM_PERMIT_HOLD, await_stream_completion_releasing_permit,
                stream_completion_timeout,
            };
            const MIB: u64 = 1024 * 1024;
            let slow_wait = stream_completion_timeout(31 * MIB);

            let queue = BroadcastQueue::new();
            let large_permits = Arc::new(Semaphore::new(2));
            let group = LaneGroup {
                small_pool: Arc::new(Semaphore::new(12)),
                large_pool: large_permits.clone(),
                upgrade_slots: Arc::new(Semaphore::new(super::super::MAX_PARKED_LANE_UPGRADES)),
                small_notify: queue.small_notify.clone(),
                large_notify: queue.large_notify.clone(),
                spacing: test_spacing(),
                budget: test_budget(),
                propagation_sink: None,
                max_queue_depth: DEFAULT_MAX_QUEUE_DEPTH,
            };
            let (tx, mut rx) =
                tokio::sync::mpsc::unbounded_channel::<(&'static str, ContractKey)>();
            let workers: Vec<_> = [QueuedPayloadClass::Small, QueuedPayloadClass::Large]
                .into_iter()
                .map(|lane| {
                    let tx = tx.clone();
                    tokio::spawn(drain_lane(
                        lane,
                        queue.queue.clone(),
                        group.clone(),
                        move |entry: BroadcastEntry, scheduling: QueueScheduling| {
                            let tx = tx.clone();
                            async move {
                                let mut permit = scheduling.permit;
                                if entry.state_size >= BIG {
                                    // Puts the payload on the wire only once it
                                    // holds large-lane capacity, as production
                                    // does for a mispredicted small send.
                                    permit.ensure_capacity_for(entry.state_size).await;
                                }
                                tx.send(("sending", entry.key)).ok();
                                if entry.state_size < BIG {
                                    return;
                                }
                                // A stream that never reports: the sender of the
                                // completion stays alive, so only the timeout
                                // ends the wait.
                                let (_completion_tx, completion_rx) =
                                    tokio::sync::oneshot::channel::<()>();
                                let completion = await_stream_completion_releasing_permit(
                                    completion_rx,
                                    Some(permit),
                                    slow_wait,
                                )
                                .await;
                                let end = if completion.is_err() {
                                    "timed out"
                                } else {
                                    "completed"
                                };
                                tx.send((end, entry.key)).ok();
                            }
                        },
                    ))
                })
                .collect();
            async fn next(
                rx: &mut tokio::sync::mpsc::UnboundedReceiver<(&'static str, ContractKey)>,
            ) -> Option<(&'static str, ContractKey)> {
                tokio::time::timeout(Duration::from_secs(1), rx.recv())
                    .await
                    .ok()
                    .flatten()
            }
            fn sorted(
                mut events: Vec<(&'static str, ContractKey)>,
            ) -> Vec<(&'static str, ContractKey)> {
                events.sort_by_key(|(what, key)| (*what, key.id().as_bytes().to_vec()));
                events
            }
            let start = tokio::time::Instant::now();

            let (first, second) = (contract(1), contract(2));
            let (first_target, second_target) =
                (PeerKeyLocation::random(), PeerKeyLocation::random());
            for (key, target) in [(first, &first_target), (second, &second_target)] {
                queue
                    .enqueue_in_lane(
                        QueuedPayloadClass::Large,
                        key,
                        target.clone(),
                        state(BIG),
                        super::super::no_fanout(),
                    )
                    .await;
                assert_eq!(next(&mut rx).await, Some(("sending", key)));
            }
            assert_eq!(
                large_permits.available_permits(),
                0,
                "both slow streams hold one"
            );

            let third = contract(3);
            queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Large,
                    third,
                    PeerKeyLocation::random(),
                    state(BIG),
                    super::super::no_fanout(),
                )
                .await;
            let upgrading = contract(4);
            queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Small,
                    upgrading,
                    PeerKeyLocation::random(),
                    state(BIG),
                    super::super::no_fanout(),
                )
                .await;
            assert_eq!(next(&mut rx).await, None, "the large lane is full");

            let small = contract(5);
            queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Small,
                    small,
                    PeerKeyLocation::random(),
                    state(16),
                    super::super::no_fanout(),
                )
                .await;
            assert_eq!(
                next(&mut rx).await,
                Some(("sending", small)),
                "a small send goes out while the large lane is full"
            );

            tokio::time::sleep_until(start + STREAM_PERMIT_HOLD).await;
            let after_hold = sorted(vec![
                next(&mut rx).await.expect("a large send after the hold"),
                next(&mut rx).await.expect("a second one"),
            ]);
            assert_eq!(
                after_hold,
                sorted(vec![("sending", third), ("sending", upgrading)]),
                "the two slow streams returned their permits at the hold"
            );

            // A newer state for the first slow pair. Large capacity comes free
            // at twice the hold, when the two sends above release theirs, but
            // the pair stays claimed until the first send's wait ends.
            queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Large,
                    first,
                    first_target.clone(),
                    state(BIG + 1),
                    super::super::no_fanout(),
                )
                .await;
            tokio::time::sleep_until(start + slow_wait - Duration::from_secs(2)).await;
            assert!(
                large_permits.available_permits() > 0,
                "premise: large capacity is free well before the wait ends"
            );
            assert_eq!(
                next(&mut rx).await,
                None,
                "a newer state for a claimed pair must wait for the send ahead of it"
            );

            // All three happen at the same instant; their order is the run
            // queue's, so compare them as a set.
            tokio::time::sleep_until(start + slow_wait).await;
            let at_wait_end = sorted(vec![
                next(&mut rx).await.expect("a slow send ends"),
                next(&mut rx).await.expect("the other slow send ends"),
                next(&mut rx).await.expect("the newer state goes"),
            ]);
            assert_eq!(
                at_wait_end,
                sorted(vec![
                    ("timed out", first),
                    ("timed out", second),
                    ("sending", first),
                ]),
                "both slow sends end at the scaled wait, not at the hold, and \
                 the newer state goes once the first one's claim is released"
            );

            for worker in workers {
                worker.abort();
            }
        }

        /// #5147: the PRODUCTION send site must decide the wire variant through
        /// the version gate, and must build the legacy arm unchanged.
        ///
        /// `broadcast_to_single_peer` is the production message-construction
        /// site and is exercised by no behavioural test — it needs a live
        /// `P2pBridge` and `OpManager`, and the end-to-end simulation runs a
        /// SEPARATE inline copy in `p2p_protoc/broadcast.rs`. A reviewer forced
        /// both `match target_list_for(..)` expressions to their `None` arm —
        /// making the feature entirely inert in production — and every lib test
        /// still passed. This pin is what closes that hole.
        #[test]
        fn production_send_site_gates_both_v2_variants_on_the_version_check() {
            const SOURCE: &str = include_str!("broadcast_queue.rs");

            // Assembled with `concat!` rather than written whole, and NOT
            // spelled out in any comment here either.
            //
            // This test module sits BEFORE the function in the file, and the
            // pre-existing pins further down slice the function's body by
            // searching for its signature from the top of the file. Any earlier
            // occurrence — in a literal OR in a comment — makes those pins slice
            // from here instead and assert against this test's text. Writing it
            // out once broke two of them; writing it out in the comment
            // explaining that fix broke them again.
            let fn_anchor = concat!("pub(super) async fn ", "broadcast_to_single_", "peer(");
            let start = SOURCE
                .find(fn_anchor)
                .expect("broadcast_to_single_peer renamed or removed");
            let after = &SOURCE[start + fn_anchor.len()..];
            let end = after
                .find("\n#[cfg(test)]")
                .or_else(|| after.find("\nmod "))
                .map(|p| start + fn_anchor.len() + p)
                .unwrap_or(SOURCE.len());
            let body = &SOURCE[start..end];

            for (variant, legacy) in [
                ("UpdateMsg::BroadcastToV2 {", "UpdateMsg::BroadcastTo {"),
                (
                    "UpdateMsg::BroadcastToStreamingV2 {",
                    "UpdateMsg::BroadcastToStreaming {",
                ),
            ] {
                assert!(
                    body.contains(variant),
                    "the production send site must be able to emit `{variant}`. \
                     Without it the whole feature is inert in production while \
                     the simulation — which runs a SEPARATE inline copy of this \
                     logic — still reports it working."
                );
                assert!(
                    body.contains(legacy),
                    "the production send site must keep emitting `{legacy}` for \
                     pre-floor peers, byte-identically to today"
                );
            }

            let gate = body
                .find("target_list_for(")
                .expect("the production send site must consult the version gate");
            let first_v2 = body
                .find("UpdateMsg::BroadcastToStreamingV2 {")
                .expect("checked above");
            assert!(
                gate < first_v2,
                "the version gate (offset {gate}) must be consulted BEFORE any \
                 V2 variant is constructed (offset {first_v2}); a pre-floor \
                 peer that receives one cannot decode it and the connection is \
                 CLOSED"
            );

            // Version-gate pin for `BroadcastToDeltaStreaming` on BOTH the
            // production send site and the simulation inline fan-out copy.
            let delta_gate = body
                .find("supports_stream_delta(")
                .expect("production send site must consult supports_stream_delta");
            let delta_variant = body
                .find("UpdateMsg::BroadcastToDeltaStreaming {")
                .expect("production send site must be able to emit BroadcastToDeltaStreaming");
            assert!(
                delta_gate < delta_variant,
                "supports_stream_delta (offset {delta_gate}) must precede \
                 BroadcastToDeltaStreaming (offset {delta_variant})"
            );
            let sim_src = include_str!("p2p_protoc/broadcast.rs");
            let sim_gate = sim_src
                .find("supports_stream_delta(")
                .expect("simulation fan-out must consult supports_stream_delta");
            let sim_variant = sim_src
                .find("UpdateMsg::BroadcastToDeltaStreaming {")
                .expect("simulation fan-out must be able to emit BroadcastToDeltaStreaming");
            assert!(
                sim_gate < sim_variant,
                "sim supports_stream_delta (offset {sim_gate}) must precede \
                 BroadcastToDeltaStreaming (offset {sim_variant})"
            );
        }

        /// #5147: the target list must survive the queue, and a dedup
        /// replacement must REFRESH it.
        ///
        /// The full fan-out set exists only at `handle_broadcast_state_change`;
        /// it is immediately split into one queue entry per target, and the
        /// send site sees only its own peer. So the list rides on
        /// `BroadcastEntry`, and the replace-on-dedup path has to update it in
        /// lockstep with `new_state` — a superseded entry's list names peers a
        /// DIFFERENT fan-out targeted, which is over-suppression, the one
        /// direction this design refuses.
        ///
        /// This is also the only test that drives the PRODUCTION queue path:
        /// the end-to-end simulation runs the `simulation_tests` inline branch,
        /// a separate copy, so nothing else would notice if the queue dropped
        /// the list entirely. Mutation-verified — replacing the refresh with a
        /// no-op fails this test.
        #[tokio::test(start_paused = true)]
        #[serial_test::serial(broadcast_queue_depth_gauge)]
        async fn the_queue_carries_the_target_list_and_refreshes_it_on_replacement() {
            use crate::transport::TransportKeypair;

            let queue = BroadcastQueue::new();
            let group = LaneGroup {
                small_pool: Arc::new(Semaphore::new(4)),
                large_pool: Arc::new(Semaphore::new(4)),
                upgrade_slots: Arc::new(Semaphore::new(super::super::MAX_PARKED_LANE_UPGRADES)),
                small_notify: queue.small_notify.clone(),
                large_notify: queue.large_notify.clone(),
                spacing: test_spacing(),
                budget: test_budget(),
                propagation_sink: None,
                max_queue_depth: DEFAULT_MAX_QUEUE_DEPTH,
            };
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let worker = tokio::spawn(drain_lane(
                QueuedPayloadClass::Small,
                queue.queue.clone(),
                group,
                move |entry: BroadcastEntry, scheduling: QueueScheduling| {
                    let tx = tx.clone();
                    async move {
                        let _scheduling = scheduling;
                        drop(tx.send(entry.fanout));
                    }
                },
            ));

            let key = contract(77);
            let target = PeerKeyLocation::random();
            let superseded: FanoutTargets =
                Arc::new(vec![TransportKeypair::new().public().clone()]);
            let current: FanoutTargets = Arc::new(vec![
                TransportKeypair::new().public().clone(),
                TransportKeypair::new().public().clone(),
            ]);

            // Two enqueues for the same (contract, peer): the second dedups
            // onto the first and must win on BOTH state and target list.
            queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Small,
                    key,
                    target.clone(),
                    state(16),
                    superseded.clone(),
                )
                .await;
            queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Small,
                    key,
                    target,
                    state(32),
                    current.clone(),
                )
                .await;

            let dispatched = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .expect("the drain must dispatch")
                .expect("the drain must send the entry's fanout");

            assert_eq!(
                *dispatched, *current,
                "the replacement's target list must reach the send site; a \
                 superseded list names peers a different fan-out targeted, so \
                 the recipient would suppress peers this broadcast never \
                 delivered to"
            );
            assert_ne!(*dispatched, *superseded);

            worker.abort();
        }

        /// #5842: a send that ends by unwinding (a panic in the send, or the
        /// task being dropped) goes through `ActiveSendGuard::drop`, not
        /// `finish`. The pair must still leave `active`, be stamped, and wake
        /// the lane, or its held state is parked forever.
        #[tokio::test(start_paused = true)]
        #[serial_test::serial(broadcast_queue_depth_gauge)]
        async fn a_held_state_still_goes_when_the_send_ahead_of_it_unwinds() {
            let queue = BroadcastQueue::new();
            let group = LaneGroup {
                small_pool: Arc::new(Semaphore::new(4)),
                large_pool: Arc::new(Semaphore::new(4)),
                upgrade_slots: Arc::new(Semaphore::new(super::super::MAX_PARKED_LANE_UPGRADES)),
                small_notify: queue.small_notify.clone(),
                large_notify: queue.large_notify.clone(),
                spacing: test_spacing(),
                budget: test_budget(),
                propagation_sink: None,
                max_queue_depth: DEFAULT_MAX_QUEUE_DEPTH,
            };
            let release = Arc::new(Notify::new());
            let first = Arc::new(AtomicBool::new(true));
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let worker = {
                let release = release.clone();
                tokio::spawn(drain_lane(
                    QueuedPayloadClass::Small,
                    queue.queue.clone(),
                    group,
                    move |entry: BroadcastEntry, scheduling: QueueScheduling| {
                        let tx = tx.clone();
                        let release = release.clone();
                        let unwind = first.swap(false, Ordering::SeqCst);
                        async move {
                            let _scheduling = scheduling;
                            // See `spawn_lanes` for why this spelling.
                            #[allow(clippy::let_underscore_must_use)]
                            let _ = tx.send((entry.new_state.size(), tokio::time::Instant::now()));
                            if unwind {
                                release.notified().await;
                                panic!("the first send unwinds (expected by this test)");
                            }
                        }
                    },
                ))
            };

            let key = contract(59);
            let peer = PeerKeyLocation::random();
            for size in [1, 2] {
                queue
                    .enqueue_in_lane(
                        QueuedPayloadClass::Small,
                        key,
                        peer.clone(),
                        state(size),
                        super::super::no_fanout(),
                    )
                    .await;
                if size == 1 {
                    let got = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                        .await
                        .unwrap()
                        .map(|(size, _)| size);
                    assert_eq!(got, Some(1));
                }
            }
            let unwound_at = tokio::time::Instant::now();
            release.notify_one();
            let (size, sent_at) = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .expect("the held state must go after the unwound send")
                .unwrap();
            assert_eq!(size, 2);
            // The unwind path must stamp the pair too, or the held state goes
            // straight after the send ahead of it.
            assert!(
                sent_at.duration_since(unwound_at)
                    >= super::super::super::broadcast_spacing::BROADCAST_PEER_SPACING,
                "the held state went {:?} after the unwind",
                sent_at.duration_since(unwound_at)
            );

            worker.abort();
        }

        /// #5842: a held entry stays queued at its original sequence, so it is
        /// usually the oldest. Capacity eviction must take an entry that is
        /// free to go before one held back by the spacing, or spacing turns a
        /// receiver-side drop into a sender-side one.
        #[test]
        fn eviction_takes_an_unheld_entry_before_a_held_one() {
            use crate::ring::PeerKey;

            let spacing = test_spacing();
            let mut queue = QueueState::new();
            // Distinct KEYS: `PeerKeyLocation::random` varies only the address,
            // and the spacing is per public key.
            let distinct = |port: u16| {
                PeerKeyLocation::new(
                    crate::transport::TransportKeypair::new().public().clone(),
                    std::net::SocketAddr::from(([127, 0, 0, 1], port)),
                )
            };
            let (held_peer, free_peer) = (distinct(47201), distinct(47202));
            let key = contract(60);
            for (seq, target) in [(0u64, held_peer.clone()), (1, free_peer.clone())] {
                queue.push_new(
                    (key, target.clone()),
                    BroadcastEntry {
                        key,
                        target,
                        new_state: state(1),
                        fanout: super::super::no_fanout(),
                        state_size: 1,
                        lane: QueuedPayloadClass::Small,
                        seq,
                    },
                );
            }
            spacing.record_sent(key.id(), &PeerKey::from(held_peer.pub_key().clone()));

            let budget = test_budget();
            let evicted = queue
                .evict_oldest(Instant::now(), &spacing, &budget)
                .expect("an entry is evicted");
            assert_eq!(evicted.target, free_peer, "the unheld entry goes first");
            let evicted = queue
                .evict_oldest(Instant::now(), &spacing, &budget)
                .expect("with only held entries left, the oldest still goes");
            assert_eq!(evicted.target, held_peer);

            // A pair with a send in flight is held too, though never stamped.
            let (busy_peer, idle_peer) = (distinct(47205), distinct(47206));
            for (seq, target) in [(2u64, busy_peer.clone()), (3, idle_peer.clone())] {
                queue.push_new(
                    (key, target.clone()),
                    BroadcastEntry {
                        key,
                        target,
                        new_state: state(1),
                        fanout: super::super::no_fanout(),
                        state_size: 1,
                        lane: QueuedPayloadClass::Small,
                        seq,
                    },
                );
            }
            assert!(queue.track_active((key, busy_peer.clone())));
            let evicted = queue
                .evict_oldest(Instant::now(), &spacing, &budget)
                .expect("an entry is evicted");
            assert_eq!(evicted.target, idle_peer, "an in-flight pair is held");
        }

        /// #5057: when a contract exhausts its per-contract byte budget, its
        /// pending legs stay deferred in the queue and coalesce newer updates
        /// in place (`SkipSuperseded`) while a healthy contract in the same
        /// lane drains immediately without head-of-line blocking. Once tokens
        /// refill, the paced contract wakes via timer and sends the latest
        /// state, recording `BudgetDeferred` once for the pacing episode.
        #[tokio::test(start_paused = true)]
        #[serial_test::serial(broadcast_queue_depth_gauge)]
        async fn budget_paced_contract_coalesces_without_blocking_healthy_contract() {
            let spacing = test_spacing();
            let budget = Arc::new(BroadcastBudget::with_limits(
                Arc::new(crate::util::time_source::InstantTimeSrc::new()),
                4096.0,
                8192.0,
            ));
            let (sink, stats, mix) = PropagationSink::for_test();
            let queue =
                BroadcastQueue::with_spacing_and_budget(Arc::clone(&spacing), Arc::clone(&budget));
            let group = LaneGroup {
                small_pool: Arc::new(Semaphore::new(4)),
                large_pool: Arc::new(Semaphore::new(2)),
                upgrade_slots: Arc::new(Semaphore::new(super::super::MAX_PARKED_LANE_UPGRADES)),
                small_notify: queue.small_notify.clone(),
                large_notify: queue.large_notify.clone(),
                spacing,
                budget,
                propagation_sink: Some(sink),
                max_queue_depth: DEFAULT_MAX_QUEUE_DEPTH,
            };

            // Both heavy legs are just over the small-leg fast path (#6841),
            // so main-bucket pacing applies to them.
            const O1: usize = SMALL_LEG_BYTES + 1024;
            const O2: usize = SMALL_LEG_BYTES + 2048;
            let heavy = contract(0xA1);
            let healthy = contract(0xB2);
            let distinct = |port: u16| {
                PeerKeyLocation::new(
                    crate::transport::TransportKeypair::new().public().clone(),
                    std::net::SocketAddr::from(([127, 0, 0, 1], port)),
                )
            };
            let p1 = distinct(47501);
            let p2 = distinct(47502);

            let (tx, mut rx) =
                tokio::sync::mpsc::unbounded_channel::<(ContractKey, PeerKeyLocation, usize)>();
            let worker = tokio::spawn(drain_lane(
                QueuedPayloadClass::Small,
                queue.queue.clone(),
                group.clone(),
                move |entry: BroadcastEntry, scheduling: QueueScheduling| {
                    let tx = tx.clone();
                    async move {
                        let wire_bytes = entry.state_size;
                        scheduling.budget_claim.commit_wire_bytes(wire_bytes);
                        drop(tx.send((entry.key, entry.target, wire_bytes)));
                    }
                },
            ));

            // 1. Heavy contract sends a 20 KiB payload (> 8 KiB burst),
            //    putting it 12 KiB in debt (3s at 4 KiB/s).
            queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Small,
                    heavy,
                    p1.clone(),
                    WrappedState::new(vec![1u8; 20 * 1024]),
                    super::super::no_fanout(),
                )
                .await;
            let first = tokio::time::timeout(Duration::from_secs(1), rx.recv())
                .await
                .expect("first heavy send fires")
                .expect("channel open");
            assert_eq!(first, (heavy, p1.clone(), 20 * 1024));

            // 2. While heavy is in debt, enqueue o1 for (heavy, p2) and advance
            //    500ms so drain_lane actually wakes, scans o1, defers it (armed
            //    on refill timer), and leaves it queued; THEN enqueue o2 so
            //    `o2.superseded` proves genuine deferral-induced coalescing.
            let o1 = queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Small,
                    heavy,
                    p2.clone(),
                    WrappedState::new(vec![2u8; O1]),
                    super::super::no_fanout(),
                )
                .await;
            assert!(!o1.superseded);
            assert!(
                tokio::time::timeout(Duration::from_millis(500), rx.recv())
                    .await
                    .is_err(),
                "o1 must stay deferred while heavy is in debt"
            );
            let o2 = queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Small,
                    heavy,
                    p2.clone(),
                    WrappedState::new(vec![3u8; O2]),
                    super::super::no_fanout(),
                )
                .await;
            assert!(
                o2.superseded,
                "second update for deferred (heavy, p2) must coalesce in place"
            );

            queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Small,
                    healthy,
                    p1.clone(),
                    WrappedState::new(vec![9u8; 512]),
                    super::super::no_fanout(),
                )
                .await;

            // Healthy drains immediately without waiting 3s for heavy.
            let second = tokio::time::timeout(Duration::from_millis(200), rx.recv())
                .await
                .expect("healthy contract must not be HOL-blocked by paced heavy contract")
                .expect("channel open");
            assert_eq!(second, (healthy, p1.clone(), 512));

            // Heavy is still deferred at t = 1.5s.
            assert!(
                tokio::time::timeout(Duration::from_secs(1), rx.recv())
                    .await
                    .is_err(),
                "heavy contract must remain deferred before its 3s refill elapses"
            );

            // At t >= 3s, heavy wakes via timer and sends ONLY the coalesced
            // latest state (O2), not the superseded O1 state.
            let third = tokio::time::timeout(Duration::from_secs(3), rx.recv())
                .await
                .expect("heavy contract must wake and deliver coalesced state on refill")
                .expect("channel open");
            assert_eq!(third, (heavy, p2.clone(), O2));
            assert_eq!(
                stats
                    .events_for_test(heavy.id())
                    .get(PropagationEvent::BudgetDeferred),
                1,
                "BudgetDeferred must count the pacing episode once in UpdatePropagationStats"
            );
            assert_eq!(
                mix.propagation_event_for_test(PropagationEvent::BudgetDeferred),
                1,
                "BudgetDeferred must also be recorded in PayloadMix via PropagationSink"
            );

            group.shutdown();
            worker.await.expect("worker stopped cleanly");
        }

        /// #5057 regression: when leg 1 is probing (leg 2 parked on
        /// `InFlightSerialized` with `wake_in: None`) and leg 1 commits wire
        /// bytes pushing `tokens < 0.0` BEFORE finishing its stream completion
        /// wait, `finish_claim` must wake the lane so leg 2 arms its refill
        /// timer and delivers on refill even while leg 1 is still open.
        #[tokio::test(start_paused = true)]
        #[serial_test::serial(broadcast_queue_depth_gauge)]
        async fn in_flight_serialized_wakes_and_arms_refill_timer_when_probe_commits_into_debt() {
            // Leg 2 is just over the small-leg fast path (#6841), so it is
            // paced by the main bucket.
            const LEG2: usize = SMALL_LEG_BYTES + 1024;
            let spacing = test_spacing();
            let budget = Arc::new(BroadcastBudget::with_limits(
                Arc::new(crate::util::time_source::InstantTimeSrc::new()),
                4096.0,
                8192.0,
            ));
            let (sink, stats, mix) = PropagationSink::for_test();
            let queue =
                BroadcastQueue::with_spacing_and_budget(Arc::clone(&spacing), Arc::clone(&budget));
            let group = LaneGroup {
                small_pool: Arc::new(Semaphore::new(4)),
                large_pool: Arc::new(Semaphore::new(2)),
                upgrade_slots: Arc::new(Semaphore::new(super::super::MAX_PARKED_LANE_UPGRADES)),
                small_notify: queue.small_notify.clone(),
                large_notify: queue.large_notify.clone(),
                spacing,
                budget,
                propagation_sink: Some(sink),
                max_queue_depth: DEFAULT_MAX_QUEUE_DEPTH,
            };

            let heavy = contract(0xE1);
            let distinct = |port: u16| {
                PeerKeyLocation::new(
                    crate::transport::TransportKeypair::new().public().clone(),
                    std::net::SocketAddr::from(([127, 0, 0, 1], port)),
                )
            };
            let p1 = distinct(47521);
            let p2 = distinct(47522);

            let commit_probe = Arc::new(Notify::new());
            let release_probe = Arc::new(Notify::new());
            let probe_started = Arc::new(Notify::new());
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<(PeerKeyLocation, usize)>();

            let commit_probe_c = Arc::clone(&commit_probe);
            let release_probe_c = Arc::clone(&release_probe);
            let probe_started_c = Arc::clone(&probe_started);
            let p1_c = p1.clone();
            let worker = tokio::spawn(drain_lane(
                QueuedPayloadClass::Small,
                queue.queue.clone(),
                group.clone(),
                move |entry: BroadcastEntry, scheduling: QueueScheduling| {
                    let tx = tx.clone();
                    let commit_probe = Arc::clone(&commit_probe_c);
                    let release_probe = Arc::clone(&release_probe_c);
                    let probe_started = Arc::clone(&probe_started_c);
                    let is_p1 = entry.target == p1_c;
                    async move {
                        if is_p1 {
                            probe_started.notify_one();
                            // Wait until leg 2 is parked on InFlightSerialized.
                            commit_probe.notified().await;
                            // Commit 16 KiB (> 8 KiB burst -> -8 KiB debt = 2s),
                            // then stay open simulating slow stream completion!
                            scheduling.budget_claim.commit_wire_bytes(16 * 1024);
                            drop(tx.send((entry.target, 16 * 1024)));
                            release_probe.notified().await;
                        } else {
                            scheduling.budget_claim.commit_wire_bytes(entry.state_size);
                            drop(tx.send((entry.target, entry.state_size)));
                        }
                    }
                },
            ));

            // Enqueue 16 KiB leg 1 (estimated_bytes > burst -> serializes leg 2).
            queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Small,
                    heavy,
                    p1.clone(),
                    WrappedState::new(vec![1u8; 16 * 1024]),
                    super::super::no_fanout(),
                )
                .await;
            tokio::time::timeout(Duration::from_secs(1), probe_started.notified())
                .await
                .expect("probe leg 1 started");

            // Enqueue leg 2 for different peer p2 while leg 1 is un-debited.
            // Leg 2 parks on InFlightSerialized (wake_in: None).
            queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Small,
                    heavy,
                    p2.clone(),
                    WrappedState::new(vec![2u8; LEG2]),
                    super::super::no_fanout(),
                )
                .await;
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert!(
                rx.try_recv().is_err(),
                "leg 2 must be serialized behind leg 1"
            );

            // Now leg 1 commits 16 KiB into debt (-8 KiB = 2s) and stays open!
            commit_probe.notify_one();
            let first = tokio::time::timeout(Duration::from_secs(1), rx.recv())
                .await
                .expect("leg 1 committed")
                .expect("channel open");
            assert_eq!(first, (p1, 16 * 1024));

            // Leg 2 MUST wake on its 2s refill timer and deliver WHILE leg 1
            // is still held open on `release_probe`.
            let second = tokio::time::timeout(Duration::from_secs(3), rx.recv())
                .await
                .expect("leg 2 must wake on refill timer even while leg 1 stays open")
                .expect("channel open");
            assert_eq!(second, (p2, LEG2));
            assert_eq!(
                stats
                    .events_for_test(heavy.id())
                    .get(PropagationEvent::BudgetDeferred),
                1
            );
            assert_eq!(
                mix.propagation_event_for_test(PropagationEvent::BudgetDeferred),
                1
            );

            release_probe.notify_one();
            group.shutdown();
            worker.await.expect("worker stopped cleanly");
        }

        /// #5057 regression: a Large-lane entry blocked waiting for `large_pool`
        /// must NOT hold `BroadcastBudget::in_flight` across the permit wait
        /// and cross-lane stall Small-lane deltas for the same contract.
        #[tokio::test(start_paused = true)]
        #[serial_test::serial(broadcast_queue_depth_gauge)]
        async fn large_lane_permit_wait_does_not_cross_lane_stall_small_delta() {
            let spacing = test_spacing();
            let budget = Arc::new(BroadcastBudget::with_limits(
                Arc::new(crate::util::time_source::InstantTimeSrc::new()),
                4096.0,
                8192.0,
            ));
            let (sink, stats, mix) = PropagationSink::for_test();
            let queue =
                BroadcastQueue::with_spacing_and_budget(Arc::clone(&spacing), Arc::clone(&budget));
            let large_pool = Arc::new(Semaphore::new(1));
            // Hold the single large_pool permit so Large lane blocks at acquire_owned.
            let held_large_permit = large_pool.clone().acquire_owned().await.expect("open");
            let group = LaneGroup {
                small_pool: Arc::new(Semaphore::new(4)),
                large_pool,
                upgrade_slots: Arc::new(Semaphore::new(super::super::MAX_PARKED_LANE_UPGRADES)),
                small_notify: queue.small_notify.clone(),
                large_notify: queue.large_notify.clone(),
                spacing,
                budget,
                propagation_sink: Some(sink),
                max_queue_depth: DEFAULT_MAX_QUEUE_DEPTH,
            };

            let cid_key = contract(0xF1);
            let distinct = |port: u16| {
                PeerKeyLocation::new(
                    crate::transport::TransportKeypair::new().public().clone(),
                    std::net::SocketAddr::from(([127, 0, 0, 1], port)),
                )
            };
            let p_large = distinct(47531);
            let p_small = distinct(47532);

            let (tx, mut rx) =
                tokio::sync::mpsc::unbounded_channel::<(QueuedPayloadClass, usize)>();
            let spawn_worker = |lane: QueuedPayloadClass| {
                let tx = tx.clone();
                tokio::spawn(drain_lane(
                    lane,
                    queue.queue.clone(),
                    group.clone(),
                    move |entry: BroadcastEntry, scheduling: QueueScheduling| {
                        let tx = tx.clone();
                        async move {
                            scheduling.budget_claim.commit_wire_bytes(entry.state_size);
                            let _ignored = tx.send((lane, entry.state_size));
                        }
                    },
                ))
            };
            let w_large = spawn_worker(QueuedPayloadClass::Large);
            let w_small = spawn_worker(QueuedPayloadClass::Small);

            // Queue a 16 KiB Large-lane entry (> burst -> would serialize Small
            // lane if in_flight were acquired before large_pool.acquire_owned).
            queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Large,
                    cid_key,
                    p_large,
                    WrappedState::new(vec![1u8; 16 * 1024]),
                    super::super::no_fanout(),
                )
                .await;
            // Let Large worker pop it and block on held_large_permit.
            tokio::time::sleep(Duration::from_millis(100)).await;

            // Now enqueue a 12 KiB Small-lane entry for the SAME contract (pushes
            // contract into 4 KiB debt = 1s after committing).
            queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Small,
                    cid_key,
                    p_small,
                    WrappedState::new(vec![2u8; 12 * 1024]),
                    super::super::no_fanout(),
                )
                .await;

            // Small lane MUST deliver immediately while Large lane is still waiting on large_pool!
            let first = tokio::time::timeout(Duration::from_millis(200), rx.recv())
                .await
                .expect("Small lane must not be stalled by Large lane waiting on large_pool")
                .expect("channel open");
            assert_eq!(first, (QueuedPayloadClass::Small, 12 * 1024));

            // Release large_pool while contract is now in 1s debt: Large lane
            // acquires permit, sees Deferred in post-permit try_acquire, drops
            // permit & reinserts without sending prematurely, then sends after 1s refill.
            drop(held_large_permit);
            assert!(
                tokio::time::timeout(Duration::from_millis(500), rx.recv())
                    .await
                    .is_err(),
                "Large entry must re-defer after Small pushed contract into 1s debt"
            );
            let second = tokio::time::timeout(Duration::from_secs(2), rx.recv())
                .await
                .expect("Large entry must deliver once 1s debt refills")
                .expect("channel open");
            assert_eq!(second, (QueuedPayloadClass::Large, 16 * 1024));
            assert_eq!(
                stats
                    .events_for_test(cid_key.id())
                    .get(PropagationEvent::BudgetDeferred),
                1,
                "post-permit try_acquire deferral must record BudgetDeferred in UpdatePropagationStats"
            );
            assert_eq!(
                mix.propagation_event_for_test(PropagationEvent::BudgetDeferred),
                1,
                "post-permit try_acquire deferral must record BudgetDeferred in PayloadMix"
            );

            group.shutdown();
            w_large.await.expect("large worker stopped");
            w_small.await.expect("small worker stopped");
        }

        /// #5057 regression: when Large lane is waiting on `large_pool` for
        /// `(C, P)` while a superseding update for `(C, P)` arrives in Small
        /// lane (so Small lane parks on `active.contains_key` with `wake_in: None`),
        /// and another leg pushes `C` into debt before `large_pool` frees up,
        /// `cancel_unsent_and_reinsert` removes `(C, P)` from `active` and
        /// discards the stale Large entry. It MUST wake Small lane so the
        /// superseding Small entry arms its refill timer and delivers instead
        /// of staying stranded forever.
        #[tokio::test(start_paused = true)]
        #[serial_test::serial(broadcast_queue_depth_gauge)]
        async fn cancel_unsent_wakes_sibling_lane_holding_superseding_update() {
            let spacing = test_spacing();
            let budget = Arc::new(BroadcastBudget::with_limits(
                Arc::new(crate::util::time_source::InstantTimeSrc::new()),
                4096.0,
                8192.0,
            ));
            let (sink, stats, mix) = PropagationSink::for_test();
            let queue =
                BroadcastQueue::with_spacing_and_budget(Arc::clone(&spacing), Arc::clone(&budget));
            let large_pool = Arc::new(Semaphore::new(1));
            let held_large_permit = large_pool.clone().acquire_owned().await.expect("open");
            let group = LaneGroup {
                small_pool: Arc::new(Semaphore::new(4)),
                large_pool,
                upgrade_slots: Arc::new(Semaphore::new(super::super::MAX_PARKED_LANE_UPGRADES)),
                small_notify: queue.small_notify.clone(),
                large_notify: queue.large_notify.clone(),
                spacing,
                budget,
                propagation_sink: Some(sink),
                max_queue_depth: DEFAULT_MAX_QUEUE_DEPTH,
            };

            let cid_key = contract(0xF2);
            let distinct = |port: u16| {
                PeerKeyLocation::new(
                    crate::transport::TransportKeypair::new().public().clone(),
                    std::net::SocketAddr::from(([127, 0, 0, 1], port)),
                )
            };
            let p_same = distinct(47541);
            let p_other = distinct(47542);

            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<(
                QueuedPayloadClass,
                PeerKeyLocation,
                usize,
            )>();
            let spawn_worker = |lane: QueuedPayloadClass| {
                let tx = tx.clone();
                tokio::spawn(drain_lane(
                    lane,
                    queue.queue.clone(),
                    group.clone(),
                    move |entry: BroadcastEntry, scheduling: QueueScheduling| {
                        let tx = tx.clone();
                        async move {
                            scheduling.budget_claim.commit_wire_bytes(entry.state_size);
                            drop(tx.send((lane, entry.target, entry.state_size)));
                        }
                    },
                ))
            };
            let w_large = spawn_worker(QueuedPayloadClass::Large);
            let w_small = spawn_worker(QueuedPayloadClass::Small);

            // 1. Large lane pops (C, p_same), marks it `active`, and blocks on large_pool.
            queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Large,
                    cid_key,
                    p_same.clone(),
                    WrappedState::new(vec![1u8; 16 * 1024]),
                    super::super::no_fanout(),
                )
                .await;
            tokio::time::sleep(Duration::from_millis(100)).await;

            // 2. Newer update for the SAME (C, p_same) arrives in Small lane.
            //    Small lane sees `active.contains_key(&(C, p_same))` and parks
            //    with `wake_in: None`!
            queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Small,
                    cid_key,
                    p_same.clone(),
                    WrappedState::new(vec![2u8; 1024]),
                    super::super::no_fanout(),
                )
                .await;
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert!(rx.try_recv().is_err());

            // 3. Another leg for (C, p_other) in Small lane sends 12 KiB, pushing
            //    C into 4 KiB debt (1s). Small lane re-scans (C, p_same), STILL
            //    sees it in `active`, and parks with `wake_in: None`.
            queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Small,
                    cid_key,
                    p_other.clone(),
                    WrappedState::new(vec![3u8; 12 * 1024]),
                    super::super::no_fanout(),
                )
                .await;
            let first = tokio::time::timeout(Duration::from_millis(200), rx.recv())
                .await
                .expect("p_other leg sends immediately")
                .expect("channel open");
            assert_eq!(first, (QueuedPayloadClass::Small, p_other, 12 * 1024));
            tokio::time::sleep(Duration::from_millis(100)).await;

            // 4. Release large_pool: Large lane sees Deferred, calls
            //    `cancel_unsent_and_reinsert` (untracking `active` and dropping
            //    stale Large entry because Small's newer entry is queued), and
            //    MUST wake Small lane so Small arms its 1s refill timer and
            //    delivers the 1024 B superseding state!
            drop(held_large_permit);
            let second = tokio::time::timeout(Duration::from_secs(3), rx.recv())
                .await
                .expect("Small lane must wake and deliver superseding update after Large cancel")
                .expect("channel open");
            assert_eq!(second, (QueuedPayloadClass::Small, p_same, 1024));
            assert_eq!(
                stats
                    .events_for_test(cid_key.id())
                    .get(PropagationEvent::SkipSuperseded),
                1
            );
            assert_eq!(
                mix.propagation_event_for_test(PropagationEvent::SkipSuperseded),
                1
            );

            group.shutdown();
            w_large.await.expect("large worker stopped");
            w_small.await.expect("small worker stopped");
        }

        /// #5057 edge cases in post-permit `drain_lane`:
        /// 1. When a Large-lane entry waits on `large_pool` while a sibling leg
        ///    is un-debited in flight, post-permit `try_acquire` hits
        ///    `BudgetDecision::InFlightSerialized`, reinserts the entry, and
        ///    delivers it once the sibling commits/drops.
        /// 2. When the queue is already at `max_queue_depth` when a post-permit
        ///    deferred entry tries to reinsert, `ReinsertOutcome::Evicted`
        ///    drops it and records `SkipEvicted` in both `UpdatePropagationStats`
        ///    and `PayloadMix`.
        #[tokio::test(start_paused = true)]
        #[serial_test::serial(broadcast_queue_depth_gauge)]
        async fn post_permit_in_flight_serialized_and_evicted_reinsert_paths() {
            let distinct = |port: u16| {
                PeerKeyLocation::new(
                    crate::transport::TransportKeypair::new().public().clone(),
                    std::net::SocketAddr::from(([127, 0, 0, 1], port)),
                )
            };

            // Part 1: post-permit `BudgetDecision::InFlightSerialized` in `drain_lane`.
            {
                let spacing = test_spacing();
                let budget = Arc::new(BroadcastBudget::with_limits(
                    Arc::new(crate::util::time_source::InstantTimeSrc::new()),
                    4096.0,
                    8192.0,
                ));
                let queue = BroadcastQueue::with_spacing_and_budget(
                    Arc::clone(&spacing),
                    Arc::clone(&budget),
                );
                let large_pool = Arc::new(Semaphore::new(1));
                let held_large_permit = large_pool.clone().acquire_owned().await.expect("open");
                let group = LaneGroup {
                    small_pool: Arc::new(Semaphore::new(4)),
                    large_pool,
                    upgrade_slots: Arc::new(Semaphore::new(super::super::MAX_PARKED_LANE_UPGRADES)),
                    small_notify: queue.small_notify.clone(),
                    large_notify: queue.large_notify.clone(),
                    spacing,
                    budget: Arc::clone(&budget),
                    propagation_sink: None,
                    max_queue_depth: DEFAULT_MAX_QUEUE_DEPTH,
                };

                let cid_key = contract(0xF3);
                let p1 = distinct(47551);
                let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<usize>();
                let w_large = tokio::spawn(drain_lane(
                    QueuedPayloadClass::Large,
                    queue.queue.clone(),
                    group.clone(),
                    move |entry: BroadcastEntry, scheduling: QueueScheduling| {
                        let tx = tx.clone();
                        async move {
                            scheduling.budget_claim.commit_wire_bytes(entry.state_size);
                            let _ignored = tx.send(entry.state_size);
                        }
                    },
                ));

                // Large lane pops a 16 KiB entry and blocks on `held_large_permit`.
                queue
                    .enqueue_in_lane(
                        QueuedPayloadClass::Large,
                        cid_key,
                        p1,
                        WrappedState::new(vec![1u8; 16 * 1024]),
                        super::super::no_fanout(),
                    )
                    .await;
                tokio::time::sleep(Duration::from_millis(100)).await;

                // Hold an active un-debited probe claim for `cid_key`, then release
                // `held_large_permit`: Large lane's post-permit `try_acquire` MUST
                // hit `BudgetDecision::InFlightSerialized`, drop the permit, and
                // reinsert without sending until `probe_claim` drops.
                let probe_claim = match budget.try_acquire(
                    cid_key.id(),
                    16 * 1024,
                    &group.small_notify,
                    &group.large_notify,
                ) {
                    BudgetDecision::Ready(c) => c,
                    BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                        panic!("probe claim must be ready")
                    }
                };
                drop(held_large_permit);
                assert!(
                    tokio::time::timeout(Duration::from_millis(200), rx.recv())
                        .await
                        .is_err(),
                    "Large entry must serialize behind active probe after permit acquire"
                );

                // Drop probe undebited: Large lane wakes and delivers the reinserted entry.
                drop(probe_claim);
                let sent = tokio::time::timeout(Duration::from_secs(1), rx.recv())
                    .await
                    .expect("Large entry delivers once probe finishes")
                    .expect("channel open");
                assert_eq!(sent, 16 * 1024);

                group.shutdown();
                w_large.await.expect("large worker stopped");
            }

            // Part 2: `ReinsertOutcome::Evicted` when queue reaches `max_queue_depth`.
            {
                let spacing = test_spacing();
                let budget = Arc::new(BroadcastBudget::with_limits(
                    Arc::new(crate::util::time_source::InstantTimeSrc::new()),
                    4096.0,
                    8192.0,
                ));
                let (sink, stats, mix) = PropagationSink::for_test();
                let queue = BroadcastQueue::with_spacing_and_budget(
                    Arc::clone(&spacing),
                    Arc::clone(&budget),
                );
                let large_pool = Arc::new(Semaphore::new(1));
                let held_large_permit = large_pool.clone().acquire_owned().await.expect("open");
                let group = LaneGroup {
                    small_pool: Arc::new(Semaphore::new(4)),
                    large_pool,
                    upgrade_slots: Arc::new(Semaphore::new(super::super::MAX_PARKED_LANE_UPGRADES)),
                    small_notify: queue.small_notify.clone(),
                    large_notify: queue.large_notify.clone(),
                    spacing,
                    budget: Arc::clone(&budget),
                    propagation_sink: Some(sink),
                    // Tiny capacity so 1 other queued entry fills the queue during permit wait.
                    max_queue_depth: 1,
                };

                let cid_key = contract(0xF4);
                let other_key = contract(0xF5);
                let p_evict = distinct(47561);
                let p_fill = distinct(47562);
                let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ContractKey>();
                let w_large = tokio::spawn(drain_lane(
                    QueuedPayloadClass::Large,
                    queue.queue.clone(),
                    group.clone(),
                    move |entry: BroadcastEntry, scheduling: QueueScheduling| {
                        let tx = tx.clone();
                        async move {
                            scheduling.budget_claim.commit_wire_bytes(entry.state_size);
                            let _ignored = tx.send(entry.key);
                        }
                    },
                ));

                // Large lane pops `(cid_key, p_evict)` and blocks on `held_large_permit`.
                queue
                    .enqueue_in_lane(
                        QueuedPayloadClass::Large,
                        cid_key,
                        p_evict,
                        WrappedState::new(vec![1u8; 16 * 1024]),
                        super::super::no_fanout(),
                    )
                    .await;
                tokio::time::sleep(Duration::from_millis(100)).await;

                // Put `cid_key` in debt and occupy the single queue slot (`max_queue_depth = 1`)
                // with `other_key` in the Small lane (no Small worker running).
                if let BudgetDecision::Ready(c) = budget.try_acquire(
                    cid_key.id(),
                    20 * 1024,
                    &group.small_notify,
                    &group.large_notify,
                ) {
                    c.commit_wire_bytes(20 * 1024);
                }
                queue
                    .enqueue_in_lane(
                        QueuedPayloadClass::Small,
                        other_key,
                        p_fill,
                        WrappedState::new(vec![2u8; 128]),
                        super::super::no_fanout(),
                    )
                    .await;

                // Release `held_large_permit`: Large lane hits `Deferred`, calls
                // `cancel_unsent_and_reinsert`, finds `q.entries.len() == max_queue_depth (1)`,
                // takes `ReinsertOutcome::Evicted`, and records `SkipEvicted`!
                drop(held_large_permit);
                tokio::time::sleep(Duration::from_millis(200)).await;
                assert!(rx.try_recv().is_err(), "evicted deferred leg must not send");
                assert_eq!(
                    stats
                        .events_for_test(cid_key.id())
                        .get(PropagationEvent::SkipEvicted),
                    1,
                    "ReinsertOutcome::Evicted must record SkipEvicted in UpdatePropagationStats"
                );
                assert_eq!(
                    mix.propagation_event_for_test(PropagationEvent::SkipEvicted),
                    1,
                    "ReinsertOutcome::Evicted must record SkipEvicted in PayloadMix"
                );

                group.shutdown();
                w_large.await.expect("large worker stopped");
            }
        }

        /// The #6854 case: 5 MB legs on a relay capped at 100 KB/s.
        const RELAY_CAP: usize = 100_000;
        const RELAY_LEG: usize = 5_000_000;

        /// Both lane drains of a relay with an idle share. Each send occupies
        /// the simulated uplink at the full cap for as long as its bytes take.
        struct IdleRig {
            queue: BroadcastQueue,
            group: LaneGroup,
            budget: Arc<BroadcastBudget>,
            stats: Arc<crate::operations::update::propagation_stats::UpdatePropagationStats>,
            /// The node's bytes sent.
            sent: Arc<std::sync::atomic::AtomicU64>,
            /// Contract, peer port and time of each send as it starts.
            started: tokio::sync::mpsc::UnboundedReceiver<(ContractKey, u16, Duration)>,
            workers: Vec<tokio::task::JoinHandle<()>>,
        }

        impl IdleRig {
            fn new() -> Self {
                use crate::transport::global_bandwidth::GlobalBandwidthManager;
                let sent = Arc::new(std::sync::atomic::AtomicU64::new(0));
                let counter = Arc::clone(&sent);
                let budget = Arc::new(
                    BroadcastBudget::new(Arc::new(crate::util::time_source::InstantTimeSrc::new()))
                        .with_idle_share(move || counter.load(Ordering::Relaxed)),
                );
                budget.attach_global_bandwidth(Arc::new(GlobalBandwidthManager::new(
                    RELAY_CAP, None,
                )));
                let spacing = test_spacing();
                let queue = BroadcastQueue::with_spacing_and_budget(
                    Arc::clone(&spacing),
                    Arc::clone(&budget),
                );
                let (sink, stats, _mix) = PropagationSink::for_test();
                let group = LaneGroup {
                    small_pool: Arc::new(Semaphore::new(DEFAULT_SMALL_PAYLOAD_CONCURRENCY)),
                    large_pool: Arc::new(Semaphore::new(DEFAULT_LARGE_PAYLOAD_CONCURRENCY)),
                    upgrade_slots: Arc::new(Semaphore::new(super::super::MAX_PARKED_LANE_UPGRADES)),
                    small_notify: queue.small_notify.clone(),
                    large_notify: queue.large_notify.clone(),
                    spacing,
                    budget: Arc::clone(&budget),
                    propagation_sink: Some(sink),
                    max_queue_depth: DEFAULT_MAX_QUEUE_DEPTH,
                };
                let epoch = tokio::time::Instant::now();
                let (tx, started) = tokio::sync::mpsc::unbounded_channel();
                let workers = [QueuedPayloadClass::Small, QueuedPayloadClass::Large]
                    .into_iter()
                    .map(|lane| {
                        let (tx, sent) = (tx.clone(), Arc::clone(&sent));
                        tokio::spawn(drain_lane(
                            lane,
                            queue.queue.clone(),
                            group.clone(),
                            move |entry: BroadcastEntry, scheduling: QueueScheduling| {
                                let (tx, sent) = (tx.clone(), Arc::clone(&sent));
                                async move {
                                    let _permit = scheduling.permit;
                                    let port =
                                        entry.target.socket_addr().map_or(0, |addr| addr.port());
                                    let _ignored = tx.send((entry.key, port, epoch.elapsed()));
                                    scheduling.budget_claim.commit_wire_bytes(entry.state_size);
                                    let mut left = entry.state_size;
                                    while left > 0 {
                                        let step = left.min(RELAY_CAP / 10);
                                        // With 5% for packet headers.
                                        sent.fetch_add(step as u64 * 21 / 20, Ordering::Relaxed);
                                        left -= step;
                                        tokio::time::sleep(Duration::from_millis(100)).await;
                                    }
                                }
                            },
                        ))
                    })
                    .collect();
                Self {
                    queue,
                    group,
                    budget,
                    stats,
                    sent,
                    started,
                    workers,
                }
            }

            /// Spend `key`'s whole burst plus a maximum-size leg.
            fn sink_into_debt(&self, key: &ContractKey) {
                match self.budget.try_acquire(
                    key.id(),
                    RELAY_LEG,
                    &self.group.small_notify,
                    &self.group.large_notify,
                ) {
                    BudgetDecision::Ready(claim) => claim.commit_wire_bytes(64 * 1024 * 1024),
                    BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                        panic!("a full bucket admits a leg")
                    }
                }
                assert!(self.budget.is_deferred(key.id()));
            }

            async fn enqueue(&self, key: ContractKey, port: u16, bytes: usize) {
                self.enqueue_in(QueuedPayloadClass::Large, key, port, bytes)
                    .await;
            }

            async fn enqueue_in(
                &self,
                lane: QueuedPayloadClass,
                key: ContractKey,
                port: u16,
                bytes: usize,
            ) {
                let target = PeerKeyLocation::new(
                    crate::transport::TransportKeypair::new().public().clone(),
                    std::net::SocketAddr::from(([127, 0, 0, 1], port)),
                );
                self.queue
                    .enqueue_in_lane(
                        lane,
                        key,
                        target,
                        WrappedState::new(vec![1u8; bytes]),
                        super::super::no_fanout(),
                    )
                    .await;
            }

            async fn next_start(
                &mut self,
                within: Duration,
            ) -> Option<(ContractKey, u16, Duration)> {
                tokio::time::timeout(within, self.started.recv())
                    .await
                    .ok()
                    .flatten()
            }

            /// Legs of `a` and of `b` that start within `window`.
            async fn legs_started(
                &mut self,
                window: Duration,
                a: &ContractKey,
                b: &ContractKey,
            ) -> (usize, usize) {
                let end = tokio::time::Instant::now() + window;
                let (mut of_a, mut of_b) = (0, 0);
                while let Ok(Some((key, _, _))) =
                    tokio::time::timeout_at(end, self.started.recv()).await
                {
                    of_a += usize::from(key == *a);
                    of_b += usize::from(key == *b);
                }
                (of_a, of_b)
            }

            async fn stop(self) {
                self.group.shutdown();
                for worker in self.workers {
                    worker.await.expect("lane drain stopped cleanly");
                }
            }
        }

        /// #6854: a contract that has spent its burst fans a 5 MB update out
        /// over an idle 100 KB/s uplink at about one leg per 100 s. Before the
        /// idle share the first of these legs waited for hours of debt.
        /// FALSIFY: build the budget without `with_idle_share`.
        #[tokio::test(start_paused = true)]
        #[serial_test::serial(broadcast_queue_depth_gauge)]
        async fn large_update_uses_an_idle_uplink() {
            let mut rig = IdleRig::new();
            let key = contract(0xC1);
            rig.sink_into_debt(&key);
            for port in 1..=4 {
                rig.enqueue(key, port, RELAY_LEG).await;
            }
            let mut starts = Vec::new();
            for port in 1..=4 {
                let (_, sent_to, at) = rig
                    .next_start(Duration::from_secs(120))
                    .await
                    .expect("an idle uplink must carry the next leg");
                assert_eq!(sent_to, port, "legs of one contract go oldest first");
                starts.push(at);
            }
            assert!(starts[0] <= Duration::from_secs(6), "{starts:?}");
            assert!(
                starts[3] >= Duration::from_secs(300),
                "three legs of 100 s each must be repaid first: {starts:?}"
            );
            assert_eq!(
                rig.stats
                    .events_for_test(key.id())
                    .get(PropagationEvent::BudgetIdleSend),
                4
            );
            rig.stop().await;
        }

        /// Contention: contracts in debt take turns, so one with many queued
        /// legs does not hold up another, and a contract within its budget is
        /// not held up by either.
        #[tokio::test(start_paused = true)]
        #[serial_test::serial(broadcast_queue_depth_gauge)]
        async fn idle_uplink_is_shared_in_turns_and_yields_to_healthy_contracts() {
            let mut rig = IdleRig::new();
            let (greedy, other, healthy) = (contract(0xC2), contract(0xC3), contract(0xC4));
            rig.sink_into_debt(&greedy);
            rig.sink_into_debt(&other);
            for port in 1..=6 {
                rig.enqueue(greedy, port, RELAY_LEG).await;
            }
            for port in 11..=12 {
                rig.enqueue(other, port, RELAY_LEG).await;
            }
            let mut order = Vec::new();
            for turn in 0..5 {
                let (key, port, _) = rig
                    .next_start(Duration::from_secs(120))
                    .await
                    .expect("an idle uplink must carry the next leg");
                order.push(port);
                if turn == 1 {
                    assert_eq!(key, other);
                    // An idle leg is on the wire: a healthy contract's leg
                    // starts beside it at once.
                    rig.enqueue(healthy, 21, RELAY_LEG).await;
                    let (key, port, _) = rig
                        .next_start(Duration::from_millis(50))
                        .await
                        .expect("a healthy contract must not wait for an idle leg");
                    assert_eq!((key, port), (healthy, 21));
                }
            }
            assert_eq!(order, [1, 11, 2, 12, 3]);
            rig.stop().await;
        }

        /// A round of updates to many peers goes out at the full rate of the
        /// idle share, without a stop each time the round's own bytes fill a
        /// measurement. The next round, after a quiet pause, starts at once.
        /// FALSIFY: in `uplink_busy_for`, do not subtract `own_bytes`, or call every window
        /// older than `UPLINK_WINDOW_MAX` busy.
        #[tokio::test(start_paused = true)]
        #[serial_test::serial(broadcast_queue_depth_gauge)]
        async fn a_round_of_idle_legs_goes_out_without_a_stop() {
            const LEGS: u16 = 60;
            const LEG: usize = 10_000;
            let mut rig = IdleRig::new();
            let room = contract(0xCC);
            rig.sink_into_debt(&room);
            // 60 legs of 10 KB at 50 KB/s; the very first measurement is extra.
            for (round, allowed) in [(0, 15), (1, 13)] {
                let begun = tokio::time::Instant::now();
                for port in 1..=LEGS {
                    rig.enqueue_in(QueuedPayloadClass::Small, room, port, LEG)
                        .await;
                }
                for _ in 0..LEGS {
                    rig.next_start(Duration::from_secs(60))
                        .await
                        .expect("an idle uplink must carry the next leg");
                }
                let took = begun.elapsed();
                assert!(
                    took <= Duration::from_secs(allowed),
                    "round {round} took {took:?}"
                );
                tokio::time::sleep(Duration::from_secs(20)).await;
            }
            rig.stop().await;
        }

        /// A busy chat room's leg and a large website's leg.
        const ROOM_LEG: usize = 52_000;
        const SITE_LEG: usize = 600_000;

        /// Two contracts in debt, both with legs waiting all the time, get
        /// about the same bytes of the idle uplink, whatever the size of their
        /// legs. Taking turns per leg gave the larger one over 90% of them.
        /// FALSIFY: charge every idle turn the same.
        #[tokio::test(start_paused = true)]
        #[serial_test::serial(broadcast_queue_depth_gauge)]
        async fn idle_uplink_is_shared_by_bytes_not_by_legs() {
            let mut rig = IdleRig::new();
            let (room, site) = (contract(0xC6), contract(0xC7));
            rig.sink_into_debt(&room);
            rig.sink_into_debt(&site);
            for port in 1..=20 {
                rig.enqueue(site, port, SITE_LEG).await;
            }
            for port in 101..=300 {
                rig.enqueue_in(QueuedPayloadClass::Small, room, port, ROOM_LEG)
                    .await;
            }
            let (rooms, sites) = rig
                .legs_started(Duration::from_secs(200), &room, &site)
                .await;
            assert!(rooms < 200 && sites < 20, "both must stay backlogged");
            assert!(sites >= 3, "too few legs to judge: {rooms} and {sites}");
            assert!(
                (rooms * ROOM_LEG).abs_diff(sites * SITE_LEG) <= SITE_LEG + ROOM_LEG,
                "{rooms} room legs and {sites} site legs are not equal shares"
            );
            rig.stop().await;
        }

        /// A contract whose legs are a hundred times larger still gets its
        /// turn while the other always has a leg waiting: after its own last
        /// leg's bytes, and no later.
        #[tokio::test(start_paused = true)]
        #[serial_test::serial(broadcast_queue_depth_gauge)]
        async fn very_large_legs_still_get_idle_turns() {
            let mut rig = IdleRig::new();
            let (room, site) = (contract(0xC8), contract(0xC9));
            rig.sink_into_debt(&room);
            rig.sink_into_debt(&site);
            for port in 1..=3 {
                rig.enqueue(site, port, RELAY_LEG).await;
            }
            // Within the queue's depth, or the oldest would be evicted.
            for port in 101..=300 {
                rig.enqueue_in(QueuedPayloadClass::Small, room, port, ROOM_LEG)
                    .await;
            }
            let (mut site_legs, mut rooms_between) = (0, Vec::new());
            let mut rooms = 0;
            while site_legs < 3 {
                let (key, _, _) = rig
                    .next_start(Duration::from_secs(120))
                    .await
                    .expect("an idle uplink must carry the next leg");
                if key == site {
                    site_legs += 1;
                    rooms_between.push(std::mem::take(&mut rooms));
                } else {
                    rooms += 1;
                }
            }
            let fair = RELAY_LEG / ROOM_LEG;
            for between in &rooms_between[1..] {
                assert!(
                    (fair - 1..=fair + 2).contains(between),
                    "{rooms_between:?} room legs before each site leg, expected about {fair}"
                );
            }
            rig.stop().await;
        }

        /// A contract that sent nothing while another used the idle uplink has
        /// saved up no credit: from its return on they share equally.
        /// FALSIFY: in `idle_start`, leave out the clock.
        #[tokio::test(start_paused = true)]
        #[serial_test::serial(broadcast_queue_depth_gauge)]
        async fn a_returning_contract_has_no_saved_idle_credit() {
            let mut rig = IdleRig::new();
            let (room, site) = (contract(0xCA), contract(0xCB));
            rig.sink_into_debt(&room);
            rig.sink_into_debt(&site);
            for port in 1..=40 {
                rig.enqueue(site, port, SITE_LEG).await;
            }
            let (_, alone) = rig
                .legs_started(Duration::from_secs(200), &room, &site)
                .await;
            assert!(alone >= 8, "the site must get well ahead: {alone} legs");
            for port in 101..=300 {
                rig.enqueue_in(QueuedPayloadClass::Small, room, port, ROOM_LEG)
                    .await;
            }
            let (rooms, sites) = rig
                .legs_started(Duration::from_secs(150), &room, &site)
                .await;
            assert!(
                (rooms * ROOM_LEG).abs_diff(sites * SITE_LEG) <= SITE_LEG + ROOM_LEG,
                "{rooms} room legs and {sites} site legs are not equal shares"
            );
            rig.stop().await;
        }

        /// While other traffic uses half the cap or more, a contract in debt
        /// stays paced; when that stops, its leg goes.
        #[tokio::test(start_paused = true)]
        #[serial_test::serial(broadcast_queue_depth_gauge)]
        async fn a_busy_uplink_keeps_a_contract_in_debt_paced() {
            let mut rig = IdleRig::new();
            let key = contract(0xC5);
            rig.sink_into_debt(&key);
            let sent = Arc::clone(&rig.sent);
            let other_traffic = tokio::spawn(async move {
                loop {
                    sent.fetch_add(RELAY_CAP as u64 * 6 / 100, Ordering::Relaxed);
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            });
            rig.enqueue(key, 1, RELAY_LEG).await;
            assert!(
                rig.next_start(Duration::from_secs(300)).await.is_none(),
                "60% of the cap is in use"
            );
            other_traffic.abort();
            assert!(rig.next_start(Duration::from_secs(10)).await.is_some());
            rig.stop().await;
        }

        /// The next idle leg waits for the one being sent, even when its bytes
        /// are long repaid (a peer reading slowly), and starts once that send
        /// gives up its lane.
        #[tokio::test(start_paused = true)]
        #[serial_test::serial(broadcast_queue_depth_gauge)]
        async fn idle_slot_is_held_with_the_lane_permit() {
            let budget = Arc::new(
                BroadcastBudget::new(Arc::new(crate::util::time_source::InstantTimeSrc::new()))
                    .with_idle_share(|| 0),
            );
            let key = contract(0xC6);
            let (notify, pool) = (Arc::new(Notify::new()), Arc::new(Semaphore::new(2)));
            match budget.try_acquire(key.id(), 1, &notify, &notify) {
                BudgetDecision::Ready(claim) => claim.commit_wire_bytes(100 * 1024 * 1024),
                BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                    panic!("a full bucket admits a leg")
                }
            }
            assert_ne!(budget.idle_check(), IdleCheck::Open);
            tokio::time::sleep(Duration::from_secs(2)).await;
            let BudgetDecision::Ready(mut claim) =
                budget.try_acquire_idle(key.id(), RELAY_LEG, &notify, &notify)
            else {
                panic!("the uplink is idle")
            };
            let mut permit = SendLanePermit::new(
                QueuedPayloadClass::Large,
                pool.clone().acquire_owned().await.expect("open"),
                pool.clone(),
                pool.clone(),
                pool.clone(),
            );
            permit.idle_slot = claim.take_idle_slot();
            // Parked for an offer, the send has no lane permit and its bytes
            // are not charged yet, but the slot stays taken.
            let park_slot = permit.try_park_for_offer().expect("parking is free");
            assert_eq!(budget.idle_check(), IdleCheck::NotYet { wake_in: None });
            permit.restore_after_offer(RELAY_LEG, park_slot).await;
            claim.commit_wire_bytes(1);
            let (_never_done, done) = tokio::sync::oneshot::channel::<()>();
            let send = tokio::spawn(super::super::await_stream_completion_releasing_permit(
                done,
                Some(permit),
                super::super::stream_completion_timeout(RELAY_LEG as u64),
            ));
            tokio::time::sleep(super::super::STREAM_PERMIT_HOLD - Duration::from_secs(1)).await;
            assert_eq!(budget.idle_check(), IdleCheck::NotYet { wake_in: None });
            tokio::time::sleep(Duration::from_secs(2)).await;
            assert!(!send.is_finished(), "the send itself is still waiting");
            assert_eq!(budget.idle_check(), IdleCheck::Open);
            send.abort();
        }

        /// A stream tells its idle slot when it starts, so one that fails at
        /// once leaves nothing behind that could hide other traffic.
        /// FALSIFY: in `await_stream_completion_releasing_permit`, do not call
        /// `stream_started`.
        #[tokio::test(start_paused = true)]
        async fn a_failed_stream_does_not_hide_traffic_from_the_idle_share() {
            let sent = Arc::new(std::sync::atomic::AtomicU64::new(0));
            let counter = Arc::clone(&sent);
            let budget = Arc::new(
                BroadcastBudget::new(Arc::new(crate::util::time_source::InstantTimeSrc::new()))
                    .with_idle_share(move || counter.load(Ordering::Relaxed)),
            );
            let key = contract(0xC7);
            let (notify, pool) = (Arc::new(Notify::new()), Arc::new(Semaphore::new(2)));
            match budget.try_acquire(key.id(), 1, &notify, &notify) {
                BudgetDecision::Ready(claim) => claim.commit_wire_bytes(100 * 1024 * 1024),
                BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                    panic!("a full bucket admits a leg")
                }
            }
            assert_ne!(budget.idle_check(), IdleCheck::Open);
            tokio::time::sleep(Duration::from_secs(2)).await;
            let BudgetDecision::Ready(mut claim) =
                budget.try_acquire_idle(key.id(), RELAY_LEG, &notify, &notify)
            else {
                panic!("the uplink is idle")
            };
            let mut permit = SendLanePermit::new(
                QueuedPayloadClass::Large,
                pool.clone().acquire_owned().await.expect("open"),
                pool.clone(),
                pool.clone(),
                pool.clone(),
            );
            permit.idle_slot = claim.take_idle_slot();
            claim.commit_wire_bytes(2_000_000);
            let (failed, done) = tokio::sync::oneshot::channel::<()>();
            drop(failed);
            let outcome = super::super::await_stream_completion_releasing_permit(
                done,
                Some(permit),
                super::super::stream_completion_timeout(2_000_000),
            );
            assert!(matches!(outcome.await, Ok(Err(_))));
            // Repaid after 4 s. Without a cap, 500 KB/s counts as busy.
            tokio::time::sleep(Duration::from_secs(6)).await;
            sent.fetch_add(4_000_000, Ordering::Relaxed);
            assert_ne!(budget.idle_check(), IdleCheck::Open);
        }

        /// `pop_idle` yields to a sendable entry in the other lane, gives the
        /// turn to the oldest entry over both lanes, and passes over a lane
        /// with no free permit.
        #[tokio::test(start_paused = true)]
        async fn pop_idle_considers_both_lanes() {
            let spacing = test_spacing();
            let budget = Arc::new(
                BroadcastBudget::new(Arc::new(crate::util::time_source::InstantTimeSrc::new()))
                    .with_idle_share(|| 0),
            );
            let notify = Arc::new(Notify::new());
            let (in_large, in_small, healthy) = (contract(0xD1), contract(0xD2), contract(0xD3));
            for key in [&in_large, &in_small] {
                match budget.try_acquire(key.id(), 1, &notify, &notify) {
                    BudgetDecision::Ready(claim) => claim.commit_wire_bytes(100 * 1024 * 1024),
                    BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                        panic!("a full bucket admits a leg")
                    }
                }
            }
            let mut queue = QueueState::new();
            for (seq, key, lane) in [
                (0, in_large, QueuedPayloadClass::Large),
                (1, in_small, QueuedPayloadClass::Small),
                (2, healthy, QueuedPayloadClass::Small),
            ] {
                let target = PeerKeyLocation::random();
                let new_state = WrappedState::new(vec![1u8; 100 * 1024]);
                queue.push_new(
                    (key, target.clone()),
                    BroadcastEntry {
                        key,
                        target,
                        state_size: new_state.size(),
                        new_state,
                        fanout: super::super::no_fanout(),
                        lane,
                        seq,
                    },
                );
            }
            assert_ne!(budget.idle_check(), IdleCheck::Open);
            tokio::time::sleep(Duration::from_secs(2)).await;

            let now = Instant::now();
            let popped = |found: PopIdle| match found {
                PopIdle::Ready(entry) => Some(entry.key),
                PopIdle::NotNow { .. } => None,
            };
            let (small, large) = (QueuedPayloadClass::Small, QueuedPayloadClass::Large);
            assert_eq!(
                popped(queue.pop_idle(large, now, &spacing, &budget, |_| true)),
                None,
                "the small lane holds an entry within its budget"
            );
            assert!(matches!(
                queue.pop_ready(small, now, &spacing, &budget),
                PopReady::Ready { entry, .. } if entry.key == healthy
            ));
            assert_eq!(
                popped(queue.pop_idle(small, now, &spacing, &budget, |_| true)),
                None,
                "the older entry is in the large lane"
            );
            assert_eq!(
                popped(queue.pop_idle(small, now, &spacing, &budget, |lane| lane == small)),
                Some(in_small),
                "a lane with no permit does not hold the turn"
            );
            assert_eq!(
                popped(queue.pop_idle(large, now, &spacing, &budget, |_| true)),
                Some(in_large)
            );
        }

        /// The node's own budget must be built with the idle share, reading
        /// the socket-level byte counter.
        #[test]
        fn node_budget_is_built_with_the_idle_share() {
            let src = include_str!("../op_state_manager.rs");
            let start = src
                .find("broadcast_budget: Arc::new(")
                .expect("OpManager builds the broadcast budget");
            let built: String = src[start..]
                .split("update_propagation_stats")
                .next()
                .expect("split yields a first part")
                .split_whitespace()
                .collect();
            assert!(
                built.contains(
                    ".with_idle_share(||crate::transport::TRANSPORT_METRICS.cumulative_bytes_sent())"
                ),
                "{built}"
            );
        }

        /// #6695 / #6592 / #6841: after a relay commits a maximum-size leg into
        /// `-50 MiB` debt on a default 1 MB/s peer, a queued large-lane update is
        /// deferred and then superseded in place by an 8-byte tombstone (re-laned
        /// to Small). The tombstone takes the small-leg fast path and is
        /// delivered at once; before #6841 it waited out the debt (~2,621 s at
        /// 20,000 B/s). The superseded large update is never sent. (The
        /// 20,000 B/s debt-clearing time itself is pinned by
        /// `a_maximum_size_relay_debt_clears_in_the_expected_time`.)
        /// FALSIFY: set `SMALL_LEG_BYTES` to 0 and the tombstone is not
        /// delivered within 1 s.
        #[tokio::test(start_paused = true)]
        #[serial_test::serial(broadcast_queue_depth_gauge)]
        async fn tombstone_supersedes_queued_large_update_and_skips_50mib_debt() {
            use crate::node::network_bridge::broadcast_budget::DEFAULT_CONTRACT_BURST_BYTES;
            use crate::transport::global_bandwidth::GlobalBandwidthManager;

            let spacing = test_spacing();
            let budget = Arc::new(BroadcastBudget::new(Arc::new(
                crate::util::time_source::InstantTimeSrc::new(),
            )));
            let mgr = Arc::new(GlobalBandwidthManager::new(
                crate::config::DEFAULT_PEER_TOTAL_BANDWIDTH_LIMIT,
                None,
            ));
            budget.attach_global_bandwidth(Arc::clone(&mgr));
            let queue =
                BroadcastQueue::with_spacing_and_budget(Arc::clone(&spacing), Arc::clone(&budget));
            let group = LaneGroup {
                small_pool: Arc::new(Semaphore::new(4)),
                large_pool: Arc::new(Semaphore::new(2)),
                upgrade_slots: Arc::new(Semaphore::new(super::super::MAX_PARKED_LANE_UPGRADES)),
                small_notify: queue.small_notify.clone(),
                large_notify: queue.large_notify.clone(),
                spacing,
                budget: Arc::clone(&budget),
                propagation_sink: None,
                max_queue_depth: DEFAULT_MAX_QUEUE_DEPTH,
            };

            let cid_key = contract(0x95);
            let peer = PeerKeyLocation::new(
                crate::transport::TransportKeypair::new().public().clone(),
                std::net::SocketAddr::from(([127, 0, 0, 1], 47695)),
            );

            // Spend the full 64 MiB burst plus a 50 MiB max-size leg so the
            // contract sits at the -50 MiB debt floor.
            let max_debt: usize = 50 * 1024 * 1024;
            match budget.try_acquire(
                cid_key.id(),
                max_debt,
                &group.small_notify,
                &group.large_notify,
            ) {
                BudgetDecision::Ready(claim) => {
                    claim.commit_wire_bytes(DEFAULT_CONTRACT_BURST_BYTES as usize + max_debt);
                }
                BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                    panic!("full bucket must admit initial max-size leg")
                }
            }
            assert!(budget.is_deferred(cid_key.id()));

            let (tx, mut rx) =
                tokio::sync::mpsc::unbounded_channel::<(QueuedPayloadClass, usize)>();
            let tx_large = tx.clone();
            let w_large = tokio::spawn(drain_lane(
                QueuedPayloadClass::Large,
                queue.queue.clone(),
                group.clone(),
                move |entry: BroadcastEntry, scheduling: QueueScheduling| {
                    let tx = tx_large.clone();
                    async move {
                        scheduling.budget_claim.commit_wire_bytes(entry.state_size);
                        let _ignored = tx.send((QueuedPayloadClass::Large, entry.state_size));
                    }
                },
            ));
            let w_small = tokio::spawn(drain_lane(
                QueuedPayloadClass::Small,
                queue.queue.clone(),
                group.clone(),
                move |entry: BroadcastEntry, scheduling: QueueScheduling| {
                    let tx = tx.clone();
                    async move {
                        scheduling.budget_claim.commit_wire_bytes(entry.state_size);
                        let _ignored = tx.send((QueuedPayloadClass::Small, entry.state_size));
                    }
                },
            ));

            // 1. Enqueue a Large-lane update while in -50 MiB debt and let the
            //    worker scan and defer it.
            let large_enq = queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Large,
                    cid_key,
                    peer.clone(),
                    WrappedState::new(vec![1u8; 64 * 1024]),
                    super::super::no_fanout(),
                )
                .await;
            assert!(!large_enq.superseded);
            tokio::time::sleep(Duration::from_secs(5)).await;
            assert!(
                rx.try_recv().is_err(),
                "large update must remain deferred while in -50 MiB debt"
            );

            // 2. An 8-byte tombstone supersedes the queued large update in place
            //    and re-lanes it into Small.
            let tomb_enq = queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Small,
                    cid_key,
                    peer.clone(),
                    WrappedState::new(vec![0u8; 8]),
                    super::super::no_fanout(),
                )
                .await;
            assert!(
                tomb_enq.superseded,
                "tombstone must supersede the deferred large update"
            );

            // 3. #6841: the 8-byte tombstone takes the small-leg fast path and
            //    goes out at once instead of waiting out the 50 MiB debt
            //    (2621.44 s at 20,000 B/s before the fast path).
            let delivered = tokio::time::timeout(Duration::from_secs(1), rx.recv())
                .await
                .expect("tombstone must take the small-leg fast path despite 50 MiB debt")
                .expect("channel open");
            assert_eq!(delivered, (QueuedPayloadClass::Small, 8));

            // 4. The superseded large update never goes out, even after the
            //    debt has cleared.
            tokio::time::sleep(Duration::from_secs(2700)).await;
            assert!(
                rx.try_recv().is_err(),
                "the superseded large update must never be sent"
            );

            group.shutdown();
            w_large.await.expect("large worker stopped");
            w_small.await.expect("small worker stopped");
        }

        /// #6841: `pop_ready` must not let a deferred LARGE entry of a contract
        /// block a SMALL entry of the same contract for another peer in the same
        /// scan (the skip map blocks only sizes above `SMALL_LEG_BYTES`), while
        /// the large entry stays paced until the debt clears. FALSIFY: store `0`
        /// in the skip map for every `Deferred` (the pre-#6841 behaviour) and the
        /// small leg is not delivered within 1 s.
        #[tokio::test(start_paused = true)]
        #[serial_test::serial(broadcast_queue_depth_gauge)]
        async fn deferred_large_leg_does_not_block_small_leg_of_same_contract_to_other_peer() {
            let spacing = test_spacing();
            // 8 KiB burst at 4096 B/s: one 16 KiB leg leaves 8 KiB of debt (2 s).
            let budget = Arc::new(BroadcastBudget::with_limits(
                Arc::new(crate::util::time_source::InstantTimeSrc::new()),
                4096.0,
                8192.0,
            ));
            let queue =
                BroadcastQueue::with_spacing_and_budget(Arc::clone(&spacing), Arc::clone(&budget));
            let group = LaneGroup {
                small_pool: Arc::new(Semaphore::new(4)),
                large_pool: Arc::new(Semaphore::new(2)),
                upgrade_slots: Arc::new(Semaphore::new(super::super::MAX_PARKED_LANE_UPGRADES)),
                small_notify: queue.small_notify.clone(),
                large_notify: queue.large_notify.clone(),
                spacing,
                budget: Arc::clone(&budget),
                propagation_sink: None,
                max_queue_depth: DEFAULT_MAX_QUEUE_DEPTH,
            };
            let c = contract(0x97);
            let peer = |port: u16| {
                PeerKeyLocation::new(
                    crate::transport::TransportKeypair::new().public().clone(),
                    std::net::SocketAddr::from(([127, 0, 0, 1], port)),
                )
            };
            let (p0, pa, pb) = (peer(47697), peer(47698), peer(47699));
            const BIG: usize = 16 * 1024;

            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<(PeerKeyLocation, usize)>();
            let worker = tokio::spawn(drain_lane(
                QueuedPayloadClass::Small,
                queue.queue.clone(),
                group.clone(),
                move |entry: BroadcastEntry, scheduling: QueueScheduling| {
                    let tx = tx.clone();
                    async move {
                        scheduling.budget_claim.commit_wire_bytes(entry.state_size);
                        drop(tx.send((entry.target, entry.state_size)));
                    }
                },
            ));

            // Put the contract 8 KiB in debt.
            queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Small,
                    c,
                    p0.clone(),
                    WrappedState::new(vec![1u8; BIG]),
                    super::super::no_fanout(),
                )
                .await;
            let first = tokio::time::timeout(Duration::from_secs(1), rx.recv())
                .await
                .expect("first leg goes out on the full bucket")
                .expect("channel open");
            assert_eq!(first, (p0, BIG));
            assert!(budget.is_deferred(c.id()));

            // Large entry to peer A queued FIRST (older in scan order), then a
            // small entry to peer B. Same contract, same lane.
            queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Small,
                    c,
                    pa.clone(),
                    WrappedState::new(vec![2u8; BIG]),
                    super::super::no_fanout(),
                )
                .await;
            queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Small,
                    c,
                    pb.clone(),
                    WrappedState::new(vec![0xffu8; 8]),
                    super::super::no_fanout(),
                )
                .await;

            let second = tokio::time::timeout(Duration::from_secs(1), rx.recv())
                .await
                .expect("small leg must not be blocked by the deferred large leg")
                .expect("channel open");
            assert_eq!(second, (pb, 8));
            assert!(
                rx.try_recv().is_err(),
                "large leg must still be paced while the contract is in debt"
            );

            // The large leg goes out once the 8 KiB debt clears (2 s, plus up to
            // MAX_WAKE_POLL_INTERVAL for the lane's wake timer).
            let third = tokio::time::timeout(Duration::from_secs(8), rx.recv())
                .await
                .expect("large leg must be delivered once the debt clears")
                .expect("channel open");
            assert_eq!(third, (pa, BIG));

            group.shutdown();
            worker.await.expect("worker stopped cleanly");
        }

        /// #6841 regression: a tiny update behind ONE 5 MB leg on a relay with
        /// a 100 KB/s upload cap. Per-contract rate = max(2% x cap, 4 KiB/s
        /// floor) = 4096 B/s, burst = max(100 s x cap, 512 s x rate) = 10 MB. A
        /// relay that fanned a 5 MB state out to two co-hosts (10 MB, the whole
        /// burst) and then sent one more 5 MB leg sits 5,000,040 B in debt.
        /// Before the small-leg fast path, a later 8-byte tombstone waited out
        /// that debt: 5,000,040 / 4096 = ~1221 s (~20 min). Now it supersedes
        /// the queued stale state and goes out at once, and the stale state is
        /// never sent. FALSIFY: set `SMALL_LEG_BYTES` to 0 and the tombstone is
        /// still held after 1 s.
        #[tokio::test(start_paused = true)]
        #[serial_test::serial(broadcast_queue_depth_gauge)]
        async fn tombstone_behind_5mb_debt_takes_small_leg_fast_path_on_100kbps_relay() {
            use crate::transport::global_bandwidth::GlobalBandwidthManager;

            const CAP: usize = 100_000;
            const BURST: usize = 10_000_000; // 100 s x CAP
            const LEG: usize = 5_000_040; // 5 MB state + 8-byte version header framing
            const RATE: f64 = 4096.0; // floor binds: 2% x CAP = 2000 B/s

            let spacing = test_spacing();
            let budget = Arc::new(BroadcastBudget::new(Arc::new(
                crate::util::time_source::InstantTimeSrc::new(),
            )));
            let mgr = Arc::new(GlobalBandwidthManager::new(CAP, None));
            budget.attach_global_bandwidth(Arc::clone(&mgr));
            assert_eq!(budget.effective_limits(), (RATE, BURST as f64));
            let queue =
                BroadcastQueue::with_spacing_and_budget(Arc::clone(&spacing), Arc::clone(&budget));
            let group = LaneGroup {
                small_pool: Arc::new(Semaphore::new(4)),
                large_pool: Arc::new(Semaphore::new(2)),
                upgrade_slots: Arc::new(Semaphore::new(super::super::MAX_PARKED_LANE_UPGRADES)),
                small_notify: queue.small_notify.clone(),
                large_notify: queue.large_notify.clone(),
                spacing,
                budget: Arc::clone(&budget),
                propagation_sink: None,
                max_queue_depth: DEFAULT_MAX_QUEUE_DEPTH,
            };

            let cid_key = contract(0x96);
            let peer = PeerKeyLocation::new(
                crate::transport::TransportKeypair::new().public().clone(),
                std::net::SocketAddr::from(([127, 0, 0, 1], 47696)),
            );

            // Two 5 MB legs spent the 10 MB burst; a third 5 MB leg went out on
            // the last of it and left the contract LEG bytes in debt.
            match budget.try_acquire(cid_key.id(), LEG, &group.small_notify, &group.large_notify) {
                BudgetDecision::Ready(claim) => claim.commit_wire_bytes(BURST + LEG),
                BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                    panic!("full bucket must admit the first leg")
                }
            }
            assert!(budget.is_deferred(cid_key.id()));

            let (tx, mut rx) =
                tokio::sync::mpsc::unbounded_channel::<(QueuedPayloadClass, usize)>();
            let tx_large = tx.clone();
            let w_large = tokio::spawn(drain_lane(
                QueuedPayloadClass::Large,
                queue.queue.clone(),
                group.clone(),
                move |entry: BroadcastEntry, scheduling: QueueScheduling| {
                    let tx = tx_large.clone();
                    async move {
                        scheduling.budget_claim.commit_wire_bytes(entry.state_size);
                        let _ignored = tx.send((QueuedPayloadClass::Large, entry.state_size));
                    }
                },
            ));
            let w_small = tokio::spawn(drain_lane(
                QueuedPayloadClass::Small,
                queue.queue.clone(),
                group.clone(),
                move |entry: BroadcastEntry, scheduling: QueueScheduling| {
                    let tx = tx.clone();
                    async move {
                        scheduling.budget_claim.commit_wire_bytes(entry.state_size);
                        let _ignored = tx.send((QueuedPayloadClass::Small, entry.state_size));
                    }
                },
            ));

            // A newer large state for the same peer is queued and deferred.
            let large_enq = queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Large,
                    cid_key,
                    peer.clone(),
                    WrappedState::new(vec![3u8; 64 * 1024]),
                    super::super::no_fanout(),
                )
                .await;
            assert!(!large_enq.superseded);
            tokio::time::sleep(Duration::from_secs(5)).await;
            assert!(
                rx.try_recv().is_err(),
                "large state must be deferred while in debt"
            );

            // The tombstone REPLACES the queued stale state (only one leg will go)...
            let tomb_enq = queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Small,
                    cid_key,
                    peer.clone(),
                    WrappedState::new(vec![0xffu8; 8]),
                    super::super::no_fanout(),
                )
                .await;
            assert!(
                tomb_enq.superseded,
                "tombstone must supersede the deferred state"
            );

            // ...and goes out at once through the small-leg fast path.
            let delivered = tokio::time::timeout(Duration::from_secs(1), rx.recv())
                .await
                .expect("tombstone must not wait out the 5 MB debt")
                .expect("channel open");
            assert_eq!(delivered, (QueuedPayloadClass::Small, 8));

            // The fast path did not touch the main bucket: still in debt.
            assert!(budget.is_deferred(cid_key.id()));

            // The superseded large state never goes out, not even after the
            // debt (5,000,040 / 4096 = ~1221 s) has cleared.
            tokio::time::sleep(Duration::from_secs_f64(LEG as f64 / RATE + 60.0)).await;
            assert!(
                rx.try_recv().is_err(),
                "the superseded large state must never be sent"
            );

            group.shutdown();
            w_large.await.expect("large worker stopped");
            w_small.await.expect("small worker stopped");
        }

        /// #5057: under queue capacity pressure, non-active entries belonging to
        /// a budget-paced contract are evicted before both unheld and `#5842`
        /// spacing-held healthy entries, across both Small and Large lanes, while
        /// active in-flight budget-paced entries are skipped by tier 1.
        #[test]
        fn capacity_eviction_sheds_budget_paced_contract_before_healthy() {
            let spacing = test_spacing();
            let clock = crate::util::time_source::SharedMockTimeSource::new();
            let budget = Arc::new(BroadcastBudget::with_limits(
                Arc::new(clock),
                4096.0,
                4096.0,
            ));
            let (ns, nl) = (Arc::new(Notify::new()), Arc::new(Notify::new()));

            let paced = contract(0xC1);
            let healthy_unheld = contract(0xD2);
            let healthy_spaced = contract(0xD3);
            // Put `paced` in debt.
            if let BudgetDecision::Ready(claim) =
                budget.try_acquire(paced.id(), 20 * 1024, &ns, &nl)
            {
                claim.commit_wire_bytes(20 * 1024);
            }
            assert!(budget.is_deferred(paced.id()));

            let distinct = |port: u16| {
                PeerKeyLocation::new(
                    crate::transport::TransportKeypair::new().public().clone(),
                    std::net::SocketAddr::from(([127, 0, 0, 1], port)),
                )
            };
            let p_unheld = distinct(47510);
            let p_spaced = distinct(47511);
            let p_paced_active = distinct(47512);
            let p_paced_large = distinct(47513);

            // Stamp `#5842` spacing on `healthy_spaced`.
            spacing.record_sent(
                healthy_spaced.id(),
                &PeerKey::from(p_spaced.pub_key().clone()),
            );

            let mut q = QueueState::new();
            // seq 0: healthy unheld (Small)
            q.push_new(
                (healthy_unheld, p_unheld.clone()),
                BroadcastEntry {
                    key: healthy_unheld,
                    target: p_unheld,
                    new_state: state(1),
                    fanout: super::super::no_fanout(),
                    state_size: 1,
                    lane: QueuedPayloadClass::Small,
                    seq: 0,
                },
            );
            // seq 1: healthy `#5842` spacing-held (Small)
            q.push_new(
                (healthy_spaced, p_spaced.clone()),
                BroadcastEntry {
                    key: healthy_spaced,
                    target: p_spaced,
                    new_state: state(1),
                    fanout: super::super::no_fanout(),
                    state_size: 1,
                    lane: QueuedPayloadClass::Small,
                    seq: 1,
                },
            );
            // seq 2: paced contract, marked ACTIVE (in-flight -> must be skipped by tier 1!).
            // Too big for the small-leg fast path, so only being active protects it.
            q.push_new(
                (paced, p_paced_active.clone()),
                BroadcastEntry {
                    key: paced,
                    target: p_paced_active.clone(),
                    new_state: state(SMALL_LEG_BYTES + 1),
                    fanout: super::super::no_fanout(),
                    state_size: SMALL_LEG_BYTES + 1,
                    lane: QueuedPayloadClass::Small,
                    seq: 2,
                },
            );
            assert!(q.track_active((paced, p_paced_active.clone())));
            // seq 3: paced contract in LARGE lane, not active, too big for the
            // small-leg fast path -> tier 1 must pick this!
            q.push_new(
                (paced, p_paced_large.clone()),
                BroadcastEntry {
                    key: paced,
                    target: p_paced_large.clone(),
                    new_state: state(SMALL_LEG_BYTES + 1),
                    fanout: super::super::no_fanout(),
                    state_size: SMALL_LEG_BYTES + 1,
                    lane: QueuedPayloadClass::Large,
                    seq: 3,
                },
            );

            let evicted1 = q
                .evict_oldest(Instant::now(), &spacing, &budget)
                .expect("queue not empty");
            assert_eq!(
                (evicted1.key, evicted1.target),
                (paced, p_paced_large),
                "tier 1 must evict non-active paced Large-lane entry before older healthy and active paced entries"
            );

            // Next eviction: only remaining paced entry is active, so tier 2
            // must evict `healthy_unheld` (skipping `#5842` spacing-held `healthy_spaced`).
            let evicted2 = q
                .evict_oldest(Instant::now(), &spacing, &budget)
                .expect("queue not empty");
            assert_eq!(
                evicted2.key, healthy_unheld,
                "tier 2 must evict unheld healthy entry when no non-active paced entry remains"
            );
            assert_eq!(q.len(), 2);
            q.untrack_active(&(paced, p_paced_active));
        }

        /// A contract in debt, and a queue holding one entry per `(contract,
        /// size)` given, oldest first, in the lane its size calls for.
        fn queue_with_contract_in_debt(
            in_debt: ContractKey,
            entries: &[(ContractKey, usize)],
        ) -> (QueueState, Arc<BroadcastBudget>) {
            let budget = Arc::new(BroadcastBudget::with_limits(
                Arc::new(crate::util::time_source::SharedMockTimeSource::new()),
                4096.0,
                4096.0,
            ));
            let (ns, nl) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
            let BudgetDecision::Ready(claim) =
                budget.try_acquire(in_debt.id(), 5_000_000, &ns, &nl)
            else {
                panic!("a full bucket must admit the first leg");
            };
            claim.commit_wire_bytes(5_000_000);
            assert!(budget.is_deferred(in_debt.id()));

            let mut q = QueueState::new();
            for (seq, &(key, state_size)) in entries.iter().enumerate() {
                let target = PeerKeyLocation::new(
                    crate::transport::TransportKeypair::new().public().clone(),
                    std::net::SocketAddr::from(([127, 0, 0, 1], 47520 + seq as u16)),
                );
                let lane = classify_payload_lane(state_size, false);
                q.push_new(
                    (key, target.clone()),
                    BroadcastEntry {
                        key,
                        target,
                        new_state: state(state_size),
                        fanout: super::super::no_fanout(),
                        state_size,
                        lane,
                        seq: seq as u64,
                    },
                );
            }
            (q, budget)
        }

        fn evict_all(q: &mut QueueState, budget: &BroadcastBudget) -> Vec<(ContractKey, usize)> {
            let spacing = test_spacing();
            std::iter::from_fn(|| q.evict_oldest(Instant::now(), &spacing, budget))
                .map(|entry| (entry.key, entry.state_size))
                .collect()
        }

        /// A small leg of a contract in debt may be sent at once (#6841), so a
        /// full queue must not treat it as paced: the contract's larger legs go
        /// first, in either lane, then the rest oldest first. Covers both sides
        /// of `SMALL_LEG_BYTES`. Before the fix the tombstone was dropped first.
        #[test]
        fn capacity_eviction_keeps_small_leg_that_may_bypass_its_contracts_debt() {
            let (in_debt, healthy) = (contract(0xE1), contract(0xE2));
            let (mut q, budget) = queue_with_contract_in_debt(
                in_debt,
                &[
                    (healthy, 1),
                    (in_debt, 8),
                    (in_debt, SMALL_LEG_BYTES),
                    (in_debt, SMALL_LEG_BYTES + 1),
                    (
                        in_debt,
                        super::super::BROADCAST_QUEUE_PAYLOAD_SIZE_THRESHOLD,
                    ),
                ],
            );
            assert_eq!(
                evict_all(&mut q, &budget),
                [
                    (in_debt, SMALL_LEG_BYTES + 1),
                    (
                        in_debt,
                        super::super::BROADCAST_QUEUE_PAYLOAD_SIZE_THRESHOLD
                    ),
                    (healthy, 1),
                    (in_debt, 8),
                    (in_debt, SMALL_LEG_BYTES),
                ]
            );
        }

        /// A small leg waiting for another small leg of its contract to finish
        /// is next to go, not paced.
        #[test]
        fn capacity_eviction_keeps_small_leg_serialized_behind_another() {
            let (in_debt, healthy) = (contract(0xE3), contract(0xE4));
            let (mut q, budget) =
                queue_with_contract_in_debt(in_debt, &[(healthy, 1), (in_debt, 8)]);
            let (ns, nl) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
            let in_flight = budget.try_acquire(in_debt.id(), 8, &ns, &nl);
            assert!(matches!(in_flight, BudgetDecision::Ready(_)));
            assert!(matches!(
                budget.try_acquire(in_debt.id(), 8, &ns, &nl),
                BudgetDecision::InFlightSerialized
            ));
            assert_eq!(evict_all(&mut q, &budget), [(healthy, 1), (in_debt, 8)]);
        }

        /// The small allowance protects only as many queued small legs as it can
        /// pay for (64 KiB: 16 legs of 4 KiB). The rest of a wide fan-out is
        /// paced, and is shed before an older healthy entry.
        #[test]
        fn capacity_eviction_sheds_small_legs_beyond_the_small_allowance() {
            let (in_debt, healthy) = (contract(0xE7), contract(0xE8));
            let mut entries = vec![(healthy, 1)];
            entries.extend([(in_debt, SMALL_LEG_BYTES); 19]);
            let (mut q, budget) = queue_with_contract_in_debt(in_debt, &entries);
            let spacing = test_spacing();
            let evicted: Vec<u64> = (0..5)
                .map(|_| {
                    q.evict_oldest(Instant::now(), &spacing, &budget)
                        .expect("queue not empty")
                        .seq
                })
                .collect();
            // seq 0 is the healthy entry, 1 to 16 are the covered legs.
            assert_eq!(evicted, [17, 18, 19, 0, 1]);
        }

        /// Once a contract in debt has used up its small-leg allowance too, its
        /// small legs are paced and are shed before older healthy entries.
        #[test]
        fn capacity_eviction_sheds_small_leg_once_small_allowance_is_spent() {
            let (in_debt, healthy) = (contract(0xE5), contract(0xE6));
            let (mut q, budget) =
                queue_with_contract_in_debt(in_debt, &[(healthy, 1), (in_debt, 8)]);
            let (ns, nl) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
            while let BudgetDecision::Ready(claim) =
                budget.try_acquire(in_debt.id(), SMALL_LEG_BYTES, &ns, &nl)
            {
                claim.commit_wire_bytes(SMALL_LEG_BYTES);
            }
            assert_eq!(evict_all(&mut q, &budget), [(in_debt, 8), (healthy, 1)]);
        }

        /// #5842: the queue never runs two sends for one `(contract, peer)` at
        /// once, and the next one waits out `BROADCAST_PEER_SPACING` after the
        /// previous finished. Then it goes on its own, with nothing else
        /// enqueued, carrying the newest state. A different peer is not held.
        ///
        /// Before the fix the second send was dispatched while the first was
        /// still in flight, so the receiver saw two broadcasts of one contract
        /// milliseconds apart and its rate limiter dropped the second.
        #[tokio::test(start_paused = true)]
        #[serial_test::serial(broadcast_queue_depth_gauge)]
        async fn a_pair_sends_one_at_a_time_and_the_held_state_goes_after_the_spacing() {
            use super::super::super::broadcast_spacing::BROADCAST_PEER_SPACING;

            let queue = BroadcastQueue::new();
            let group = LaneGroup {
                small_pool: Arc::new(Semaphore::new(4)),
                large_pool: Arc::new(Semaphore::new(4)),
                upgrade_slots: Arc::new(Semaphore::new(super::super::MAX_PARKED_LANE_UPGRADES)),
                small_notify: queue.small_notify.clone(),
                large_notify: queue.large_notify.clone(),
                spacing: test_spacing(),
                budget: test_budget(),
                propagation_sink: None,
                max_queue_depth: DEFAULT_MAX_QUEUE_DEPTH,
            };
            // The first dispatch holds its send open until released; the rest
            // complete at once.
            let release = Arc::new(Notify::new());
            let first = Arc::new(AtomicBool::new(true));
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let worker = {
                let release = release.clone();
                tokio::spawn(drain_lane(
                    QueuedPayloadClass::Small,
                    queue.queue.clone(),
                    group,
                    move |entry: BroadcastEntry, scheduling: QueueScheduling| {
                        let tx = tx.clone();
                        let release = release.clone();
                        let hold = first.swap(false, Ordering::SeqCst);
                        async move {
                            let _scheduling = scheduling;
                            drop(tx.send((
                                entry.target.clone(),
                                entry.new_state.size(),
                                tokio::time::Instant::now(),
                            )));
                            if hold {
                                release.notified().await;
                            }
                        }
                    },
                ))
            };
            async fn next<T>(
                rx: &mut tokio::sync::mpsc::UnboundedReceiver<T>,
            ) -> Result<Option<T>, tokio::time::error::Elapsed> {
                tokio::time::timeout(Duration::from_secs(5), rx.recv()).await
            }

            let key = contract(58);
            // Distinct public keys: `PeerKeyLocation::random` varies only the
            // address, and the spacing is per public key.
            let distinct = |port: u16| {
                PeerKeyLocation::new(
                    crate::transport::TransportKeypair::new().public().clone(),
                    std::net::SocketAddr::from(([127, 0, 0, 1], port)),
                )
            };
            let peer = distinct(47203);
            let other = distinct(47204);
            let enqueue = |target: &PeerKeyLocation, size: usize| {
                queue.enqueue_in_lane(
                    QueuedPayloadClass::Small,
                    key,
                    target.clone(),
                    state(size),
                    super::super::no_fanout(),
                )
            };

            enqueue(&peer, 1).await;
            let (to, size, _) = next(&mut rx).await.unwrap().unwrap();
            assert_eq!((to, size), (peer.clone(), 1));

            // Two newer states for the busy pair, and one for another peer.
            enqueue(&peer, 2).await;
            enqueue(&peer, 3).await;
            enqueue(&other, 9).await;
            let (to, size, _) = next(&mut rx).await.unwrap().unwrap();
            assert_eq!(
                (to, size),
                (other.clone(), 9),
                "another peer must not wait behind the busy pair"
            );
            assert!(
                next(&mut rx).await.is_err(),
                "a second send for the pair must not start while the first is in flight"
            );

            // tokio time: under `start_paused` it is the clock the spacing
            // and its timer run on.
            let finished = tokio::time::Instant::now();
            release.notify_one();
            let (to, size, sent_at) = next(&mut rx)
                .await
                .expect("the held state must go when the spacing ends, with nothing else enqueued")
                .unwrap();
            assert_eq!(to, peer);
            assert_eq!(size, 3, "the held entry carries the newest state");
            assert!(
                sent_at.duration_since(finished) >= BROADCAST_PEER_SPACING,
                "sent {:?} after the previous send finished; the spacing is {:?}",
                sent_at.duration_since(finished),
                BROADCAST_PEER_SPACING
            );
            assert!(
                next(&mut rx).await.is_err(),
                "the superseded state is never sent"
            );

            worker.abort();
        }

        /// A lane drain can only exit on a closed pool, which nothing does in
        /// production. But there are TWO of them now, and the pre-#4961 failure
        /// — one worker exiting, so all broadcast draining stops — was at least
        /// total. Half the traffic vanishing while the node looks healthy is
        /// harder to notice, so the first drain to exit must take the other with
        /// it. (`p2p_protoc` discards these handles and holds no
        /// `BackgroundTaskMonitor` to register them with, so nothing else will.)
        ///
        /// A drain has TWO exits and both must shut the sibling down: waking
        /// idle to find its pool closed, and a pending `acquire` failing under
        /// it. Covering only one leaves the other free to return quietly, which
        /// is how this asymmetry comes back.
        #[tokio::test(start_paused = true)]
        #[serial_test::serial(broadcast_queue_depth_gauge)]
        async fn one_lane_drain_exiting_stops_the_other() {
            for exit_while_idle in [true, false] {
                let queue = BroadcastQueue::new();
                let mut lanes = spawn_lanes(&queue, 12, 1);
                assert_eq!(lanes.next_dispatch().await, None, "both drains are idle");

                if !exit_while_idle {
                    // Put the large drain INSIDE a pending acquire: one send
                    // holds the only permit, a second is popped and blocks.
                    for seed in 30..32u8 {
                        queue
                            .enqueue_in_lane(
                                QueuedPayloadClass::Large,
                                contract(seed),
                                PeerKeyLocation::random(),
                                state(BIG),
                                crate::node::network_bridge::broadcast_queue::no_fanout(),
                            )
                            .await;
                    }
                    assert_eq!(
                        lanes.next_dispatch().await,
                        Some((QueuedPayloadClass::Large, contract(30))),
                        "the first large send takes the only permit"
                    );
                    assert_eq!(
                        lanes.large_permits.available_permits(),
                        0,
                        "so the second is blocked in acquire_owned"
                    );
                }

                // Kill ONLY the large pool, as a lost large-lane drain would.
                lanes.large_permits.close();
                if exit_while_idle {
                    queue
                        .enqueue_in_lane(
                            QueuedPayloadClass::Large,
                            contract(21),
                            PeerKeyLocation::random(),
                            state(BIG),
                            crate::node::network_bridge::broadcast_queue::no_fanout(),
                        )
                        .await;
                }

                // Both drains must stop — including the small one, whose own
                // pool was never touched. Await the closed lane FIRST so a
                // failure names which drain hung.
                let mut workers = std::mem::take(&mut lanes.workers);
                let large_worker = workers.pop().expect("large drain");
                tokio::time::timeout(Duration::from_secs(5), large_worker)
                    .await
                    .unwrap_or_else(|_| {
                        panic!("[idle={exit_while_idle}] the drain whose pool closed must exit")
                    })
                    .expect("drain must return rather than panic");
                let small_worker = workers.pop().expect("small drain");
                tokio::time::timeout(Duration::from_secs(5), small_worker)
                    .await
                    .unwrap_or_else(|_| {
                        panic!("[idle={exit_while_idle}] it must take the OTHER drain down with it")
                    })
                    .expect("drain must return rather than panic");
                assert!(
                    lanes.small_permits.is_closed(),
                    "[idle={exit_while_idle}] the surviving lane's pool must be closed \
                     too, so it cannot keep draining as if healthy"
                );
            }
        }

        /// A drain that stops WITHOUT reaching either explicit `shutdown()`
        /// call must still stop the sibling. That is the exit which can
        /// actually happen — a panic unwinding out of the drain — since the
        /// semaphore-closed exits are unreachable in a healthy node. Only
        /// `LaneDrainGuard`'s `Drop` covers it. Abort is the testable proxy: it
        /// drops the drain future and runs exactly the same `Drop` path.
        #[tokio::test(start_paused = true)]
        #[serial_test::serial(broadcast_queue_depth_gauge)]
        async fn a_drain_that_stops_without_shutting_down_still_stops_the_other() {
            let queue = BroadcastQueue::new();
            let small_permits = Arc::new(Semaphore::new(12));
            let large_permits = Arc::new(Semaphore::new(2));
            let group = LaneGroup {
                small_pool: small_permits.clone(),
                large_pool: large_permits.clone(),
                upgrade_slots: Arc::new(Semaphore::new(2)),
                small_notify: queue.small_notify.clone(),
                large_notify: queue.large_notify.clone(),
                spacing: test_spacing(),
                budget: test_budget(),
                propagation_sink: None,
                max_queue_depth: DEFAULT_MAX_QUEUE_DEPTH,
            };
            let (tx, mut ran) = tokio::sync::mpsc::unbounded_channel();
            let workers: Vec<_> = [QueuedPayloadClass::Small, QueuedPayloadClass::Large]
                .into_iter()
                .map(|lane| {
                    let tx = tx.clone();
                    tokio::spawn(drain_lane(
                        lane,
                        queue.queue.clone(),
                        group.clone(),
                        move |entry: BroadcastEntry, _s: QueueScheduling| {
                            let tx = tx.clone();
                            async move {
                                // Observation channel; a dropped receiver is
                                // expected. Neither spelling is lint-clean here:
                                // `let _ =` trips the crate-wide deny on
                                // `let_underscore_must_use`, and `drop(...)`
                                // trips `dropping_copy_types` because this
                                // `Result` is `Copy`, so the drop does nothing.
                                // Allow the former per-site; see the note beside
                                // the lint declarations in crates/core/Cargo.toml.
                                #[allow(clippy::let_underscore_must_use)]
                                let _ = tx.send((lane, entry.key));
                            }
                        },
                    ))
                })
                .collect();
            let [small, large]: [_; 2] = workers.try_into().expect("two drains");

            // The drain future must actually be POLLED before aborting, or
            // there is no guard in it yet to drop. Wait until it dispatches.
            queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Large,
                    contract(40),
                    PeerKeyLocation::random(),
                    state(BIG),
                    crate::node::network_bridge::broadcast_queue::no_fanout(),
                )
                .await;
            assert_eq!(
                lane_of(
                    tokio::time::timeout(Duration::from_secs(5), ran.recv())
                        .await
                        .expect("the large drain must run before we stop it")
                ),
                Some(QueuedPayloadClass::Large),
            );

            large.abort();
            drop(large.await);

            assert!(
                small_permits.is_closed(),
                "the surviving drain's pool must be closed by the guard, so it \
                 cannot keep carrying half the traffic"
            );
            tokio::time::timeout(Duration::from_secs(5), small)
                .await
                .expect("the sibling drain must stop too")
                .expect("it must return rather than panic");
        }

        /// The escalation from #5118 / #5112's author: parked upgraders queue on
        /// the same FIFO pool as the large lane's own drain, so if they could
        /// accumulate without limit they would starve it, `large_order` would
        /// back up against the shared depth cap, and `evict_oldest` would start
        /// dropping the globally oldest entry — whole fan-outs, since
        /// mispredictions are correlated across every peer of a contract. That
        /// is an update-propagation failure, not just RSS growth.
        ///
        /// Drives a sustained burst of mispredicting sends through the REAL
        /// `ensure_capacity_for` and asserts the parking area caps how many park
        /// at once, that the overflow keeps its small-lane slot rather than
        /// parking too, and that the large lane keeps draining throughout.
        ///
        /// Getting this to actually reach phase 2 is fiddly and the first
        /// version did not: the large-lane dispatch must HOLD its permit (a
        /// closure that returns immediately hands every upgrader a large permit
        /// in phase 1), and the enqueue loop must not `yield_now` per entry (a
        /// perpetually-ready task keeps the runtime from idling, so the paused
        /// clock never advances to the hold window and phase 2 is unreachable).
        /// Three reviewers independently caught that; the `upgrade_slots` handle
        /// is retained here specifically so the test can prove it got there.
        #[tokio::test(start_paused = true)]
        #[serial_test::serial(broadcast_queue_depth_gauge)]
        async fn mispredicting_burst_parks_boundedly_without_starving_the_large_lane() {
            let queue = BroadcastQueue {
                max_queue_depth: 256,
                ..BroadcastQueue::new()
            };
            let small_permits = Arc::new(Semaphore::new(12));
            let large_permits = Arc::new(Semaphore::new(2));
            // Two parking slots, so the burst overflows it quickly and the
            // overflow behaviour is what gets exercised.
            let upgrade_slots = Arc::new(Semaphore::new(2));
            let (tx, mut dispatched) = tokio::sync::mpsc::unbounded_channel();
            // Lifetime-cumulative process-global; this test is in the serial
            // group with the only other test that evicts, so a delta is sound.
            let evictions_before = crate::node::BROADCAST_QUEUE_EFFICIENCY_METRICS
                .snapshot()
                .capacity_evictions;
            let group = LaneGroup {
                small_pool: small_permits.clone(),
                large_pool: large_permits.clone(),
                upgrade_slots: upgrade_slots.clone(),
                small_notify: queue.small_notify.clone(),
                large_notify: queue.large_notify.clone(),
                spacing: test_spacing(),
                budget: test_budget(),
                propagation_sink: None,
                max_queue_depth: DEFAULT_MAX_QUEUE_DEPTH,
            };
            // Large-lane sends HOLD their permit until the test releases them,
            // so the large pool stays saturated and every small send mispredicts
            // into a real wait.
            let release = Arc::new(Semaphore::new(0));
            let workers: Vec<_> = [QueuedPayloadClass::Small, QueuedPayloadClass::Large]
                .into_iter()
                .map(|lane| {
                    let tx = tx.clone();
                    let release = release.clone();
                    tokio::spawn(drain_lane(
                        lane,
                        queue.queue.clone(),
                        group.clone(),
                        move |entry: BroadcastEntry, mut scheduling: QueueScheduling| {
                            let tx = tx.clone();
                            let release = release.clone();
                            async move {
                                // Observation channel; a dropped receiver is
                                // expected. Neither spelling is lint-clean here:
                                // `let _ =` trips the crate-wide deny on
                                // `let_underscore_must_use`, and `drop(...)`
                                // trips `dropping_copy_types` because this
                                // `Result` is `Copy`, so the drop does nothing.
                                // Allow the former per-site; see the note beside
                                // the lint declarations in crates/core/Cargo.toml.
                                #[allow(clippy::let_underscore_must_use)]
                                let _ = tx.send((lane, entry.key));
                                if matches!(lane, QueuedPayloadClass::Large) {
                                    // A BARRIER, not a held permit: wait until
                                    // capacity exists, then release immediately.
                                    // `drop(...)` preserves that exactly, since
                                    // `let _ = x` also drops at end of statement.
                                    // Do NOT "fix" this to `let _permit = ...` --
                                    // binding it holds the permit for the rest of
                                    // the block and changes when the large lane
                                    // unblocks.
                                    drop(release.acquire_owned().await);
                                } else {
                                    scheduling.permit.ensure_capacity_for(BIG).await;
                                }
                            }
                        },
                    ))
                })
                .collect();

            // Saturate the large lane first.
            for seed in 0..2u8 {
                queue
                    .enqueue_in_lane(
                        QueuedPayloadClass::Large,
                        contract(seed),
                        PeerKeyLocation::random(),
                        state(BIG),
                        crate::node::network_bridge::broadcast_queue::no_fanout(),
                    )
                    .await;
            }
            for _ in 0..2 {
                assert_eq!(
                    lane_of(
                        tokio::time::timeout(Duration::from_secs(5), dispatched.recv())
                            .await
                            .expect("both large permits must be taken and held")
                    ),
                    Some(QueuedPayloadClass::Large),
                    "both large permits must be taken and held"
                );
            }
            assert_eq!(large_permits.available_permits(), 0);

            // Now a correlated burst of mispredicting small sends — more than
            // the small pool, so the overflow path is reached too.
            for seed in 10..26u8 {
                queue
                    .enqueue_in_lane(
                        QueuedPayloadClass::Small,
                        contract(seed),
                        PeerKeyLocation::random(),
                        state(BIG),
                        crate::node::network_bridge::broadcast_queue::no_fanout(),
                    )
                    .await;
            }
            for _ in 0..12 {
                assert_eq!(
                    lane_of(
                        tokio::time::timeout(Duration::from_secs(5), dispatched.recv())
                            .await
                            .expect("the small lane dispatches up to its pool width")
                    ),
                    Some(QueuedPayloadClass::Small),
                    "the small lane dispatches up to its pool width"
                );
            }

            // Let the hold window elapse so the dispatched sends reach phase 2.
            tokio::time::sleep(super::super::UPGRADE_SLOT_HOLD_WINDOW * 2).await;

            assert_eq!(
                upgrade_slots.available_permits(),
                0,
                "the burst must actually REACH the parking area — this is the \
                 assertion the first version of this test could not make"
            );
            // The discriminating count. Every dispatched send mispredicts, so
            // with UNBOUNDED parking each one parks, hands its small-lane slot
            // straight back, and the drain dispatches a replacement — all 16
            // would be in flight. With the bound, only as many as parking can
            // hold ever give their slot back, so dispatch stops at
            // pool width + parking capacity.
            let mut dispatched_small = 12usize;
            while let Ok(Some((lane, _))) =
                tokio::time::timeout(Duration::from_millis(1), dispatched.recv()).await
            {
                if matches!(lane, QueuedPayloadClass::Small) {
                    dispatched_small += 1;
                }
            }
            assert_eq!(
                dispatched_small, 14,
                "dispatch must stop at 12 small permits + 2 parking slots; \
                 unbounded parking would have put all 16 in flight"
            );

            // The large lane must still be able to make progress: release one
            // large send and a queued entry must take its permit.
            release.add_permits(1);
            let key = contract(2);
            queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Large,
                    key,
                    PeerKeyLocation::random(),
                    state(BIG),
                    crate::node::network_bridge::broadcast_queue::no_fanout(),
                )
                .await;
            let mut saw_large = false;
            for _ in 0..4 {
                match tokio::time::timeout(Duration::from_secs(5), dispatched.recv()).await {
                    Ok(Some((QueuedPayloadClass::Large, k))) if k == key => {
                        saw_large = true;
                        break;
                    }
                    Ok(Some(_)) => continue,
                    _ => break,
                }
            }
            assert!(
                saw_large,
                "the large lane must keep draining while upgraders contend for \
                 its pool — starving it is what backs `large_order` up into \
                 evict_oldest and drops whole fan-outs (#5118)"
            );

            assert_eq!(
                crate::node::BROADCAST_QUEUE_EFFICIENCY_METRICS
                    .snapshot()
                    .capacity_evictions,
                evictions_before,
                "and nothing was evicted — dropping queued entries under a \
                 misprediction burst is the user-visible half of #5118, since \
                 eviction walks seq order and a fan-out's per-peer entries form \
                 a temporal cluster"
            );
            release.add_permits(64);
            for worker in workers {
                worker.abort();
            }
        }

        /// #4961, head-of-line half. A small entry queued behind a large entry
        /// that is waiting for large-lane capacity must still be scheduled.
        ///
        /// Pre-fix, ONE worker drained both lanes and awaited the large
        /// semaphore INLINE before it could `pop` anything, so the small entry
        /// here was not merely delayed — it could not be dequeued at all until
        /// a large permit freed up (1,887 incidents and a 7,260 s small-entry
        /// wait integral per node-day on the 0.2.118 fleet).
        #[tokio::test(start_paused = true)]
        // Publishes the process-global broadcast-queue depth gauge; serialized
        // against `shadow_demand::tests::broadcast_queue_depth_gauge_round_trips`,
        // which asserts an exact value of it.
        #[serial_test::serial(broadcast_queue_depth_gauge)]
        async fn small_entry_is_scheduled_while_the_large_lane_is_saturated() {
            let queue = BroadcastQueue::new();
            let mut lanes = spawn_lanes(&queue, 12, 2);

            // Occupy both large-lane permits with sends that never finish.
            for seed in 0..2u8 {
                queue
                    .enqueue_in_lane(
                        QueuedPayloadClass::Large,
                        contract(seed),
                        PeerKeyLocation::random(),
                        state(BIG),
                        crate::node::network_bridge::broadcast_queue::no_fanout(),
                    )
                    .await;
            }
            for _ in 0..2 {
                let (lane, _) = lanes
                    .next_dispatch()
                    .await
                    .expect("both large sends must start");
                assert_eq!(lane, QueuedPayloadClass::Large);
            }
            assert_eq!(
                lanes.large_permits.available_permits(),
                0,
                "precondition: the large lane is saturated"
            );

            // A third large entry: its drain now parks on the semaphore.
            queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Large,
                    contract(2),
                    PeerKeyLocation::random(),
                    state(BIG),
                    crate::node::network_bridge::broadcast_queue::no_fanout(),
                )
                .await;
            // ...and a small entry arrives behind it. Every one of the small
            // lane's permits is free, so nothing about ITS capacity can be
            // what delays it.
            assert_eq!(lanes.small_permits.available_permits(), 12);
            let small = contract(3);
            queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Small,
                    small,
                    PeerKeyLocation::random(),
                    state(16),
                    crate::node::network_bridge::broadcast_queue::no_fanout(),
                )
                .await;

            assert_eq!(
                lanes.next_dispatch().await,
                Some((QueuedPayloadClass::Small, small)),
                "a small entry must not wait on large-lane capacity it does not need"
            );
        }

        /// #4961, classification half. A contract whose STATE exceeds the
        /// threshold still puts only a small delta on the wire for every peer
        /// whose summary we hold, so it must not spend one of the 2 large-lane
        /// permits — 64.5% of large-lane traffic on the 0.2.118 fleet was this
        /// case, averaging ~950 actual payload bytes.
        #[tokio::test(start_paused = true)]
        // Publishes the process-global broadcast-queue depth gauge; serialized
        // against `shadow_demand::tests::broadcast_queue_depth_gauge_round_trips`,
        // which asserts an exact value of it.
        #[serial_test::serial(broadcast_queue_depth_gauge)]
        async fn large_state_with_an_expected_delta_takes_the_small_lane() {
            assert_eq!(
                classify_payload_lane(BIG, true),
                QueuedPayloadClass::Small,
                "a delta-sized payload belongs in the small lane however big the state is"
            );
            assert_eq!(
                classify_payload_lane(BIG, false),
                QueuedPayloadClass::Large,
                "without a cached summary the whole state goes on the wire"
            );
            assert_eq!(
                classify_payload_lane(BIG - 1, false),
                QueuedPayloadClass::Large,
                "the threshold itself is large (the comparison is `< threshold`)"
            );
            assert_eq!(
                classify_payload_lane(BIG - 2, false),
                QueuedPayloadClass::Small,
                "a state below the threshold is small whatever the payload shape"
            );
            const HUGE: usize = super::super::LARGE_STATE_LANE_THRESHOLD;
            assert_eq!(
                classify_payload_lane(HUGE - 1, true),
                QueuedPayloadClass::Small,
                "an expected delta stays small up to the large-state threshold"
            );
            assert_eq!(
                classify_payload_lane(HUGE, true),
                QueuedPayloadClass::Large,
                "a state at the large-state threshold is queued large even when \
                 a delta is expected: its delta may be as large as the state"
            );

            let queue = BroadcastQueue::new();
            let mut lanes = spawn_lanes(&queue, 12, 2);
            // Saturate the large lane: anything misrouted there cannot run.
            let blocker = lanes
                .large_permits
                .clone()
                .acquire_many_owned(2)
                .await
                .expect("large pool open");

            let key = contract(9);
            queue
                .enqueue_in_lane(
                    classify_payload_lane(BIG, /* delta_expected */ true),
                    key,
                    PeerKeyLocation::random(),
                    state(BIG),
                    crate::node::network_bridge::broadcast_queue::no_fanout(),
                )
                .await;

            assert_eq!(
                lanes.next_dispatch().await,
                Some((QueuedPayloadClass::Small, key)),
                "a delta send on a large-state contract must not queue behind full-state capacity"
            );
            // Asserting `large_permits == 0` here would prove nothing —
            // `blocker` holds both for the whole test. What discriminates is
            // which pool the dispatched send drew from: the parked dispatch is
            // holding a SMALL permit.
            assert_eq!(
                lanes.small_permits.available_permits(),
                11,
                "and it must have taken a small-lane permit, not a large one"
            );
            drop(blocker);
        }

        /// Dedup replacement must re-derive BOTH size-dependent fields from the
        /// replacement state. Leaving them at the superseded state's values
        /// left the lane (and the scheduled-bytes attribution) stale the moment
        /// a state crossed the threshold — the third defect in #4961.
        #[tokio::test(start_paused = true)]
        // Publishes the process-global broadcast-queue depth gauge; serialized
        // against `shadow_demand::tests::broadcast_queue_depth_gauge_round_trips`,
        // which asserts an exact value of it.
        #[serial_test::serial(broadcast_queue_depth_gauge)]
        async fn dedup_replacement_relanes_and_refreshes_state_size() {
            let queue = BroadcastQueue::new();
            let key = contract(5);
            let target = PeerKeyLocation::random();

            queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Small,
                    key,
                    target.clone(),
                    state(16),
                    crate::node::network_bridge::broadcast_queue::no_fanout(),
                )
                .await;
            queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Large,
                    key,
                    target.clone(),
                    state(BIG),
                    crate::node::network_bridge::broadcast_queue::no_fanout(),
                )
                .await;

            {
                let q = queue.queue.lock().await;
                assert_eq!(q.entries.len(), 1, "dedup replaces in place");
                let entry = q.entries.values().next().expect("the replaced entry");
                assert_eq!(
                    entry.lane,
                    QueuedPayloadClass::Large,
                    "the replacement state re-lanes the entry"
                );
                assert_eq!(
                    entry.state_size, BIG,
                    "state_size must follow the replacement, not the superseded state"
                );
                assert!(q.small_order.is_empty(), "the small lane must let it go");
                assert_eq!(q.large_order.len(), 1, "and the large lane must own it");
                assert_eq!(
                    q.small_queued, 0,
                    "small-entry accounting follows the re-lane"
                );
            }

            // ...and symmetrically back again.
            queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Small,
                    key,
                    target,
                    state(16),
                    crate::node::network_bridge::broadcast_queue::no_fanout(),
                )
                .await;
            let q = queue.queue.lock().await;
            let entry = q.entries.values().next().expect("the replaced entry");
            assert_eq!(entry.lane, QueuedPayloadClass::Small);
            assert_eq!(entry.state_size, 16);
            assert!(q.large_order.is_empty());
            assert_eq!(q.small_order.len(), 1);
            assert_eq!(q.small_queued, 1);
        }

        /// Capacity eviction still drops the globally oldest entry, which with
        /// two FIFOs means comparing their heads rather than popping one.
        #[tokio::test(start_paused = true)]
        // Publishes the process-global broadcast-queue depth gauge; serialized
        // against `shadow_demand::tests::broadcast_queue_depth_gauge_round_trips`,
        // which asserts an exact value of it.
        #[serial_test::serial(broadcast_queue_depth_gauge)]
        async fn capacity_eviction_drops_the_globally_oldest_across_lanes() {
            let queue = BroadcastQueue {
                max_queue_depth: 2,
                ..BroadcastQueue::new()
            };
            let oldest = contract(1);
            queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Large,
                    oldest,
                    PeerKeyLocation::random(),
                    state(BIG),
                    crate::node::network_bridge::broadcast_queue::no_fanout(),
                )
                .await;
            for seed in 2..4u8 {
                queue
                    .enqueue_in_lane(
                        QueuedPayloadClass::Small,
                        contract(seed),
                        PeerKeyLocation::random(),
                        state(16),
                        crate::node::network_bridge::broadcast_queue::no_fanout(),
                    )
                    .await;
            }

            let q = queue.queue.lock().await;
            assert_eq!(q.entries.len(), 2, "the depth cap still holds");
            assert!(
                !q.entries.keys().any(|(key, _)| *key == oldest),
                "the evicted entry must be the globally oldest, even though it sat in the other lane"
            );
            assert!(q.large_order.is_empty());
            assert_eq!(q.small_order.len(), 2);
            assert_eq!(q.small_queued, 2);
            drop(q);

            // ...and symmetrically, with the SMALL head the older one. Without
            // this direction, an `evict_oldest` that always picked one lane
            // would still pass the case above.
            let queue = BroadcastQueue {
                max_queue_depth: 2,
                ..BroadcastQueue::new()
            };
            let oldest = contract(5);
            queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Small,
                    oldest,
                    PeerKeyLocation::random(),
                    state(16),
                    crate::node::network_bridge::broadcast_queue::no_fanout(),
                )
                .await;
            for seed in 6..8u8 {
                queue
                    .enqueue_in_lane(
                        QueuedPayloadClass::Large,
                        contract(seed),
                        PeerKeyLocation::random(),
                        state(BIG),
                        crate::node::network_bridge::broadcast_queue::no_fanout(),
                    )
                    .await;
            }
            let q = queue.queue.lock().await;
            assert_eq!(q.entries.len(), 2);
            assert!(
                !q.entries.keys().any(|(key, _)| *key == oldest),
                "the small entry was the globally oldest, so it is the one evicted"
            );
            assert!(q.small_order.is_empty());
            assert_eq!(q.large_order.len(), 2);
            assert_eq!(q.small_queued, 0, "and the small-lane count follows it");
        }

        #[test]
        fn max_queue_depth_scales_proportionally_and_clamps() {
            assert_eq!(max_queue_depth_for_connections(0), DEFAULT_MAX_QUEUE_DEPTH);
            assert_eq!(max_queue_depth_for_connections(16), DEFAULT_MAX_QUEUE_DEPTH);
            assert_eq!(max_queue_depth_for_connections(64), DEFAULT_MAX_QUEUE_DEPTH);
            assert_eq!(max_queue_depth_for_connections(200), 800);
            assert_eq!(max_queue_depth_for_connections(512), MAX_SCALED_QUEUE_DEPTH);
            assert_eq!(
                max_queue_depth_for_connections(10_000),
                MAX_SCALED_QUEUE_DEPTH
            );
            assert_eq!(
                max_queue_depth_for_connections(usize::MAX),
                MAX_SCALED_QUEUE_DEPTH
            );
        }

        #[tokio::test]
        #[serial_test::serial(broadcast_queue_depth_gauge)]
        async fn gateway_scaled_queue_holds_multi_contract_fanout_without_eviction() {
            let queue =
                BroadcastQueue::new().with_max_queue_depth(max_queue_depth_for_connections(200));
            let mut total_evicted = 0usize;
            for i in 0..300u16 {
                let mut id = [0u8; 32];
                id[..2].copy_from_slice(&i.to_le_bytes());
                let key = ContractKey::from_id_and_code(
                    ContractInstanceId::new(id),
                    freenet_stdlib::prelude::CodeHash::new([1u8; 32]),
                );
                let outcome = queue
                    .enqueue_in_lane(
                        QueuedPayloadClass::Small,
                        key,
                        PeerKeyLocation::random(),
                        state(16),
                        crate::node::network_bridge::broadcast_queue::no_fanout(),
                    )
                    .await;
                total_evicted += outcome.evicted.len();
            }
            assert_eq!(
                total_evicted, 0,
                "gateway-scaled queue (depth 800) must hold 300 entries with zero evictions"
            );
            assert_eq!(queue.queue.lock().await.entries.len(), 300);

            // Enqueue past the 800 cap and confirm capacity eviction enforces 800.
            for i in 300..805u16 {
                let mut id = [0u8; 32];
                id[..2].copy_from_slice(&i.to_le_bytes());
                let key = ContractKey::from_id_and_code(
                    ContractInstanceId::new(id),
                    freenet_stdlib::prelude::CodeHash::new([1u8; 32]),
                );
                let outcome = queue
                    .enqueue_in_lane(
                        QueuedPayloadClass::Small,
                        key,
                        PeerKeyLocation::random(),
                        state(16),
                        crate::node::network_bridge::broadcast_queue::no_fanout(),
                    )
                    .await;
                total_evicted += outcome.evicted.len();
            }
            assert_eq!(
                total_evicted, 5,
                "enqueuing 805 distinct entries into an 800-deep gateway queue must evict 5"
            );
            assert_eq!(queue.queue.lock().await.entries.len(), 800);
        }

        /// Each lane has its OWN `Notify`. With one shared `Notify` and
        /// `notify_one`, an enqueue can wake the idle lane and leave its own
        /// entry sitting until something else happens to wake the right worker.
        /// Directed: only the LARGE lane has work, so only a large-lane wakeup
        /// can dispatch it. (Under a reverted shared `Notify` this fails
        /// because `spawn_lanes` starts the small drain first, so it is first in
        /// the waiter FIFO and `notify_one` wakes the wrong worker.)
        #[tokio::test(start_paused = true)]
        #[serial_test::serial(broadcast_queue_depth_gauge)]
        async fn each_lane_is_woken_by_its_own_enqueue() {
            let queue = BroadcastQueue::new();
            let mut lanes = spawn_lanes(&queue, 12, 2);
            // Let both workers reach their idle wait before anything is queued.
            assert_eq!(lanes.next_dispatch().await, None, "nothing queued yet");

            let key = contract(11);
            queue
                .enqueue_in_lane(
                    QueuedPayloadClass::Large,
                    key,
                    PeerKeyLocation::random(),
                    state(BIG),
                    crate::node::network_bridge::broadcast_queue::no_fanout(),
                )
                .await;
            assert_eq!(
                lanes.next_dispatch().await,
                Some((QueuedPayloadClass::Large, key)),
                "a large enqueue must wake the LARGE worker"
            );
        }

        fn small_lane_permit(small: &Arc<Semaphore>, large: &Arc<Semaphore>) -> SendLanePermit {
            parked_small_lane_permit(
                small,
                large,
                &Arc::new(Semaphore::new(super::super::MAX_PARKED_LANE_UPGRADES)),
            )
        }

        /// As above, but against a caller-owned parking pool. Tests SHARE one —
        /// production has exactly one for the whole node, and that sharing is
        /// the entire reason the parked set is bounded.
        fn parked_small_lane_permit(
            small: &Arc<Semaphore>,
            large: &Arc<Semaphore>,
            parking: &Arc<Semaphore>,
        ) -> SendLanePermit {
            SendLanePermit::new(
                QueuedPayloadClass::Small,
                small
                    .clone()
                    .try_acquire_owned()
                    .expect("small pool has capacity"),
                small.clone(),
                large.clone(),
                parking.clone(),
            )
        }

        /// The prediction decides scheduling; it must NOT decide how many bytes
        /// may be in flight. A send whose payload turns out to be full state
        /// after all has to take a large-lane permit before anything goes on
        /// the wire, or 12 concurrent full-state streams saturate the uplink.
        ///
        /// Also pins the threshold boundary — `ensure_capacity_for`'s
        /// comparison must agree with `classify_payload_lane`'s, or a payload
        /// exactly at the threshold ships under whichever one is looser — and
        /// the two-phase wait that keeps a burst of mispredictions from
        /// occupying the small pool.
        #[tokio::test(start_paused = true)]
        async fn mispredicted_large_payload_waits_for_large_lane_capacity() {
            let small = Arc::new(Semaphore::new(12));
            let large = Arc::new(Semaphore::new(1));
            let mut permit = small_lane_permit(&small, &large);

            // A correctly-predicted small payload never touches the large lane,
            // and neither does one a single byte under the threshold.
            permit.ensure_capacity_for(1_000).await;
            permit.ensure_capacity_for(BIG - 2).await;
            assert_eq!(
                large.available_permits(),
                1,
                "no upgrade for a payload below the threshold"
            );
            assert_eq!(small.available_permits(), 11);

            // Now the payload turns out to be full state while the large lane
            // is busy. `BIG - 1` is exactly the threshold — the boundary case.
            let occupied = large
                .clone()
                .acquire_owned()
                .await
                .expect("large pool open");
            let mut upgrading = tokio::spawn(async move {
                permit.ensure_capacity_for(BIG - 1).await;
                permit
            });
            assert!(
                tokio::time::timeout(super::super::UPGRADE_SLOT_HOLD_WINDOW / 2, &mut upgrading)
                    .await
                    .is_err(),
                "a payload at the threshold must wait for large-lane capacity"
            );
            assert_eq!(
                small.available_permits(),
                11,
                "within the hold window the small permit is kept, so the drain \
                 cannot dispatch more concurrent sends than the pools are sized for"
            );

            // Past the hold window the slot goes back, so a burst of
            // mispredictions cannot occupy the wide pool. Nothing is on the
            // wire while it waits.
            assert!(
                tokio::time::timeout(super::super::UPGRADE_SLOT_HOLD_WINDOW * 2, &mut upgrading)
                    .await
                    .is_err(),
                "and it still must not send without large-lane capacity"
            );
            assert_eq!(
                small.available_permits(),
                12,
                "past the hold window the small-lane slot is released"
            );

            drop(occupied);
            let permit = tokio::time::timeout(Duration::from_secs(5), upgrading)
                .await
                .expect("the upgrade completes once capacity frees up")
                .expect("upgrade task");
            assert_eq!(
                large.available_permits(),
                0,
                "the send now holds the large-lane permit"
            );
            assert_eq!(small.available_permits(), 12);
            drop(permit);
            assert_eq!(large.available_permits(), 1, "and releases it when done");
        }

        /// The parking bound is meant to be one turnover of the small pool.
        /// The constant cannot reference the pool size (that lives in this
        /// cfg-gated module while `SendLanePermit` is compiled in both builds),
        /// so pin the tie here rather than letting the two drift.
        #[test]
        fn parking_matches_one_small_pool_turnover() {
            assert_eq!(
                super::super::MAX_PARKED_LANE_UPGRADES,
                DEFAULT_SMALL_PAYLOAD_CONCURRENCY,
                "at most one full turnover of the small pool may be parked at once"
            );
        }

        /// A send ALREADY in the large lane must not try to upgrade: it would
        /// wait for a SECOND large permit while holding one, and two such sends
        /// — the whole pool — would wedge full-state broadcasting permanently.
        #[tokio::test(start_paused = true)]
        async fn large_lane_send_does_not_upgrade_against_itself() {
            let small = Arc::new(Semaphore::new(DEFAULT_SMALL_PAYLOAD_CONCURRENCY));
            let large = Arc::new(Semaphore::new(1));
            let mut permit = SendLanePermit::new(
                QueuedPayloadClass::Large,
                large
                    .clone()
                    .try_acquire_owned()
                    .expect("large pool has capacity"),
                small,
                large.clone(),
                Arc::new(Semaphore::new(super::super::MAX_PARKED_LANE_UPGRADES)),
            );
            assert_eq!(large.available_permits(), 0, "the pool is now empty");

            // Must return WITHOUT WAITING. A 5-second bound would not catch the
            // guard being deleted: phase 2 drops this send's own permit back
            // into the pool and immediately re-acquires it, so the reverted code
            // still finishes — just `UPGRADE_SLOT_HOLD_WINDOW` later, having
            // churned the pool. Assert the virtual clock did not move at all.
            let started = tokio::time::Instant::now();
            permit.ensure_capacity_for(BIG).await;
            assert_eq!(
                tokio::time::Instant::now(),
                started,
                "a large-lane send must not wait on its own pool"
            );
            assert_eq!(
                large.available_permits(),
                0,
                "and must still hold the permit it started with"
            );
            drop(permit);
            assert_eq!(large.available_permits(), 1);
        }

        #[tokio::test(start_paused = true)]
        async fn send_lane_permit_parks_for_offer_and_restores_small_or_large_permit() {
            let small = Arc::new(Semaphore::new(2));
            let large = Arc::new(Semaphore::new(1));
            let parking = Arc::new(Semaphore::new(1));

            let mut permit = SendLanePermit::new(
                QueuedPayloadClass::Large,
                large
                    .clone()
                    .try_acquire_owned()
                    .expect("large pool has capacity"),
                small.clone(),
                large.clone(),
                parking.clone(),
            );
            assert_eq!(large.available_permits(), 0);
            assert_eq!(parking.available_permits(), 1);

            // Parking reserves upgrade_slots FIRST and releases the large permit.
            let park_slot = permit.try_park_for_offer().expect("parking slot available");
            assert_eq!(large.available_permits(), 1);
            assert_eq!(parking.available_permits(), 0);
            assert_eq!(small.available_permits(), 2);

            // Restoring for a downgraded inline delta (< 64 KiB) releases the
            // parking slot and acquires a real small-lane permit.
            permit.restore_after_offer(1024, park_slot).await;
            assert_eq!(parking.available_permits(), 1);
            assert_eq!(small.available_permits(), 1);
            assert_eq!(large.available_permits(), 1);

            // Parking again from small lane and restoring for a full-state stream
            // (>= 64 KiB) acquires a real large-lane permit and frees parking.
            let park_slot2 = permit.try_park_for_offer().expect("parking slot available");
            assert_eq!(small.available_permits(), 2);
            assert_eq!(parking.available_permits(), 0);
            permit.restore_after_offer(BIG, park_slot2).await;
            assert_eq!(parking.available_permits(), 1);
            assert_eq!(large.available_permits(), 0);
            assert_eq!(small.available_permits(), 2);

            // When small_pool is saturated, restoring a small downgraded delta
            // keeps park_slot held until large_pool grants capacity (preserving
            // #5118 bounded parked tasks and upgrade_slots -> large_pool order).
            let s_hold1 = small.clone().try_acquire_owned().expect("fill small 1");
            let s_hold2 = small.clone().try_acquire_owned().expect("fill small 2");
            let park_slot3 = permit.try_park_for_offer().expect("parking slot available");
            assert_eq!(large.available_permits(), 1);
            let l_hold = large.clone().try_acquire_owned().expect("fill large");
            assert_eq!(parking.available_permits(), 0);

            let restore_task = tokio::spawn(async move {
                permit.restore_after_offer(1024, park_slot3).await;
                permit
            });
            tokio::task::yield_now().await;
            assert!(
                !restore_task.is_finished(),
                "restore must wait for large_pool while small_pool is full"
            );
            assert_eq!(
                parking.available_permits(),
                0,
                "park_slot must remain held while waiting for a real lane permit"
            );
            drop(l_hold);
            let mut permit = restore_task.await.expect("restore task completed");
            assert_eq!(parking.available_permits(), 1);
            assert_eq!(large.available_permits(), 0);
            drop(s_hold1);
            drop(s_hold2);

            // When parking is full, try_park_for_offer returns None and retains
            // the held large permit (backpressure preserved).
            let _full = parking.clone().try_acquire_owned().expect("fill parking");
            assert!(permit.try_park_for_offer().is_none());
            assert_eq!(large.available_permits(), 0);
        }

        /// The parking bound, driven through a SHARED pool the way production
        /// has it. Parked sends hold no pool permit, so if the pool were
        /// per-send — or if the slot were released as soon as it was taken —
        /// the small drain would keep dispatching replacements and the parked
        /// set would grow without limit, each one retaining a serialized
        /// payload. Also pins that a slot goes BACK when its send leaves.
        #[tokio::test(start_paused = true)]
        async fn parking_area_is_bounded_and_returns_its_slots() {
            let small = Arc::new(Semaphore::new(12));
            let large = Arc::new(Semaphore::new(1));
            // One parking slot, shared, so the second upgrader must contend.
            let parking = Arc::new(Semaphore::new(1));
            let occupied = large
                .clone()
                .acquire_owned()
                .await
                .expect("large pool open");

            let mut first = parked_small_lane_permit(&small, &large, &parking);
            let mut second = parked_small_lane_permit(&small, &large, &parking);
            assert_eq!(small.available_permits(), 10, "both hold a small slot");

            let mut parked = tokio::spawn(async move {
                first.ensure_capacity_for(BIG).await;
                first
            });
            // Let the first one get through its hold window and park.
            assert!(
                tokio::time::timeout(super::super::UPGRADE_SLOT_HOLD_WINDOW * 2, &mut parked)
                    .await
                    .is_err()
            );
            assert_eq!(
                parking.available_permits(),
                0,
                "the parked send is holding the only parking slot"
            );
            assert_eq!(
                small.available_permits(),
                11,
                "and gave its small-lane slot back"
            );

            // The second one finds parking full, so it must keep its small slot
            // rather than parking too.
            let mut waiting = tokio::spawn(async move {
                second.ensure_capacity_for(BIG).await;
                second
            });
            assert!(
                tokio::time::timeout(super::super::UPGRADE_SLOT_HOLD_WINDOW * 4, &mut waiting)
                    .await
                    .is_err(),
                "no large-lane capacity yet, so it is still waiting"
            );
            assert_eq!(
                small.available_permits(),
                11,
                "with parking full the second send keeps its small-lane slot — \
                 backpressure, not an unbounded parked set"
            );

            // The first send gets large-lane capacity and leaves the parking
            // area; its slot must go back — and go straight to the send that was
            // waiting for one, which then gives up ITS small-lane slot. That
            // hand-off is the difference between waiting for a parking slot and
            // sampling availability once: with a one-shot check the second send
            // would keep pinning a small-lane slot for the rest of its wait,
            // even though the area now has room.
            drop(occupied);
            let first = tokio::time::timeout(Duration::from_secs(5), parked)
                .await
                .expect("first send completes")
                .expect("task");
            assert_eq!(
                parking.available_permits(),
                0,
                "the released slot goes straight to the send waiting for one"
            );
            assert_eq!(
                small.available_permits(),
                12,
                "so the second send parks too, and the small lane is free again"
            );

            drop(first);
            let second = tokio::time::timeout(Duration::from_secs(5), waiting)
                .await
                .expect("second send completes once capacity frees up")
                .expect("task");
            assert_eq!(small.available_permits(), 12);
            assert_eq!(large.available_permits(), 0);
            assert_eq!(
                parking.available_permits(),
                1,
                "and the parking area is empty once both sends have left it"
            );
            drop(second);
            assert_eq!(large.available_permits(), 1);
        }

        /// Cancellation safety, which `ensure_capacity_for`'s doc claims: a send
        /// aborted mid-wait must release whatever it holds, in every state it
        /// can be waiting in.
        #[derive(Debug, Clone, Copy)]
        enum Phase {
            /// Phase 1: holding the small-lane slot, waiting on the large pool.
            HoldingSlot,
            /// Phase 2, parked: holding a parking slot and no lane permit.
            Parked,
            /// Phase 2, queued: still holding the small-lane slot while waiting
            /// for a parking slot.
            QueuedForParking,
        }

        #[tokio::test(start_paused = true)]
        async fn cancelling_a_waiting_send_releases_its_permit_in_either_phase() {
            for phase in [Phase::HoldingSlot, Phase::Parked, Phase::QueuedForParking] {
                let park_first = !matches!(phase, Phase::HoldingSlot);
                let small = Arc::new(Semaphore::new(12));
                let large = Arc::new(Semaphore::new(2));
                let _occupied = large
                    .clone()
                    .acquire_many_owned(2)
                    .await
                    .expect("large pool open");
                let parking = Arc::new(Semaphore::new(1));
                // For the queued-for-parking case, someone else already holds
                // the only parking slot, so the send under test blocks on the
                // parking acquire itself — the wait this round introduced.
                let _squatter = matches!(phase, Phase::QueuedForParking)
                    .then(|| parking.clone().try_acquire_owned().expect("parking free"));
                let mut permit = parked_small_lane_permit(&small, &large, &parking);
                let mut waiting = tokio::spawn(async move {
                    permit.ensure_capacity_for(BIG).await;
                    permit
                });

                // Phase 1 holds the small slot; phase 2 has parked without one,
                // or is still queued for a slot while holding one.
                let elapse = if park_first {
                    super::super::UPGRADE_SLOT_HOLD_WINDOW * 2
                } else {
                    super::super::UPGRADE_SLOT_HOLD_WINDOW / 2
                };
                assert!(
                    tokio::time::timeout(elapse, &mut waiting).await.is_err(),
                    "[park_first={park_first}] precondition: still waiting"
                );
                let parked_now = matches!(phase, Phase::Parked);
                assert_eq!(
                    parking.available_permits(),
                    usize::from(matches!(phase, Phase::HoldingSlot)),
                    "[{phase:?}] precondition: holds a parking slot iff parked"
                );
                assert_eq!(
                    small.available_permits(),
                    if parked_now { 12 } else { 11 },
                    "[{phase:?}] precondition: still holds its small-lane slot unless parked"
                );

                // Cancel it the way a shutdown would. `timeout` alone would NOT
                // do this — dropping a JoinHandle detaches the task, it does not
                // abort it — and the large permit is deliberately still held, so
                // nothing but the abort can end this wait.
                waiting.abort();
                let cancelled = match waiting.await {
                    Err(err) => err.is_cancelled(),
                    Ok(_) => false,
                };
                assert!(
                    cancelled,
                    "[{phase:?}] the send must have been cancelled mid-wait"
                );

                assert_eq!(
                    small.available_permits(),
                    12,
                    "[{phase:?}] the small-lane slot must come back"
                );
                drop(_squatter);
                assert_eq!(
                    parking.available_permits(),
                    1,
                    "[{phase:?}] and so must the parking slot"
                );
                // No assertion on `large` here: the test holds both of its
                // permits for the whole run, so any such check is vacuous. The
                // small and parking pools above are what discriminate.
            }
        }

        /// Shutdown: a closed large pool must not strand the send forever. It
        /// proceeds without large-lane capacity — a deliberate, documented
        /// bypass, because the lane worker is exiting anyway.
        #[tokio::test(start_paused = true)]
        async fn closed_large_pool_does_not_strand_the_send() {
            let small = Arc::new(Semaphore::new(12));
            let large = Arc::new(Semaphore::new(1));
            let mut permit = small_lane_permit(&small, &large);
            large.close();

            tokio::time::timeout(Duration::from_secs(5), permit.ensure_capacity_for(BIG))
                .await
                .expect("a closed pool must not block the send forever");
            drop(permit);
            assert_eq!(
                small.available_permits(),
                12,
                "and the small-lane permit is still released exactly once"
            );
        }

        /// The same, but closing the pool AFTER the send has already parked —
        /// the one path where a send proceeds holding no permit at all. Phase 1
        /// and phase 2 take different exits, and the test above only covers
        /// phase 1.
        #[tokio::test(start_paused = true)]
        async fn large_pool_closing_mid_park_does_not_strand_the_send() {
            let small = Arc::new(Semaphore::new(12));
            let large = Arc::new(Semaphore::new(1));
            let parking = Arc::new(Semaphore::new(1));
            let _occupied = large
                .clone()
                .acquire_owned()
                .await
                .expect("large pool open");
            let mut permit = parked_small_lane_permit(&small, &large, &parking);
            let mut waiting = tokio::spawn(async move {
                permit.ensure_capacity_for(BIG).await;
                permit
            });
            assert!(
                tokio::time::timeout(super::super::UPGRADE_SLOT_HOLD_WINDOW * 2, &mut waiting)
                    .await
                    .is_err(),
                "precondition: parked, waiting on a pool that will never free"
            );
            assert_eq!(small.available_permits(), 12, "precondition: parked");

            large.close();
            let permit = tokio::time::timeout(Duration::from_secs(5), waiting)
                .await
                .expect("closing the pool must release the parked send")
                .expect("task");
            drop(permit);
            assert_eq!(
                parking.available_permits(),
                1,
                "and the parking slot goes back"
            );
        }

        /// The production classifier INPUT. `classify_payload_lane` is pure and
        /// pinned above; this pins the predicate that feeds it, which is what
        /// `BroadcastQueue::enqueue` actually calls. Dropping the `!`, swapping
        /// `&&` for `||`, or hard-coding either term would otherwise leave every
        /// other test in the crate green.
        #[test]
        fn delta_send_expected_requires_a_cached_summary_and_an_unarmed_memo() {
            use crate::ring::delta_incompat::{DeltaIncompat, INCOMPAT_TRIP_THRESHOLD};
            use crate::ring::interest::InterestManager;
            use crate::util::time_source::{DynTimeSource, SharedMockTimeSource};
            use freenet_stdlib::prelude::StateSummary;

            let clock = SharedMockTimeSource::new();
            let time: DynTimeSource = Arc::new(clock);
            let interest = InterestManager::new(time.clone());
            let memo = DeltaIncompat::new(time);

            let key = contract(3);
            let target = PeerKeyLocation::random();
            let peer = PeerKey::from(target.pub_key().clone());

            assert!(
                !delta_send_expected(&interest, &memo, &key, &target),
                "no interest entry at all: the first send must be full state"
            );

            interest.register_peer_interest(&key, peer.clone(), None, false);
            assert!(
                !delta_send_expected(&interest, &memo, &key, &target),
                "interested but summary-less: nothing to compute a delta against"
            );

            interest.update_peer_summary(&key, &peer, StateSummary::from(vec![1, 2, 3]));
            assert!(
                delta_send_expected(&interest, &memo, &key, &target),
                "a cached summary is what makes the send a delta"
            );

            // Arm the delta-incompat memo for this contract: it rejects deltas,
            // so the send is full state despite the cached summary.
            let addr = |port: u16| -> std::net::SocketAddr {
                format!("127.0.0.1:{port}").parse().unwrap()
            };
            for i in 0..INCOMPAT_TRIP_THRESHOLD {
                memo.record_delta_sent(*key.id(), addr(6000 + i as u16));
                memo.note_resync_request(*key.id(), addr(6000 + i as u16));
            }
            assert!(
                memo.deltas_suppressed_peek(key.id()),
                "precondition: the memo is armed"
            );
            assert!(
                !delta_send_expected(&interest, &memo, &key, &target),
                "an armed memo means full state, cached summary or not"
            );
        }

        /// The composition `enqueue` actually calls. The classifier and the
        /// predicate are each pinned above; this pins that they are wired
        /// together the right way round, which is where a silent restoration of
        /// #4961 would live.
        #[test]
        fn lane_for_routes_a_large_state_delta_send_to_the_small_lane() {
            use crate::ring::delta_incompat::{DeltaIncompat, INCOMPAT_TRIP_THRESHOLD};
            use crate::ring::interest::InterestManager;
            use crate::util::time_source::{DynTimeSource, SharedMockTimeSource};
            use freenet_stdlib::prelude::StateSummary;

            let time: DynTimeSource = Arc::new(SharedMockTimeSource::new());
            let interest = InterestManager::new(time.clone());
            let memo = DeltaIncompat::new(time);
            let key = contract(4);
            let target = PeerKeyLocation::random();
            let peer = PeerKey::from(target.pub_key().clone());
            let lane = |state_size| lane_for(&interest, &memo, &key, &target, state_size);

            assert_eq!(
                lane(BIG),
                QueuedPayloadClass::Large,
                "no cached summary: the whole state goes on the wire"
            );
            assert_eq!(
                lane(16),
                QueuedPayloadClass::Small,
                "a small state is small however the payload is shaped"
            );

            interest.register_peer_interest(&key, peer.clone(), None, false);
            interest.update_peer_summary(&key, &peer, StateSummary::from(vec![1, 2, 3]));
            assert_eq!(
                lane(BIG),
                QueuedPayloadClass::Small,
                "THE #4961 CASE: a >64 KiB contract sending a delta to a peer whose \
                 summary we hold must not spend one of the 2 large-lane permits"
            );
            assert_eq!(
                lane(super::super::LARGE_STATE_LANE_THRESHOLD),
                QueuedPayloadClass::Large,
                "a multi-megabyte state is queued large even with a cached summary"
            );

            let addr = |port: u16| -> std::net::SocketAddr {
                format!("127.0.0.1:{port}").parse().unwrap()
            };
            for i in 0..INCOMPAT_TRIP_THRESHOLD {
                memo.record_delta_sent(*key.id(), addr(7000 + i as u16));
                memo.note_resync_request(*key.id(), addr(7000 + i as u16));
            }
            assert_eq!(
                lane(BIG),
                QueuedPayloadClass::Large,
                "...but once the contract is known to reject deltas, it is a \
                 full-state send again"
            );
        }
    }
} // end `mod queue` (cfg-gated)

#[cfg(not(feature = "simulation_tests"))]
pub(crate) use queue::{BroadcastQueue, max_queue_depth_for_connections};

/// The large lane's permit count, for the fan-out memory test in
/// `p2p_protoc`, which derives its bound from it.
#[cfg(all(test, not(feature = "simulation_tests")))]
pub(super) const LARGE_LANE_PERMITS: usize = queue::DEFAULT_LARGE_PAYLOAD_CONCURRENCY;

/// Classify the result of awaiting the streaming completion oneshot into
/// "the message was actually delivered" vs "the permit can be released but the
/// message was dropped".
///
/// Issue #4235: the broadcast queue holds a semaphore permit for the duration
/// of a streaming broadcast and releases it when the completion signal fires.
/// The signal fires in *every* terminal case so the permit is never leaked —
/// including drops (peer channel closed, congestion timeout per #4145, no
/// connection, transport send error, cwnd-wait early return). Only a real
/// [`StreamSendOutcome::Delivered`] must be treated as a send; treating
/// a drop as a delivery refreshes the peer's interest TTL on a transfer that
/// never landed and caches its summary, suppressing the next summary-mismatch
/// resend that should have detected the drop.
///
/// The argument is the result of `timeout(.., completion_rx).await`:
/// - `Ok(Ok(Delivered))` → delivered.
/// - `Ok(Ok(Dropped))`   → dropped (an explicit drop path signaled the permit).
/// - `Ok(Err(_))`        → dropped (oneshot dropped without a signal, e.g. a
///   queued message whose send never started).
/// - `Err(_)`            → dropped (we timed out waiting for completion).
fn streaming_completion_delivered(completion: StreamCompletionResult) -> bool {
    matches!(completion, Ok(Ok(StreamSendOutcome::Delivered)))
}

/// The outcome a streaming completion reported, or `None` when it reported
/// none (the oneshot was dropped unsignalled, or the wait timed out).
fn stream_outcome_of(completion: &StreamCompletionResult) -> Option<StreamSendOutcome> {
    match completion {
        Ok(Ok(outcome)) => Some(*outcome),
        Ok(Err(_)) | Err(_) => None,
    }
}

/// Result of awaiting the streaming completion oneshot under a timeout:
/// `timeout(.., completion_rx).await`. The inner `Ok`/`Err` distinguishes a
/// delivered/dropped signal from a dropped oneshot; the outer `Err` is the
/// wait timeout.
type StreamCompletionResult = Result<
    Result<StreamSendOutcome, tokio::sync::oneshot::error::RecvError>,
    tokio::time::error::Elapsed,
>;

/// Apply the broadcast queue's post-send delivery gate to the interest manager.
///
/// This is the single production gate for #4235: it classifies the streaming
/// `completion` result and, ONLY on a real delivery, records the send telemetry,
/// refreshes the peer's interest TTL, and caches the peer summary. A drop or a
/// timeout releases the permit (handled by the caller) but must not touch the
/// interest manager — refreshing on a transfer that never landed extends the
/// peer's TTL falsely and caching the summary suppresses the next
/// summary-mismatch resend that should have re-sent the dropped state.
///
/// Returns the classified delivery outcome so the caller can log it.
///
/// The classification and the gated side effects are deliberately co-located in
/// one function so a regression test can drive the *real* gate. A future
/// refactor that mis-binds delivery here (e.g. reverting to a bare "the send was
/// enqueued" check) is caught by
/// `drop_outcome_does_not_refresh_interest_or_cache_summary`.
// The args mirror the streaming call site's locals; bundling them into a struct
// would obscure the (otherwise mechanical) gate this function exists to make
// testable.
#[allow(clippy::too_many_arguments)]
fn record_streaming_delivery<T: crate::util::time_source::TimeSource + Sync>(
    interest_manager: &crate::ring::interest::InterestManager<T>,
    completion: StreamCompletionResult,
    sent_delta: bool,
    key: &ContractKey,
    peer_key: &crate::ring::PeerKey,
    our_summary: Option<&freenet_stdlib::prelude::StateSummary<'static>>,
    state_size: usize,
    payload_size: usize,
) -> bool {
    let delivered = streaming_completion_delivered(completion);
    if delivered {
        record_delivery_to_interest(
            interest_manager,
            sent_delta,
            key,
            peer_key,
            our_summary,
            state_size,
            payload_size,
        );
    }
    delivered
}

/// The side effects a *delivered* broadcast applies to the interest manager:
/// record send telemetry, refresh the peer interest TTL, and cache the peer
/// summary (on ANY delivered broadcast — delta or full state — per #4145).
/// Factored out so both the streaming gate ([`record_streaming_delivery`]) and
/// the non-streaming path share one body.
fn record_delivery_to_interest<T: crate::util::time_source::TimeSource + Sync>(
    interest_manager: &crate::ring::interest::InterestManager<T>,
    sent_delta: bool,
    key: &ContractKey,
    peer_key: &crate::ring::PeerKey,
    our_summary: Option<&freenet_stdlib::prelude::StateSummary<'static>>,
    state_size: usize,
    payload_size: usize,
) {
    // Track delta vs full state sends for testing (PR #2763)
    #[cfg(any(test, feature = "testing"))]
    crate::node::stale_peer_heal_observations::record_state_send(key);
    if sent_delta {
        interest_manager.record_delta_send(state_size, payload_size);
        crate::config::GlobalTestMetrics::record_delta_send(payload_size);
    } else {
        interest_manager.record_full_state_send();
        crate::config::GlobalTestMetrics::record_full_state_send(payload_size);
    }

    // Issue #3046: Refresh the peer's interest TTL on every successful send
    interest_manager.refresh_peer_interest(key, peer_key);

    // Issue #4145: Cache the peer summary on ANY delivered broadcast — delta OR
    // full state — not just deltas.
    //
    // PR #2763 originally gated this on `sent_delta` because a streamed
    // full-state "success" didn't reliably mean the peer received the state:
    // caching `our_summary` for a peer that never got the state would make the
    // next delta unappliable (wrong base) and diverge. That gate created a
    // chicken-and-egg: a delta needs the peer's cached summary, but the summary
    // was only cached after a delta — so every NEW subscriber (and any peer
    // whose summary was cleared) starts on full state and is trapped sending
    // full state forever. Under sustained fan-out that is the #4233 full-state
    // broadcast storm.
    //
    // #4235 added a real-delivery signal (`StreamSendOutcome::Delivered`).
    // This helper runs only on a delivered broadcast: for the streaming
    // (full-state) path the caller gates it behind
    // `record_streaming_delivery` → `streaming_completion_delivered`, and for
    // the non-streaming path it runs only inside the send-success arm.
    //
    // Caching `our_summary` on ANY delivered broadcast (delta or full state) is
    // safe even though `Delivered` is a SENDER-SIDE completion (the last
    // fragment was handed to the transport — see outbound_stream.rs ~434 — NOT a
    // receiver ACK), so on the streaming path a lost stream tail could leave the
    // peer without the state and the cached summary momentarily wrong. Two
    // backstops bound that window: the periodic InterestSync summary exchange
    // re-reconciles what each peer actually has, and a delta that fails to
    // apply at the receiver triggers a ResyncRequest that clears the sender's
    // cached summary (node.rs ~2119).
    //
    // #5238 CHANGED THE FIRST NUMBER, and it is the backstop that matters for
    // this specific case. This comment used to say "~5 min", which was the
    // heartbeat interval, because the exchange re-examined every shared
    // contract on every heartbeat. It is now a bounded rotating window of
    // `MAX_DIGEST_SUMMARIES_PER_REPLY` contracts per reply, so a GIVEN contract
    // is re-examined every `ceil(shared / 64)` heartbeats — on the order of 40
    // minutes at the shared-set sizes measured in the field, not 5.
    //
    // The second backstop cannot cover the gap, which is why the number is
    // worth stating here rather than only at the cap. It fires on a delta that
    // FAILS TO APPLY; in the case this paragraph is about nothing is sent at
    // all, because `plan_fanout_send` returns `Skip` on a byte-equal cached
    // belief, so no delta exists to fail. After a lost stream tail on a
    // contract that then goes quiet, the sender holds V2, the peer holds V1,
    // the sender believes the peer holds V2, and anti-entropy is the only
    // correction. Any later UPDATE to that contract does get sent (our summary
    // then differs from the cached one), so the exposure is confined to
    // quiescent contracts — but for those the window grew by roughly 8x.
    // The streaming `Delivered`
    // signal is sender-side completion, so the rare tail-loss case is corrected
    // by those backstops rather than by an end-to-end ack here. Caching lets the
    // NEXT broadcast to this peer be a small delta instead of full state.
    // (Telemetry above still records delta-vs-full-state separately.)
    // #4952: this MUST be the upsert, not `update_peer_summary` — the latter
    // silently no-ops for a peer with no interest entry, which turned every
    // advertised co-host (fan-out targets come from NeighborHosting, a
    // population frequently untracked at broadcast time) into a full-state
    // fixed point: full state on every update, forever. The upsert creates the
    // entry (capped, no demand-counter writes) so the next send is a delta.
    if let Some(summary) = our_summary {
        interest_manager.upsert_peer_summary_from(
            key,
            peer_key,
            summary.clone(),
            crate::ring::interest::SummaryPopulationSource::Delivery,
        );
    }
}

/// Build the originator target list to attach to one leg of a fan-out (#5147),
/// or `None` when the recipient is on a pre-floor release.
///
/// `None` is the fail-closed answer, and it is what an unknown peer version
/// yields: a pre-floor peer has no `BroadcastToV2` variant index, would fail to
/// bincode-decode one, and the connection would be CLOSED. The caller's
/// fallback is the legacy message, byte-identical to what every peer receives
/// today, so failing closed costs the duplicate bandwidth we already spend and
/// never costs convergence.
///
/// The recipient is excluded from its own list. It obviously has what we are
/// sending it, and it excludes itself from its own fan-out anyway, so naming it
/// would spend 8 bytes to say nothing.
///
/// The list describes who we ENQUEUED to, which is not identical to who
/// receives bytes. Some of the gap is benign: the empty-delta return skips a
/// peer precisely BECAUSE it already holds this state, so naming it is correct.
///
/// The rest is NOT benign, and the full list matters because every entry on it
/// converts a transient one-hop loss into a network-visible divergence that
/// heals only on the ~5-minute interest heartbeat:
///
/// * **Queue eviction at capacity** (`max_queue_depth`) — an evicted leg never
///   sends, yet stays named, under exactly the load that causes eviction.
/// * **Send failure** — `bridge.send` returning `Err`, a stream dropped or
///   timed out before `Delivered`, or a payload that fails to serialize. These
///   also cluster under congestion.
/// * **A leg skipped because the contract handler was busy**
///   (`PropagationEvent::SkipHandlerBusy`), again under load.
/// * **`should_broadcast_contract` returning false**, and a target whose
///   `socket_addr()` is `None`.
/// * **`fanout_send_needed` skipping on a cached summary.** The skip means the
///   peer already holds this state *according to our cache*, which is a belief,
///   not an ack — see the wrongly-cached-summary caveat in this module. Before
///   #5147 a wrong belief cost one leg and was corrected by the next
///   comparison; now it is exported one hop and the relayer suppresses too.
///
/// None of these are corrected for here. Closing them means finalising the list
/// only AFTER dispatch, i.e. a second pass over the fan-out, which the message
/// cannot wait for. The bound on all of them is the interest heartbeat.
pub(crate) fn target_list_for(
    op_manager: &Arc<OpManager>,
    tx: &crate::message::Transaction,
    peer_addr: std::net::SocketAddr,
    recipient: &crate::ring::PeerKey,
    fanout: &FanoutTargets,
) -> Option<crate::ring::broadcast_coverage::CoveredPeers> {
    if !op_manager
        .ring
        .connection_manager
        .supports_broadcast_target_list(peer_addr)
    {
        return None;
    }
    Some(crate::ring::broadcast_coverage::CoveredPeers::from_targets(
        tx,
        fanout.iter().filter(|pub_key| *pub_key != &recipient.0),
    ))
}

/// Shortest summary that an inline delta names by digest instead of carrying.
/// The bytes always tell the receiver more, and below this they cost at most
/// one more packet.
pub(crate) const DELTA_SUMMARY_DIGEST_MIN_LEN: usize = 1024;

/// The digest to send `peer_addr` in place of `summary` on an inline delta, or
/// `None` to send the summary itself: the peer is too old to read a digest
/// (`UpdateMsg::BroadcastDeltaDigest`), or `summary` is absent or shorter than
/// `min_len`.
pub(crate) fn delta_summary_digest_for(
    op_manager: &OpManager,
    peer_addr: std::net::SocketAddr,
    summary: Option<&freenet_stdlib::prelude::StateSummary<'_>>,
    min_len: usize,
) -> Option<crate::ring::interest::SummaryDigest> {
    let summary = summary.filter(|s| s.as_ref().len() >= min_len)?;
    op_manager
        .ring
        .connection_manager
        .supports_delta_summary_digest(peer_addr)
        .then(|| crate::ring::interest::summary_digest(summary.as_ref()))
}

/// Whether a computed delta of `delta_len` bytes requires streaming rather
/// than an inline message for a stored state of `state_len` bytes.
///
/// An inline message is handed to the bridge and the leg returns, releasing
/// its lane permit while the message waits in the transport's queue, so the
/// lanes limit how many inline payloads are built at once, not how many are
/// resident. A stream holds its lane permit while it is sent, for up to
/// [`STREAM_PERMIT_HOLD`]. For a state of at least [`LARGE_STATE_LANE_THRESHOLD`],
/// every delta over the streaming threshold (the same comparison as
/// `should_use_streaming`) must stream: post-`STREAM_DELTA_MIN_VERSION` peers
/// receive the delta via `UpdateMsg::BroadcastToDeltaStreaming` when
/// `delta_len < state_len / 2`, while pre-floor peers or deltas `>= state_len / 2`
/// fall back to streaming the shared full state (`FullLargeDeltaStreamed`, or
/// `FullNotEfficient` when `delta_len >= state_len`). A large-state fan-out
/// then sends inline only payloads of at most the threshold.
fn delta_sent_as_full_state(
    delta_len: usize,
    state_len: usize,
    streaming_threshold: usize,
) -> bool {
    state_len >= LARGE_STATE_LANE_THRESHOLD
        && crate::operations::should_use_streaming(streaming_threshold, state_len)
        && crate::operations::should_use_streaming(streaming_threshold, delta_len)
}

/// The size of the state the contract handler will summarize and diff for
/// this leg: the larger of the queued state and the last state committed to
/// the store for `key`.
///
/// The queued state can be stale: a write committed after this leg was
/// queued replaces the stored state, and the handler works on the stored
/// one. The committed size comes from the disk tracker's per-contract index
/// (`Ring::committed_state_size`), which every state write updates; it is
/// absent until the tracker is installed, which is why the queued size is
/// the floor.
pub(super) fn leg_state_size(
    op_manager: &OpManager,
    key: &ContractKey,
    new_state: &WrappedState,
) -> usize {
    let committed = op_manager
        .ring
        .committed_state_size(key)
        .map_or(0, |size| usize::try_from(size).unwrap_or(usize::MAX));
    new_state.size().max(committed)
}

/// The payload one broadcast leg selected, held until the leg has lane
/// capacity to send it.
///
/// The full state is held as the `WrappedState` itself, a reference count
/// shared by every leg of the fan-out, so a leg waiting for capacity holds no
/// copy of the state. A leg makes its own wire copy only once it may send:
/// the stream buffer, or the inline message (see [`Self::into_wire`]).
enum LegPayload {
    Delta(Vec<u8>),
    FullState(WrappedState),
}

impl LegPayload {
    fn size(&self) -> usize {
        match self {
            Self::Delta(delta) => delta.len(),
            Self::FullState(state) => state.size(),
        }
    }

    /// The wire form, for an inline message. Copies a full state, so it is
    /// called only after the leg holds lane capacity.
    fn into_wire(self) -> crate::message::DeltaOrFullState {
        match self {
            Self::Delta(delta) => crate::message::DeltaOrFullState::Delta(delta),
            Self::FullState(state) => {
                crate::message::DeltaOrFullState::FullState(state.as_ref().to_vec())
            }
        }
    }
}

/// Send a state change broadcast to a single peer.
///
/// This is the per-target body extracted from `broadcast_state_to_peers`.
/// It handles delta computation, streaming vs inline decision, and telemetry.
///
/// For streaming sends, a completion oneshot is created internally and threaded
/// through the stream send path. The function awaits it (with timeout) so the
/// semaphore permit — owned by `scheduling`, dropped when this function returns
/// — is held until the actual stream transfer finishes.
///
/// `scheduling` is `Some` exactly when the production queue dispatched this
/// send, and carries both the lane it was classified into and that lane's
/// permit. The sim fan-out calls in-line with `None` (no queue, no permits).
#[allow(clippy::too_many_arguments)]
pub(super) async fn broadcast_to_single_peer(
    bridge: &P2pBridge,
    op_manager: &Arc<OpManager>,
    key: ContractKey,
    new_state: WrappedState,
    target: PeerKeyLocation,
    scheduling: Option<QueueScheduling>,
    // The whole fan-out this send is one leg of (#5147). Used to build the
    // originator target list attached to this leg, minus the recipient itself.
    fanout: FanoutTargets,
) {
    use crate::message::NetMessage;
    use crate::node::network_bridge::NetworkBridge;
    use crate::operations::update::{BroadcastStreamingPayloadRef, UpdateMsg};
    use crate::ring::PeerKey;
    use crate::transport::StreamId;

    // #6143: every exit below that sends nothing logs at debug/trace only,
    // which release builds compile out. Each one is counted instead, per
    // contract, in the `update_propagation_summary` INFO line and the
    // `broadcast_payload_mix` telemetry (see `propagation_stats`).
    let Some(peer_addr) = target.socket_addr() else {
        record_propagation_event(op_manager, key.id(), PropagationEvent::SkipNoAddress);
        return;
    };

    // Split the bundle: the class is a fixed property of how this send was
    // SCHEDULED (the mismatch counters compare it against the real payload), the
    // permit is live state that may be upgraded once the payload is known, and
    // the budget claim debits actual wire bytes on commit (or releases on skip).
    let (queued_class, mut lane_permit, mut budget_claim) = match scheduling {
        Some(QueueScheduling {
            queued_class,
            permit,
            budget_claim,
        }) => (Some(queued_class), Some(permit), Some(budget_claim)),
        None => (None, None, None),
    };

    // Skip the summary/delta computation (and the per-peer send) entirely when
    // we hold no local state for `key`. The expensive `get_contract_summary`
    // call below is what drove the residual #4473 summarize storm on this
    // path-B caller. See `should_broadcast_contract`.
    if !should_broadcast_contract(op_manager, &key) {
        tracing::trace!(
            contract = %key,
            peer = %peer_addr,
            "Skipping broadcast - contract not hosted or in use"
        );
        record_propagation_event(op_manager, key.id(), PropagationEvent::SkipNotHosted);
        return;
    }

    let peer_key = PeerKey::from(target.pub_key().clone());

    // #6143 verify-soon: this peer was still stale in the confirm round and
    // passed every force condition, so neither the original legs nor a delta
    // heal reached it. Send
    // full state on the caller-named stream whatever its size (the path that
    // kept working in #6143), and skip the converged check: the belief it reads
    // is what the escalation distrusts.
    let forced_slot =
        op_manager
            .verify_soon
            .take_forced(&key, &peer_key, op_manager.ring.time_source.now());
    let forced_full = forced_slot.is_some();
    // Reports the forced stream's outcome: `delivered()` below records a
    // delivery, and dropping it on any other exit records a failure. Either
    // frees the node's forced slot.
    let mut forced_leg = forced_slot.map(|taken_at| {
        crate::operations::update::verify_soon::ForcedLeg::new(
            op_manager.verify_soon.clone(),
            op_manager.ring.time_source.clone(),
            taken_at,
        )
    });

    // A leg queued in the small lane may find the stored state has since grown
    // past `LARGE_STATE_LANE_THRESHOLD` (a later write replaced it). The
    // summary and delta below run against the stored state, so take a
    // large-lane permit BEFORE them, as the queue would have for a state this
    // size, rather than building a state-sized delta under one of the small
    // lane's 12 permits. Above the CPU clock start, so the wait is not billed
    // as contract CPU (see the `report_send_cpu` comment below).
    let leg_state_size = leg_state_size(op_manager, &key, &new_state);
    if leg_state_size >= LARGE_STATE_LANE_THRESHOLD {
        if let Some(permit) = lane_permit.as_mut() {
            permit.ensure_capacity_for(leg_state_size).await;
        }
    }

    // Cost telemetry (cost-aware eviction, #4861): attribute this per-peer
    // send's two costs to the contract:
    //   * `ExecCpuMicros` — the summarize + delta WASM work below, burned for
    //     EVERY peer send (dominant, otherwise-unmetered CPU for a
    //     high-frequency tiny-payload storm). Wall elapsed of the awaited
    //     computation via the ring's injected TimeSource; may include executor
    //     queueing, still work this send triggered.
    //   * `BroadcastFanoutCost` — the ACTUAL payload bytes put on the wire,
    //     known only HERE after delta selection (the #4903 review P1 fix: the
    //     dispatch site can no longer charge `full-state × targets`, which
    //     phantom-inflated a large-state contract that sends tiny deltas).
    // The CPU is reported at ALL exits (the WASM summarize+delta work is burned
    // regardless of whether the send lands): the two summary-skip exits and the
    // send-attempt path each report the CPU they burned. The payload BYTES are
    // reported ONLY on a real delivery (streaming `Delivered` / inline send Ok
    // — #4903 review round-3 Fix 4), NOT up-front: a dropped/timed-out stream or
    // a failed enqueue put nothing on the wire, so charging its bytes inflated
    // the contract's BroadcastFanoutCost with phantom fan-out. (This is why the
    // send-CPU and bytes reports are no longer batched — they now happen at
    // different points in the send lifecycle.)
    let cost_clock = op_manager.ring.time_source.clone();
    let send_wasm_started = cost_clock.now();
    // Reports ONLY the send-CPU (summarize+delta WASM), burned for every attempt
    // regardless of whether the send lands. The fan-out payload BYTES are charged
    // separately at the real-delivery sites below (#4903 review round-3 Fix 4),
    // so a dropped/timed-out stream or a failed enqueue never charges phantom
    // BroadcastFanoutCost.
    let report_send_cpu = |op_manager: &Arc<OpManager>| {
        use crate::topology::meter::ResourceType;
        let elapsed_us = cost_clock
            .now()
            .saturating_duration_since(send_wasm_started)
            .as_micros() as f64;
        op_manager.ring.report_contract_resource_usage(
            *key.id(),
            ResourceType::ExecCpuMicros,
            elapsed_us,
        );
    };

    // A leg that could not ask the contract handler sends nothing rather than a
    // large full state (see `full_state_allowed_when_handler_busy`). The wait is
    // not reported as contract CPU: the contract did not run. The peer is as
    // interested as before, so its interest must not age out meanwhile.
    let skip_handler_busy = || {
        tracing::debug!(
            contract = %key,
            peer = %peer_addr,
            state_size = leg_state_size,
            "Skipping broadcast - contract handler too busy"
        );
        op_manager
            .interest_manager
            .refresh_peer_interest(&key, &peer_key);
        record_propagation_event(op_manager, key.id(), PropagationEvent::SkipHandlerBusy);
    };

    // Get our summary for delta computation. Normally cached: the commit that
    // queued this leg summarized the state before emitting the broadcast.
    let mut our_summary = match op_manager
        .interest_manager
        .try_get_contract_summary(op_manager, &key)
        .await
    {
        Ok(summary) => Some(summary),
        Err(SummaryUnavailable::HandlerBusy)
            if !forced_full && !full_state_allowed_when_handler_busy(leg_state_size) =>
        {
            skip_handler_busy();
            return;
        }
        Err(_) => None,
    };

    // Read and classify the peer-summary state in one interest-manager
    // critical section. The optional RAII guard below only records impact if
    // the send reaches its real delivery gate.
    let (their_summary, tracked_missing_reason, missing_attempt) = if our_summary.is_some() {
        match op_manager
            .interest_manager
            .begin_peer_summary_broadcast(&key, &peer_key)
        {
            crate::ring::interest::PeerSummaryForBroadcast::Known(summary) => {
                (Some(summary), None, None)
            }
            crate::ring::interest::PeerSummaryForBroadcast::Missing { reason, attempt } => {
                (None, reason, attempt)
            }
        }
    } else {
        (None, None, None)
    };
    let mut missing_attempt_guard = missing_attempt.map(|attempt| {
        op_manager
            .interest_manager
            .missing_summary_attempt_guard(attempt)
    });

    // Semantic skip (#4894's fan-out counterpart). Byte-identical summaries
    // skip as before; byte-DIFFERING summaries are no longer trusted as proof
    // of divergence — a contract whose summary serializes
    // non-deterministically yields different bytes for the SAME logical
    // state, and re-sending full state for such a converged pair on every
    // fan-out is the nondeterministic-summary heal storm. `fanout_send_needed`
    // asks the shared delta cache whether the peer actually lacks state we
    // hold; on a miss the contract decides, here or in `compute_delta` below.
    if let (false, Some(ours), Some(theirs)) = (forced_full, &our_summary, &their_summary) {
        // Without suppression `compute_delta` below decides (see
        // `fanout_send_needed`). The non-counting read: this is no suppressed send.
        let probe = op_manager
            .ring
            .delta_incompat
            .deltas_suppressed_peek(key.id());
        let decision =
            fanout_send_needed(op_manager, &key, SummaryPair { ours, theirs }, probe).await;
        if decision == FanoutDecision::HandlerBusy
            && !full_state_allowed_when_handler_busy(leg_state_size)
        {
            skip_handler_busy();
            return;
        }
        if let FanoutDecision::Skip(skip) = decision {
            record_propagation_event(op_manager, key.id(), skip);
            tracing::trace!(
                contract = %key,
                peer = %peer_addr,
                "Skipping broadcast - peer already has our state (byte-equal \
                 or logically converged summaries)"
            );
            // Refresh the interest TTL even though nothing is sent (#3046,
            // #3093). A peer we believe is CONVERGED is not less interested
            // than a diverged one — skipping the payload must not expire the
            // interest.
            //
            // Only `record_delivery_to_interest` refreshed the TTL, and it runs
            // only on a delivered send, so every skip was silently aging the
            // entry toward `INTEREST_TTL`. That was unreachable in practice
            // while a renewal wiped the cached summary (no summary → no
            // `theirs` → no skip). Preserving the summary across renewals makes
            // the skip reachable, and without this the peer stops receiving
            // ANYTHING once the interest expires:
            // `test_interest_ttl_refresh_on_broadcast` caught exactly that,
            // decaying 98 → 29 → 0 broadcasts across the TTL boundary.
            //
            // TRADEOFF, stated honestly: `theirs` is OUR cached belief about the
            // peer (`interested_peers`), not evidence from it. So a wedged but
            // still-connected peer whose cached summary happens to match ours
            // gets refreshed indefinitely, where the TTL previously reaped it.
            // Two backstops bound that: disconnect drops the entry outright
            // (`InterestManager::remove_peer`), and the peer's own ~5-min
            // `Interests` heartbeat is a full REPLACE (node.rs), so an entry the
            // peer no longer claims is removed regardless of how recently we
            // refreshed it. TTL expiry is therefore not the mechanism that
            // reaps a live-but-wedged peer, and using it as one costs every
            // converged peer its updates.
            //
            // Refresh ONLY. Do not cache the summary or record delivery
            // telemetry here: nothing was delivered, and `sent_delta` has no
            // truthful value for a send that did not happen.
            op_manager
                .interest_manager
                .refresh_peer_interest(&key, &peer_key);
            report_send_cpu(op_manager);
            return;
        }
    }

    // Sender-side delta-incompatibility memo (the HQk7 resync loop): a
    // contract that repeatedly rejects deltas (its `update_state` only
    // accepts full states) turns every delta send into
    // delta → "Invalid update" → ResyncRequest → full-state resync → repeat.
    // While the memo is armed, skip the delta computation entirely and send
    // full state directly. See `crate::ring::delta_incompat`.
    let deltas_suppressed = op_manager.ring.delta_incompat.suppress_deltas(key.id());
    if deltas_suppressed {
        tracing::debug!(
            contract = %key,
            peer = %peer_addr,
            event = "delta_suppressed_incompat",
            "Contract is in delta-incompat backoff — sending full state instead of a delta"
        );
    }

    // Compute delta if we have their summary.
    //
    // Every arm below is tagged with the `PayloadArm` that produced it. The
    // three full-state arms have completely different remedies, and until
    // #3335 none of them were separately instrumented — the production
    // measurement could see that large states go out whole but not why. The
    // tag is carried to the real-delivery sites below and recorded there, so
    // the mix counts bytes that actually reached the wire.
    // Gate inputs for the `FullNotEfficient` arm, carried to the delivery site
    // so the payload-mix rollup can report the real (summary_size, state_size)
    // each refusal was observed under. `DeltaUnavailable::NotEfficient` has
    // always carried these, but its only reader was a `debug!` — compiled out
    // in release — so in production the refusals were unattributable. Since
    // #4923 the refusal itself is POST-compute (the computed delta was not
    // smaller than the state), so the ratio of these two inputs field-checks
    // the old pre-compute proxy rather than restating the trigger. See #3335.
    let mut not_efficient_gate_inputs: Option<(usize, usize)> = None;
    let peer_supports_stream_delta = op_manager
        .ring
        .connection_manager
        .supports_stream_delta(peer_addr);
    // #4961: WHY a tracked peer has no cached summary. Set only on the
    // `FullNoTheirSummaryTracked` arm below, where the entry exists to be read.
    let (payload, sent_delta, payload_arm) = match (&our_summary, &their_summary) {
        // #6143 verify-soon escalation: full state whatever the summaries say.
        // Checked first so it is attributed to its own arm.
        _ if forced_full => (
            LegPayload::FullState(new_state.clone()),
            false,
            PayloadArm::FullVerifyForced,
        ),
        // Scoped to the both-summaries-present case ON PURPOSE. When a summary
        // is missing a delta was impossible regardless of the memo, so letting
        // the suppression guard win there would credit the memo for a full
        // state it did not cause — overstating `FullDeltaSuppressed` and
        // undercounting the no-summary arms, which is exactly the distinction
        // this instrumentation exists to draw. Behavior is unchanged either way
        // (a missing summary falls to the no-summary arms below, which also
        // send full state and also never reach `compute_delta`), so this is
        // purely about attributing the bytes to the right cause.
        (Some(_), Some(_)) if deltas_suppressed => (
            LegPayload::FullState(new_state.clone()),
            false,
            PayloadArm::FullDeltaSuppressed,
        ),
        (Some(ours), Some(theirs)) => {
            match op_manager
                .interest_manager
                .compute_delta(op_manager, &key, theirs, ours, leg_state_size)
                .await
            {
                // For post-floor peers that would otherwise stream the delta,
                // a delta not strictly smaller than the full state is not
                // efficient to stream; send shared full state instead.
                // Pre-floor peers keep the unchanged `FullLargeDeltaStreamed`
                // arm below so pre-floor telemetry is unaffected.
                Ok(Some(delta))
                    if peer_supports_stream_delta
                        && crate::operations::should_use_streaming(
                            op_manager.streaming_threshold,
                            delta.as_ref().len(),
                        )
                        && delta.as_ref().len() >= leg_state_size =>
                {
                    drop(delta);
                    not_efficient_gate_inputs = Some((theirs.as_ref().len(), leg_state_size));
                    (
                        LegPayload::FullState(new_state.clone()),
                        false,
                        PayloadArm::FullNotEfficient,
                    )
                }
                // A delta too large to go inline for a >= 4 MiB state falls back
                // to a full-state stream when the peer cannot decode
                // `BroadcastToDeltaStreaming` (pre-0.2.171) OR when
                // `delta.len() >= leg_state_size / 2` (so the transient
                // `delta + serialized` double-buffer during `bincode::serialize`
                // stays strictly below `leg_state_size` and inside `lane_bound()`).
                Ok(Some(delta))
                    if delta_sent_as_full_state(
                        delta.as_ref().len(),
                        leg_state_size,
                        op_manager.streaming_threshold,
                    ) && (!peer_supports_stream_delta
                        || delta.as_ref().len() >= leg_state_size / 2) =>
                {
                    drop(delta);
                    (
                        LegPayload::FullState(new_state.clone()),
                        false,
                        PayloadArm::FullLargeDeltaStreamed,
                    )
                }
                Ok(Some(delta)) => (
                    LegPayload::Delta(delta.into_bytes()),
                    true,
                    PayloadArm::Delta,
                ),
                Ok(None) => {
                    // The contract computed an EMPTY delta against the peer's
                    // summary: the peer is logically converged despite the
                    // byte-differing summaries. The pre-fix arm "fell back" to
                    // sending FULL STATE here, which is what re-flooded a
                    // converged-but-nondeterministic-summary contract on every
                    // fan-out (the heal storm). Nothing to send — skip.
                    tracing::trace!(
                        contract = %key,
                        peer = %peer_addr,
                        "Skipping broadcast - contract reported empty delta \
                         (peer converged)"
                    );
                    // Same outcome as the summaries-equal skip above — "the peer
                    // is converged, send nothing" — so it owes the same TTL
                    // refresh, for the same reason and with the same tradeoff.
                    // This exit is self-limiting (the empty delta is cached, so
                    // the next fan-out takes the `Skip` path above and refreshes
                    // there), but a skip that ages the entry toward
                    // `INTEREST_TTL` is the same class of bug either way.
                    op_manager
                        .interest_manager
                        .refresh_peer_interest(&key, &peer_key);
                    // #4903 review P2: the summarize + delta WASM already ran,
                    // so account for the CPU it burned even though nothing is
                    // sent (no bytes). Previously this exit returned without
                    // reporting, undercounting the send-CPU axis.
                    report_send_cpu(op_manager);
                    record_propagation_event(
                        op_manager,
                        key.id(),
                        PropagationEvent::SkipEmptyDelta,
                    );
                    return;
                }
                Err(crate::ring::interest::DeltaUnavailable::HandlerBusy(_))
                    if !full_state_allowed_when_handler_busy(leg_state_size) =>
                {
                    skip_handler_busy();
                    return;
                }
                Err(err) => {
                    tracing::debug!(
                        contract = %key,
                        error = %err,
                        "Delta computation failed, falling back to full state"
                    );
                    // Split the refusal from a genuine failure: `NotEfficient`
                    // means the contract DID compute a delta but it was not
                    // smaller than our full state (post-#4923 semantics), so
                    // the full state sent here is the genuinely optimal
                    // payload — equal or fewer bytes than the refused delta.
                    let arm = match err {
                        crate::ring::interest::DeltaUnavailable::NotEfficient {
                            summary_size,
                            state_size,
                        } => {
                            not_efficient_gate_inputs = Some((summary_size, state_size));
                            PayloadArm::FullNotEfficient
                        }
                        crate::ring::interest::DeltaUnavailable::ComputeFailed(_)
                        | crate::ring::interest::DeltaUnavailable::HandlerBusy(_) => {
                            PayloadArm::FullComputeFailed
                        }
                    };
                    (LegPayload::FullState(new_state.clone()), false, arm)
                }
            }
        }
        // No summary on one side, so no delta was possible. Which side is
        // missing decides the remedy, and until #3335's follow-up they were
        // indistinguishable in the rollup:
        //
        //   * ours missing  -> the summary lookup failed: a WASM error or an
        //     unexpected reply, or, for a small state only, a contract handler
        //     too busy to answer. It also poisons the peer: `sender_summary_bytes`
        //     below is `unwrap_or_default()`, so the peer caches an EMPTY
        //     summary as ours with no way to tell it from a real one.
        //
        //   * theirs missing -> a peer-summary CACHE gap, and the two
        //     sub-cases differ in HOW they self-heal. Broadcast targets come
        //     from `neighbor_hosting` (advertised co-hosts) since #4642 step 9
        //     dropped the interest-manager fan-out arm, so a target is often
        //     untracked in `interested_peers` at broadcast time (the
        //     heartbeat-registration chain exists — register_local_hosting →
        //     Interests → register — but frequently hasn't fired or was
        //     full-replace-wiped for this pair). Pre-#4952 that population
        //     was a fixed point: the post-delivery cache write was a silent
        //     `update_peer_summary` no-op, so every broadcast stayed full
        //     state, permanently. Since #4952 the delivery path UPSERTS, so
        //     untracked is transient (one full state seeds the summary) and
        //     this arm should decay toward first-send-only levels — a
        //     persistent residual now implicates the seeding/heartbeat chain
        //     (e.g. an Interests full-replace wiping the pair each ~5 min),
        //     not the old structural trap. Tracked-but-summaryless (arm 6)
        //     repairs on the next delivery, same as before.
        //
        // `get_peer_interest` is an in-memory DashMap read — no contract
        // handler round-trip — so this classification costs nothing on a path
        // that has already decided to put a whole state on the wire.
        (None, _) => (
            LegPayload::FullState(new_state.clone()),
            false,
            PayloadArm::FullNoOurSummary,
        ),
        (Some(_), None) => {
            let arm = if tracked_missing_reason.is_some() {
                PayloadArm::FullNoTheirSummaryTracked
            } else {
                PayloadArm::FullNoTheirSummaryUntracked
            };
            (LegPayload::FullState(new_state.clone()), false, arm)
        }
    };
    // #5842: a FULL-STATE payload and the summary we send and record with it
    // must describe the same state. `our_summary` was read from the store at
    // the top of this function, but `new_state` is the state of the write that
    // queued this leg; when a later write commits in between, the summary is
    // NEWER than `new_state`. Recording that summary as the peer's made the
    // later write's own fan-out skip this peer as "already converged", and the
    // peer stayed behind until anti-entropy. So a full-state leg sends the
    // stored state and its summary, read together in one handler turn.
    //
    // The delta arm needs no snapshot: `compute_delta` diffs the state stored
    // when it runs, which is never older than the state `our_summary` was read
    // from, so the summary recorded for the peer can only be OLDER than what it
    // received. An older recorded summary costs at most a redundant send; a
    // newer one loses an update.
    let token_before = (matches!(&payload, LegPayload::FullState(_)) && our_summary.is_some())
        .then(|| op_manager.ring.state_hash_token(&key));
    let (payload, sent_summary, sent_state_size, snapshot_token) = match payload {
        // `our_summary` is `None` when the summary query already failed. Asking
        // the same handler again could only hold this leg's permit for a
        // timeout; there is no summary to record either way.
        //
        // A full-state arm holds the state as a `WrappedState`, a reference
        // count shared with every other leg of the fan-out, not a copy. Every
        // arm still binds it (`queued`) and either sends it or drops it, so a
        // state the snapshot replaces is released at once rather than after
        // the completion wait below.
        LegPayload::FullState(queued) if our_summary.is_none() => {
            (LegPayload::FullState(queued), None, new_state.size(), None)
        }
        LegPayload::FullState(queued) => {
            match get_contract_snapshot(op_manager, &key, &new_state).await {
                Ok((state, summary)) => {
                    drop(queued);
                    let size = state.size();
                    // Only bind `snapshot_token` when the monotonic token did not
                    // move during the snapshot read, so a concurrent write or
                    // eviction/re-PUT can never be paired with an earlier digest.
                    let snapshot_token = token_before
                        .filter(|&before| op_manager.ring.state_hash_token(&key) == before);
                    (
                        LegPayload::FullState(state),
                        Some(summary),
                        size,
                        snapshot_token,
                    )
                }
                Err(SummaryUnavailable::HandlerBusy)
                    if !forced_full && !full_state_allowed_when_handler_busy(leg_state_size) =>
                {
                    skip_handler_busy();
                    return;
                }
                // Without a snapshot we cannot say which state a summary describes,
                // so send the queued state and record no summary for the peer.
                // Recording one we could not vouch for loses updates (#5842).
                Err(_) => (LegPayload::FullState(queued), None, new_state.size(), None),
            }
        }
        delta @ LegPayload::Delta(_) => (delta, our_summary.take(), new_state.size(), None),
    };
    // Neither summary is needed past this point (`sent_summary` is what the
    // bookkeeping records), and the peer's has no size bound. Free both before
    // the completion wait below.
    drop(our_summary);
    drop(their_summary);
    let payload_size = payload.size();
    match (
        queued_class,
        payload_size < BROADCAST_QUEUE_PAYLOAD_SIZE_THRESHOLD,
    ) {
        (Some(QueuedPayloadClass::Large), true) => {
            crate::node::BROADCAST_QUEUE_EFFICIENCY_METRICS
                .record_queued_large_actual_small(payload_size);
        }
        (Some(QueuedPayloadClass::Small), false) => {
            crate::node::BROADCAST_QUEUE_EFFICIENCY_METRICS
                .record_queued_small_actual_large(payload_size);
        }
        _ => {}
    }
    // Attribute the summarize + delta WASM (CPU) burned to produce this send.
    // Reported for EVERY attempt (the WASM work ran regardless of whether the
    // send lands). The payload BYTES are charged separately, ONLY on a real
    // delivery below (#4903 review round-3 Fix 4) — not here — so a dropped or
    // failed send never charges phantom fan-out bytes. `payload_size` is the
    // real delta/full-state size chosen above, not a `full-state × targets`
    // over-estimate.
    //
    // MUST stay ABOVE `ensure_capacity_for`: all the WASM work is done by this
    // point, and that call can park for seconds waiting on uplink capacity.
    // `report_send_cpu` measures WALL time since `send_wasm_started`, so
    // reporting after the wait would bill a scheduler queue as contract CPU —
    // on the very axis (`ExecCpuMicros`) that cost-pressure eviction reads,
    // whose per-node floor is 50 ms/s. One 5 s wait would be 100× that floor
    // and could evict a contract for work it never did. Pinned by
    // `broadcast_to_single_peer_gates_wire_payload_on_lane_capacity_pin`.
    report_send_cpu(op_manager);

    let update_tx = crate::message::Transaction::new::<crate::operations::update::UpdateMsg>();

    // Hash-before-send (`IHAVE`) for non-forced full-state broadcasts at or
    // above `OFFER_STATE_MIN_SIZE` (8 KiB) or above `streaming_threshold` to
    // capable peers (`>= 0.2.168`).
    //
    // Large legs (currently holding a scarce `large_pool` permit or `>= 64 KiB`)
    // park on a bounded `upgrade_slots` permit so a slow peer cannot starve the
    // 2-slot large lane. Small-lane legs (`8 KiB..64 KiB`, holding a 12-slot
    // `small_pool` permit) keep their held `small_pool` permit across the offer
    // RTT instead of parking on `upgrade_slots` so they cannot starve multi-MB
    // stream offers or fall back into `large_pool` via `restore_after_offer`.
    // Small full states (< 8 KiB) and deltas (for example River chat) never
    // enter this branch and keep zero extra RTTs.
    let (payload, payload_size, sent_delta, payload_arm) =
        if matches!(&payload, LegPayload::FullState(_))
            && !forced_full
            && crate::operations::update::stream_offer::should_offer_state(
                op_manager.streaming_threshold,
                payload_size,
            )
            && op_manager
                .ring
                .connection_manager
                .supports_hash_before_stream(peer_addr)
        {
            let needs_park = lane_permit.as_ref().is_some_and(|permit| {
                permit.lane == QueuedPayloadClass::Large
                    || payload_size >= BROADCAST_QUEUE_PAYLOAD_SIZE_THRESHOLD
            });
            let (can_offer, park_slot) = match (needs_park, lane_permit.as_mut()) {
                (true, Some(permit)) => match permit.try_park_for_offer() {
                    Some(slot) => (true, Some(slot)),
                    None => (false, None),
                },
                _ => (true, None),
            };
            if !can_offer {
                (payload, payload_size, sent_delta, payload_arm)
            } else {
                let offered_state = match &payload {
                    LegPayload::FullState(state) => state,
                    LegPayload::Delta(_) => unreachable!("checked above"),
                };
                let outcome =
                    crate::operations::update::stream_offer::negotiate_large_stream_offer(
                        bridge,
                        op_manager,
                        update_tx,
                        key,
                        peer_addr,
                        &peer_key,
                        offered_state,
                        snapshot_token,
                        sent_summary.as_ref(),
                        sent_state_size,
                        deltas_suppressed,
                    )
                    .await;
                use crate::operations::update::stream_offer::StreamOfferOutcome;
                let next = match outcome {
                    StreamOfferOutcome::SkipAlreadyHave => {
                        drop(park_slot);
                        record_propagation_event(
                            op_manager,
                            key.id(),
                            PropagationEvent::SkipSummaryEqual,
                        );
                        return;
                    }
                    StreamOfferOutcome::SkipLogicallyConverged => {
                        drop(park_slot);
                        record_propagation_event(
                            op_manager,
                            key.id(),
                            PropagationEvent::SkipEmptyDelta,
                        );
                        return;
                    }
                    StreamOfferOutcome::SkipHandlerBusy => {
                        drop(park_slot);
                        skip_handler_busy();
                        return;
                    }
                    StreamOfferOutcome::SendInlineDelta(delta_bytes) => {
                        drop(payload);
                        let delta_len = delta_bytes.len();
                        (
                            LegPayload::Delta(delta_bytes),
                            delta_len,
                            true,
                            PayloadArm::Delta,
                        )
                    }
                    StreamOfferOutcome::ProceedStreaming => {
                        (payload, payload_size, sent_delta, payload_arm)
                    }
                };
                if let (Some(permit), Some(slot)) = (lane_permit.as_mut(), park_slot) {
                    permit.restore_after_offer(next.1, slot).await;
                }
                next
            }
        } else {
            (payload, payload_size, sent_delta, payload_arm)
        };

    // The lane was picked from a PREDICTION of this payload. Now that the real
    // size is known, make the permit match it before any bytes go out: a
    // mispredicted full state must wait for large-lane capacity exactly as if
    // it had been queued large, or 12 concurrent full-state streams saturate
    // the uplink — the failure this queue exists to prevent. The mismatch is
    // counted above first, so the prediction's accuracy stays measurable
    // independently of the correction. No-op for a correctly-classified send.
    if let Some(permit) = lane_permit.as_mut() {
        permit.ensure_capacity_for(payload_size).await;
    }

    // Re-check `supports_stream_delta` fresh AFTER all `.await`s (delta WASM,
    // OfferState RTT, lane permit upgrade) so a peer that downgraded or
    // reconnected at a reused address below `STREAM_DELTA_MIN_VERSION` never
    // receives wire index 10 (`BroadcastToDeltaStreaming`) or an oversized
    // inline delta.
    let peer_supports_stream_delta_now = op_manager
        .ring
        .connection_manager
        .supports_stream_delta(peer_addr);
    if !matches!(&payload, LegPayload::FullState(_))
        && crate::operations::should_use_streaming(op_manager.streaming_threshold, payload_size)
        && !peer_supports_stream_delta_now
        && (peer_supports_stream_delta
            || delta_sent_as_full_state(
                payload_size,
                leg_state_size,
                op_manager.streaming_threshold,
            ))
    {
        tracing::debug!(
            tx = %update_tx,
            contract = %key,
            peer = %peer_addr,
            payload_size,
            "Skipping large delta broadcast: peer downgraded below STREAM_DELTA_MIN_VERSION mid-leg"
        );
        record_propagation_event(op_manager, key.id(), PropagationEvent::SendFailed);
        return;
    }

    // Check if we should use streaming for this broadcast leg.
    // A verify-soon escalation always streams full state, whatever its size.
    // Large deltas (`> streaming_threshold`) stream via `BroadcastToDeltaStreaming`
    // only to peers at or above `STREAM_DELTA_MIN_VERSION`.
    let use_streaming = (matches!(&payload, LegPayload::FullState(_))
        && (forced_full
            || crate::operations::should_use_streaming(
                op_manager.streaming_threshold,
                payload_size,
            )))
        || (!matches!(&payload, LegPayload::FullState(_))
            && peer_supports_stream_delta_now
            && crate::operations::should_use_streaming(
                op_manager.streaming_threshold,
                payload_size,
            ));
    if forced_full {
        record_propagation_event(op_manager, key.id(), PropagationEvent::VerifyForcedFullSent);
        #[cfg(any(test, feature = "testing"))]
        crate::node::stale_peer_heal_observations::record_forced_leg(&key);
    }

    // Each branch below tracks whether the message was *actually delivered* to
    // the peer, as distinct from merely being enqueued for dispatch, and applies
    // the delivery gate itself. For the non-streaming path the two coincide (a
    // successful `bridge.send` is the terminal state we can observe). For the
    // streaming path they DON'T: the stream dispatch can be enqueued
    // successfully and then dropped (peer channel closed, congestion timeout per
    // #4145, no connection, transport error), and the completion oneshot fires
    // in all those cases purely to release the semaphore permit. Issue #4235:
    // only a real delivery should refresh the peer's interest TTL or cache its
    // summary — treating a drop as a delivery defeats the next summary-mismatch
    // round that would re-send the state.
    let send_result = if use_streaming {
        let sender_summary_slice = sent_summary.as_ref().map_or(&[][..], |s| s.as_ref());
        let (payload_bytes, is_delta_stream) = match payload {
            LegPayload::FullState(state) => {
                // Serialized straight from the shared state: the stream buffer is the
                // only copy of the state this leg makes, and it is made only now that
                // the leg holds lane capacity for it.
                let streaming_payload = BroadcastStreamingPayloadRef {
                    state_bytes: state.as_ref(),
                    sender_summary_bytes: sender_summary_slice,
                };
                let bytes = match bincode::serialize(&streaming_payload) {
                    Ok(b) => b,
                    Err(e) => {
                        tracing::warn!(
                            tx = %update_tx,
                            error = %e,
                            "Failed to serialize BroadcastStreamingPayload, skipping"
                        );
                        record_propagation_event(
                            op_manager,
                            key.id(),
                            PropagationEvent::SendFailed,
                        );
                        return;
                    }
                };
                // The serialized bytes are all the stream needs. Release this send's
                // references to the state now: the completion wait below can last up
                // to `stream_completion_timeout` (over 24 minutes for the largest
                // state), and the state is freed only once the last leg lets go of it.
                drop(state);
                (bytes, false)
            }
            LegPayload::Delta(delta) => {
                let streaming_payload = BroadcastStreamingPayloadRef {
                    state_bytes: delta.as_slice(),
                    sender_summary_bytes: sender_summary_slice,
                };
                let bytes = match bincode::serialize(&streaming_payload) {
                    Ok(b) => b,
                    Err(e) => {
                        tracing::warn!(
                            tx = %update_tx,
                            error = %e,
                            "Failed to serialize BroadcastToDeltaStreaming payload, skipping"
                        );
                        record_propagation_event(
                            op_manager,
                            key.id(),
                            PropagationEvent::SendFailed,
                        );
                        return;
                    }
                };
                drop(delta);
                (bytes, true)
            }
        };
        drop(new_state);
        let sid = StreamId::next();
        tracing::debug!(
            tx = %update_tx,
            contract = %key,
            peer = %peer_addr,
            stream_id = %sid,
            payload_size,
            is_delta_stream,
            "Using streaming for BroadcastTo (via queue)"
        );
        let covered = target_list_for(op_manager, &update_tx, peer_addr, &peer_key, &fanout);
        let msg = if is_delta_stream {
            UpdateMsg::BroadcastToDeltaStreaming {
                id: update_tx,
                stream_id: sid,
                key,
                total_size: payload_bytes.len() as u64,
                covered: covered
                    .unwrap_or_else(crate::ring::broadcast_coverage::CoveredPeers::empty),
            }
        } else {
            match covered {
                Some(covered) => UpdateMsg::BroadcastToStreamingV2 {
                    id: update_tx,
                    stream_id: sid,
                    key,
                    total_size: payload_bytes.len() as u64,
                    covered,
                },
                // Pre-floor peer: build the message through the SAME unchanged
                // expression it has always been built with, rather than a shared
                // constructor parameterised on an `Option`. Calling identical code
                // is a stronger guarantee that a pre-floor peer's bytes are
                // untouched than any amount of branch review (#5167's rationale).
                None => UpdateMsg::BroadcastToStreaming {
                    id: update_tx,
                    stream_id: sid,
                    key,
                    total_size: payload_bytes.len() as u64,
                },
            }
        };
        let net_msg: NetMessage = msg.into();
        // Serialize metadata for embedding in fragment #1 (fix #2757)
        let metadata = match bincode::serialize(&net_msg) {
            Ok(bytes) => Some(bytes::Bytes::from(bytes)),
            Err(e) => {
                tracing::warn!(
                    ?peer_addr,
                    error = %e,
                    "Failed to serialize BroadcastTo metadata for embedding"
                );
                None
            }
        };

        // Test seam: refuse this stream as a failed metadata send would.
        let send_res =
            if crate::operations::update::inline_leg_fault_injection::broadcast_stream_refused(
                op_manager, &key,
            ) {
                Err(crate::node::network_bridge::ConnectionError::SendNotCompleted(peer_addr))
            } else {
                // channel-safety: ok — unchanged send, on the detached
                // broadcast-queue task (not the event loop); only the seam
                // branch above is new.
                bridge.send(peer_addr, net_msg).await
            };
        if send_res.is_err() {
            // Telemetry gauge (#4440): the initial metadata send failed, so the
            // streaming broadcast never landed. This is a real streaming-
            // broadcast failure — and exactly the congestion failure mode that
            // would otherwise bias the gauge LOW when it matters most.
            BROADCAST_STREAM_METRICS.record_attempt(false);
        } else {
            // Create completion channel for the broadcast queue to track
            // when the actual stream transfer finishes.
            let (completion_tx, completion_rx) = tokio::sync::oneshot::channel();

            // The stream's declared length, which the receiver sizes its age
            // limit from: the state plus the sender summary plus framing.
            let stream_bytes = payload_bytes.len() as u64;
            // channel-safety: ok - broadcast_to_single_peer runs on the detached
            // broadcast-queue task, not the event loop; the StreamSend this
            // enqueues is drained by the loop, so it cannot self-stall it. The
            // #4001 `None` progress arg that brought this statement into the diff
            // does not change the send path.
            if let Err(err) = bridge
                .send_stream_with_completion(
                    peer_addr,
                    sid,
                    bytes::Bytes::from(payload_bytes),
                    metadata,
                    Some(completion_tx),
                    None,
                    super::outbound_message_mix::OutboundStreamKind::Update,
                )
                .await
            {
                // Telemetry gauge (#4440): stream dispatch failed before any
                // fragment was handed to the transport — also a streaming-
                // broadcast failure.
                BROADCAST_STREAM_METRICS.record_attempt(false);
                // `send_res` (the metadata send) was Ok, so the generic
                // failure count after this branch does not see this one.
                record_propagation_event(op_manager, key.id(), PropagationEvent::SendFailed);
                tracing::warn!(
                    tx = %update_tx,
                    peer = %peer_addr,
                    error = %err,
                    "Failed to send broadcast stream data"
                );
            } else {
                // Handed to the transport, as a stream. Debit the per-contract
                // byte budget (#5057) immediately on wire commit so concurrent
                // legs cannot overshoot while this stream transfers.
                if let Some(claim) = budget_claim.take() {
                    claim.commit_wire_bytes(usize::try_from(stream_bytes).unwrap_or(usize::MAX));
                }
                let completion_timeout = stream_completion_timeout(stream_bytes);
                // Record delta attribution at stream dispatch (bounded by
                // `completion_timeout`) so both fast receivers rejecting before
                // FIN ACK and slow (> 60s) transfers surviving periodic cleanup
                // are attributed.
                if sent_delta {
                    op_manager
                        .ring
                        .delta_incompat
                        .record_delta_stream_dispatched(*key.id(), peer_addr, completion_timeout);
                }
                record_propagation_event(
                    op_manager,
                    key.id(),
                    if sent_delta {
                        PropagationEvent::SentDelta
                    } else {
                        PropagationEvent::SentFull
                    },
                );
                record_propagation_event(op_manager, key.id(), PropagationEvent::WireStream);
                // Wait for the stream transfer to actually complete before
                // doing the delivery bookkeeping. The lane permit is held for
                // at most `STREAM_PERMIT_HOLD` of the wait; the queue's claim on
                // the pair (#5842) is held by our caller until we return. The
                // completion signal carries a `StreamSendOutcome` so we
                // distinguish a real delivery from a drop (#4235); a drop must
                // NOT be recorded as a send.
                let completion = await_stream_completion_releasing_permit(
                    completion_rx,
                    lane_permit.take(),
                    completion_timeout,
                )
                .await;
                record_propagation_stream_fate(
                    op_manager,
                    key.id(),
                    stream_outcome_of(&completion),
                );
                // Classify AND apply the delivery gate in one production call
                // (#4235): only a real `Delivered` refreshes interest / caches
                // the summary. See `record_streaming_delivery`.
                let delivered = record_streaming_delivery(
                    &op_manager.interest_manager,
                    completion,
                    sent_delta,
                    &key,
                    &peer_key,
                    sent_summary.as_ref(),
                    sent_state_size,
                    payload_size,
                );
                // Finalize in-flight streamed delta attribution: on delivery,
                // stamp a fresh 60s window for unconsumed entries; on drop,
                // clear `pending_until` so periodic cleanup reaps it normally.
                if sent_delta {
                    op_manager.ring.delta_incompat.finish_delta_stream(
                        *key.id(),
                        peer_addr,
                        delivered,
                    );
                }
                // Telemetry gauge (#4440): post-dispatch outcome: a drop,
                // dropped completion oneshot, or completion timeout is the
                // stream-assembly / transfer failure (`!delivered`). Together
                // with the two earlier exits above, exactly one
                // `record_attempt` fires per streaming broadcast invocation,
                // covering initial-send failure, stream-dispatch failure, and
                // post-dispatch drop/timeout/dropped-oneshot. Process-global
                // counter, read on the router_snapshot cadence (NOT a
                // per-failure event). This is the exact signal that flagged the
                // v0.2.73 incident.
                BROADCAST_STREAM_METRICS.record_attempt(delivered);
                if delivered {
                    if forced_leg.take().is_some_and(|leg| leg.delivered()) {
                        record_propagation_event(
                            op_manager,
                            key.id(),
                            PropagationEvent::VerifyForcedDelivered,
                        );
                    }
                    // #6574: a pending anti-entropy repair on this edge is
                    // judged only once our state actually reached the peer. A
                    // stream that failed or timed out gave the peer nothing to
                    // converge on, so it must not make the next stale
                    // comparison count as a futile repair.
                    op_manager
                        .interest_manager
                        .record_state_delivered(&key, &peer_key);
                    if let Some(guard) = missing_attempt_guard.as_mut() {
                        guard.mark_delivered(payload_size);
                    }
                    // #4903 review round-3 Fix 4: charge the fan-out payload
                    // bytes ONLY on a real delivery. A dropped/timed-out stream
                    // put no bytes on the wire; the send CPU was already charged
                    // for the attempt above.
                    op_manager.ring.report_contract_resource_usage(
                        *key.id(),
                        crate::topology::meter::ResourceType::BroadcastFanoutCost,
                        payload_size as f64,
                    );
                    // Same delivery gate as the cost axis above, so the mix and
                    // the cost axis always agree on what "sent" means (#3335).
                    op_manager.payload_mix.record_delivered(
                        payload_arm,
                        key.id(),
                        payload_size,
                        not_efficient_gate_inputs,
                        tracked_missing_reason,
                    );
                    tracing::debug!(
                        tx = %update_tx,
                        peer = %peer_addr,
                        "Broadcast stream completed successfully"
                    );
                } else {
                    // #6574: the leg spent the contract's byte budget and did
                    // not arrive. Enough of these on one edge let a pending
                    // repair be judged without a delivery, so a peer whose
                    // streams never complete is still quarantined.
                    op_manager
                        .interest_manager
                        .record_state_delivery_failed(&key, &peer_key);
                    tracing::debug!(
                        tx = %update_tx,
                        peer = %peer_addr,
                        timeout_secs = completion_timeout.as_secs(),
                        "Broadcast stream dropped or timed out before delivery \
                         (permit released, interest NOT refreshed)"
                    );
                }
            }
        }
        send_res
    } else {
        let covered = target_list_for(op_manager, &update_tx, peer_addr, &peer_key, &fanout);
        // Chosen after every `.await` of this leg, from the peer's version now.
        let digest = if matches!(&payload, LegPayload::Delta(_)) {
            delta_summary_digest_for(
                op_manager,
                peer_addr,
                sent_summary.as_ref(),
                DELTA_SUMMARY_DIGEST_MIN_LEN,
            )
        } else {
            None
        };
        let msg = match (covered, digest, payload.into_wire()) {
            (covered, Some(digest), crate::message::DeltaOrFullState::Delta(delta)) => {
                UpdateMsg::BroadcastDeltaDigest {
                    id: update_tx,
                    key,
                    delta,
                    sender_summary_digest: digest,
                    // Naming nobody is what the legacy `BroadcastTo` says.
                    covered: covered
                        .unwrap_or_else(crate::ring::broadcast_coverage::CoveredPeers::empty),
                }
            }
            (Some(covered), _, payload) => UpdateMsg::BroadcastToV2 {
                id: update_tx,
                key,
                payload,
                sender_summary_bytes: sent_summary
                    .as_ref()
                    .map(|s| s.as_ref().to_vec())
                    .unwrap_or_default(),
                covered,
            },
            // See the streaming twin: the legacy arm is the untouched original
            // expression, deliberately duplicated rather than factored.
            (None, _, payload) => UpdateMsg::BroadcastTo {
                id: update_tx,
                key,
                payload,
                sender_summary_bytes: sent_summary
                    .as_ref()
                    .map(|s| s.as_ref().to_vec())
                    .unwrap_or_default(),
            },
        };
        let sent_digest = matches!(&msg, UpdateMsg::BroadcastDeltaDigest { .. });
        // Measure full inline wire size (payload + sender_summary_bytes +
        // covered peer list + framing) before moving the message into the
        // transport send so contracts with large summaries cannot bypass #5057.
        // `bincode::serialized_size` walks fields without heap allocation, so
        // the accounting cost is negligible compared to transport encryption.
        let net_msg: NetMessage = msg.into();
        let inline_wire_bytes = bincode::serialized_size(&net_msg)
            .map(|n| usize::try_from(n).unwrap_or(usize::MAX))
            .unwrap_or_else(|_| {
                payload_size.saturating_add(sent_summary.as_ref().map_or(0, |s| s.as_ref().len()))
            });
        // Test seam for the #6143 failure class: the bridge "accepts" the
        // leg and it never arrives, or arrives late. Always `Send` outside
        // test builds.
        use crate::operations::update::inline_leg_fault_injection::{LegFate, inline_leg_fate};
        let res = match inline_leg_fate(op_manager, &key) {
            // channel-safety: ok — the same send as before the test seam
            // wrapped it: broadcast_to_single_peer runs on the detached
            // broadcast-queue task, not the event loop (see above).
            LegFate::Send => bridge.send(peer_addr, net_msg).await,
            LegFate::Swallow => Ok(()),
            LegFate::Delay(delay) => {
                let bridge = bridge.clone();
                // Fire-and-forget on purpose: a test-only late delivery that
                // ends after one send; nothing needs its handle.
                drop(crate::config::GlobalExecutor::spawn(async move {
                    tokio::time::sleep(delay).await;
                    // channel-safety: ok — test-only delayed leg on its own
                    // detached task; nothing waits on it.
                    if let Err(e) = bridge.send(peer_addr, net_msg).await {
                        tracing::debug!(error = %e, "delayed test leg not sent");
                    }
                }));
                Ok(())
            }
        };
        // Non-streaming inline broadcasts have no separate transfer phase: a
        // successful enqueue is the terminal state we can observe, so delivery
        // tracks the send result (unchanged pre-#4235 behavior for this path).
        if res.is_ok() {
            if let Some(claim) = budget_claim.take() {
                claim.commit_wire_bytes(inline_wire_bytes);
            }
            // #6574: the inline path has no separate transfer phase, so a
            // successful send is the delivery signal (see the stream branch).
            op_manager
                .interest_manager
                .record_state_delivered(&key, &peer_key);
            if sent_digest {
                record_propagation_event(op_manager, key.id(), PropagationEvent::SentDeltaDigest);
            }
            record_propagation_event(
                op_manager,
                key.id(),
                if sent_delta {
                    PropagationEvent::SentDelta
                } else {
                    PropagationEvent::SentFull
                },
            );
            if let Some(guard) = missing_attempt_guard.as_mut() {
                guard.mark_delivered(payload_size);
            }
            // #4903 review round-3 Fix 4: charge the fan-out payload bytes on a
            // successful send only. For the inline path a successful enqueue is
            // the terminal delivery signal (see the branch comment above); the
            // send CPU was already charged for the attempt.
            op_manager.ring.report_contract_resource_usage(
                *key.id(),
                crate::topology::meter::ResourceType::BroadcastFanoutCost,
                payload_size as f64,
            );
            // Same delivery gate as the cost axis above, so the mix and the
            // cost axis always agree on what "sent" means (#3335).
            op_manager.payload_mix.record_delivered(
                payload_arm,
                key.id(),
                payload_size,
                not_efficient_gate_inputs,
                tracked_missing_reason,
            );
            // Delta-incompat attribution (HQk7 resync loop): remember that we
            // just delivered an inline DELTA to this peer so a prompt
            // `ResyncRequest` from it can be attributed to the delta failing
            // to apply (streamed deltas record at dispatch and refresh on
            // delivery in the streaming branch above).
            // See `crate::ring::delta_incompat`.
            if sent_delta {
                op_manager
                    .ring
                    .delta_incompat
                    .record_delta_sent(*key.id(), peer_addr);
            }
            // Record telemetry, refresh peer interest, and cache the peer
            // summary — see `record_delivery_to_interest`. The streaming branch
            // applies the same gate via `record_streaming_delivery` (#4235);
            // this inline branch shares that body.
            record_delivery_to_interest(
                &op_manager.interest_manager,
                sent_delta,
                &key,
                &peer_key,
                sent_summary.as_ref(),
                sent_state_size,
                payload_size,
            );
        }
        res
    };

    if let Err(err) = &send_result {
        record_propagation_event(op_manager, key.id(), PropagationEvent::SendFailed);
        tracing::warn!(
            tx = %update_tx,
            peer = %peer_addr,
            error = %err,
            "Failed to send state change broadcast (queued)"
        );
    }

    // NOTE: telemetry / interest-refresh / summary-cache are intentionally NOT
    // applied here. Issue #4235: each branch above applies the delivery gate
    // itself — the streaming branch via `record_streaming_delivery` (gated on a
    // real `Delivered` completion, NOT on the enqueue succeeding), the inline
    // branch via `record_delivery_to_interest` (gated on the send succeeding). A
    // dropped stream still released the permit but must not refresh interest or
    // cache the summary.
}

#[cfg(test)]
mod stream_completion_timeout_tests {
    use super::{
        STREAM_PERMIT_HOLD, STREAM_WAIT_MIN_MARGIN, SendLanePermit,
        await_stream_completion_releasing_permit, stream_completion_timeout,
    };
    use crate::transport::peer_connection::streaming::{
        MAX_STREAM_TOTAL_BYTES, max_inbound_stream_age,
    };
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::Semaphore;

    const MIB: u64 = 1024 * 1024;

    /// The flat wait this replaced, for every payload size.
    const FLAT_WAIT: Duration = Duration::from_secs(120);

    /// The wait is the receiver's age limit for the size (5 minutes for small
    /// streams, the stream at 32 KiB/s above that) less a tenth of it, and at
    /// least 30 s.
    #[test]
    fn the_wait_stops_short_of_the_receivers_age_limit() {
        assert_eq!(stream_completion_timeout(0), Duration::from_secs(270));
        assert_eq!(stream_completion_timeout(MIB), Duration::from_secs(270));
        assert_eq!(
            stream_completion_timeout(16 * MIB),
            Duration::from_millis(460_800)
        );
        assert_eq!(
            stream_completion_timeout(31 * MIB),
            Duration::from_millis(892_800)
        );
        let mut size = 1u64;
        while size <= MAX_STREAM_TOTAL_BYTES {
            let limit = max_inbound_stream_age(size);
            let wait = stream_completion_timeout(size);
            let margin = limit - wait;
            assert!(margin >= STREAM_WAIT_MIN_MARGIN, "{size} B: {margin:?}");
            assert!(margin >= limit / 10, "{size} B: {margin:?} of {limit:?}");
            size = size * 3 / 2 + 1;
        }
    }

    /// A 16 MiB stream arriving between the flat 120 s and the scaled wait:
    /// the flat wait gave up on it, so the send counted as not delivered (no
    /// summary cached, interest not refreshed, the next update resending the
    /// whole state); the size-scaled wait sees it delivered. The arrival time
    /// is derived from the formula, so it tracks a change to the rate.
    #[tokio::test(start_paused = true)]
    async fn a_slow_large_stream_completes_inside_the_wait() {
        const SIZE: u64 = 16 * MIB;
        let scaled = stream_completion_timeout(SIZE);
        let arrives = (FLAT_WAIT + scaled) / 2;
        assert!(arrives > FLAT_WAIT && arrives < scaled, "premise");

        let wait = |timeout: Duration| async move {
            let (tx, rx) = tokio::sync::oneshot::channel::<()>();
            let sender = tokio::spawn(async move {
                tokio::time::sleep(arrives).await;
                // The flat wait drops `rx` before this fires, so the send
                // can fail; only the receiving side matters here.
                tx.send(()).ok();
            });
            let completion = super::await_stream_completion(rx, timeout).await;
            sender.abort();
            completion.is_ok_and(|received| received.is_ok())
        };
        assert!(
            !wait(FLAT_WAIT).await,
            "the flat 120 s gives up before the stream ends"
        );
        assert!(wait(scaled).await, "the scaled wait sees the stream end");
    }

    fn large_permit(pool: &Arc<Semaphore>) -> SendLanePermit {
        SendLanePermit::new(
            super::QueuedPayloadClass::Large,
            pool.clone()
                .try_acquire_owned()
                .expect("large pool has capacity"),
            Arc::new(Semaphore::new(1)),
            pool.clone(),
            Arc::new(Semaphore::new(1)),
        )
    }

    /// The lane permit comes back after `STREAM_PERMIT_HOLD`, while the wait
    /// for the stream goes on and still sees a late completion.
    #[tokio::test(start_paused = true)]
    async fn the_permit_returns_at_the_hold_and_the_wait_goes_on() {
        let pool = Arc::new(Semaphore::new(1));
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let timeout = stream_completion_timeout(31 * MIB);
        let arrives = STREAM_PERMIT_HOLD + (timeout - STREAM_PERMIT_HOLD) / 2;
        let waiter = tokio::spawn(await_stream_completion_releasing_permit(
            rx,
            Some(large_permit(&pool)),
            timeout,
        ));

        tokio::time::sleep(STREAM_PERMIT_HOLD - Duration::from_secs(1)).await;
        assert_eq!(pool.available_permits(), 0, "held during the hold");
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(pool.available_permits(), 1, "returned after the hold");
        assert!(!waiter.is_finished(), "the wait goes on without it");

        tokio::time::sleep(arrives - STREAM_PERMIT_HOLD - Duration::from_secs(1)).await;
        tx.send(()).expect("the waiter is still listening");
        let completion = waiter.await.expect("waiter task");
        assert!(
            completion.is_ok_and(|received| received.is_ok()),
            "a completion after the hold is still seen"
        );
    }

    /// A completion inside the hold returns at once, with the permit.
    #[tokio::test(start_paused = true)]
    async fn an_early_completion_returns_the_permit_with_it() {
        let pool = Arc::new(Semaphore::new(1));
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let waiter = tokio::spawn(await_stream_completion_releasing_permit(
            rx,
            Some(large_permit(&pool)),
            stream_completion_timeout(31 * MIB),
        ));
        tokio::time::sleep(Duration::from_secs(10)).await;
        tx.send(()).expect("listening");
        let completion = waiter.await.expect("waiter task");
        assert!(completion.is_ok_and(|received| received.is_ok()));
        assert_eq!(pool.available_permits(), 1);
    }

    /// No completion at all: the wait ends at exactly the scaled timeout.
    #[tokio::test(start_paused = true)]
    async fn a_stream_that_never_reports_times_out_at_the_scaled_wait() {
        let pool = Arc::new(Semaphore::new(1));
        let (_tx, rx) = tokio::sync::oneshot::channel::<()>();
        let timeout = stream_completion_timeout(31 * MIB);
        let started = tokio::time::Instant::now();
        let completion =
            await_stream_completion_releasing_permit(rx, Some(large_permit(&pool)), timeout).await;
        assert!(completion.is_err());
        assert_eq!(started.elapsed(), timeout);
        assert_eq!(pool.available_permits(), 1);
    }

    /// A wait shorter than the hold ends at the wait, not at the hold, and
    /// returns the permit.
    #[tokio::test(start_paused = true)]
    async fn a_wait_shorter_than_the_hold_ends_at_the_wait() {
        let pool = Arc::new(Semaphore::new(1));
        let (_tx, rx) = tokio::sync::oneshot::channel::<()>();
        let timeout = STREAM_PERMIT_HOLD / 2;
        let started = tokio::time::Instant::now();
        let completion =
            await_stream_completion_releasing_permit(rx, Some(large_permit(&pool)), timeout).await;
        assert!(completion.is_err());
        assert_eq!(started.elapsed(), timeout);
        assert_eq!(pool.available_permits(), 1);
    }

    /// The hold is what bounds a slow stream's use of the 2-permit large lane.
    /// The tests above derive their timing from it, so a raised value would
    /// pass them all: at `stream_completion_timeout(0)` or above, the hold
    /// covers the whole wait and two slow subscribers stall the lane again.
    #[test]
    fn the_permit_hold_is_120_s_and_shorter_than_any_wait() {
        assert_eq!(STREAM_PERMIT_HOLD, Duration::from_secs(120));
        assert!(STREAM_PERMIT_HOLD < stream_completion_timeout(0));
    }

    /// `broadcast_to_single_peer` sizes the wait from the stream's declared
    /// length and waits through the permit-releasing helper.
    #[test]
    fn the_broadcast_waits_with_the_scaled_timeout() {
        const SOURCE: &str = include_str!("broadcast_queue.rs");
        let production = SOURCE
            .split("\n#[cfg(test)]\nmod ")
            .next()
            .expect("split yields a part");
        let signature = "pub(super) async fn broadcast_to_single_peer(";
        assert_eq!(production.matches(signature).count(), 1);
        let start = production.find(signature).expect("counted above");
        let open = start + production[start..].find('{').expect("has a body");
        let mut depth = 0usize;
        let mut end = None;
        for (i, byte) in production.bytes().enumerate().skip(open) {
            match byte {
                b'{' => depth += 1,
                b'}' => {
                    depth -= 1;
                    if depth == 0 {
                        end = Some(i);
                        break;
                    }
                }
                _ => {}
            }
        }
        let body = crate::contract::source_pin_util::strip_comments(
            &production[open..end.expect("balanced braces")],
        );
        let compact: String = body.chars().filter(|c| !c.is_whitespace()).collect();
        assert!(
            compact.contains("letstream_bytes=payload_bytes.len()asu64;"),
            "the wait is sized from the stream's declared length"
        );
        assert_eq!(
            compact.matches("stream_completion_timeout(").count(),
            1,
            "one scaled wait"
        );
        assert!(
            compact.contains("stream_completion_timeout(stream_bytes)"),
            "the scaled wait takes the declared length, not the state size"
        );
        let wait = "await_stream_completion_releasing_permit(completion_rx,lane_permit.take(),completion_timeout,)";
        assert_eq!(
            compact.matches(wait).count(),
            1,
            "the wait hands the lane permit to the helper that returns it early"
        );
        let wait_at = compact.find(wait).expect("counted above");
        // The queued state reference taken while choosing the payload must be
        // moved in every arm: a `FullState(_)` pattern binds nothing, so the
        // reference would live until the function returns, after the wait,
        // and keep a state the snapshot replaced alive with it.
        for arm in ["LegPayload::FullState(_)=>", "LegPayload::FullState(_)if"] {
            assert!(
                !compact.contains(arm),
                "a FullState(_) match arm leaves the queued state alive across the wait"
            );
        }
        assert!(
            compact.contains("LegPayload::FullState(queued)ifour_summary.is_none()=>")
                && compact.contains("LegPayload::FullState(queued)=>{matchget_contract_snapshot("),
            "both full-state arms bind the queued state"
        );
        for drop_call in [
            "drop(state);",
            "drop(new_state);",
            "drop(our_summary);",
            "drop(their_summary);",
        ] {
            let at = compact
                .find(drop_call)
                .unwrap_or_else(|| panic!("{drop_call} is missing"));
            assert!(
                at < wait_at,
                "{drop_call} must come before the wait, or every slow send keeps \
                 a private copy of the state for the whole wait"
            );
        }
        // Pin `drop(delta);` specifically inside the streaming serialization arm
        // (`LegPayload::Delta(delta)=>`), not an earlier fallback arm.
        let delta_stream_arm = compact
            .find("LegPayload::Delta(delta)=>{")
            .expect("streaming LegPayload::Delta(delta) arm is missing");
        let delta_drop_rel = compact[delta_stream_arm..]
            .find("drop(delta);")
            .expect("drop(delta); is missing inside streaming LegPayload::Delta arm");
        let delta_drop_at = delta_stream_arm + delta_drop_rel;
        assert!(
            delta_drop_at < wait_at,
            "streaming arm drop(delta); must come before the completion wait"
        );
    }

    /// Never shorter than the flat 120 s it replaced, and never shorter for a
    /// larger payload.
    #[test]
    fn the_wait_is_monotone_and_never_below_the_old_timeout() {
        let mut last = Duration::ZERO;
        for mib in 0..=50u64 {
            let wait = stream_completion_timeout(mib * MIB);
            assert!(wait >= FLAT_WAIT, "{mib} MiB: {wait:?}");
            assert!(wait >= last, "{mib} MiB: {wait:?} below {last:?}");
            last = wait;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use freenet_stdlib::prelude::{
        CodeHash, ContractInstanceId, ContractKey, StateDelta, StateSummary,
    };

    use crate::ring::PeerKey;
    use crate::ring::interest::InterestManager;
    use crate::transport::{StreamSendOutcome, TransportKeypair};
    use crate::util::time_source::SharedMockTimeSource;

    use super::{
        BroadcastStreamMetrics, FanoutSendPlan, SummaryPair, plan_fanout_send,
        record_streaming_delivery, streaming_completion_delivered,
    };

    /// For a state of at least `LARGE_STATE_LANE_THRESHOLD`, any delta that
    /// would have to stream goes out as the full state by stream, whatever its
    /// ratio to the state; smaller states and inline-sized deltas are never
    /// swapped.
    #[test]
    fn a_large_state_streams_every_delta_over_the_streaming_threshold() {
        use super::{LARGE_STATE_LANE_THRESHOLD as LARGE, delta_sent_as_full_state as swap};
        const T: usize = 64 * 1024;
        const STATE: usize = 30 * 1024 * 1024;
        assert!(
            swap(STATE, STATE, T),
            "a state-sized delta streams the state"
        );
        assert!(
            swap(STATE / 2 - 1, STATE, T),
            "about half the state streams too"
        );
        assert!(swap(T + 1, STATE, T), "just over the threshold streams");
        assert!(
            !swap(T, STATE, T),
            "at the threshold it goes inline, as should_use_streaming does"
        );
        assert!(
            swap(T + 1, LARGE, T),
            "the large-state boundary is inclusive"
        );
        assert!(
            !swap(LARGE - 1, LARGE - 1, T),
            "below the large-state threshold nothing is swapped"
        );
        assert!(
            !swap(STATE, STATE, STATE),
            "a state that would itself go inline is not swapped"
        );
    }

    /// `BroadcastStreamMetrics` counts every attempt and, separately, only the
    /// non-`delivered` attempts (#4440). Tests a LOCAL instance so it stays
    /// deterministic and never touches the concurrently-shared process-global
    /// `BROADCAST_STREAM_METRICS`.
    #[test]
    fn broadcast_stream_metrics_counts_attempts_and_failures() {
        let m = BroadcastStreamMetrics::new();
        let s = m.snapshot();
        assert_eq!(s.streaming_attempts_total, 0, "starts at zero");
        assert_eq!(s.streaming_failures_total, 0, "starts at zero");

        // A delivered attempt bumps attempts only.
        m.record_attempt(true);
        let s = m.snapshot();
        assert_eq!(s.streaming_attempts_total, 1);
        assert_eq!(s.streaming_failures_total, 0, "delivered is not a failure");

        // A non-delivered attempt bumps both — this is the stream-assembly
        // failure signal that flagged the v0.2.73 incident.
        m.record_attempt(false);
        let s = m.snapshot();
        assert_eq!(s.streaming_attempts_total, 2, "every attempt counts");
        assert_eq!(s.streaming_failures_total, 1, "the drop is counted");

        // Counters are monotonic and accumulate.
        m.record_attempt(false);
        m.record_attempt(true);
        let s = m.snapshot();
        assert_eq!(s.streaming_attempts_total, 4);
        assert_eq!(s.streaming_failures_total, 2);
    }

    fn make_contract_key(seed: u8) -> ContractKey {
        ContractKey::from_id_and_code(
            ContractInstanceId::new([seed; 32]),
            CodeHash::new([seed.wrapping_add(1); 32]),
        )
    }

    fn make_peer_key() -> PeerKey {
        PeerKey(TransportKeypair::new().public().clone())
    }

    /// A `RecvError` modeling the oneshot being dropped without a signal (a
    /// stream task torn down with its connection). Awaiting a oneshot whose
    /// sender was dropped resolves to `Err(RecvError)`.
    async fn dropped_oneshot() -> Result<StreamSendOutcome, tokio::sync::oneshot::error::RecvError>
    {
        let (tx, rx) = tokio::sync::oneshot::channel::<StreamSendOutcome>();
        drop(tx);
        rx.await.map(|_| unreachable!("sender was dropped"))
    }

    /// An `Elapsed` modeling the broadcast queue timing out waiting for the
    /// completion signal.
    async fn elapsed_timeout() -> tokio::time::error::Elapsed {
        let (tx, rx) = tokio::sync::oneshot::channel::<StreamSendOutcome>();
        // Keep tx alive so rx never resolves; force the timeout to elapse.
        let res = tokio::time::timeout(Duration::from_millis(1), rx).await;
        drop(tx);
        res.expect_err("never-resolving recv must time out")
    }

    /// Issue #4235 — core regression: ONLY an explicit `Delivered` outcome is a
    /// delivery. Every other completion result (an explicit `Dropped`, an
    /// oneshot dropped without a signal, or a wait timeout) is NOT a delivery
    /// even though all of them release the permit.
    ///
    /// Pre-fix the queue computed `send_ok = send_result.is_ok()`, which was
    /// `true` for the timeout and dropped-oneshot cases (the send had been
    /// enqueued), so those falsely counted as deliveries. The assertions on the
    /// `Dropped` / `Ok(Err)` / `Err(Elapsed)` cases below FAIL against that old
    /// logic.
    #[tokio::test]
    async fn streaming_completion_delivered_only_on_explicit_delivery() {
        // Real delivery → counts as delivered.
        assert!(
            streaming_completion_delivered(Ok(Ok(StreamSendOutcome::Delivered))),
            "an explicit Delivered outcome must be treated as a delivery"
        );

        // Explicit drop (peer channel closed / congestion timeout #4145 /
        // no connection / transport send error) → NOT a delivery.
        assert!(
            !streaming_completion_delivered(Ok(Ok(StreamSendOutcome::Dropped))),
            "an explicit Dropped outcome must NOT be treated as a delivery (#4235)"
        );

        // Oneshot dropped without a signal → NOT a delivery.
        assert!(
            !streaming_completion_delivered(Ok(dropped_oneshot().await)),
            "a dropped completion oneshot must NOT be treated as a delivery (#4235)"
        );

        // Queue timed out waiting for completion → NOT a delivery.
        assert!(
            !streaming_completion_delivered(Err(elapsed_timeout().await)),
            "a completion-wait timeout must NOT be treated as a delivery (#4235)"
        );
    }

    /// Issue #4235 — production-gate regression: drives the REAL gate the
    /// broadcast queue's streaming path applies — [`record_streaming_delivery`],
    /// the smallest extractable production unit that both classifies the
    /// completion result AND applies the side effects (record send / refresh
    /// interest TTL / cache summary) — against a real `InterestManager`, once
    /// per completion outcome.
    ///
    /// Unlike [`streaming_completion_delivered_only_on_explicit_delivery`],
    /// which guards the classifier helper in isolation, this test invokes the
    /// production gate function the queue actually calls. It therefore FAILS if
    /// a refactor reverts the production gate binding — e.g. switching
    /// `record_streaming_delivery` to apply the side effects unconditionally or
    /// on a bare "the send was enqueued" check rather than on a real
    /// `Delivered` outcome — even if the standalone classifier stays correct.
    ///
    /// Proves the user-visible consequence of the conflation: when the stream
    /// dispatch drops/times-out the message, the peer's interest TTL is NOT
    /// refreshed and its summary is NOT cached — so the next summary-mismatch
    /// round still fires — while a genuine delivery does refresh and cache.
    #[tokio::test]
    async fn drop_outcome_does_not_refresh_interest_or_cache_summary() {
        let our_summary = StateSummary::from(vec![9, 9, 9, 9]);

        // Each case pairs a completion result with whether it should be a
        // delivery.
        let dropped = dropped_oneshot().await;
        let timed_out = elapsed_timeout().await;
        let cases: Vec<(&str, super::StreamCompletionResult, bool)> = vec![
            ("delivered", Ok(Ok(StreamSendOutcome::Delivered)), true),
            ("explicit-drop", Ok(Ok(StreamSendOutcome::Dropped)), false),
            ("dropped-oneshot", Ok(dropped), false),
            ("timeout", Err(timed_out), false),
        ];

        for (name, completion, expect_delivered) in cases {
            let time_source = SharedMockTimeSource::new();
            let manager = InterestManager::new(time_source.clone());
            let contract = make_contract_key(7);
            let peer = make_peer_key();

            // Peer is interested but has NO cached summary yet (mimics a peer
            // whose summary mismatches ours, so a broadcast is queued).
            manager.register_peer_interest(&contract, peer.clone(), None, false);
            let baseline = manager
                .get_peer_interest(&contract, &peer)
                .expect("peer interest registered")
                .last_refreshed;

            // Let wall-clock advance so a refresh would be observable.
            time_source.advance_time(Duration::from_secs(5));

            // Drive the REAL production gate. `sent_delta = true` so the summary
            // cache (`update_peer_summary`) is exercised on the delivered arm.
            let delivered = record_streaming_delivery(
                &manager,
                completion,
                /* sent_delta */ true,
                &contract,
                &peer,
                Some(&our_summary),
                /* state_size */ 1024,
                /* payload_size */ 64,
            );
            assert_eq!(
                delivered, expect_delivered,
                "[{name}] classification mismatch"
            );

            let interest = manager
                .get_peer_interest(&contract, &peer)
                .expect("peer interest still registered");

            if expect_delivered {
                assert!(
                    interest.last_refreshed > baseline,
                    "[{name}] a real delivery MUST refresh the peer interest TTL"
                );
                assert_eq!(
                    manager.get_peer_summary(&contract, &peer),
                    Some(our_summary.clone()),
                    "[{name}] a real delivery MUST cache the peer summary"
                );
            } else {
                assert_eq!(
                    interest.last_refreshed, baseline,
                    "[{name}] a dropped/timed-out broadcast MUST NOT refresh the \
                     peer interest TTL (#4235)"
                );
                assert_eq!(
                    manager.get_peer_summary(&contract, &peer),
                    None,
                    "[{name}] a dropped/timed-out broadcast MUST NOT cache the peer \
                     summary, or the next summary-mismatch resend is suppressed (#4235)"
                );
            }
        }
    }

    /// Issue #4145 — the chicken-and-egg fix. A peer that starts with NO cached
    /// summary receives a *full-state* broadcast (`sent_delta = false`). After a
    /// real delivery its summary MUST be cached, so the NEXT broadcast can be a
    /// small delta instead of full state again.
    ///
    /// This is the bug #4145/#4233 describe: PR #2763 gated the summary cache on
    /// `sent_delta`, so a peer bootstrapped on full state never got a cached
    /// summary and was trapped sending full state forever (the broadcast storm).
    ///
    /// Pre-fix (`if sent_delta { update_peer_summary(..) }`) the `sent_delta =
    /// false` call below cached nothing, so `get_peer_summary` would stay `None`
    /// and this test FAILS. With the fix it caches on any delivery and the
    /// summary is present, mirroring the precondition
    /// `broadcast_to_single_peer` checks (a present peer summary → `compute_delta`
    /// → `sent_delta = true`) on the subsequent broadcast.
    #[tokio::test]
    async fn full_state_delivery_caches_summary_so_next_broadcast_is_delta() {
        let our_summary = StateSummary::from(vec![1, 2, 3, 4]);

        let time_source = SharedMockTimeSource::new();
        let manager = InterestManager::new(time_source.clone());
        let contract = make_contract_key(42);
        let peer = make_peer_key();

        // New subscriber: interested, but no cached summary yet — exactly the
        // state that forces a full-state broadcast on the first send.
        manager.register_peer_interest(&contract, peer.clone(), None, false);
        assert_eq!(
            manager.get_peer_summary(&contract, &peer),
            None,
            "precondition: a brand-new subscriber has no cached summary, so the \
             first broadcast must be full state"
        );

        // A FULL-STATE broadcast (`sent_delta = false`) is really Delivered.
        let delivered = record_streaming_delivery(
            &manager,
            Ok(Ok(StreamSendOutcome::Delivered)),
            /* sent_delta */ false,
            &contract,
            &peer,
            Some(&our_summary),
            /* state_size */ 4096,
            /* payload_size */ 4096,
        );
        assert!(delivered, "a Delivered outcome must classify as delivered");

        // #4145 FIX: the summary is now cached even though we sent FULL STATE.
        // This is the assertion that fails on the old `if sent_delta` gate.
        assert_eq!(
            manager.get_peer_summary(&contract, &peer),
            Some(our_summary.clone()),
            "#4145: a delivered FULL-STATE broadcast must cache the peer summary, \
             so the next broadcast can be a delta — otherwise the peer is trapped \
             sending full state forever (the #4233 storm)"
        );

        // The cached summary is the exact precondition `broadcast_to_single_peer`
        // uses to compute a delta: `their_summary = get_peer_summary(..)` being
        // `Some` drives the delta branch (`sent_delta = true`) next time.
        let their_summary = manager.get_peer_summary(&contract, &peer);
        assert!(
            their_summary.is_some(),
            "#4145: with a cached peer summary the next broadcast takes the delta \
             path (compute_delta), not another full state"
        );
    }

    /// #4952 — the untracked-co-host counterpart of the #4145 test above,
    /// driven through the REAL production gate. The peer is a fan-out target
    /// from `neighbor_hosting` with NO interest entry at all (not merely no
    /// summary). Pre-#4952 the post-delivery cache write was a silent
    /// `update_peer_summary` no-op, so this test FAILS on that code; it also
    /// fails on the semantic dodge the source pin can't catch (e.g. re-gating
    /// the upsert on prior tracking), because it asserts through the gate, not
    /// the source text.
    #[tokio::test]
    async fn untracked_peer_delivery_seeds_interest_and_summary() {
        let our_summary = StateSummary::from(vec![5, 6, 7, 8]);

        let time_source = SharedMockTimeSource::new();
        let manager = InterestManager::new(time_source.clone());
        let contract = make_contract_key(11);
        let peer = make_peer_key();

        // NO register_peer_interest: an advertised co-host untracked at
        // broadcast time — the #4952 population.
        assert!(
            manager.get_peer_interest(&contract, &peer).is_none(),
            "precondition: the peer must be untracked"
        );

        let delivered = record_streaming_delivery(
            &manager,
            Ok(Ok(StreamSendOutcome::Delivered)),
            /* sent_delta */ false,
            &contract,
            &peer,
            Some(&our_summary),
            /* state_size */ 4096,
            /* payload_size */ 4096,
        );
        assert!(delivered);

        assert_eq!(
            manager.get_peer_summary(&contract, &peer),
            Some(our_summary),
            "#4952: a delivered full-state broadcast to an UNTRACKED peer must \
             seed the interest entry + summary, so the next broadcast is a \
             delta — otherwise the pair is a full-state fixed point"
        );
    }

    /// #4952 divergence guard for the untracked population: a NON-delivered
    /// full-state send must not fabricate an interest entry carrying a summary
    /// the peer never received (which would suppress the summary-mismatch
    /// resend — the #4235 failure mode, now newly reachable because the
    /// delivery path can create entries).
    #[tokio::test]
    async fn untracked_peer_drop_outcome_does_not_fabricate_interest() {
        let our_summary = StateSummary::from(vec![3, 3, 3]);
        let dropped = dropped_oneshot().await;
        let timed_out = elapsed_timeout().await;
        let cases: Vec<(&str, super::StreamCompletionResult)> = vec![
            ("explicit-drop", Ok(Ok(StreamSendOutcome::Dropped))),
            ("dropped-oneshot", Ok(dropped)),
            ("timeout", Err(timed_out)),
        ];

        for (name, completion) in cases {
            let time_source = SharedMockTimeSource::new();
            let manager = InterestManager::new(time_source.clone());
            let contract = make_contract_key(12);
            let peer = make_peer_key();

            let delivered = record_streaming_delivery(
                &manager,
                completion,
                /* sent_delta */ false,
                &contract,
                &peer,
                Some(&our_summary),
                /* state_size */ 2048,
                /* payload_size */ 2048,
            );
            assert!(!delivered, "[{name}] must not classify as delivered");
            assert!(
                manager.get_peer_interest(&contract, &peer).is_none(),
                "[{name}] a non-delivered send must NOT fabricate an interest \
                 entry for an untracked peer — a summary the peer never \
                 received would suppress the mismatch resend (#4235)"
            );
        }
    }

    /// Issue #4145 / #2763 — divergence guard preserved. The #4145 fix caches on
    /// any *delivered* broadcast, but a DROPPED full-state stream (peer never
    /// received the state) MUST still NOT cache the summary — otherwise the next
    /// delta would be computed against a base the peer doesn't have, and the
    /// summary-mismatch resend that should re-send the state is suppressed.
    ///
    /// This is the full-state (`sent_delta = false`) counterpart to
    /// [`drop_outcome_does_not_refresh_interest_or_cache_summary`], pinning that
    /// the #4145 change did NOT weaken the #4235/#2763 drop guard for full state.
    #[tokio::test]
    async fn dropped_full_state_stream_does_not_cache_summary() {
        let our_summary = StateSummary::from(vec![5, 6, 7, 8]);

        let dropped = dropped_oneshot().await;
        let timed_out = elapsed_timeout().await;
        // Every non-delivery completion for a FULL-STATE (`sent_delta = false`)
        // stream must leave the summary uncached.
        let cases: Vec<(&str, super::StreamCompletionResult)> = vec![
            ("explicit-drop", Ok(Ok(StreamSendOutcome::Dropped))),
            ("dropped-oneshot", Ok(dropped)),
            ("timeout", Err(timed_out)),
        ];

        for (name, completion) in cases {
            let time_source = SharedMockTimeSource::new();
            let manager = InterestManager::new(time_source.clone());
            let contract = make_contract_key(43);
            let peer = make_peer_key();

            manager.register_peer_interest(&contract, peer.clone(), None, false);

            let delivered = record_streaming_delivery(
                &manager,
                completion,
                /* sent_delta */ false,
                &contract,
                &peer,
                Some(&our_summary),
                /* state_size */ 4096,
                /* payload_size */ 4096,
            );
            assert!(
                !delivered,
                "[{name}] a dropped/timed-out full-state stream must NOT classify \
                 as delivered"
            );
            assert_eq!(
                manager.get_peer_summary(&contract, &peer),
                None,
                "[{name}] #4145 must not weaken the #2763/#4235 guard: a DROPPED \
                 full-state stream must NOT cache the summary (the peer never got \
                 the state), or the next summary-mismatch resend is suppressed"
            );
        }
    }

    /// Regression pin for the #4473 path-B summarize storm (counterpart to
    /// #4475's `interest_sync_periodic_arms_summarize_only_hosted_or_in_use_pin`).
    ///
    /// #4475 gated the interest-sync summarize sites (path A) but left the
    /// broadcast fan-out caller ungated: `broadcast_to_single_peer` called
    /// `get_contract_summary` (→ `summarize_contract_state`) once per
    /// (broadcast × target) with NO hosting/in-use gate, driving the residual
    /// ~100k/hr "Contract state not found in store" WARNs observed on nova for a
    /// small phantom set of contracts the node holds no state for. The fix gates
    /// the expensive summarize on `should_broadcast_contract`
    /// (`is_hosting_contract || contract_in_use`) BEFORE the
    /// `get_contract_summary` call.
    ///
    /// This pin fails on the pre-fix code (an ungated `get_contract_summary` in
    /// `broadcast_to_single_peer`) and guards against a future migration
    /// hand-inlining the per-peer body and dropping the gate again.
    #[test]
    fn broadcast_single_peer_gates_summarize_on_hosted_or_in_use_pin() {
        let src = include_str!("broadcast_queue.rs");

        // 1. The gate helper must delegate to the SINGLE composed predicate
        //    `Ring::should_summarize_or_broadcast` =
        //    `(is_hosting_contract || contract_in_use) && contract_state_present`,
        //    shared with node.rs::summary_if_hosted_or_in_use. The composition
        //    (incl. the load-bearing `&&` vs `||` that keeps phantom stateless
        //    contracts out — #4610) is behaviourally verified by
        //    `summarize_gate_skips_stateless_phantom_keeps_stateful_4610` in
        //    ring/hosting.rs. Here we only pin the delegation, so a future edit
        //    cannot re-inline a partial (is_hosting || in_use) gate.
        let helper_start = src
            .find("pub(super) fn should_broadcast_contract(")
            .expect("should_broadcast_contract helper not found");
        let helper_end = helper_start
            + src[helper_start..]
                .find("\n}\n")
                .expect("should_broadcast_contract body end not found");
        let helper_src = &src[helper_start..helper_end];
        assert!(
            helper_src.contains("should_summarize_or_broadcast"),
            "should_broadcast_contract must delegate to the composed \
             should_summarize_or_broadcast predicate (single source of truth, \
             #4610), not re-inline a partial (is_hosting || in_use) gate that \
             would re-admit phantom stateless contracts"
        );

        // 2. `broadcast_to_single_peer` must call the gate BEFORE the expensive
        //    `get_contract_summary`. Slice the function body and assert the gate
        //    call precedes the first `get_contract_summary(` in it.
        let fn_start = src
            .find("pub(super) async fn broadcast_to_single_peer(")
            .expect("broadcast_to_single_peer not found");
        let fn_src = &src[fn_start..];
        let gate_off = fn_src.find("should_broadcast_contract(op_manager").expect(
            "broadcast_to_single_peer must call should_broadcast_contract — a bare \
             get_contract_summary here reintroduces the #4473 storm",
        );
        let summarize_off = fn_src
            .find("try_get_contract_summary(")
            .expect("broadcast_to_single_peer get_contract_summary call not found");
        assert!(
            gate_off < summarize_off,
            "broadcast_to_single_peer must gate on should_broadcast_contract BEFORE \
             calling get_contract_summary (#4473) — otherwise the summarize storm \
             fires for every phantom contract before the gate can skip it"
        );
    }

    /// Source-scrape pin (HQk7 resync loop): `broadcast_to_single_peer` must
    /// consult the sender-side delta-incompatibility memo BEFORE computing a
    /// delta, and must record every delivered delta send for ResyncRequest
    /// attribution. If the gate is dropped (or moved after `compute_delta`),
    /// a delta-incapable contract goes back to
    /// delta → "Invalid update" → ResyncRequest → full-state resync → repeat
    /// (3,102 delta_apply_failed events for one contract in a 2h production
    /// window); if the attribution recording is dropped, the memo's
    /// sender-side arm signal (`note_resync_request`) can never fire.
    /// See `crate::ring::delta_incompat`.
    /// #4952 pin: the post-delivery summary cache must route through
    /// `upsert_peer_summary`, never `update_peer_summary`. The latter is a
    /// silent no-op for a peer with no interest entry, and fan-out targets
    /// come from `neighbor_hosting` (advertised co-hosts) — a population that
    /// never registers interest — so an `update_` call here re-opens the
    /// full-state-forever fixed point that was 58% of fleet broadcast bytes.
    /// Matches whitespace-stripped source so a rustfmt reflow can't dodge it.
    #[test]
    fn record_delivery_routes_summary_cache_through_upsert() {
        let src = include_str!("broadcast_queue.rs");
        let fn_start = src
            .find("fn record_delivery_to_interest<")
            .expect("record_delivery_to_interest not found");
        let after = &src[fn_start..];
        let fn_end = after
            .find("\npub(super) async fn broadcast_to_single_peer(")
            .expect("end of record_delivery_to_interest not found");
        let body: String = after[..fn_end].split_whitespace().collect();
        assert!(
            body.contains(
                "interest_manager.upsert_peer_summary_from(key,peer_key,summary.clone(),"
            ),
            "post-delivery cache must upsert (create-if-absent) the peer summary"
        );
        assert!(
            !body.contains("interest_manager.update_peer_summary("),
            "update_peer_summary silently no-ops for untracked peers — the \
             #4952 fixed point. Use upsert_peer_summary here."
        );
    }

    #[test]
    fn broadcast_to_single_peer_gates_deltas_on_incompat_memo() {
        let src = include_str!("broadcast_queue.rs");
        let fn_start = src
            .find("pub(super) async fn broadcast_to_single_peer(")
            .expect("broadcast_to_single_peer not found");
        let after = &src[fn_start..];
        let fn_end = after
            .find("\nmod tests {")
            .or_else(|| after.find("\n#[cfg(test)]"))
            .expect("end of broadcast_to_single_peer not found");
        let body = &after[..fn_end];

        // 1. The memo gate must run BEFORE the delta computation and map
        //    suppression to a full-state payload.
        let gate_pos = body
            .find(".suppress_deltas(")
            .expect("broadcast_to_single_peer must consult the delta-incompat memo");
        let delta_pos = body
            .find(".compute_delta(")
            .expect("compute_delta call not found");
        assert!(
            gate_pos < delta_pos,
            "the delta-incompat gate must be consulted BEFORE compute_delta \
             (gate {gate_pos} < compute_delta {delta_pos}) — otherwise the \
             doomed delta is still computed and sent"
        );
        assert!(
            body.contains("if deltas_suppressed => ("),
            "suppression must short-circuit the payload match to FullState"
        );
        // The guard is deliberately scoped to `(Some(_), Some(_))` rather than
        // `_`: with a summary missing a delta was impossible anyway, so a
        // wildcard guard would credit the memo for a full state it did not
        // cause and skew the #3335 payload-mix attribution. Safety is
        // unaffected — `compute_delta` lives only in the `(Some(ours),
        // Some(theirs))` arm, so a suppressed contract cannot reach it via
        // either path.
        assert!(
            body.contains("(Some(_), Some(_)) if deltas_suppressed => ("),
            "the suppression guard must be scoped to the both-summaries-present \
             case — a wildcard guard mis-attributes missing-summary full states \
             to FullDeltaSuppressed (#3335 payload-mix accuracy)"
        );
        // The guard arm must still be FIRST in the payload match: Rust
        // evaluates arms in order, so it has to precede the
        // `(Some(ours), Some(theirs))` compute_delta arm — otherwise a
        // suppressed contract with both summaries present would compute and
        // send the doomed delta (or, post-#4901, hit the Ok(None) converged
        // skip) instead of forcing full state. The `.suppress_deltas(` call
        // above precedes the match regardless, so only this arm-ordering
        // assertion catches a reordering regression.
        let guard_arm = body
            .find("if deltas_suppressed => (")
            .expect("guard arm not found");
        let compute_arm = body
            .find("(Some(ours), Some(theirs)) => {")
            .expect("compute_delta arm `(Some(ours), Some(theirs))` not found");
        assert!(
            guard_arm < compute_arm,
            "the `_ if deltas_suppressed` guard arm must come BEFORE the \
             `(Some(ours), Some(theirs))` compute_delta arm (guard {guard_arm} \
             < compute {compute_arm}) — a suppressed delta-incapable contract \
             must never reach compute_delta"
        );

        // 2. Delta sends on BOTH streaming and inline paths must be recorded
        //    for ResyncRequest attribution, each gated on `if sent_delta {`
        //    (full-state sends must NOT create attributions).
        for (method, desc) in [
            (
                ".record_delta_stream_dispatched(",
                "streaming dispatch delta attribution",
            ),
            (
                ".finish_delta_stream(",
                "streaming completion delta attribution finalization",
            ),
            (".record_delta_sent(", "inline delta attribution"),
        ] {
            assert_eq!(
                body.matches(method).count(),
                1,
                "broadcast_to_single_peer must call {method} exactly once ({desc})"
            );
            let call_pos = body.find(method).expect("counted above");
            let gate_pos = body[..call_pos]
                .rfind("if sent_delta {")
                .unwrap_or_else(|| panic!("{method} must be preceded by `if sent_delta {{`"));
            assert!(
                call_pos - gate_pos < 200 && !body[gate_pos..call_pos].contains('}'),
                "{method} must sit directly inside an unclosed `if sent_delta {{` guard"
            );
        }
    }

    /// #6574: the futile-repair detector judges an anti-entropy repair only
    /// once a leg carrying our state was delivered, so the production delivery
    /// hooks are its only input. If the delivery hook is dropped, every edge
    /// on that path stays "undelivered" and quarantine silently stops working
    /// until `UNDELIVERED_GRACE`; if the failure hook is dropped, a peer whose
    /// streams never complete escapes quarantine just as long (either failure
    /// looks exactly like the guard working),
    /// and the detector's unit tests stay green because they call the hook
    /// directly. So pin each call, in its branch, at statement position:
    ///
    /// * streamed leg: inside the `if delivered {` arm, right after the forced
    ///   leg's report (which `verify_soon`'s own pin keeps first), so a failed
    ///   or timed-out stream never counts;
    /// * inline leg: right after the budget commit in the `if res.is_ok() {`
    ///   arm, never in the error arm;
    /// * failed streamed leg: first statement of the `else` arm of
    ///   `if delivered {`;
    /// * simulation fan-out (`p2p_protoc/broadcast.rs`): first statement after
    ///   `send_success += 1;` in the success arm. The simulation's stream send
    ///   has no completion signal, so there "delivered" means "send accepted".
    ///
    /// Comments and literals are stripped first, so a commented-out call does
    /// not satisfy the pin. FALSIFY: delete or comment out any one of the
    /// three calls, or move the stream call above `if delivered {`.
    #[test]
    fn futile_repair_delivery_hooks_sit_in_the_delivered_branches_pin() {
        fn compact_production(src: &str) -> String {
            let production = src
                .split("\n#[cfg(test)]\nmod ")
                .next()
                .expect("split yields a part");
            crate::contract::source_pin_util::strip_comments_and_literals(production)
                .chars()
                .filter(|c| !c.is_whitespace())
                .collect()
        }
        const HOOK: &str = "op_manager.interest_manager.record_state_delivered(&key,&peer_key);";

        let queue = compact_production(include_str!("broadcast_queue.rs"));
        assert_eq!(
            queue.matches(HOOK).count(),
            2,
            "broadcast_to_single_peer must call the delivery hook exactly twice \
             (stream delivered arm, inline success arm)"
        );
        assert!(
            queue.contains(&format!(
                "ifdelivered{{ifforced_leg.take().is_some_and(|leg|leg.delivered()){{\
                 record_propagation_event(op_manager,key.id(),\
                 PropagationEvent::VerifyForcedDelivered,);}}{HOOK}"
            )),
            "the stream hook must follow the forced-leg report in `if delivered {{`"
        );
        assert!(
            queue.contains(&format!(
                "ifres.is_ok(){{ifletSome(claim)=budget_claim.take(){{\
                 claim.commit_wire_bytes(inline_wire_bytes);}}{HOOK}"
            )),
            "the inline hook must follow the budget commit in `if res.is_ok() {{`"
        );

        const FAIL_HOOK: &str =
            "op_manager.interest_manager.record_state_delivery_failed(&key,&peer_key);";
        assert_eq!(
            queue.matches(FAIL_HOOK).count(),
            1,
            "broadcast_to_single_peer must call the failure hook exactly once"
        );
        assert!(
            queue.contains(&format!("}}else{{{FAIL_HOOK}tracing::debug!(tx=%update_tx,peer=%peer_addr,timeout_secs=completion_timeout")),
            "the failure hook must be the first statement of the failed-stream arm"
        );

        let sim = compact_production(include_str!("p2p_protoc/broadcast.rs"));
        assert_eq!(
            sim.matches(HOOK).count(),
            1,
            "the simulation fan-out must call the delivery hook exactly once"
        );
        assert!(
            sim.contains(&format!("}}else{{send_success+=1;{HOOK}")),
            "the simulation hook must be the first statement of the success arm"
        );
    }

    /// Source-scrape pin: the streaming branch of `broadcast_to_single_peer`
    /// must record the broadcast-stream gauge on ALL THREE of its exits (#4440),
    /// not just the success arm. The two early-failure exits — initial metadata
    /// `bridge.send(...)` returning Err, and `send_stream_with_completion(...)`
    /// returning Err — are exactly the congestion failure mode the v0.2.73
    /// incident exhibited. If a future edit drops one of those
    /// `record_attempt(false)` calls, the gauge would silently undercount and
    /// bias the incident signal LOW precisely when it matters most, with no
    /// test failure otherwise. (The post-dispatch `record_attempt(delivered)` is
    /// the third site.)
    ///
    /// Asserting against the process-global `BROADCAST_STREAM_METRICS` after
    /// running the broadcast would be racy (concurrent tests share the global),
    /// so this pins the call sites in source instead — mirroring
    /// `migration_counter_sites_present` in `ring/placement_migration_metrics.rs`.
    #[test]
    fn broadcast_to_single_peer_records_attempt_on_every_streaming_exit_pin() {
        let src = include_str!("broadcast_queue.rs");
        // Slice the `broadcast_to_single_peer` fn body so the unrelated
        // `record_attempt` calls in the metrics unit test (and this test's own
        // docs) don't count: from its signature to the start of the next fn.
        let fn_start = src
            .find("pub(super) async fn broadcast_to_single_peer(")
            .expect("broadcast_to_single_peer not found");
        let after = &src[fn_start..];
        // The next item after the fn is the `#[cfg(test)] mod tests`.
        let fn_end = after
            .find("\nmod tests {")
            .or_else(|| after.find("\n#[cfg(test)]"))
            .expect("end of broadcast_to_single_peer (start of tests module) not found");
        let body = &after[..fn_end];

        let record_calls = body.matches(".record_attempt(").count();
        assert_eq!(
            record_calls, 3,
            "broadcast_to_single_peer's streaming branch must call record_attempt \
             on all three exits (initial-send Err, dispatch Err, post-dispatch \
             outcome) — got {record_calls}. A dropped early-exit record silently \
             biases the v0.2.73 incident gauge LOW under congestion."
        );
        // Two of the three must be the explicit-failure form, so a refactor that
        // collapses an early exit into the success path (losing the `false`)
        // also trips this pin.
        let failure_calls = body.matches(".record_attempt(false)").count();
        assert_eq!(
            failure_calls, 2,
            "exactly the two early-failure exits must record record_attempt(false) \
             (got {failure_calls}); the third exit records record_attempt(delivered)"
        );
    }

    // ---- Semantic fan-out skip (#4894's fan-out counterpart / the ----------
    // ---- nondeterministic-summary heal storm) ------------------------------
    //
    // The live broadcast fan-out used to skip a peer only on BYTE-identical
    // summaries. A contract whose summary serializes non-deterministically
    // (HashMap/HashSet order) yields different bytes for the SAME logical
    // state across peers, so the byte compare never skipped; the delta path
    // then either returned an empty delta (which the pre-fix arm answered by
    // sending FULL STATE) or — before #4923 removed the pre-compute
    // `is_delta_efficient` gate — was refused outright on big-summary
    // contracts, so a fully-converged pair re-flooded full state on every
    // fan-out (contracts like `Eumk9HNQ` healing hard while their state never
    // changed). These tests exercise the cache-only decision core
    // `plan_fanout_send`; the wiring is pinned by
    // `fanout_path_uses_semantic_delta_skip_pin`.

    fn make_manager() -> InterestManager<SharedMockTimeSource> {
        InterestManager::new(SharedMockTimeSource::new())
    }

    /// Reproducing test (mirrors #4894's
    /// `nondeterministic_summary_does_not_flag_converged_peer_stale`): two
    /// peers with the SAME logical state but byte-differing summaries must NOT
    /// be re-sent full state by the fan-out once the contract has said the
    /// pair is converged (empty delta).
    #[test]
    fn nondeterministic_converged_summaries_skip_fanout_resend() {
        let manager = make_manager();
        let contract = make_contract_key(50);

        // Two summaries of the SAME logical state that serialize to DIFFERENT
        // bytes (models cross-peer HashMap/HashSet iteration-order divergence).
        let ours = StateSummary::from(vec![1u8, 2, 3]);
        let theirs = StateSummary::from(vec![3u8, 2, 1]);
        assert_ne!(
            ours.as_ref(),
            theirs.as_ref(),
            "precondition: summaries differ byte-wise (the pre-fix byte-compare \
             would NOT skip, and the delta path fell back to full state)"
        );

        // The contract, asked for the delta of our state against their
        // summary, returned EMPTY: logically converged. Model it exactly as
        // production does — via the shared delta cache.
        manager.cache_delta(
            &contract,
            theirs.as_ref(),
            ours.as_ref(),
            StateDelta::from(Vec::<u8>::new()),
        );

        // FIX: the fan-out must SKIP this peer — no full-state re-flood.
        assert_eq!(
            plan_fanout_send(
                &manager,
                &contract,
                SummaryPair {
                    ours: &ours,
                    theirs: &theirs
                },
                0
            ),
            FanoutSendPlan::Skip,
            "a converged-but-byte-differing pair must be skipped by the fan-out \
             (pre-fix: full state was re-sent on every fan-out — the heal storm)"
        );
    }

    /// Convergence safety: a genuinely diverged pair (non-empty delta) must
    /// STILL be sent/healed — the fix only removes spurious re-sends.
    #[test]
    fn genuinely_diverged_summaries_still_send() {
        let manager = make_manager();
        let contract = make_contract_key(51);

        let ours = StateSummary::from(vec![9u8, 9, 9]);
        let theirs = StateSummary::from(vec![1u8]);

        manager.cache_delta(
            &contract,
            theirs.as_ref(),
            ours.as_ref(),
            StateDelta::from(vec![42u8]),
        );

        assert_eq!(
            plan_fanout_send(
                &manager,
                &contract,
                SummaryPair {
                    ours: &ours,
                    theirs: &theirs
                },
                0
            ),
            FanoutSendPlan::Send,
            "a genuine divergence (non-empty delta) must still be sent"
        );
    }

    /// Byte-identical summaries skip WITHOUT consulting the cache or spending
    /// probe budget — even a (stale, cross-contract-polluted) cached non-empty
    /// delta for the same byte pair must not force a send.
    #[test]
    fn byte_equal_summaries_skip_before_cache_lookup() {
        let manager = make_manager();
        let contract = make_contract_key(52);

        let ours = StateSummary::from(vec![7u8, 7, 7]);
        let theirs = StateSummary::from(vec![7u8, 7, 7]);

        // Poison the cache for this (equal-bytes) pair: the byte-equal
        // short-circuit must win regardless.
        manager.cache_delta(
            &contract,
            theirs.as_ref(),
            ours.as_ref(),
            StateDelta::from(vec![1u8]),
        );

        assert_eq!(
            plan_fanout_send(
                &manager,
                &contract,
                SummaryPair {
                    ours: &ours,
                    theirs: &theirs
                },
                0
            ),
            FanoutSendPlan::Skip,
            "byte-identical summaries are trivially converged; the byte-equal \
             short-circuit must precede any delta-cache verdict"
        );
    }

    /// Per-invocation probe cap (mirrors the `Summaries` handler's
    /// `MAX_STALENESS_PROBES_PER_SUMMARIES` budget): a cache MISS probes only
    /// while budget remains; once exhausted the plan falls back to the
    /// conservative byte-differ ⇒ send behavior instead of probing — never to
    /// a silent skip.
    #[test]
    fn probe_budget_gates_wasm_probe_and_falls_back_to_send() {
        use crate::node::MAX_STALENESS_PROBES_PER_SUMMARIES;

        let manager = make_manager();
        let contract = make_contract_key(53);

        let ours = StateSummary::from(vec![1u8, 2, 3]);
        let theirs = StateSummary::from(vec![3u8, 2, 1]);

        // No cached verdict, budget available → probe the contract.
        assert_eq!(
            plan_fanout_send(
                &manager,
                &contract,
                SummaryPair {
                    ours: &ours,
                    theirs: &theirs
                },
                0
            ),
            FanoutSendPlan::Probe,
            "a cache miss within budget must run the bounded WASM probe"
        );
        assert_eq!(
            plan_fanout_send(
                &manager,
                &contract,
                SummaryPair {
                    ours: &ours,
                    theirs: &theirs
                },
                MAX_STALENESS_PROBES_PER_SUMMARIES - 1
            ),
            FanoutSendPlan::Probe,
            "the last budget slot is still spendable"
        );

        // Budget exhausted → conservative SEND (byte-differ fallback), no probe.
        assert_eq!(
            plan_fanout_send(
                &manager,
                &contract,
                SummaryPair {
                    ours: &ours,
                    theirs: &theirs
                },
                MAX_STALENESS_PROBES_PER_SUMMARIES
            ),
            FanoutSendPlan::Send,
            "an exhausted probe budget must fall back to the conservative \
             byte-differ ⇒ send behavior, never a silent skip"
        );

        // A cache HIT is free: it answers even with the budget exhausted.
        manager.cache_delta(
            &contract,
            theirs.as_ref(),
            ours.as_ref(),
            StateDelta::from(Vec::<u8>::new()),
        );
        assert_eq!(
            plan_fanout_send(
                &manager,
                &contract,
                SummaryPair {
                    ours: &ours,
                    theirs: &theirs
                },
                MAX_STALENESS_PROBES_PER_SUMMARIES * 10
            ),
            FanoutSendPlan::Skip,
            "cache hits never consume budget and still answer (converged ⇒ skip)"
        );
    }

    /// Source-scrape pin: the fan-out path must decide the per-peer send
    /// SEMANTICALLY — routing through `fanout_send_needed` (the
    /// `plan_fanout_send` cache layer + the bounded
    /// `peer_summary_has_pending_state` contract probe +
    /// `summary_indicates_stale_peer` policy) — and the `compute_delta`
    /// `Ok(None)` (empty delta = converged) arm must SKIP, not fall back to
    /// full state. Mirrors node.rs's
    /// `summaries_arm_uses_semantic_staleness_probe_pin`: the data-layer unit
    /// tests above stay green even if `broadcast_to_single_peer` is reverted
    /// to a bare byte compare + full-state fallback (re-opening the
    /// nondeterministic-summary heal storm), so this pins the WIRING.
    #[test]
    fn fanout_path_uses_semantic_delta_skip_pin() {
        let src = include_str!("broadcast_queue.rs");

        // --- broadcast_to_single_peer wiring ---
        let fn_start = src
            .find("pub(super) async fn broadcast_to_single_peer(")
            .expect("broadcast_to_single_peer not found");
        let after = &src[fn_start..];
        let fn_end = after
            .find("\nmod tests {")
            .or_else(|| after.find("\n#[cfg(test)]"))
            .expect("end of broadcast_to_single_peer (start of tests module) not found");
        let body = &after[..fn_end];

        assert!(
            body.contains("fanout_send_needed("),
            "broadcast_to_single_peer must route the per-peer skip decision \
             through fanout_send_needed — a bare summary byte comparison \
             re-opens the nondeterministic-summary heal storm"
        );

        // The Ok(None) arm (contract returned empty delta = converged) must
        // SKIP (return), never construct a FullState payload.
        let ok_none_off = body
            .find("Ok(None) =>")
            .expect("compute_delta Ok(None) arm not found in broadcast_to_single_peer");
        let err_off = body[ok_none_off..]
            .find("Err(err) =>")
            .expect("compute_delta Err arm not found after Ok(None) arm");
        let ok_none_arm = &body[ok_none_off..ok_none_off + err_off];
        assert!(
            !ok_none_arm.contains("FullState"),
            "the Ok(None) (empty delta = converged) arm must NOT fall back to \
             sending full state — that re-flood on every fan-out IS the heal \
             storm. Arm body:\n{ok_none_arm}"
        );
        assert!(
            ok_none_arm.contains("return;"),
            "the Ok(None) (empty delta = converged) arm must skip the send \
             entirely (return). Arm body:\n{ok_none_arm}"
        );

        // --- helper internals: the semantic machinery is actually consulted ---
        let helpers_start = src
            .find("pub(super) fn plan_fanout_send")
            .expect("plan_fanout_send not found");
        let helpers_end = src
            .find("// The `BroadcastQueue` struct (constants, types, impl)")
            .expect("queue module comment anchor not found");
        assert!(
            helpers_start < helpers_end,
            "plan_fanout_send / fanout_send_needed must be defined before the \
             queue module"
        );
        let helpers = &src[helpers_start..helpers_end];
        assert!(
            helpers.contains("plan_staleness_probe"),
            "plan_fanout_send must ration WASM probes through \
             plan_staleness_probe (the MAX_STALENESS_PROBES_PER_SUMMARIES cap)"
        );
        assert!(
            helpers.contains("cached_staleness_verdict"),
            "plan_fanout_send must consult the shared delta cache \
             (cached_staleness_verdict) before trusting summary bytes"
        );
        assert!(
            helpers.contains("peer_summary_has_pending_state"),
            "fanout_send_needed must resolve cache misses via the bounded \
             contract delta probe (peer_summary_has_pending_state)"
        );
        assert!(
            helpers.contains("summary_indicates_stale_peer"),
            "fanout_send_needed must decide from the probe verdict via \
             summary_indicates_stale_peer (semantic policy), not inline byte \
             inequality"
        );
    }

    /// Source-scrape pin (cost-aware eviction, #4861 / #4903 review P1+P2 +
    /// round-3 Fix 4): `broadcast_to_single_peer` must charge its per-send CPU
    /// at ALL THREE exits — the summaries-equal skip, the empty-delta converged
    /// skip (the review-P2 exit that previously returned without reporting), and
    /// the send attempt — since the WASM summarize+delta work is burned
    /// regardless of whether the send lands. The fan-out payload BYTES, by
    /// contrast, are charged ONLY at the two real-delivery sites (streaming
    /// `Delivered` + inline send Ok), NEVER up-front — a dropped/failed send put
    /// nothing on the wire (round-3 Fix 4). Dropping a report silently blinds
    /// the cost-pressure eviction trigger while every behavioral test stays
    /// green.
    #[test]
    fn broadcast_to_single_peer_reports_send_cost_pin() {
        let src = include_str!("broadcast_queue.rs");
        let fn_start = src
            .find("pub(super) async fn broadcast_to_single_peer(")
            .expect("broadcast_to_single_peer not found");
        let after = &src[fn_start..];
        let fn_end = after
            .find("\nmod tests {")
            .or_else(|| after.find("\n#[cfg(test)]"))
            .expect("end of broadcast_to_single_peer (start of tests module) not found");
        let body = &after[..fn_end];

        // The CPU-only closure must be invoked at all three exits (the WASM
        // summarize+delta work is burned regardless of whether the send lands).
        let report_invocations = body.matches("report_send_cpu(op_manager)").count();
        assert_eq!(
            report_invocations, 3,
            "broadcast_to_single_peer must invoke report_send_cpu at all three \
             exits (summaries-equal skip + empty-delta converged skip + send \
             attempt) — got {report_invocations}. A dropped report blinds \
             cost-pressure eviction (#4861) to per-send CPU."
        );
        // Bytes are attributed on the BroadcastFanoutCost axis at exactly the
        // two real-delivery sites (streaming `Delivered` + inline send Ok), and
        // the send-CPU on the ExecCpuMicros axis (split needles so this test
        // cannot self-count). The count of 2 (not 3) is the round-3 Fix 4 pin:
        // the CPU closure no longer charges bytes, so a dropped/failed send
        // charges no phantom fan-out.
        let cpu_needle = concat!("ResourceType::", "Exec", "CpuMicros");
        let bytes_needle = concat!("ResourceType::", "Broadcast", "FanoutCost");
        assert!(
            body.contains(cpu_needle),
            "report_send_cpu must attribute on the ExecCpuMicros axis"
        );
        assert_eq!(
            body.matches(bytes_needle).count(),
            2,
            "fan-out bytes must be charged on the BroadcastFanoutCost axis at \
             exactly the two real-delivery sites (streaming Delivered + inline \
             send Ok) — never up-front (review round-3 Fix 4)"
        );
        // The selected payload size (delta or full state) is what's charged, at
        // both delivery sites and nowhere else.
        assert_eq!(
            body.matches("payload_size as f64").count(),
            2,
            "each delivery-gated bytes report must charge the selected \
             payload_size (delta or full state), not the pre-delta full-state size"
        );
    }

    /// The uplink bound now depends on ONE call in `broadcast_to_single_peer`
    /// — the lane correction — and on it running in the right place. Neither
    /// is covered by a behavioural test: nothing in the crate calls
    /// `broadcast_to_single_peer` (it needs a live bridge and OpManager), so
    /// deleting the call, or sliding it past a send, leaves the whole suite
    /// green while up to 12 concurrent full-state streams go out on the
    /// small lane. Same reason the other source-scrape pins here exist.
    #[test]
    fn broadcast_to_single_peer_gates_wire_payload_on_lane_capacity_pin() {
        let src = include_str!("broadcast_queue.rs");
        // Column-0 anchor. This test lives in the module AFTER the function, as
        // its sibling pins do, so a bare `find` would work — but it must stay
        // that way: an earlier copy of this string (e.g. moving this test into
        // `mod queue`'s test module, which precedes the function) silently
        // re-slices the SIBLING pins onto the wrong region. Two of them failed
        // exactly that way while this test was being written.
        let start = src
            .find("\npub(super) async fn broadcast_to_single_peer(")
            .expect("broadcast_to_single_peer renamed or removed");
        let end = src[start..]
            .find("\n#[cfg(test)]")
            .expect("end of broadcast_to_single_peer not found")
            + start;
        let body = &src[start..end];

        let upgrade = body
            .find("ensure_capacity_for(payload_size)")
            .expect("the actual wire payload must be gated on lane capacity");

        // Before EVERY send. `bridge.send` covers both the inline broadcast
        // and the streaming metadata; the fragments follow it.
        for send in ["bridge.send(peer_addr", "send_stream_with_completion("] {
            let at = body
                .find(send)
                .unwrap_or_else(|| panic!("send site `{send}` not found"));
            assert!(
                upgrade < at,
                "the lane correction (offset {upgrade}) must run BEFORE `{send}` \
                 (offset {at}) — bytes must never reach the wire under a permit \
                 that does not cover them"
            );
        }

        // ...and AFTER the CPU report. `report_send_cpu` measures wall time
        // since the summarize/delta work started, so reporting it on the far
        // side of an uplink-capacity wait bills scheduler queueing to the
        // contract's ExecCpuMicros — the axis cost-pressure eviction reads.
        let cpu = body
            .rfind("report_send_cpu(op_manager);")
            .expect("send-CPU report not found");
        assert!(
            cpu < upgrade,
            "report_send_cpu (offset {cpu}) must run BEFORE the lane correction \
             (offset {upgrade}), or a semaphore wait is charged as contract CPU"
        );
    }

    /// Source-scrape pin (#3046 / #3093): BOTH converged skips must refresh the
    /// peer's interest TTL.
    ///
    /// `record_delivery_to_interest` refreshes only on a DELIVERED send, so a
    /// peer we keep skipping — because we believe it already has our state —
    /// ages toward `INTEREST_TTL` and is reaped, after which it receives
    /// nothing at all. The skip is a permanent steady state for a converged
    /// subscriber, so this is not a rare corner.
    ///
    /// Pinned at the source because the behavioural evidence is indirect: the
    /// TTL decay only shows up as a broadcast count falling to zero across the
    /// TTL boundary in a long simulation, and the empty-delta exit is
    /// self-limiting (its verdict is cached, so the next fan-out takes the
    /// summaries-equal exit instead) — a revert there would leave every
    /// behavioural test green.

    #[test]
    fn broadcast_to_single_peer_refreshes_interest_on_every_skip_pin() {
        let src = include_str!("broadcast_queue.rs");
        let fn_start = src
            .find("pub(super) async fn broadcast_to_single_peer(")
            .expect("broadcast_to_single_peer not found");
        let after = &src[fn_start..];
        let fn_end = after
            .find("\nmod tests {")
            .or_else(|| after.find("\n#[cfg(test)]"))
            .expect("end of broadcast_to_single_peer (start of tests module) not found");
        let body = &after[..fn_end];

        // Three refreshes: the summaries-equal and empty-delta exits, and the
        // `skip_handler_busy` closure that every busy-handler exit calls. The
        // delivered path refreshes via `record_delivery_to_interest`, not here,
        // so a fourth occurrence would mean a skip refresh drifted onto the send
        // path or the delivered path grew a duplicate.
        let refreshes = body
            .matches("refresh_peer_interest(&key,&peer_key)")
            .count()
            + body
                .matches("refresh_peer_interest(&key, &peer_key)")
                .count();
        assert_eq!(
            refreshes, 3,
            "broadcast_to_single_peer must refresh the interest TTL at BOTH \
             converged-skip exits (summaries-equal and empty-delta) and in \
             `skip_handler_busy`, got {refreshes}. Skipping the payload must \
             not expire the interest."
        );
        let busy = body
            .find("let skip_handler_busy = || {")
            .expect("skip_handler_busy not found");
        let busy = &body[busy..busy + body[busy..].find("\n    };").expect("closure end")];
        assert!(busy.contains(".refresh_peer_interest(&key, &peer_key)"));
        // Summary, probe, delta, snapshot, and the delta after an offer.
        assert_eq!(body.matches("skip_handler_busy();").count(), 5);

        // Bind each refresh to its own exit: the count alone would stay green
        // if both landed in the same arm.
        let equal_skip = body
            .find("Skipping broadcast - peer already has our state")
            .expect("summaries-equal skip arm not found");
        let empty_delta_skip = body
            .find("Skipping broadcast - contract reported empty delta")
            .expect("empty-delta skip arm not found");
        assert!(
            equal_skip < empty_delta_skip,
            "unexpected arm order; the offsets below assume summaries-equal \
             precedes empty-delta"
        );
        assert!(
            body[equal_skip..empty_delta_skip].contains("refresh_peer_interest("),
            "the summaries-equal skip must refresh the interest TTL before it \
             returns"
        );
        assert!(
            body[empty_delta_skip..].contains("refresh_peer_interest("),
            "the empty-delta (converged) skip must refresh the interest TTL \
             before it returns — same outcome as the skip above, same obligation"
        );

        // A skip delivered nothing, so it must not record delivery telemetry or
        // cache the peer's summary: `sent_delta` has no truthful value for a
        // send that did not happen, and caching our summary for a peer we never
        // sent to is the #2763/#4235 divergence hazard.
        assert!(
            !body[equal_skip..empty_delta_skip].contains("record_delivery_to_interest("),
            "the summaries-equal skip must refresh ONLY — recording a delivery \
             that did not happen corrupts the delta/full-state telemetry"
        );
    }

    /// Source-scrape pin for the payload-mix arm tagging (#3335).
    ///
    /// Same precedent as the cost-report pin above — a manually-mirrored
    /// telemetry counter, where the mirror and its source can silently diverge:
    /// a refactor that drops an arm tag, or re-tags a full-state fallback as
    /// `Delta`, silently corrupts the measurement that decides which fan-out
    /// fix to build — and every behavioral test stays green, because the
    /// fan-out still works. The whole point of this instrumentation is that
    /// the four full-state causes are distinguishable, so pin that each one
    /// is constructed exactly where it is decided.
    #[test]
    fn broadcast_to_single_peer_tags_every_payload_arm_pin() {
        let src = include_str!("broadcast_queue.rs");
        let fn_start = src
            .find("pub(super) async fn broadcast_to_single_peer(")
            .expect("broadcast_to_single_peer not found");
        let after = &src[fn_start..];
        let fn_end = after
            .find("\nmod tests {")
            .or_else(|| after.find("\n#[cfg(test)]"))
            .expect("end of broadcast_to_single_peer (start of tests module) not found");
        let body = &after[..fn_end];

        // Every arm must be constructed in the selection match. A missing arm
        // means some payload is attributed to the wrong cause (or to none).
        for arm in [
            "PayloadArm::Delta",
            "PayloadArm::FullDeltaSuppressed",
            "PayloadArm::FullNotEfficient",
            "PayloadArm::FullLargeDeltaStreamed",
            "PayloadArm::FullComputeFailed",
            "PayloadArm::FullNoOurSummary",
            "PayloadArm::FullNoTheirSummaryUntracked",
            "PayloadArm::FullNoTheirSummaryTracked",
            "PayloadArm::FullVerifyForced",
        ] {
            assert!(
                body.contains(arm),
                "broadcast_to_single_peer must tag the {arm} arm — an untagged \
                 fallback makes the #3335 payload-mix measurement attribute \
                 bytes to the wrong cause"
            );
        }

        // #5090: summary presence, missing-reason classification, and attempt
        // correlation must come from one atomic interest-manager operation.
        // Reintroducing separate reads would let population/removal race the
        // observation and make the lifecycle evidence internally inconsistent.
        assert_eq!(
            body.matches("begin_peer_summary_broadcast(&key, &peer_key)")
                .count(),
            1,
            "broadcast payload selection must use the atomic missing-summary \
             observation/classification operation exactly once"
        );

        // The mix is recorded at exactly the two real-delivery sites, the same
        // gate as BroadcastFanoutCost, so the two axes always agree on what
        // "sent" means. Recording up-front would count phantom fan-out.
        // Match against a whitespace-stripped copy of the body. rustfmt
        // re-wraps this call whenever its argument list changes width (adding
        // the gate-inputs argument split it across five lines), so any needle
        // carrying literal spacing silently rots into a false failure — or,
        // worse, a false PASS if the count happens to still match. Collapsing
        // first makes the pin depend on the code rather than on the formatter;
        // this is the same `collapsed` shape node.rs uses for its
        // `update_peer_summary(&key,pk,None)` pin.
        let collapsed: String = body.chars().filter(|c| !c.is_whitespace()).collect();
        let record_needle = concat!(
            ".record_",
            "delivered(payload_arm,key.id(),payload_size,not_efficient_gate_inputs,tracked_missing_reason,)"
        );
        assert_eq!(
            collapsed.matches(record_needle).count(),
            2,
            "payload mix must be recorded at exactly the two real-delivery \
             sites (streaming Delivered + inline send Ok) — recording up-front \
             would count dropped/failed sends as bytes on the wire"
        );
        // ...and it must be THIS node's accumulator, never a process global:
        // several nodes share a process in the simulation harness and the
        // aggregator drains destructively, so a global would let one node's
        // ticker steal another's records.
        assert_eq!(
            collapsed
                .matches(concat!("op_manager.payload_mix.record_", "delivered("))
                .count(),
            2,
            "the payload mix must be recorded on op_manager.payload_mix (the \
             per-node accumulator), not a process-global static"
        );

        // The `NotEfficient` / `ComputeFailed` split is the load-bearing one:
        // the first means no contract code ran and we shipped a whole state
        // anyway, the second means the WASM failed. Collapsing them back into
        // one arm loses the distinction the measurement exists to make.
        assert!(
            body.contains("DeltaUnavailable::NotEfficient")
                && body.contains("DeltaUnavailable::ComputeFailed"),
            "the delta-failure arm must keep the typed NotEfficient vs \
             ComputeFailed split — collapsing them re-blinds the measurement"
        );

        // The no-summary split must stay decided by WHICH side is missing, and
        // the atomic peer-summary observation must preserve tracked (reason is
        // Some) versus untracked (reason is None). Collapsing either one
        // re-creates the single `full_no_summary`
        // bucket that the 2026-07-25 measurement could not act on: it was the
        // largest consumer of wire bytes on the network with no way to tell a
        // contract-handler failure from a permanent peer-tracking gap.
        assert!(
            collapsed.contains("(None,_)=>") && collapsed.contains("(Some(_),None)=>"),
            "the no-summary arms must branch on WHICH side of the pair is \
             missing — a catch-all `_` arm re-blinds the split"
        );
        assert!(
            collapsed.contains(
                "PeerSummaryForBroadcast::Missing{reason,attempt}=>{(None,reason,attempt)}"
            ),
            "the atomic peer-summary result must carry the reason through so \
             tracked and untracked missing-summary sends remain distinct"
        );
    }

    /// A peer summary for which `one_peer_node`'s stand-in returns a small,
    /// non-empty delta, so the leg sends a delta.
    const DELTA_PEER: &[u8] = &[0xCC];
    /// A peer summary for which `one_peer_node`'s stand-in returns a delta as
    /// large as the stored state.
    const STATE_SIZED_DELTA_PEER: &[u8] = &[0xF1];
    /// A peer summary for which `one_peer_node`'s stand-in returns a 128 KiB
    /// delta (> 64 KiB streaming threshold, strictly smaller than a 4 MiB state).
    const LARGE_STREAMABLE_DELTA_PEER: &[u8] = &[0xF2];
    /// A peer summary for which `one_peer_node`'s stand-in returns a delta of
    /// `stored.size() / 2` (>= state/2 and < state, triggering the memory-bound
    /// fallback to `FullLargeDeltaStreamed` on >= 4 MiB states).
    const OVER_HALF_STATE_DELTA_PEER: &[u8] = &[0xF3];
    /// A peer summary for which `one_peer_node`'s stand-in refuses every delta
    /// query, as the contract handler does when its queue is full.
    const BUSY_DELTA_PEER: &[u8] = &[0xF4];
    /// The same when the blocking pool is full instead.
    const OVERLOADED_DELTA_PEER: &[u8] = &[0xF5];
    /// A peer summary for which delta queries are never answered.
    const SILENT_DELTA_PEER: &[u8] = &[0xF6];
    /// First byte of a stored state whose summary query is refused because the
    /// queue is full.
    const BUSY_SUMMARY_STATE: u8 = 0x4E;
    /// First byte of a stored state whose summary query is never answered.
    const SILENT_SUMMARY_STATE: u8 = 0x4F;
    /// First byte of a stored state that the contract fails to summarize.
    const FAILED_SUMMARY_STATE: u8 = 0x50;
    /// First byte of a stored state whose summary query is refused because the
    /// blocking pool is full.
    const OVERLOADED_SUMMARY_STATE: u8 = 0x51;

    struct OnePeerNode {
        op_manager: std::sync::Arc<crate::node::OpManager>,
        key: ContractKey,
        target: crate::ring::PeerKeyLocation,
        peer_key: PeerKey,
        handler: tokio::task::JoinHandle<()>,
        /// How many queries the stand-in contract handler has received.
        // Read only by a test that needs the production queue, which the
        // `simulation_tests` feature compiles out.
        #[cfg_attr(feature = "simulation_tests", allow(dead_code))]
        queries: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        /// How many of them asked for a summary, alone or with the state.
        summary_queries: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        /// Receivers and monitors whose drop would close a channel the node
        /// still writes to; held for the test's lifetime.
        _keep_alive: Box<dyn std::any::Any>,
    }

    async fn one_peer_node(
        id: &str,
        stored: freenet_stdlib::prelude::WrappedState,
        snapshot_ok: bool,
    ) -> OnePeerNode {
        one_peer_node_with(id, stored, snapshot_ok, None).await
    }

    /// [`one_peer_node`] with the node's streaming threshold set, so a small
    /// full state goes out as a stream.
    async fn one_peer_node_with(
        id: &str,
        stored: freenet_stdlib::prelude::WrappedState,
        snapshot_ok: bool,
        streaming_threshold: Option<usize>,
    ) -> OnePeerNode {
        use std::net::SocketAddr;
        use std::sync::Arc;

        use crate::contract::{ContractHandlerEvent, StoreResponse};
        use crate::ring::PeerKeyLocation;

        let mut config_args = crate::config::ConfigArgs {
            id: Some(id.to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        config_args.network_api.streaming_threshold = streaming_threshold;
        let node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        let (notifications, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, mut ch_channel, wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, result_router_rx) = tokio::sync::mpsc::channel(100);
        let task_monitor = crate::node::background_task_monitor::BackgroundTaskMonitor::new();
        let op_manager = Arc::new(
            crate::node::OpManager::new(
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
        let self_addr: SocketAddr = "127.0.0.1:47100".parse().unwrap();
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test(self_addr);

        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([58u8; 32]),
            CodeHash::new([42u8; 32]),
        );
        let _ = op_manager.ring.host_contract(
            key,
            32,
            crate::ring::AccessType::Put,
            crate::ring::HostingCause::Other,
        );

        let peer_addr: SocketAddr = "127.0.0.1:47101".parse().unwrap();
        let peer_pub = crate::transport::TransportPublicKey::from_bytes([7u8; 32]);
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::new(0.3),
            peer_addr,
            peer_pub.clone(),
            false,
        ));
        let target = PeerKeyLocation::new(peer_pub.clone(), peer_addr);
        let peer_key = PeerKey::from(peer_pub);

        let queries = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = queries.clone();
        let summary_queries = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let summaries_counted = summary_queries.clone();
        let handler = tokio::spawn(async move {
            while let Ok((id, ev, _priority)) = ch_channel.recv_from_sender().await {
                counted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if matches!(
                    ev,
                    ContractHandlerEvent::GetSummaryQuery { .. }
                        | ContractHandlerEvent::GetStateAndSummaryQuery { .. }
                ) {
                    summaries_counted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                #[allow(
                    clippy::wildcard_enum_match_arm,
                    reason = "stand-in executor serving only the queries a \
                              broadcast leg issues; anything else is a test bug"
                )]
                let response = match ev {
                    ContractHandlerEvent::GetSummaryQuery { key } => {
                        let summary = match stored.as_ref()[0] {
                            SILENT_SUMMARY_STATE => continue,
                            BUSY_SUMMARY_STATE => Err(crate::contract::ExecutorError::other(
                                crate::contract::ContractQueueFull,
                            )),
                            OVERLOADED_SUMMARY_STATE => Err(
                                crate::contract::ExecutorError::test_host_scheduler_timeout(key),
                            ),
                            FAILED_SUMMARY_STATE => Err(crate::contract::ExecutorError::other(
                                anyhow::anyhow!("summarize_state failed"),
                            )),
                            _ => Ok(summary_of(stored.as_ref())),
                        };
                        ContractHandlerEvent::GetSummaryResponse { key, summary }
                    }
                    ContractHandlerEvent::GetQuery { .. } => ContractHandlerEvent::GetResponse {
                        key: Some(key),
                        response: Ok(StoreResponse {
                            state: Some(stored.clone()),
                            contract: None,
                        }),
                    },
                    // Every peer summary this stand-in is asked about is
                    // converged with the stored state: an empty delta. The
                    // exceptions are the peer summaries named above.
                    ContractHandlerEvent::GetDeltaQuery { key, their_summary } => {
                        let delta = if their_summary.as_ref() == DELTA_PEER {
                            Ok(freenet_stdlib::prelude::StateDelta::from(vec![0xD1, 0xD2]))
                        } else if their_summary.as_ref() == STATE_SIZED_DELTA_PEER {
                            Ok(freenet_stdlib::prelude::StateDelta::from(vec![
                                0xD3;
                                stored.size()
                            ]))
                        } else if their_summary.as_ref() == LARGE_STREAMABLE_DELTA_PEER {
                            Ok(freenet_stdlib::prelude::StateDelta::from(vec![
                                0xD2;
                                128 * 1024
                            ]))
                        } else if their_summary.as_ref() == OVER_HALF_STATE_DELTA_PEER {
                            Ok(freenet_stdlib::prelude::StateDelta::from(vec![
                                0xD4;
                                stored.size()
                                    / 2
                            ]))
                        } else if their_summary.as_ref() == SILENT_DELTA_PEER {
                            continue;
                        } else if their_summary.as_ref() == OVERLOADED_DELTA_PEER {
                            Err(crate::contract::ExecutorError::test_host_scheduler_timeout(
                                key,
                            ))
                        } else if their_summary.as_ref() == BUSY_DELTA_PEER {
                            Err(crate::contract::ExecutorError::other(
                                crate::contract::ContractQueueFull,
                            ))
                        } else {
                            Ok(freenet_stdlib::prelude::StateDelta::from(Vec::<u8>::new()))
                        };
                        ContractHandlerEvent::GetDeltaResponse { key, delta }
                    }
                    ContractHandlerEvent::GetStateAndSummaryQuery { key } => {
                        ContractHandlerEvent::GetStateAndSummaryResponse {
                            key,
                            snapshot: if snapshot_ok {
                                Ok((stored.clone(), summary_of(stored.as_ref())))
                            } else {
                                Err(crate::contract::ExecutorError::other(
                                    crate::contract::ContractQueueFull,
                                ))
                            },
                        }
                    }
                    other => panic!("unexpected handler event: {other:?}"),
                };
                if ch_channel.send_to_sender(id, response).await.is_err() {
                    break;
                }
            }
        });

        OnePeerNode {
            op_manager,
            key,
            target,
            peer_key,
            handler,
            queries,
            summary_queries,
            _keep_alive: Box::new((
                notifications,
                result_router_rx,
                wait_for_event,
                task_monitor,
            )),
        }
    }

    /// One full-state leg for S1 then one for S2 to a peer whose summary was
    /// never seen, with S2 already stored throughout. Returns every full state
    /// put on the wire with the summary sent alongside it, the summary cached
    /// for the peer after each leg, and S1/S2.
    async fn run_two_full_state_legs(
        snapshot_ok: bool,
    ) -> (
        Vec<(Vec<u8>, Vec<u8>)>,
        Vec<Option<StateSummary<'static>>>,
        freenet_stdlib::prelude::WrappedState,
        freenet_stdlib::prelude::WrappedState,
    ) {
        use std::sync::Arc;

        use freenet_stdlib::prelude::WrappedState;

        use crate::message::{DeltaOrFullState, NetMessage, NetMessageV1};
        use crate::node::network_bridge::p2p_protoc::{P2pBridge, P2pBridgeEvent};
        use crate::operations::update::UpdateMsg;

        let s1 = WrappedState::new(vec![1u8; 32]);
        let s2 = WrappedState::new(vec![2u8; 32]);

        // The stored state is S2 throughout: the second write has already
        // committed when the S1 leg runs.
        let OnePeerNode {
            op_manager,
            key,
            target,
            peer_key,
            handler,
            _keep_alive,
            ..
        } = one_peer_node(
            &format!("bq-5842-snapshot-{snapshot_ok}"),
            s2.clone(),
            snapshot_ok,
        )
        .await;

        let (bridge_tx, mut bridge_rx) = tokio::sync::mpsc::channel::<P2pBridgeEvent>(16);
        let bridge = P2pBridge::new_for_test(bridge_tx, op_manager.clone());
        let fanout: super::FanoutTargets = Arc::new(vec![target.pub_key().clone()]);

        // Every full state put on the wire to the peer, in order, with the
        // summary the peer was told it describes.
        let mut sent: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let mut recorded = Vec::new();
        for new_state in [s1.clone(), s2.clone()] {
            super::broadcast_to_single_peer(
                &bridge,
                &op_manager,
                key,
                new_state,
                target.clone(),
                None,
                fanout.clone(),
            )
            .await;
            while let Ok(ev) = bridge_rx.try_recv() {
                let P2pBridgeEvent::Message(_, msg) = ev else {
                    continue;
                };
                let NetMessage::V1(NetMessageV1::Update(update)) = *msg else {
                    continue;
                };
                #[allow(
                    clippy::wildcard_enum_match_arm,
                    reason = "only the two inline broadcast variants carry a payload here"
                )]
                match update {
                    UpdateMsg::BroadcastTo {
                        payload: DeltaOrFullState::FullState(bytes),
                        sender_summary_bytes,
                        ..
                    }
                    | UpdateMsg::BroadcastToV2 {
                        payload: DeltaOrFullState::FullState(bytes),
                        sender_summary_bytes,
                        ..
                    } => sent.push((bytes, sender_summary_bytes)),
                    other => panic!("expected an inline full-state broadcast, got {other:?}"),
                }
            }
            recorded.push(
                op_manager
                    .interest_manager
                    .get_peer_summary(&key, &peer_key),
            );
        }

        handler.abort();
        drop(_keep_alive);
        (sent, recorded, s1, s2)
    }

    /// First byte of a stored state whose summary is as large as the one of a
    /// big River room.
    const LARGE_SUMMARY_STATE: u8 = 0x4B;
    const LARGE_SUMMARY_LEN: usize = 43_000;
    /// First byte of a stored state whose summary is just long enough to be
    /// named by digest.
    const AT_DIGEST_MIN_STATE: u8 = 0x4C;
    /// The same, one byte too short.
    const BELOW_DIGEST_MIN_STATE: u8 = 0x4D;

    /// What one inline leg puts on the wire for a peer of `version`, and the
    /// node-wide propagation counts after it. `peer_summary` is what we have
    /// cached for the peer.
    async fn one_inline_leg(
        id: &str,
        first_byte: u8,
        version: (u8, u8, u16),
        peer_summary: Option<&[u8]>,
    ) -> (crate::message::NetMessage, u64) {
        use crate::node::network_bridge::p2p_protoc::{P2pBridge, P2pBridgeEvent};
        use crate::operations::update::propagation_stats::PropagationEvent;

        // Below the 8 KiB from which a full state is offered before it is sent.
        let stored = freenet_stdlib::prelude::WrappedState::new(vec![first_byte; 4_096]);
        let node = one_peer_node(id, stored.clone(), true).await;
        let addr = node.target.socket_addr().expect("peer addr");
        node.op_manager
            .ring
            .connection_manager
            .record_remote_version(addr, Some(version));
        if let Some(summary) = peer_summary {
            node.op_manager.interest_manager.upsert_peer_summary_from(
                &node.key,
                &node.peer_key,
                StateSummary::from(summary.to_vec()),
                crate::ring::interest::SummaryPopulationSource::Delivery,
            );
        }
        let (tx, mut rx) = tokio::sync::mpsc::channel::<P2pBridgeEvent>(16);
        let bridge = P2pBridge::new_for_test(tx, node.op_manager.clone());
        super::broadcast_to_single_peer(
            &bridge,
            &node.op_manager,
            node.key,
            stored,
            node.target.clone(),
            None,
            std::sync::Arc::new(vec![node.target.pub_key().clone()]),
        )
        .await;
        let P2pBridgeEvent::Message(_, msg) = rx.try_recv().expect("one message sent") else {
            panic!("expected an inline message");
        };
        let digests = node
            .op_manager
            .payload_mix
            .propagation_event_for_test(PropagationEvent::SentDeltaDigest);
        node.handler.abort();
        (*msg, digests)
    }

    /// A small delta must not drag a summary many times its size along to a
    /// peer that can read a digest, and must still do so for one that cannot.
    #[tokio::test]
    async fn inline_delta_names_a_large_summary_by_digest_only_to_peers_that_read_it() {
        use crate::message::{DeltaOrFullState, NetMessage, NetMessageV1};
        use crate::operations::update::UpdateMsg;

        let floor = crate::node::DELTA_SUMMARY_DIGEST_MIN_VERSION;
        let large = summary_of(&[LARGE_SUMMARY_STATE]);

        let (msg, digests) = one_inline_leg(
            "bq-digest-new",
            LARGE_SUMMARY_STATE,
            floor,
            Some(DELTA_PEER),
        )
        .await;
        let wire = bincode::serialized_size(&msg).expect("size");
        let NetMessage::V1(NetMessageV1::Update(UpdateMsg::BroadcastDeltaDigest {
            delta,
            sender_summary_digest,
            ..
        })) = msg
        else {
            panic!("expected BroadcastDeltaDigest, got {msg:?}");
        };
        assert_eq!(delta, vec![0xD1, 0xD2]);
        assert_eq!(
            sender_summary_digest,
            crate::ring::interest::summary_digest(large.as_ref())
        );
        assert!(wire < 1_024, "delta + digest took {wire} bytes");
        assert_eq!(digests, 1);

        let (msg, digests) = one_inline_leg(
            "bq-digest-old",
            LARGE_SUMMARY_STATE,
            (1, 0, 3),
            Some(DELTA_PEER),
        )
        .await;
        let NetMessage::V1(NetMessageV1::Update(UpdateMsg::BroadcastToV2 {
            payload: DeltaOrFullState::Delta(_),
            sender_summary_bytes,
            ..
        })) = msg
        else {
            panic!("1.0.3 cannot decode a digest, got {msg:?}");
        };
        assert_eq!(sender_summary_bytes, large.as_ref());
        assert_eq!(digests, 0);
    }

    /// A full state keeps its summary, and so does a delta whose summary is
    /// too short to be worth replacing.
    #[tokio::test]
    async fn full_states_and_short_summaries_keep_the_summary_bytes() {
        use crate::message::{DeltaOrFullState, NetMessage, NetMessageV1};
        use crate::operations::update::UpdateMsg;

        let floor = crate::node::DELTA_SUMMARY_DIGEST_MIN_VERSION;
        let (full, _) = one_inline_leg("bq-digest-full", LARGE_SUMMARY_STATE, floor, None).await;
        let NetMessage::V1(NetMessageV1::Update(UpdateMsg::BroadcastToV2 {
            payload: DeltaOrFullState::FullState(_),
            sender_summary_bytes,
            ..
        })) = full
        else {
            panic!("expected a full state with its summary, got {full:?}");
        };
        assert_eq!(sender_summary_bytes.len(), LARGE_SUMMARY_LEN);

        let (short, _) = one_inline_leg("bq-digest-short", 1, floor, Some(DELTA_PEER)).await;
        let NetMessage::V1(NetMessageV1::Update(UpdateMsg::BroadcastToV2 {
            payload: DeltaOrFullState::Delta(_),
            sender_summary_bytes,
            ..
        })) = short
        else {
            panic!("expected a delta with its summary, got {short:?}");
        };
        assert_eq!(sender_summary_bytes, summary_of(&[1]).as_ref());
    }

    /// The digest starts at exactly `DELTA_SUMMARY_DIGEST_MIN_LEN` bytes.
    #[tokio::test]
    async fn a_summary_is_named_by_digest_from_the_minimum_length_on() {
        use crate::message::{DeltaOrFullState, NetMessage, NetMessageV1};
        use crate::operations::update::UpdateMsg;

        let floor = crate::node::DELTA_SUMMARY_DIGEST_MIN_VERSION;
        let (at, digests) =
            one_inline_leg("bq-digest-at", AT_DIGEST_MIN_STATE, floor, Some(DELTA_PEER)).await;
        assert!(
            matches!(
                at,
                NetMessage::V1(NetMessageV1::Update(UpdateMsg::BroadcastDeltaDigest { .. }))
            ),
            "expected BroadcastDeltaDigest, got {at:?}"
        );
        assert_eq!(digests, 1);

        let (below, digests) = one_inline_leg(
            "bq-digest-below",
            BELOW_DIGEST_MIN_STATE,
            floor,
            Some(DELTA_PEER),
        )
        .await;
        let NetMessage::V1(NetMessageV1::Update(UpdateMsg::BroadcastToV2 {
            payload: DeltaOrFullState::Delta(_),
            sender_summary_bytes,
            ..
        })) = below
        else {
            panic!("expected a delta with its summary, got {below:?}");
        };
        assert_eq!(
            sender_summary_bytes.len(),
            super::DELTA_SUMMARY_DIGEST_MIN_LEN - 1
        );
        assert_eq!(digests, 0);
    }

    /// The stand-in contract's summary function: one byte naming the state,
    /// or a longer one for the three states named here.
    fn summary_of(state: &[u8]) -> StateSummary<'static> {
        let len = match state[0] {
            LARGE_SUMMARY_STATE => LARGE_SUMMARY_LEN,
            AT_DIGEST_MIN_STATE => super::DELTA_SUMMARY_DIGEST_MIN_LEN,
            BELOW_DIGEST_MIN_STATE => super::DELTA_SUMMARY_DIGEST_MIN_LEN - 1,
            first => return StateSummary::from(vec![0xA0 | first]),
        };
        StateSummary::from(vec![0x5B; len])
    }

    /// #1745: once the committed state's summary is cached, no leg of its
    /// fan-out asks the contract handler for it, whether it sends the full
    /// state or a delta.
    ///
    /// FALSIFY: drop the cache read in `try_get_contract_summary` (all cases
    /// fail) or in `get_contract_snapshot` (the full-state cases fail).
    #[tokio::test]
    async fn every_fan_out_leg_reuses_the_cached_summary() {
        use std::sync::atomic::Ordering;

        use crate::message::{DeltaOrFullState, NetMessage, NetMessageV1};
        use crate::node::network_bridge::p2p_protoc::{P2pBridge, P2pBridgeEvent};
        use crate::operations::update::UpdateMsg;
        use crate::ring::PeerKeyLocation;

        for (id, size, peer_summary) in [
            ("bq-1745-reuse-full", 4_096, None),
            // Above the size that may be hashed on the event loop.
            ("bq-1745-reuse-full-large", 100_000, None),
            ("bq-1745-reuse-delta", 4_096, Some(DELTA_PEER)),
        ] {
            let stored = freenet_stdlib::prelude::WrappedState::new(vec![1u8; size]);
            let summary = summary_of(stored.as_ref());
            // No streaming, so every payload arrives inline.
            let node = one_peer_node_with(id, stored.clone(), true, Some(1 << 20)).await;

            let hash = crate::wasm_runtime::state_hash(&stored);
            let cache = crate::contract::executor::new_summary_cache(1 << 20, 1 << 20, None);
            crate::contract::executor::lock_fast_path_cache(&cache)
                .put(node.key, (hash, summary.clone()));
            node.op_manager.set_summary_cache(
                cache,
                crate::wasm_runtime::StoredStateHashes::for_test(node.key, hash),
            );

            let mut targets = vec![node.target.clone()];
            for i in 1..4u8 {
                let addr = std::net::SocketAddr::from(([127, 0, 0, 1], 47_200 + u16::from(i)));
                let public = crate::transport::TransportPublicKey::from_bytes([100 + i; 32]);
                assert!(node.op_manager.ring.connection_manager.add_connection(
                    crate::ring::Location::new(0.3 + f64::from(i) / 100.0),
                    addr,
                    public.clone(),
                    false,
                ));
                targets.push(PeerKeyLocation::new(public, addr));
            }
            let fanout: super::FanoutTargets =
                std::sync::Arc::new(targets.iter().map(|t| t.pub_key().clone()).collect());

            let (tx, mut rx) = tokio::sync::mpsc::channel::<P2pBridgeEvent>(16);
            let bridge = P2pBridge::new_for_test(tx, node.op_manager.clone());
            for target in &targets {
                if let Some(theirs) = peer_summary {
                    node.op_manager.interest_manager.upsert_peer_summary_from(
                        &node.key,
                        &PeerKey::from(target.pub_key().clone()),
                        StateSummary::from(theirs.to_vec()),
                        crate::ring::interest::SummaryPopulationSource::Delivery,
                    );
                }
                super::broadcast_to_single_peer(
                    &bridge,
                    &node.op_manager,
                    node.key,
                    stored.clone(),
                    target.clone(),
                    None,
                    fanout.clone(),
                )
                .await;
                let P2pBridgeEvent::Message(_, msg) = rx.try_recv().expect("one message sent")
                else {
                    panic!("expected an inline message");
                };
                let (NetMessage::V1(NetMessageV1::Update(UpdateMsg::BroadcastTo {
                    payload,
                    sender_summary_bytes,
                    ..
                }))
                | NetMessage::V1(NetMessageV1::Update(UpdateMsg::BroadcastToV2 {
                    payload,
                    sender_summary_bytes,
                    ..
                }))) = *msg
                else {
                    panic!("expected an inline broadcast, got {msg:?}");
                };
                assert_eq!(
                    matches!(payload, DeltaOrFullState::Delta(_)),
                    peer_summary.is_some(),
                    "{id}: wrong payload kind"
                );
                assert_eq!(sender_summary_bytes, summary.as_ref(), "{id}");
            }
            assert_eq!(
                node.summary_queries.load(Ordering::Relaxed),
                0,
                "{id}: a leg asked the contract handler for the summary"
            );
            node.handler.abort();
        }
    }

    /// One leg to one peer while the contract handler is in some trouble.
    #[derive(Clone, Copy)]
    struct LoadCase {
        id: &'static str,
        /// Every byte of the state the leg was queued with, which is also what
        /// the stand-in handler has stored.
        first_byte: u8,
        size: usize,
        /// The size the node has on record for the stored state, if it has grown.
        committed: Option<u64>,
        peer_summary: Option<&'static [u8]>,
        snapshot_ok: bool,
        forced: bool,
        /// Whether deltas are suppressed for the contract.
        suppressed: bool,
    }

    const LARGE_LEG: LoadCase = LoadCase {
        id: "",
        first_byte: 1,
        size: 16 * 1024,
        committed: None,
        peer_summary: Some(DELTA_PEER),
        snapshot_ok: true,
        forced: false,
        suppressed: false,
    };
    const SMALL_LEG: LoadCase = LoadCase {
        size: 4 * 1024,
        ..LARGE_LEG
    };

    /// Suppress deltas for `key`, as repeated failures to apply them do.
    fn suppress_deltas(
        op_manager: &super::OpManager,
        key: &ContractKey,
        from: std::net::SocketAddr,
    ) {
        let memo = &op_manager.ring.delta_incompat;
        for _ in 0..100 {
            memo.note_delta_apply_failed(*key.id(), from);
        }
        assert!(memo.deltas_suppressed_peek(key.id()));
    }

    /// Run `case`. Returns whether the leg put anything on the wire, how often
    /// it was counted as skipped for a busy handler, and how many queries the
    /// handler got.
    async fn one_leg_under_load(case: LoadCase) -> (bool, u64, usize) {
        use crate::node::network_bridge::p2p_protoc::{P2pBridge, P2pBridgeEvent};
        use crate::operations::update::propagation_stats::PropagationEvent;

        let stored = freenet_stdlib::prelude::WrappedState::new(vec![case.first_byte; case.size]);
        let id = format!("bq-1745-{}", case.id);
        let node = one_peer_node(&id, stored.clone(), case.snapshot_ok).await;
        if let Some(size) = case.committed {
            node.op_manager
                .ring
                .seed_disk_tracker_for_test([(node.key, size)]);
        }
        if let Some(summary) = case.peer_summary {
            node.op_manager.interest_manager.upsert_peer_summary_from(
                &node.key,
                &node.peer_key,
                StateSummary::from(summary.to_vec()),
                crate::ring::interest::SummaryPopulationSource::Delivery,
            );
        }
        if case.suppressed {
            let from = node.target.socket_addr().expect("peer addr");
            suppress_deltas(&node.op_manager, &node.key, from);
        }
        if case.forced {
            node.op_manager.verify_soon.arm_forced_for_test(
                node.key,
                node.peer_key.clone(),
                node.op_manager.ring.time_source.now(),
            );
        }
        let (tx, mut rx) = tokio::sync::mpsc::channel::<P2pBridgeEvent>(16);
        let bridge = P2pBridge::new_for_test(tx, node.op_manager.clone());
        // So that the lookup timeout passes at once.
        tokio::time::pause();
        let leg = super::broadcast_to_single_peer(
            &bridge,
            &node.op_manager,
            node.key,
            stored,
            node.target.clone(),
            None,
            std::sync::Arc::new(vec![node.target.pub_key().clone()]),
        );
        // A stream waits for a completion signal that never comes: its first
        // message is enough.
        let sent = tokio::select! {
            biased;
            ev = rx.recv() => ev.is_some(),
            () = leg => rx.try_recv().is_ok(),
        };
        tokio::time::resume();
        let skipped = node
            .op_manager
            .payload_mix
            .propagation_event_for_test(PropagationEvent::SkipHandlerBusy);
        if !sent {
            assert_eq!(
                node.op_manager
                    .interest_manager
                    .get_peer_summary(&node.key, &node.peer_key)
                    .as_ref()
                    .map(|s| s.as_ref()),
                case.peer_summary,
                "{id}: a skipped leg must not record the peer as up to date"
            );
        }
        let queries = node.queries.load(std::sync::atomic::Ordering::Relaxed);
        node.handler.abort();
        (sent, skipped, queries)
    }

    /// #1745: a contract handler too busy to summarize, diff or read a snapshot
    /// must not turn a fan-out into large full-state sends, and is asked each
    /// question once. A small state, a contract that fails, and a forced
    /// verify-soon leg are still sent.
    ///
    /// FALSIFY: make `full_state_allowed_when_handler_busy` return true; every
    /// `SKIPPED` case sends.
    #[tokio::test]
    async fn a_busy_handler_does_not_cause_large_full_state_sends() {
        const SKIPPED: (bool, u64) = (false, 1);
        const SENT: (bool, u64) = (true, 0);
        let summary = |id, first_byte, leg| LoadCase {
            id,
            first_byte,
            ..leg
        };
        let to_peer = |id, peer_summary, leg| LoadCase {
            id,
            peer_summary,
            snapshot_ok: peer_summary.is_some(),
            ..leg
        };
        let suppressed = |leg| LoadCase {
            suppressed: true,
            ..leg
        };
        for (case, (sent, skipped), queries) in [
            (
                suppressed(to_peer("busy-probe", Some(BUSY_DELTA_PEER), LARGE_LEG)),
                SKIPPED,
                2,
            ),
            (
                suppressed(to_peer(
                    "overloaded-probe",
                    Some(OVERLOADED_DELTA_PEER),
                    LARGE_LEG,
                )),
                SKIPPED,
                2,
            ),
            (
                suppressed(to_peer("silent-probe", Some(SILENT_DELTA_PEER), LARGE_LEG)),
                SKIPPED,
                2,
            ),
            (
                suppressed(to_peer(
                    "busy-probe-small",
                    Some(BUSY_DELTA_PEER),
                    SMALL_LEG,
                )),
                SENT,
                3,
            ),
            (
                suppressed(to_peer("stale-probe", Some(DELTA_PEER), LARGE_LEG)),
                SENT,
                3,
            ),
            (
                summary("busy-summary", BUSY_SUMMARY_STATE, LARGE_LEG),
                SKIPPED,
                1,
            ),
            (
                summary("overloaded-summary", OVERLOADED_SUMMARY_STATE, LARGE_LEG),
                SKIPPED,
                1,
            ),
            (
                summary("silent-summary", SILENT_SUMMARY_STATE, LARGE_LEG),
                SKIPPED,
                1,
            ),
            (
                to_peer("busy-delta", Some(BUSY_DELTA_PEER), LARGE_LEG),
                SKIPPED,
                2,
            ),
            (
                to_peer("overloaded-delta", Some(OVERLOADED_DELTA_PEER), LARGE_LEG),
                SKIPPED,
                2,
            ),
            (
                to_peer("silent-delta", Some(SILENT_DELTA_PEER), LARGE_LEG),
                SKIPPED,
                2,
            ),
            (to_peer("busy-snapshot", None, LARGE_LEG), SKIPPED, 2),
            (
                LoadCase {
                    committed: Some(16 * 1024),
                    ..to_peer("busy-delta-grown", Some(BUSY_DELTA_PEER), SMALL_LEG)
                },
                SKIPPED,
                2,
            ),
            (
                summary("busy-summary-small", BUSY_SUMMARY_STATE, SMALL_LEG),
                SENT,
                1,
            ),
            (
                summary("silent-summary-small", SILENT_SUMMARY_STATE, SMALL_LEG),
                SENT,
                1,
            ),
            (
                to_peer("busy-delta-small", Some(BUSY_DELTA_PEER), SMALL_LEG),
                SENT,
                3,
            ),
            (to_peer("busy-snapshot-small", None, SMALL_LEG), SENT, 2),
            (
                summary("failed-summary", FAILED_SUMMARY_STATE, LARGE_LEG),
                SENT,
                1,
            ),
            (
                LoadCase {
                    forced: true,
                    ..summary("busy-summary-forced", BUSY_SUMMARY_STATE, LARGE_LEG)
                },
                SENT,
                1,
            ),
        ] {
            assert_eq!(
                one_leg_under_load(case).await,
                (sent, skipped, queries),
                "{}: (sent, skipped as busy, queries)",
                case.id
            );
        }
    }

    /// The cut-off is where full states start to be offered before sending.
    #[test]
    fn a_busy_handler_allows_only_small_full_states() {
        assert!(super::full_state_allowed_when_handler_busy(8 * 1024 - 1));
        assert!(!super::full_state_allowed_when_handler_busy(8 * 1024));
    }

    /// #5842: a full-state send must never record a summary NEWER than the
    /// state it put on the wire.
    ///
    /// Shape of the bug: a fan-out for state S1 is queued; before its leg runs,
    /// a second write commits S2. The leg sent `new_state` (S1) as full state
    /// but sent, and cached as the peer's summary, the CURRENT summary (S2's).
    /// The sender then believed the peer held S2, so S2's own fan-out to that
    /// peer took the "already converged" skip and the peer never got S2 until
    /// anti-entropy, 5 to 75 minutes later.
    ///
    /// The stand-in contract handler holds S2 as the stored state, and is asked
    /// to broadcast S1 then S2 to a peer whose summary it has never seen
    /// (the full-state arm). Whatever went on the wire, the summary cached for
    /// the peer must be the summary of bytes it was actually sent, and the peer
    /// must end up having been sent S2.
    #[tokio::test(flavor = "current_thread")]
    async fn full_state_send_never_records_a_summary_newer_than_the_bytes_sent() {
        let (sent, recorded, _s1, s2) = run_two_full_state_legs(true).await;
        // After each leg that sent something, the summary cached for the peer
        // describes the last state it was sent, never a newer one.
        let mut last_sent: Option<&Vec<u8>> = None;
        let mut sent_iter = sent.iter();
        for rec in &recorded {
            if let Some((bytes, _)) = sent_iter.next() {
                last_sent = Some(bytes);
            }
            if let Some(bytes) = last_sent {
                assert_eq!(
                    rec.as_ref(),
                    Some(&summary_of(bytes)),
                    "the peer was sent state {:?} but is recorded as holding \
                     the summary of the stored state",
                    bytes[0],
                );
            }
        }
        for (bytes, summary) in &sent {
            assert_eq!(
                summary.as_slice(),
                summary_of(bytes).as_ref(),
                "the summary on the wire must describe the state on the wire"
            );
        }
        assert!(
            sent.iter().any(|(bytes, _)| bytes == s2.as_ref()),
            "the peer was never sent S2: the S2 fan-out was skipped as already \
             converged (sent: {:?})",
            sent.iter().map(|(b, _)| b[0]).collect::<Vec<_>>()
        );
    }

    /// #5842 fallback: when the handler cannot produce a snapshot, a full-state
    /// leg sends the queued state, sends an EMPTY sender summary (the receiver
    /// reads that as "unknown", see `seed_sender_summary_from_broadcast`), and
    /// records nothing for the peer. Recording the stored summary here is
    /// exactly the original bug.
    #[tokio::test(flavor = "current_thread")]
    async fn without_a_snapshot_a_full_state_leg_records_no_summary() {
        let (sent, recorded, s1, s2) = run_two_full_state_legs(false).await;
        assert_eq!(sent.len(), 2, "both legs still send: {sent:?}");
        assert_eq!(sent[0].0.as_slice(), s1.as_ref());
        assert_eq!(sent[1].0.as_slice(), s2.as_ref());
        for (_, summary) in &sent {
            assert!(
                summary.is_empty(),
                "no summary may be claimed without a snapshot"
            );
        }
        assert_eq!(recorded, vec![None, None], "nothing recorded for the peer");
    }

    /// #6143 review round 6: a newer leg for a (contract, peer) pair still
    /// queued replaces the queued one, and the real `enqueue` counts the
    /// replaced leg as `skip_superseded`, in the per-contract summary and in
    /// telemetry. Before this the replaced leg recorded nothing, so a burst
    /// of client updates resolved more legs than could ever end.
    #[cfg(not(feature = "simulation_tests"))]
    #[tokio::test(flavor = "current_thread")]
    async fn a_superseded_queued_leg_is_counted() {
        use freenet_stdlib::prelude::WrappedState;

        use crate::operations::update::propagation_stats::PropagationEvent as Ev;

        let node =
            one_peer_node("bq-6143-superseded", WrappedState::new(vec![3u8; 32]), true).await;
        let op_manager = &node.op_manager;
        // No workers started, so every entry stays queued.
        let queue = super::BroadcastQueue::new();
        let enqueue = |byte: u8| {
            queue.enqueue(
                op_manager,
                node.key,
                node.target.clone(),
                WrappedState::new(vec![byte; 32]),
                super::no_fanout(),
            )
        };
        let superseded = || {
            op_manager
                .update_propagation_stats
                .events_for_test(node.key.id())
                .get(Ev::SkipSuperseded)
        };

        enqueue(4).await;
        assert_eq!(superseded(), 0, "a first leg replaces nothing");
        enqueue(5).await;
        assert_eq!(superseded(), 1, "the queued leg was replaced");
        enqueue(6).await;
        assert_eq!(superseded(), 2);
        assert_eq!(
            op_manager
                .payload_mix
                .propagation_event_for_test(Ev::SkipSuperseded),
            2,
            "telemetry counts what the summary counts"
        );
    }

    /// #6143 review round 7: a leg the full queue drops to make room
    /// (`evict_oldest`) is counted by the real `enqueue` as `skip_evicted`
    /// against the EVICTED leg's contract, in the per-contract summary and in
    /// telemetry. A replacement for a queued pair evicts nothing.
    #[cfg(not(feature = "simulation_tests"))]
    #[tokio::test(flavor = "current_thread")]
    // Publishes the process-global broadcast-queue depth gauge; serialized
    // against `shadow_demand::tests::broadcast_queue_depth_gauge_round_trips`,
    // which asserts an exact value of it.
    #[serial_test::serial(broadcast_queue_depth_gauge)]
    async fn an_evicted_queued_leg_is_counted_against_its_contract() {
        use freenet_stdlib::prelude::WrappedState;

        use crate::operations::update::propagation_stats::PropagationEvent as Ev;

        let node = one_peer_node("bq-6143-evicted", WrappedState::new(vec![3u8; 32]), true).await;
        let op_manager = &node.op_manager;
        // No workers started, so every entry stays queued; room for one.
        let queue = super::BroadcastQueue::new().with_max_queue_depth(1);
        let other = make_contract_key(0x61);
        let enqueue = |key: ContractKey, byte: u8| {
            queue.enqueue(
                op_manager,
                key,
                node.target.clone(),
                WrappedState::new(vec![byte; 32]),
                super::no_fanout(),
            )
        };
        let evicted = |key: &ContractKey| {
            op_manager
                .update_propagation_stats
                .events_for_test(key.id())
                .get(Ev::SkipEvicted)
        };

        enqueue(node.key, 4).await;
        enqueue(node.key, 5).await;
        assert_eq!(evicted(&node.key), 0, "a replacement evicts nothing");
        enqueue(other, 6).await;
        assert_eq!(evicted(&node.key), 1, "the queued leg made room");
        assert_eq!(evicted(&other), 0, "the newcomer was not evicted");
        assert_eq!(
            op_manager
                .payload_mix
                .propagation_event_for_test(Ev::SkipEvicted),
            1,
            "telemetry counts what the summary counts"
        );
    }

    /// #6143 review round 6: a targeted heal registers its leg
    /// (`heal_target`) once its peer resolves, so a heal's skip accounts for
    /// that leg and not for a fan-out's. An unknown peer starts no leg. And
    /// `handle_sync_state_to_peer` resolves its peer through this, before
    /// either send path.
    #[tokio::test(flavor = "current_thread")]
    async fn a_resolved_heal_registers_its_leg() {
        use freenet_stdlib::prelude::WrappedState;

        use crate::operations::update::propagation_stats::PropagationEvent as Ev;

        let node = one_peer_node("bq-6143-heal-leg", WrappedState::new(vec![3u8; 32]), true).await;
        let op_manager = &node.op_manager;
        let heal_legs = || {
            op_manager
                .update_propagation_stats
                .events_for_test(node.key.id())
                .get(Ev::HealTarget)
        };
        let addr = node
            .target
            .socket_addr()
            .expect("premise: the connected peer has an address");

        let resolved = super::resolve_heal_target(op_manager, &node.key, addr);
        assert_eq!(
            resolved.map(|t| t.pub_key().clone()),
            Some(node.target.pub_key().clone()),
            "the heal goes to the connected peer"
        );
        assert_eq!(heal_legs(), 1);
        assert_eq!(
            op_manager
                .payload_mix
                .propagation_event_for_test(Ev::HealTarget),
            1,
            "telemetry counts what the summary counts"
        );

        let unknown: std::net::SocketAddr = "203.0.113.9:4000".parse().unwrap();
        assert!(super::resolve_heal_target(op_manager, &node.key, unknown).is_none());
        assert_eq!(heal_legs(), 1, "an unresolved heal starts no leg");

        // The heal handler lives on the event loop's state, which no test
        // builds, so its use of this is pinned by source: comments and
        // whitespace removed, inside the handler, before the sends.
        let src = include_str!("p2p_protoc/broadcast.rs");
        let signature = "\n    pub(super) async fn handle_sync_state_to_peer(";
        assert_eq!(src.matches(signature).count(), 1, "heal handler signature");
        let start = src.find(signature).unwrap() + 1;
        let len = src[start..]
            .find("\n    }\n")
            .expect("end of the heal handler");
        let body: String = src[start..start + len]
            .lines()
            .map(|line| line.split_once("//").map_or(line, |(code, _)| code))
            .flat_map(str::chars)
            .filter(|c| !c.is_whitespace())
            .collect();
        let call = "letSome(target)=super::super::broadcast_queue::resolve_heal_target(\
                    op_manager,&key,target_addr)else{";
        let at = body
            .find(call)
            .expect("the heal handler resolves its peer here");
        let first_send = [".enqueue(", "Self::spawn_leg(", "broadcast_to_single_peer("]
            .iter()
            .filter_map(|send| body.find(send))
            .min()
            .expect("the heal's sends");
        assert!(at < first_send, "resolve, then send");
        // At the handler's top level, not inside a block that may never run
        // (`if false { ... }`): the braces before it leave only the handler's
        // own open. The body's format strings hold balanced braces only.
        let depth = body[..at].matches('{').count() - body[..at].matches('}').count();
        assert_eq!(
            depth, 1,
            "the heal handler resolves its peer unconditionally"
        );
        assert_eq!(
            body.matches("get_peer_by_addr(").count(),
            0,
            "one resolution"
        );
    }

    /// #6143: driving the REAL `broadcast_to_single_peer`, each exit counts
    /// its own outcome against the contract. A source pin cannot establish
    /// this: it stays green over a recording call moved into a dead branch.
    ///
    /// Sequence against one peer, stored state S throughout:
    /// 1. no cached summary for the peer: full state sent (`SentFull`), and
    ///    the delivery caches S's summary for the peer;
    /// 2. same state again: cached summary byte-equal to ours, so the leg is
    ///    skipped (`SkipSummaryEqual`) and nothing reaches the bridge;
    /// 3. a target with no socket address (`SkipNoAddress`);
    /// 4. the bridge's receiver gone: the send fails (`SendFailed`);
    /// 5. the contract no longer hosted (`SkipNotHosted`).
    #[tokio::test(flavor = "current_thread")]
    async fn each_broadcast_leg_exit_is_counted_against_its_contract() {
        use std::sync::Arc;

        use freenet_stdlib::prelude::WrappedState;

        use crate::node::network_bridge::p2p_protoc::{P2pBridge, P2pBridgeEvent};
        use crate::operations::update::propagation_stats::PropagationEvent as Ev;

        let state = WrappedState::new(vec![3u8; 32]);
        let node = one_peer_node("bq-6143-leg-outcomes", state.clone(), true).await;
        let op_manager = &node.op_manager;
        let key = node.key;
        let fanout: super::FanoutTargets = Arc::new(vec![node.target.pub_key().clone()]);
        let events = || {
            op_manager
                .update_propagation_stats
                .events_for_test(key.id())
        };

        let (bridge_tx, mut bridge_rx) = tokio::sync::mpsc::channel::<P2pBridgeEvent>(16);
        let bridge = P2pBridge::new_for_test(bridge_tx, op_manager.clone());
        let leg = |target: crate::ring::PeerKeyLocation| {
            super::broadcast_to_single_peer(
                &bridge,
                op_manager,
                key,
                state.clone(),
                target,
                None,
                fanout.clone(),
            )
        };

        // 1. first send: full state.
        leg(node.target.clone()).await;
        assert!(bridge_rx.try_recv().is_ok(), "the first leg must send");
        assert_eq!(events().get(Ev::SentFull), 1, "{:?}", events());
        assert_eq!(
            op_manager
                .interest_manager
                .get_peer_summary(&key, &node.peer_key),
            Some(summary_of(state.as_ref())),
            "precondition for step 2: the delivery cached our summary"
        );

        // 2. converged by cached summary: skipped, nothing on the bridge.
        leg(node.target.clone()).await;
        assert!(
            bridge_rx.try_recv().is_err(),
            "a converged peer gets nothing"
        );
        assert_eq!(events().get(Ev::SkipSummaryEqual), 1, "{:?}", events());
        assert_eq!(events().sent(), 1, "the skip must not count as a send");

        // 3. no socket address.
        leg(crate::ring::PeerKeyLocation::with_unknown_addr(
            node.target.pub_key().clone(),
        ))
        .await;
        assert_eq!(events().get(Ev::SkipNoAddress), 1, "{:?}", events());

        // 4. bridge closed: a second peer, with no cached summary, gets as
        //    far as the send, which then fails.
        drop(bridge_rx);
        let other_addr: std::net::SocketAddr = "127.0.0.1:47102".parse().unwrap();
        let other_pub = crate::transport::TransportPublicKey::from_bytes([8u8; 32]);
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::new(0.6),
            other_addr,
            other_pub.clone(),
            false,
        ));
        leg(crate::ring::PeerKeyLocation::new(other_pub, other_addr)).await;
        assert_eq!(events().get(Ev::SendFailed), 1, "{:?}", events());
        assert_eq!(events().sent(), 1, "a failed send is not a send");

        // 5. a contract this node does not host: counted against THAT
        //    contract, not the hosted one.
        let unhosted = ContractKey::from_id_and_code(
            ContractInstanceId::new([59u8; 32]),
            CodeHash::new([42u8; 32]),
        );
        super::broadcast_to_single_peer(
            &bridge,
            op_manager,
            unhosted,
            state.clone(),
            node.target.clone(),
            None,
            fanout.clone(),
        )
        .await;
        assert_eq!(
            op_manager
                .update_propagation_stats
                .events_for_test(unhosted.id())
                .get(Ev::SkipNotHosted),
            1
        );
        assert_eq!(events().get(Ev::SkipNotHosted), 0);

        // The telemetry window got exactly what the per-contract summary got,
        // through the same recording call.
        let unhosted_events = op_manager
            .update_propagation_stats
            .events_for_test(unhosted.id());
        for ev in Ev::ALL {
            assert_eq!(
                op_manager.payload_mix.propagation_event_for_test(ev),
                events().get(ev) + unhosted_events.get(ev),
                "telemetry disagrees with the summary on {ev:?}"
            );
        }

        node.handler.abort();
    }

    /// Connect one more peer to a `one_peer_node`, with no summary cached for
    /// it, and return it as a broadcast target.
    fn add_peer(op_manager: &crate::node::OpManager, n: u8) -> crate::ring::PeerKeyLocation {
        let addr = std::net::SocketAddr::from(([127, 0, 0, 1], 47_200 + u16::from(n)));
        let public = crate::transport::TransportPublicKey::from_bytes([n; 32]);
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::new(f64::from(n) / 256.0),
            addr,
            public.clone(),
            false,
        ));
        crate::ring::PeerKeyLocation::new(public, addr)
    }

    /// #6143: a leg that sends a delta through the real
    /// `broadcast_to_single_peer` is counted as `SentDelta`, not `SentFull`.
    #[tokio::test(flavor = "current_thread")]
    async fn a_delta_leg_is_counted_as_sent_delta() {
        use std::sync::Arc;

        use freenet_stdlib::prelude::WrappedState;

        use crate::message::{DeltaOrFullState, NetMessage, NetMessageV1};
        use crate::node::network_bridge::p2p_protoc::{P2pBridge, P2pBridgeEvent};
        use crate::operations::update::UpdateMsg;
        use crate::operations::update::propagation_stats::PropagationEvent as Ev;
        use crate::ring::interest::SummaryPopulationSource;

        let state = WrappedState::new(vec![6u8; 32]);
        let node = one_peer_node("bq-6143-sent-delta", state.clone(), true).await;
        let op_manager = &node.op_manager;
        let key = node.key;
        op_manager.interest_manager.upsert_peer_summary_from(
            &key,
            &node.peer_key,
            StateSummary::from(DELTA_PEER.to_vec()),
            SummaryPopulationSource::Delivery,
        );
        let (bridge_tx, mut bridge_rx) = tokio::sync::mpsc::channel::<P2pBridgeEvent>(16);
        let bridge = P2pBridge::new_for_test(bridge_tx, op_manager.clone());
        super::broadcast_to_single_peer(
            &bridge,
            op_manager,
            key,
            state.clone(),
            node.target.clone(),
            None,
            Arc::new(vec![node.target.pub_key().clone()]),
        )
        .await;

        let Ok(P2pBridgeEvent::Message(_, msg)) = bridge_rx.try_recv() else {
            panic!("the leg must send a message");
        };
        assert!(
            matches!(
                *msg,
                NetMessage::V1(NetMessageV1::Update(
                    UpdateMsg::BroadcastTo {
                        payload: DeltaOrFullState::Delta(_),
                        ..
                    } | UpdateMsg::BroadcastToV2 {
                        payload: DeltaOrFullState::Delta(_),
                        ..
                    }
                ))
            ),
            "premise: the leg sent a delta: {msg:?}"
        );
        let events = op_manager
            .update_propagation_stats
            .events_for_test(key.id());
        assert_eq!(events.get(Ev::SentDelta), 1, "{events:?}");
        assert_eq!(events.get(Ev::SentFull), 0, "{events:?}");
        node.handler.abort();
    }

    /// #6143: a full-state leg sent as a stream, through the real
    /// `broadcast_to_single_peer`, counts `SentFull` and `WireStream` when
    /// the stream is dispatched and then its fate from the completion signal;
    /// a failure of either send counts `SendFailed` and nothing sent.
    #[tokio::test(flavor = "current_thread")]
    async fn a_full_state_stream_leg_counts_its_fate() {
        use std::sync::Arc;

        use freenet_stdlib::prelude::WrappedState;

        use crate::node::network_bridge::p2p_protoc::{P2pBridge, P2pBridgeEvent};
        use crate::operations::update::propagation_stats::PropagationEvent as Ev;

        #[derive(Debug, Clone, Copy)]
        enum Fate {
            Signal(StreamSendOutcome),
            /// The completion sender is dropped unsignalled.
            Unsignalled,
            /// The metadata message cannot be sent: the bridge is closed.
            MetadataSendFails,
            /// The metadata message is accepted and the stream dispatch is
            /// refused.
            DispatchFails,
        }

        let state = WrappedState::new(vec![7u8; 32]);
        let node = one_peer_node_with("bq-6143-stream-fates", state.clone(), true, Some(8)).await;
        let op_manager = &node.op_manager;
        let key = node.key;
        let events = || {
            op_manager
                .update_propagation_stats
                .events_for_test(key.id())
        };

        let cases = [
            (
                Fate::Signal(StreamSendOutcome::Delivered),
                &[
                    (Ev::SentFull, 1),
                    (Ev::WireStream, 1),
                    (Ev::WireStreamDelivered, 1),
                ][..],
            ),
            (
                Fate::Signal(StreamSendOutcome::Dropped),
                &[
                    (Ev::SentFull, 1),
                    (Ev::WireStream, 1),
                    (Ev::WireStreamFailed, 1),
                ][..],
            ),
            (
                Fate::Signal(StreamSendOutcome::EgressAbandoned),
                &[
                    (Ev::SentFull, 1),
                    (Ev::WireStream, 1),
                    (Ev::WireStreamEgressAbandoned, 1),
                ][..],
            ),
            (
                Fate::Unsignalled,
                &[
                    (Ev::SentFull, 1),
                    (Ev::WireStream, 1),
                    (Ev::WireStreamFailed, 1),
                ][..],
            ),
            (Fate::MetadataSendFails, &[(Ev::SendFailed, 1)][..]),
            (Fate::DispatchFails, &[(Ev::SendFailed, 1)][..]),
        ];
        for (n, (fate, want)) in cases.into_iter().enumerate() {
            let target = add_peer(op_manager, 20 + n as u8);
            let fanout: super::FanoutTargets = Arc::new(vec![target.pub_key().clone()]);
            // Capacity 1: the stream dispatch waits behind the metadata
            // message, so the responder can act between the two.
            let (bridge_tx, mut bridge_rx) = tokio::sync::mpsc::channel::<P2pBridgeEvent>(1);
            let bridge = P2pBridge::new_for_test(bridge_tx, op_manager.clone());
            if matches!(fate, Fate::MetadataSendFails) {
                bridge_rx.close();
            }
            let before = events();
            let leg = super::broadcast_to_single_peer(
                &bridge,
                op_manager,
                key,
                state.clone(),
                target,
                None,
                fanout,
            );
            let responder = async {
                match fate {
                    Fate::MetadataSendFails => {}
                    Fate::DispatchFails => {
                        while bridge_rx.is_empty() {
                            tokio::task::yield_now().await;
                        }
                        // The metadata message is buffered; refuse the rest.
                        bridge_rx.close();
                    }
                    Fate::Signal(_) | Fate::Unsignalled => {
                        let Some(P2pBridgeEvent::Message(..)) = bridge_rx.recv().await else {
                            panic!("the metadata message comes first");
                        };
                        let Some(P2pBridgeEvent::StreamSend { completion_tx, .. }) =
                            bridge_rx.recv().await
                        else {
                            panic!("then the stream");
                        };
                        let completion_tx = completion_tx.expect("the leg waits on its fate");
                        if let Fate::Signal(outcome) = fate {
                            let _ignored = completion_tx.send(outcome);
                        }
                    }
                }
            };
            tokio::join!(leg, responder);
            let after = events();
            for ev in Ev::ALL {
                let expected = want.iter().find(|(e, _)| *e == ev).map_or(0, |(_, n)| *n);
                assert_eq!(
                    after.get(ev) - before.get(ev),
                    expected,
                    "{fate:?}: {ev:?} (after {after:?})"
                );
            }
        }
        node.handler.abort();
    }

    /// #6143: a fan-out or heal dropped because the event-loop channel is full
    /// is a whole UPDATE that never leaves this node, and the drop itself logs
    /// at debug. Driving the real `OpManager::try_notify_node_event` into a
    /// full channel must count each drop against the contract.
    #[tokio::test(flavor = "current_thread")]
    async fn a_dropped_fanout_or_heal_event_is_counted() {
        use freenet_stdlib::prelude::WrappedState;

        use crate::message::NodeEvent;
        use crate::operations::update::propagation_stats::PropagationEvent as Ev;

        let state = WrappedState::new(vec![4u8; 32]);
        let node = one_peer_node("bq-6143-notify-drops", state.clone(), true).await;
        let op_manager = &node.op_manager;
        let key = node.key;
        let peer_addr = node.target.socket_addr().expect("test peer has an address");

        // Nothing drains the channel, so it fills and then refuses.
        let mut fanout_drops = 0u64;
        for _ in 0..100_000 {
            let ev = NodeEvent::BroadcastStateChange {
                key,
                new_state: state.clone(),
                is_retry: false,
                is_reemit: false,
            };
            if op_manager.try_notify_node_event(ev).is_err() {
                fanout_drops += 1;
                if fanout_drops == 3 {
                    break;
                }
            }
        }
        assert_eq!(fanout_drops, 3, "the channel never filled");
        let heal = NodeEvent::SyncStateToPeer {
            key,
            new_state: state.clone(),
            target: peer_addr,
        };
        assert!(op_manager.try_notify_node_event(heal).is_err());

        let events = op_manager
            .update_propagation_stats
            .events_for_test(key.id());
        assert_eq!(events.get(Ev::FanoutEventDropped), 3, "{events:?}");
        assert_eq!(events.get(Ev::HealEventDropped), 1, "{events:?}");

        node.handler.abort();
    }

    /// #6143: the three converged-skips past the byte compare, through the real
    /// `broadcast_to_single_peer`. A peer whose cached summary differs from
    /// ours byte-wise is skipped as `SkipCachedConverged` when the shared delta
    /// cache already holds an empty delta for the pair, and as
    /// `SkipEmptyDelta` when `compute_delta` returns an empty delta. While deltas
    /// are suppressed for the contract `compute_delta` is not asked, so the
    /// bounded WASM probe decides and the skip is `SkipProbeConverged`. Either
    /// way the contract is asked once.
    #[tokio::test(flavor = "current_thread")]
    async fn semantic_converged_skips_are_counted_by_the_check_that_decided() {
        use std::sync::Arc;

        use freenet_stdlib::prelude::{StateDelta, WrappedState};

        use crate::node::network_bridge::p2p_protoc::{P2pBridge, P2pBridgeEvent};
        use crate::operations::update::propagation_stats::PropagationEvent as Ev;
        use crate::ring::interest::SummaryPopulationSource;

        let state = WrappedState::new(vec![5u8; 32]);
        let ours = summary_of(state.as_ref());
        let node = one_peer_node("bq-6143-semantic-skips", state.clone(), true).await;
        let op_manager = &node.op_manager;
        let key = node.key;
        let fanout: super::FanoutTargets = Arc::new(vec![node.target.pub_key().clone()]);
        let (bridge_tx, mut bridge_rx) = tokio::sync::mpsc::channel::<P2pBridgeEvent>(16);
        let bridge = P2pBridge::new_for_test(bridge_tx, op_manager.clone());
        let events = || {
            op_manager
                .update_propagation_stats
                .events_for_test(key.id())
        };

        // Cached verdict.
        let theirs = StateSummary::from(vec![0xEEu8]);
        assert_ne!(theirs.as_ref(), ours.as_ref());
        op_manager.interest_manager.upsert_peer_summary_from(
            &key,
            &node.peer_key,
            theirs.clone(),
            SummaryPopulationSource::Delivery,
        );
        op_manager.interest_manager.cache_delta(
            &key,
            theirs.as_ref(),
            ours.as_ref(),
            StateDelta::from(Vec::<u8>::new()),
        );
        super::broadcast_to_single_peer(
            &bridge,
            op_manager,
            key,
            state.clone(),
            node.target.clone(),
            None,
            fanout.clone(),
        )
        .await;
        assert_eq!(events().get(Ev::SkipCachedConverged), 1, "{:?}", events());

        // Empty delta: a different summary, nothing cached for it.
        let asked = || node.queries.load(std::sync::atomic::Ordering::Relaxed);
        let before = asked();
        let other_addr: std::net::SocketAddr = "127.0.0.1:47103".parse().unwrap();
        let other_pub = crate::transport::TransportPublicKey::from_bytes([9u8; 32]);
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::new(0.7),
            other_addr,
            other_pub.clone(),
            false,
        ));
        op_manager.interest_manager.upsert_peer_summary_from(
            &key,
            &PeerKey::from(other_pub.clone()),
            StateSummary::from(vec![0xDDu8]),
            SummaryPopulationSource::Delivery,
        );
        super::broadcast_to_single_peer(
            &bridge,
            op_manager,
            key,
            state.clone(),
            crate::ring::PeerKeyLocation::new(other_pub, other_addr),
            None,
            fanout.clone(),
        )
        .await;
        assert_eq!(events().get(Ev::SkipEmptyDelta), 1, "{:?}", events());
        assert_eq!(asked() - before, 2, "one summary query, one delta query");

        // Probe verdict: the same with deltas suppressed for the contract.
        suppress_deltas(op_manager, &key, other_addr);
        let before = asked();
        let third_addr: std::net::SocketAddr = "127.0.0.1:47104".parse().unwrap();
        let third_pub = crate::transport::TransportPublicKey::from_bytes([10u8; 32]);
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::new(0.8),
            third_addr,
            third_pub.clone(),
            false,
        ));
        op_manager.interest_manager.upsert_peer_summary_from(
            &key,
            &PeerKey::from(third_pub.clone()),
            StateSummary::from(vec![0xBBu8]),
            SummaryPopulationSource::Delivery,
        );
        super::broadcast_to_single_peer(
            &bridge,
            op_manager,
            key,
            state.clone(),
            crate::ring::PeerKeyLocation::new(third_pub, third_addr),
            None,
            fanout.clone(),
        )
        .await;
        assert_eq!(events().get(Ev::SkipProbeConverged), 1, "{:?}", events());
        assert_eq!(asked() - before, 2, "one summary query, one delta query");

        assert!(bridge_rx.try_recv().is_err(), "no peer was sent anything");
        assert_eq!(events().sent(), 0);
        node.handler.abort();
    }

    /// A leg the queue put in the small lane, whose stored state has since
    /// grown past `LARGE_STATE_LANE_THRESHOLD`, must take a large-lane permit
    /// BEFORE it asks the contract for anything. The summary and delta run
    /// against the stored state, so a leg that queried first would build a
    /// state-sized delta under one of the small lane's 12 permits.
    ///
    /// Decisive: the large lane is held full, and the stand-in contract counts
    /// queries. Without the upgrade the leg's first act is a summary query,
    /// answered at once, so the count is non-zero while the lane is still full.
    #[cfg(not(feature = "simulation_tests"))]
    #[tokio::test(flavor = "current_thread")]
    async fn a_small_lane_leg_waits_for_a_large_permit_before_touching_a_grown_state() {
        use std::sync::Arc;
        use std::sync::atomic::Ordering;

        use freenet_stdlib::prelude::WrappedState;
        use tokio::sync::Semaphore;

        use crate::node::network_bridge::p2p_protoc::{P2pBridge, P2pBridgeEvent};

        let grown = super::LARGE_STATE_LANE_THRESHOLD;
        let stored = WrappedState::new(vec![4u8; grown]);
        let node = one_peer_node("bq-grown-state-lane", stored, true).await;
        let op_manager = &node.op_manager;
        // The store's record of the contract: the grown size, as the disk
        // tracker holds it after the later write.
        op_manager
            .ring
            .seed_disk_tracker_for_test([(node.key, grown as u64)]);
        assert_eq!(
            op_manager.ring.committed_state_size(&node.key),
            Some(grown as u64),
            "premise: the committed size is visible to the leg"
        );

        let large_pool = Arc::new(Semaphore::new(1));
        let lane_full = large_pool.clone().acquire_owned().await.expect("open");
        let small_pool = Arc::new(Semaphore::new(1));
        let scheduling = super::QueueScheduling {
            queued_class: super::QueuedPayloadClass::Small,
            permit: super::SendLanePermit::new(
                super::QueuedPayloadClass::Small,
                small_pool.clone().acquire_owned().await.expect("open"),
                small_pool.clone(),
                large_pool.clone(),
                Arc::new(Semaphore::new(super::MAX_PARKED_LANE_UPGRADES)),
            ),
            budget_claim: super::super::broadcast_budget::BudgetClaim::noop_for_test(),
        };

        let (bridge_tx, mut bridge_rx) = tokio::sync::mpsc::channel::<P2pBridgeEvent>(16);
        let bridge = P2pBridge::new_for_test(bridge_tx, op_manager.clone());
        // The state the leg was queued with: small, from before the write.
        let queued = WrappedState::new(vec![4u8; 1024]);
        let leg = super::broadcast_to_single_peer(
            &bridge,
            op_manager,
            node.key,
            queued,
            node.target.clone(),
            Some(scheduling),
            Arc::new(vec![node.target.pub_key().clone()]),
        );
        tokio::pin!(leg);
        tokio::select! {
            () = &mut leg => panic!("the leg finished while the large lane was full"),
            () = tokio::time::sleep(Duration::from_millis(500)) => {}
        }
        assert_eq!(
            node.queries.load(Ordering::Relaxed),
            0,
            "the leg queried the contract before it held a large-lane permit"
        );

        drop(lane_full);
        let transport = async {
            while let Some(event) = bridge_rx.recv().await {
                if let P2pBridgeEvent::StreamSend { completion_tx, .. } = event {
                    if let Some(done) = completion_tx {
                        let _ignored = done.send(StreamSendOutcome::Delivered);
                    }
                    break;
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(30), async {
            tokio::join!(leg, transport)
        })
        .await
        .expect("the leg completes once the large lane has room");
        assert!(
            node.queries.load(Ordering::Relaxed) > 0,
            "the leg did its work after the wait"
        );
        node.handler.abort();
    }

    /// A leg of a large state whose delta is too large to go inline sends the
    /// full state by stream, is counted under its own payload arm (not
    /// `FullNotEfficient`, which means the delta was not smaller than the
    /// state), and records for the peer the summary of the state it sent.
    #[tokio::test(flavor = "current_thread")]
    async fn a_streamed_large_delta_leg_is_counted_and_records_its_summary() {
        use std::sync::Arc;

        use freenet_stdlib::prelude::WrappedState;

        use crate::node::network_bridge::broadcast_payload_mix::PayloadArm;
        use crate::node::network_bridge::p2p_protoc::{P2pBridge, P2pBridgeEvent};
        use crate::operations::update::BroadcastStreamingPayload;
        use crate::ring::interest::SummaryPopulationSource;

        let stored = WrappedState::new(vec![8u8; super::LARGE_STATE_LANE_THRESHOLD]);
        let node = one_peer_node("bq-large-delta-arm", stored.clone(), true).await;
        let op_manager = &node.op_manager;
        op_manager.interest_manager.upsert_peer_summary_from(
            &node.key,
            &node.peer_key,
            StateSummary::from(STATE_SIZED_DELTA_PEER.to_vec()),
            SummaryPopulationSource::Delivery,
        );
        let (bridge_tx, mut bridge_rx) = tokio::sync::mpsc::channel::<P2pBridgeEvent>(16);
        let bridge = P2pBridge::new_for_test(bridge_tx, op_manager.clone());
        let leg = super::broadcast_to_single_peer(
            &bridge,
            op_manager,
            node.key,
            stored.clone(),
            node.target.clone(),
            None,
            Arc::new(vec![node.target.pub_key().clone()]),
        );
        let transport = async {
            loop {
                let Some(event) = bridge_rx.recv().await else {
                    panic!("the leg never streamed");
                };
                if let P2pBridgeEvent::StreamSend {
                    data,
                    completion_tx,
                    ..
                } = event
                {
                    let sent: BroadcastStreamingPayload =
                        bincode::deserialize(&data).expect("a broadcast stream payload");
                    if let Some(done) = completion_tx {
                        let _ignored = done.send(StreamSendOutcome::Delivered);
                    }
                    return sent;
                }
            }
        };
        let ((), sent) = tokio::join!(leg, transport);

        assert!(
            sent.state_bytes == stored.as_ref(),
            "the stream carries the stored state"
        );
        assert_eq!(
            sent.sender_summary_bytes,
            summary_of(stored.as_ref()).as_ref()
        );
        assert_eq!(
            op_manager
                .payload_mix
                .arm_for_test(PayloadArm::FullLargeDeltaStreamed),
            (1, stored.size() as u64),
            "counted under its own arm"
        );
        for arm in [PayloadArm::FullNotEfficient, PayloadArm::Delta] {
            assert_eq!(op_manager.payload_mix.arm_for_test(arm), (0, 0), "{arm:?}");
        }
        assert_eq!(
            op_manager
                .interest_manager
                .get_peer_summary(&node.key, &node.peer_key),
            Some(summary_of(stored.as_ref())),
            "the peer is recorded as holding the state it was sent"
        );
        node.handler.abort();
    }

    /// End-to-end wiring of hash-before-stream (`IHAVE`) inside
    /// `broadcast_to_single_peer` across all four production paths:
    /// 1. `SkipAlreadyHave`: parks on `upgrade_slots` releasing `large_pool`
    ///    across the RTT wait, drops `park_slot` on early return, sends nothing,
    ///    records `PropagationEvent::SkipSummaryEqual`.
    /// 2. `SkipLogicallyConverged`: drops `park_slot` on early return, sends
    ///    nothing, records `PropagationEvent::SkipEmptyDelta`.
    /// 3. `SendInlineDelta`: swaps `LegPayload::FullState` -> `LegPayload::Delta`,
    ///    sends inline `UpdateMsg::BroadcastTo` (not `StreamSend`), restores a
    ///    real lane permit and frees `upgrade_slots`, records `PayloadArm::Delta`.
    /// 4. `try_park_for_offer` returning `None` when `upgrade_slots` is full:
    ///    skips `OfferState` and falls straight through to `StreamSend`.
    #[tokio::test(flavor = "current_thread")]
    #[allow(
        clippy::wildcard_enum_match_arm,
        reason = "test asserts specific P2pBridgeEvent and UpdateMsg variants"
    )]
    async fn broadcast_to_single_peer_hash_before_stream_covers_skip_downgrade_and_park_full() {
        use std::sync::Arc;

        use freenet_stdlib::prelude::WrappedState;
        use tokio::sync::Semaphore;

        use crate::message::{NetMessage, NetMessageV1};
        use crate::node::network_bridge::broadcast_payload_mix::PayloadArm;
        use crate::node::network_bridge::p2p_protoc::{
            HASH_BEFORE_STREAM_MIN_VERSION, P2pBridge, P2pBridgeEvent,
        };
        use crate::operations::update::UpdateMsg;
        use crate::operations::update::propagation_stats::PropagationEvent as Ev;
        use crate::operations::update::stream_offer::OfferDecision;
        use crate::ring::interest::SummaryMissingReason;

        let stored = WrappedState::new(vec![0x55u8; 80_000]);
        let node = one_peer_node("bq-ihave-e2e", stored.clone(), true).await;
        let op_manager = &node.op_manager;
        let key = node.key;
        let peer_addr = node.target.socket_addr().expect("peer has socket_addr");
        let fanout: super::FanoutTargets = Arc::new(vec![node.target.pub_key().clone()]);
        op_manager
            .ring
            .connection_manager
            .record_remote_version(peer_addr, Some(HASH_BEFORE_STREAM_MIN_VERSION));

        let small_pool = Arc::new(Semaphore::new(2));
        let large_pool = Arc::new(Semaphore::new(1));
        let upgrade_slots = Arc::new(Semaphore::new(1));
        let make_sched = || super::QueueScheduling {
            queued_class: super::QueuedPayloadClass::Large,
            permit: super::SendLanePermit::new(
                super::QueuedPayloadClass::Large,
                large_pool
                    .clone()
                    .try_acquire_owned()
                    .expect("large permit available"),
                small_pool.clone(),
                large_pool.clone(),
                upgrade_slots.clone(),
            ),
            budget_claim: super::super::broadcast_budget::BudgetClaim::noop_for_test(),
        };
        let events = || {
            op_manager
                .update_propagation_stats
                .events_for_test(key.id())
        };

        let (bridge_tx, mut bridge_rx) = tokio::sync::mpsc::channel::<P2pBridgeEvent>(16);
        let bridge = P2pBridge::new_for_test(bridge_tx, op_manager.clone());

        // 1. SkipAlreadyHave: OfferState sent while large_pool is released and
        //    upgrade_slots is held; early return drops park_slot with 0 streams.
        {
            let sched = make_sched();
            let leg = super::broadcast_to_single_peer(
                &bridge,
                op_manager,
                key,
                stored.clone(),
                node.target.clone(),
                Some(sched),
                fanout.clone(),
            );
            let responder = async {
                let ev = bridge_rx.recv().await.expect("OfferState event");
                match ev {
                    P2pBridgeEvent::Message(_, msg) => match *msg {
                        NetMessage::V1(NetMessageV1::Update(UpdateMsg::OfferState {
                            id,
                            key: offered_key,
                            ..
                        })) => {
                            assert_eq!(offered_key, key);
                            assert_eq!(
                                large_pool.available_permits(),
                                1,
                                "large_pool must be released while awaiting OfferResponse"
                            );
                            assert_eq!(
                                upgrade_slots.available_permits(),
                                0,
                                "upgrade_slots must be held while awaiting OfferResponse"
                            );
                            assert!(op_manager.stream_offers.resolve_ref(
                                id,
                                peer_addr,
                                offered_key,
                                &OfferDecision::AlreadyHave,
                            ));
                        }
                        other => panic!("expected OfferState, got {other:?}"),
                    },
                    other => panic!("expected Message(OfferState), got {other:?}"),
                }
            };
            tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(leg, responder)
            })
            .await
            .expect("SkipAlreadyHave leg completed within timeout");
            assert!(
                bridge_rx.try_recv().is_err(),
                "SkipAlreadyHave must emit no stream or broadcast"
            );
            assert_eq!(large_pool.available_permits(), 1);
            assert_eq!(upgrade_slots.available_permits(), 1);
            assert_eq!(events().get(Ev::SkipSummaryEqual), 1);
        }

        // 2. SkipLogicallyConverged: clear cached summary so the leg reaches
        //    IHAVE, reply WantState with a summary that yields an empty delta.
        op_manager.interest_manager.clear_peer_summary(
            &key,
            &node.peer_key,
            SummaryMissingReason::ClearedByNoneReport,
        );
        {
            let sched = make_sched();
            let leg = super::broadcast_to_single_peer(
                &bridge,
                op_manager,
                key,
                stored.clone(),
                node.target.clone(),
                Some(sched),
                fanout.clone(),
            );
            let responder = async {
                let ev = bridge_rx.recv().await.expect("OfferState event");
                match ev {
                    P2pBridgeEvent::Message(_, msg) => match *msg {
                        NetMessage::V1(NetMessageV1::Update(UpdateMsg::OfferState {
                            id,
                            key: offered_key,
                            ..
                        })) => {
                            assert!(op_manager.stream_offers.resolve_ref(
                                id,
                                peer_addr,
                                offered_key,
                                &OfferDecision::WantState {
                                    receiver_summary: Some(vec![0xCCu8; 32]),
                                },
                            ));
                        }
                        other => panic!("expected OfferState, got {other:?}"),
                    },
                    other => panic!("expected Message(OfferState), got {other:?}"),
                }
            };
            tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(leg, responder)
            })
            .await
            .expect("SkipLogicallyConverged leg completed within timeout");
            assert!(
                bridge_rx.try_recv().is_err(),
                "SkipLogicallyConverged must emit no stream or broadcast"
            );
            assert_eq!(large_pool.available_permits(), 1);
            assert_eq!(upgrade_slots.available_permits(), 1);
            assert_eq!(events().get(Ev::SkipEmptyDelta), 1);
        }

        // 3. SendInlineDelta: reply WantState(DELTA_PEER) -> downgrades to
        //    inline BroadcastTo delta (no StreamSend) and records PayloadArm::Delta.
        op_manager.interest_manager.clear_peer_summary(
            &key,
            &node.peer_key,
            SummaryMissingReason::ClearedByNoneReport,
        );
        {
            let sched = make_sched();
            let leg = super::broadcast_to_single_peer(
                &bridge,
                op_manager,
                key,
                stored.clone(),
                node.target.clone(),
                Some(sched),
                fanout.clone(),
            );
            let responder = async {
                // First message: OfferState -> reply WantState(DELTA_PEER).
                let ev1 = bridge_rx.recv().await.expect("OfferState event");
                match ev1 {
                    P2pBridgeEvent::Message(_, msg) => match *msg {
                        NetMessage::V1(NetMessageV1::Update(UpdateMsg::OfferState {
                            id,
                            key: offered_key,
                            ..
                        })) => {
                            assert!(op_manager.stream_offers.resolve_ref(
                                id,
                                peer_addr,
                                offered_key,
                                &OfferDecision::WantState {
                                    receiver_summary: Some(DELTA_PEER.to_vec()),
                                },
                            ));
                        }
                        other => panic!("expected OfferState, got {other:?}"),
                    },
                    other => panic!("expected Message(OfferState), got {other:?}"),
                }
                // Second message: downgraded inline BroadcastTo / BroadcastToV2
                // carrying the 2-byte delta [0xD1, 0xD2].
                let ev2 = bridge_rx.recv().await.expect("inline delta broadcast");
                match ev2 {
                    P2pBridgeEvent::Message(_, msg) => match *msg {
                        NetMessage::V1(NetMessageV1::Update(
                            UpdateMsg::BroadcastTo {
                                payload: crate::message::DeltaOrFullState::Delta(delta_bytes),
                                ..
                            }
                            | UpdateMsg::BroadcastToV2 {
                                payload: crate::message::DeltaOrFullState::Delta(delta_bytes),
                                ..
                            },
                        )) => {
                            assert_eq!(
                                delta_bytes.as_slice(),
                                &[0xD1, 0xD2],
                                "downgraded inline broadcast must carry the computed delta bytes"
                            );
                        }
                        other => panic!("expected inline BroadcastTo delta, got {other:?}"),
                    },
                    other => panic!("expected inline Message, not StreamSend: {other:?}"),
                }
            };
            tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(leg, responder)
            })
            .await
            .expect("SendInlineDelta leg completed within timeout");
            assert!(
                bridge_rx.try_recv().is_err(),
                "SendInlineDelta must emit no extra StreamSend after inline delta"
            );
            assert_eq!(large_pool.available_permits(), 1);
            assert_eq!(small_pool.available_permits(), 2);
            assert_eq!(upgrade_slots.available_permits(), 1);
            assert_eq!(
                op_manager.payload_mix.arm_for_test(PayloadArm::Delta).0,
                1,
                "downgraded inline delta must be accounted under PayloadArm::Delta"
            );
        }

        // 4. Parking pool saturated (`try_park_for_offer` returns `None`):
        //    skips OfferState completely and falls straight through to
        //    BroadcastToStreaming(V2) + StreamSend while keeping large_pool held.
        op_manager.interest_manager.clear_peer_summary(
            &key,
            &node.peer_key,
            SummaryMissingReason::ClearedByNoneReport,
        );
        {
            let _park_full = upgrade_slots
                .clone()
                .try_acquire_owned()
                .expect("saturate upgrade_slots");
            let sched = make_sched();
            let leg = super::broadcast_to_single_peer(
                &bridge,
                op_manager,
                key,
                stored.clone(),
                node.target.clone(),
                Some(sched),
                fanout.clone(),
            );
            let responder = async {
                // First event must be the streaming announcement (NOT OfferState).
                let ev1 = bridge_rx
                    .recv()
                    .await
                    .expect("streaming announcement when parking is full");
                match ev1 {
                    P2pBridgeEvent::Message(_, msg) => match *msg {
                        NetMessage::V1(NetMessageV1::Update(
                            UpdateMsg::BroadcastToStreaming { .. }
                            | UpdateMsg::BroadcastToStreamingV2 { .. },
                        )) => {}
                        other => panic!(
                            "expected BroadcastToStreaming(V2) without OfferState, got {other:?}"
                        ),
                    },
                    other => panic!("expected Message(BroadcastToStreaming), got {other:?}"),
                }
                // Second event must be the StreamSend carrying the full state.
                let ev2 = bridge_rx
                    .recv()
                    .await
                    .expect("direct StreamSend when parking is full");
                match ev2 {
                    P2pBridgeEvent::StreamSend { completion_tx, .. } => {
                        assert_eq!(
                            large_pool.available_permits(),
                            0,
                            "large_pool must stay held across fallback stream"
                        );
                        if let Some(done) = completion_tx {
                            let _ignored = done.send(StreamSendOutcome::Delivered);
                        }
                    }
                    other => panic!("expected StreamSend after announcement, got {other:?}"),
                }
            };
            tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(leg, responder)
            })
            .await
            .expect("park-full fallback leg completed within timeout");
            assert!(
                bridge_rx.try_recv().is_err(),
                "no unexpected extra events after fallback stream"
            );
            assert_eq!(large_pool.available_permits(), 1);
        }

        node.handler.abort();
    }

    /// 8-64 KiB full-state broadcasts to `>= 0.2.168` peers run `OfferState`
    /// (`IHAVE`) and fall back to **inline** `BroadcastTo`/`BroadcastToV2`
    /// (never `BroadcastToStreaming`) on `WantState(None)`, while `< 8 KiB`
    /// full states and pre-`0.2.168` peers skip `OfferState` completely.
    #[tokio::test]
    #[allow(
        clippy::wildcard_enum_match_arm,
        reason = "test asserts specific P2pBridgeEvent and UpdateMsg variants"
    )]
    async fn broadcast_to_single_peer_offers_8kib_to_64kib_and_skips_below_8kib() {
        use std::sync::Arc;

        use freenet_stdlib::prelude::WrappedState;
        use tokio::sync::Semaphore;

        use crate::message::{DeltaOrFullState, NetMessage, NetMessageV1};
        use crate::node::network_bridge::p2p_protoc::{
            HASH_BEFORE_STREAM_MIN_VERSION, P2pBridge, P2pBridgeEvent,
        };
        use crate::operations::update::UpdateMsg;
        use crate::operations::update::stream_offer::OfferDecision;
        use crate::ring::interest::SummaryMissingReason;

        let medium_state = WrappedState::new(vec![0x66u8; 16_384]);
        let node = one_peer_node("bq-ihave-medium", medium_state.clone(), true).await;
        let op_manager = &node.op_manager;
        let key = node.key;
        let peer_addr = node.target.socket_addr().expect("peer has socket_addr");
        let fanout: super::FanoutTargets = Arc::new(vec![node.target.pub_key().clone()]);
        op_manager
            .ring
            .connection_manager
            .record_remote_version(peer_addr, Some(HASH_BEFORE_STREAM_MIN_VERSION));

        let small_pool = Arc::new(Semaphore::new(2));
        let large_pool = Arc::new(Semaphore::new(1));
        let upgrade_slots = Arc::new(Semaphore::new(1));
        let make_small_sched = || super::QueueScheduling {
            queued_class: super::QueuedPayloadClass::Small,
            permit: super::SendLanePermit::new(
                super::QueuedPayloadClass::Small,
                small_pool
                    .clone()
                    .try_acquire_owned()
                    .expect("small permit available"),
                small_pool.clone(),
                large_pool.clone(),
                upgrade_slots.clone(),
            ),
            budget_claim: super::super::broadcast_budget::BudgetClaim::noop_for_test(),
        };
        let (bridge_tx, mut bridge_rx) = tokio::sync::mpsc::channel::<P2pBridgeEvent>(16);
        let bridge = P2pBridge::new_for_test(bridge_tx, op_manager.clone());

        // 1. 16 KiB full state to 0.2.168 peer -> sends OfferState while
        //    retaining its small_pool permit (without touching upgrade_slots or
        //    large_pool, even when both are saturated); AlreadyHave skips send.
        {
            let _upgrade_full = upgrade_slots
                .clone()
                .try_acquire_owned()
                .expect("saturate upgrade_slots");
            let _large_full = large_pool
                .clone()
                .try_acquire_owned()
                .expect("saturate large_pool");
            let leg = super::broadcast_to_single_peer(
                &bridge,
                op_manager,
                key,
                medium_state.clone(),
                node.target.clone(),
                Some(make_small_sched()),
                fanout.clone(),
            );
            let responder = async {
                let ev = bridge_rx.recv().await.expect("OfferState for 16 KiB state");
                match ev {
                    P2pBridgeEvent::Message(_, msg) => match *msg {
                        NetMessage::V1(NetMessageV1::Update(UpdateMsg::OfferState {
                            id,
                            key: offered_key,
                            total_size,
                            ..
                        })) => {
                            assert_eq!(offered_key, key);
                            assert_eq!(total_size, 16_384);
                            assert_eq!(
                                small_pool.available_permits(),
                                1,
                                "small-lane 16 KiB offer must retain its small_pool permit"
                            );
                            assert!(op_manager.stream_offers.resolve_ref(
                                id,
                                peer_addr,
                                offered_key,
                                &OfferDecision::AlreadyHave,
                            ));
                        }
                        other => panic!("expected OfferState, got {other:?}"),
                    },
                    other => panic!("expected Message(OfferState), got {other:?}"),
                }
            };
            tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(leg, responder)
            })
            .await
            .expect("16 KiB AlreadyHave completed without touching upgrade_slots or large_pool");
            assert!(bridge_rx.try_recv().is_err());
            assert_eq!(small_pool.available_permits(), 2);
        }

        // 2. 16 KiB full state with WantState(None) -> falls back to INLINE BroadcastTo(V2),
        //    NOT BroadcastToStreaming, and never touches upgrade_slots or large_pool.
        op_manager.interest_manager.clear_peer_summary(
            &key,
            &node.peer_key,
            SummaryMissingReason::ClearedByNoneReport,
        );
        {
            let _large_full = large_pool
                .clone()
                .try_acquire_owned()
                .expect("saturate large_pool to prove 16 KiB fallback never blocks on it");
            let leg = super::broadcast_to_single_peer(
                &bridge,
                op_manager,
                key,
                medium_state.clone(),
                node.target.clone(),
                Some(make_small_sched()),
                fanout.clone(),
            );
            let responder = async {
                let ev1 = bridge_rx.recv().await.expect("OfferState");
                match ev1 {
                    P2pBridgeEvent::Message(_, msg) => match *msg {
                        NetMessage::V1(NetMessageV1::Update(UpdateMsg::OfferState {
                            id,
                            key: offered_key,
                            ..
                        })) => {
                            assert_eq!(
                                upgrade_slots.available_permits(),
                                1,
                                "16 KiB small-lane offer must not consume upgrade_slots"
                            );
                            assert!(op_manager.stream_offers.resolve_ref(
                                id,
                                peer_addr,
                                offered_key,
                                &OfferDecision::WantState {
                                    receiver_summary: None,
                                },
                            ));
                        }
                        other => panic!("expected OfferState, got {other:?}"),
                    },
                    other => panic!("expected Message(OfferState), got {other:?}"),
                }
                let ev2 = bridge_rx.recv().await.expect("inline fallback BroadcastTo");
                match ev2 {
                    P2pBridgeEvent::Message(_, msg) => match *msg {
                        NetMessage::V1(NetMessageV1::Update(
                            UpdateMsg::BroadcastTo {
                                payload: DeltaOrFullState::FullState(bytes),
                                ..
                            }
                            | UpdateMsg::BroadcastToV2 {
                                payload: DeltaOrFullState::FullState(bytes),
                                ..
                            },
                        )) => {
                            assert_eq!(bytes.len(), 16_384);
                        }
                        other => panic!("expected inline FullState BroadcastTo(V2), got {other:?}"),
                    },
                    other => panic!("expected inline Message, not StreamSend: {other:?}"),
                }
            };
            tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(leg, responder)
            })
            .await
            .expect("16 KiB WantState(None) inline fallback completed");
            assert!(bridge_rx.try_recv().is_err());
        }

        // 2b. 16 KiB full state with WantState(Some(summary)) -> downgrades to inline delta.
        op_manager.interest_manager.clear_peer_summary(
            &key,
            &node.peer_key,
            SummaryMissingReason::ClearedByNoneReport,
        );
        {
            let leg = super::broadcast_to_single_peer(
                &bridge,
                op_manager,
                key,
                medium_state.clone(),
                node.target.clone(),
                Some(make_small_sched()),
                fanout.clone(),
            );
            let responder = async {
                let ev1 = bridge_rx.recv().await.expect("OfferState");
                match ev1 {
                    P2pBridgeEvent::Message(_, msg) => match *msg {
                        NetMessage::V1(NetMessageV1::Update(UpdateMsg::OfferState {
                            id,
                            key: offered_key,
                            ..
                        })) => {
                            assert!(op_manager.stream_offers.resolve_ref(
                                id,
                                peer_addr,
                                offered_key,
                                &OfferDecision::WantState {
                                    receiver_summary: Some(DELTA_PEER.to_vec()),
                                },
                            ));
                        }
                        other => panic!("expected OfferState, got {other:?}"),
                    },
                    other => panic!("expected Message(OfferState), got {other:?}"),
                }
                let ev2 = bridge_rx.recv().await.expect("downgraded inline delta");
                match ev2 {
                    P2pBridgeEvent::Message(_, msg) => match *msg {
                        NetMessage::V1(NetMessageV1::Update(
                            UpdateMsg::BroadcastTo {
                                payload: DeltaOrFullState::Delta(delta_bytes),
                                ..
                            }
                            | UpdateMsg::BroadcastToV2 {
                                payload: DeltaOrFullState::Delta(delta_bytes),
                                ..
                            },
                        )) => {
                            assert_eq!(
                                delta_bytes.as_slice(),
                                &[0xD1, 0xD2],
                                "16 KiB WantState(DELTA_PEER) must downgrade to inline delta"
                            );
                        }
                        other => panic!("expected inline Delta BroadcastTo(V2), got {other:?}"),
                    },
                    other => panic!("expected inline delta Message, got {other:?}"),
                }
            };
            tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(leg, responder)
            })
            .await
            .expect("16 KiB WantState(summary) inline delta downgrade completed");
            assert!(bridge_rx.try_recv().is_err());
        }

        // 2c. The same, but the handler refuses the delta query -> nothing is
        //     sent, and the peer's own summary is kept, so it stays behind.
        op_manager.interest_manager.clear_peer_summary(
            &key,
            &node.peer_key,
            SummaryMissingReason::ClearedByNoneReport,
        );
        {
            let leg = super::broadcast_to_single_peer(
                &bridge,
                op_manager,
                key,
                medium_state.clone(),
                node.target.clone(),
                Some(make_small_sched()),
                fanout.clone(),
            );
            let responder = async {
                let ev = bridge_rx.recv().await.expect("OfferState");
                let P2pBridgeEvent::Message(_, msg) = ev else {
                    panic!("expected Message(OfferState), got {ev:?}");
                };
                let NetMessage::V1(NetMessageV1::Update(UpdateMsg::OfferState { id, .. })) = *msg
                else {
                    panic!("expected OfferState, got {msg:?}");
                };
                assert!(op_manager.stream_offers.resolve_ref(
                    id,
                    peer_addr,
                    key,
                    &OfferDecision::WantState {
                        receiver_summary: Some(BUSY_DELTA_PEER.to_vec()),
                    },
                ));
            };
            tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(leg, responder)
            })
            .await
            .expect("a busy handler ends the leg");
            assert!(bridge_rx.try_recv().is_err(), "no full state was sent");
            assert_eq!(
                op_manager
                    .payload_mix
                    .propagation_event_for_test(super::PropagationEvent::SkipHandlerBusy),
                1
            );
            assert_eq!(
                op_manager
                    .interest_manager
                    .get_peer_summary(&key, &node.peer_key)
                    .as_ref()
                    .map(|s| s.as_ref()),
                Some(BUSY_DELTA_PEER)
            );
            assert_eq!(small_pool.available_permits(), 2);
        }

        // 3. Pre-0.2.168 and unknown-version (None) peers skip OfferState for
        //    16 KiB full state and send inline directly (fail-closed).
        for version in [Some((0, 2, 167)), None] {
            op_manager.interest_manager.clear_peer_summary(
                &key,
                &node.peer_key,
                SummaryMissingReason::ClearedByNoneReport,
            );
            op_manager
                .ring
                .connection_manager
                .record_remote_version(peer_addr, version);
            let leg = super::broadcast_to_single_peer(
                &bridge,
                op_manager,
                key,
                medium_state.clone(),
                node.target.clone(),
                Some(make_small_sched()),
                fanout.clone(),
            );
            let responder = async {
                let ev = bridge_rx.recv().await.expect("direct inline BroadcastTo");
                match ev {
                    P2pBridgeEvent::Message(_, msg) => match *msg {
                        NetMessage::V1(NetMessageV1::Update(
                            UpdateMsg::BroadcastTo {
                                payload: DeltaOrFullState::FullState(bytes),
                                ..
                            }
                            | UpdateMsg::BroadcastToV2 {
                                payload: DeltaOrFullState::FullState(bytes),
                                ..
                            },
                        )) => {
                            assert_eq!(bytes.len(), 16_384);
                        }
                        other => panic!("version {version:?} must skip OfferState, got {other:?}"),
                    },
                    other => panic!("expected inline Message, got {other:?}"),
                }
            };
            tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(leg, responder)
            })
            .await
            .expect("fail-closed direct inline send completed");
        }
        node.handler.abort();

        // 4. < 8 KiB full state (4 KiB) to 0.2.168 peer skips OfferState and sends inline.
        let small_state = WrappedState::new(vec![0x77u8; 4_096]);
        let small_node = one_peer_node("bq-ihave-small", small_state.clone(), true).await;
        let sm_peer_addr = small_node
            .target
            .socket_addr()
            .expect("peer has socket_addr");
        let sm_fanout: super::FanoutTargets = Arc::new(vec![small_node.target.pub_key().clone()]);
        small_node
            .op_manager
            .ring
            .connection_manager
            .record_remote_version(sm_peer_addr, Some(HASH_BEFORE_STREAM_MIN_VERSION));
        let (sm_tx, mut sm_rx) = tokio::sync::mpsc::channel::<P2pBridgeEvent>(16);
        let sm_bridge = P2pBridge::new_for_test(sm_tx, small_node.op_manager.clone());
        {
            let leg = super::broadcast_to_single_peer(
                &sm_bridge,
                &small_node.op_manager,
                small_node.key,
                small_state.clone(),
                small_node.target.clone(),
                None,
                sm_fanout,
            );
            let responder = async {
                let ev = sm_rx.recv().await.expect("direct inline BroadcastTo");
                match ev {
                    P2pBridgeEvent::Message(_, msg) => match *msg {
                        NetMessage::V1(NetMessageV1::Update(
                            UpdateMsg::BroadcastTo {
                                payload: DeltaOrFullState::FullState(bytes),
                                ..
                            }
                            | UpdateMsg::BroadcastToV2 {
                                payload: DeltaOrFullState::FullState(bytes),
                                ..
                            },
                        )) => {
                            assert_eq!(bytes.len(), 4_096);
                        }
                        other => panic!("< 8 KiB full state must skip OfferState, got {other:?}"),
                    },
                    other => panic!("expected inline Message, got {other:?}"),
                }
            };
            tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(leg, responder)
            })
            .await
            .expect("< 8 KiB direct inline send completed");
        }
        small_node.handler.abort();
    }

    /// #5057 production wiring test: drive `broadcast_to_single_peer` directly
    /// with real `BroadcastBudget` claims and verify:
    /// 1. Inline send debits full wire size (payload + sender_summary_bytes + framing).
    /// 2. Streaming send debits `stream_bytes` on transport handoff BEFORE completion resolves.
    /// 3. Send failure drops the claim undebited and releases `in_flight`.
    #[cfg(not(feature = "simulation_tests"))]
    #[tokio::test(flavor = "current_thread")]
    async fn broadcast_to_single_peer_budget_claim_wiring() {
        use std::sync::Arc;

        use freenet_stdlib::prelude::WrappedState;
        use tokio::sync::{Notify, Semaphore};

        use super::super::broadcast_budget::{BroadcastBudget, BudgetDecision};
        use crate::node::network_bridge::p2p_protoc::{P2pBridge, P2pBridgeEvent};

        let make_scheduling =
            |lane: super::QueuedPayloadClass,
             claim: super::super::broadcast_budget::BudgetClaim| {
                let small_pool = Arc::new(Semaphore::new(4));
                let large_pool = Arc::new(Semaphore::new(2));
                let permit = match lane {
                    super::QueuedPayloadClass::Small => {
                        small_pool.clone().try_acquire_owned().unwrap()
                    }
                    super::QueuedPayloadClass::Large => {
                        large_pool.clone().try_acquire_owned().unwrap()
                    }
                };
                super::QueueScheduling {
                    queued_class: lane,
                    permit: super::SendLanePermit::new(
                        lane,
                        permit,
                        small_pool,
                        large_pool,
                        Arc::new(Semaphore::new(super::MAX_PARKED_LANE_UPGRADES)),
                    ),
                    budget_claim: claim,
                }
            };

        // 1. Inline path: debits full serialized wire size (> payload_size because
        //    it includes sender_summary_bytes + framing).
        let inline_state = WrappedState::new(vec![0x33u8; 2_048]);
        let inline_node = one_peer_node("bq-5057-inline", inline_state.clone(), true).await;
        let clock1 = crate::util::time_source::SharedMockTimeSource::new();
        let budget1 = Arc::new(BroadcastBudget::with_limits(
            Arc::new(clock1),
            4096.0,
            100_000.0,
        ));
        let (ns, nl) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let claim1 = match budget1.try_acquire(inline_node.key.id(), 2_048, &ns, &nl) {
            BudgetDecision::Ready(c) => c,
            BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                panic!("inline claim must be ready")
            }
        };
        let (tx1, mut rx1) = tokio::sync::mpsc::channel::<P2pBridgeEvent>(16);
        let bridge1 = P2pBridge::new_for_test(tx1, inline_node.op_manager.clone());
        let fanout1: super::FanoutTargets = Arc::new(vec![inline_node.target.pub_key().clone()]);
        let leg1 = super::broadcast_to_single_peer(
            &bridge1,
            &inline_node.op_manager,
            inline_node.key,
            inline_state.clone(),
            inline_node.target.clone(),
            Some(make_scheduling(super::QueuedPayloadClass::Small, claim1)),
            fanout1,
        );
        let wire_len_rx = async {
            match rx1.recv().await.expect("inline message") {
                P2pBridgeEvent::Message(_, msg) => {
                    bincode::serialized_size(&*msg).unwrap() as usize
                }
                other @ P2pBridgeEvent::NodeAction(_)
                | other @ P2pBridgeEvent::StreamSend { .. }
                | other @ P2pBridgeEvent::PipeStream { .. } => {
                    panic!("expected inline Message, got {other:?}")
                }
            }
        };
        let ((), expected_wire_bytes) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(leg1, wire_len_rx)
        })
        .await
        .expect("inline leg completed");
        assert!(
            expected_wire_bytes > 2_048,
            "inline wire message must include summary + framing beyond raw 2048 B payload"
        );
        let rem1 = budget1.tokens_for_test(inline_node.key.id()).unwrap();
        assert_eq!(
            rem1,
            100_000.0 - expected_wire_bytes as f64,
            "inline send must debit exact serialized wire size including summary"
        );
        inline_node.handler.abort();

        // 2. Streaming path: debits `stream_bytes` on transport handoff BEFORE
        //    stream completion resolves.
        let large_size = super::LARGE_STATE_LANE_THRESHOLD;
        let stream_state = WrappedState::new(vec![0x44u8; large_size]);
        let stream_node = one_peer_node("bq-5057-stream", stream_state.clone(), true).await;
        let clock2 = crate::util::time_source::SharedMockTimeSource::new();
        let budget2 = Arc::new(BroadcastBudget::with_limits(
            Arc::new(clock2),
            4096.0,
            1_000_000.0,
        ));
        let claim2 = match budget2.try_acquire(stream_node.key.id(), large_size, &ns, &nl) {
            BudgetDecision::Ready(c) => c,
            BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                panic!("stream claim must be ready")
            }
        };
        let (tx2, mut rx2) = tokio::sync::mpsc::channel::<P2pBridgeEvent>(16);
        let bridge2 = P2pBridge::new_for_test(tx2, stream_node.op_manager.clone());
        let fanout2: super::FanoutTargets = Arc::new(vec![stream_node.target.pub_key().clone()]);
        let leg2 = super::broadcast_to_single_peer(
            &bridge2,
            &stream_node.op_manager,
            stream_node.key,
            stream_state.clone(),
            stream_node.target.clone(),
            Some(make_scheduling(super::QueuedPayloadClass::Large, claim2)),
            fanout2,
        );
        let budget2_check = Arc::clone(&budget2);
        let stream_key_id = *stream_node.key.id();
        let responder2 = async {
            let mut stream_payload_len = 0usize;
            while let Some(ev) = rx2.recv().await {
                if let P2pBridgeEvent::StreamSend {
                    data,
                    completion_tx,
                    ..
                } = ev
                {
                    stream_payload_len = data.len();
                    // Yield so `broadcast_to_single_peer` reaches `commit_wire_bytes`
                    // while paused on `completion_rx`!
                    tokio::task::yield_now().await;
                    let tokens_before_delivery =
                        budget2_check.tokens_for_test(&stream_key_id).unwrap();
                    assert_eq!(
                        tokens_before_delivery,
                        1_000_000.0 - stream_payload_len as f64,
                        "streaming send must commit wire bytes at handoff before delivery resolves"
                    );
                    if let Some(done) = completion_tx {
                        let _ignored = done.send(StreamSendOutcome::Delivered);
                    }
                    break;
                }
            }
            assert!(stream_payload_len >= large_size);
        };
        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(leg2, responder2)
        })
        .await
        .expect("streaming leg completed");
        stream_node.handler.abort();

        // 3. Send error path (dropped bridge receiver): claim drops undebited
        //    (0 bytes charged) and releases `in_flight`.
        let err_state = WrappedState::new(vec![0x55u8; 1_024]);
        let err_node = one_peer_node("bq-5057-err", err_state.clone(), true).await;
        let clock3 = crate::util::time_source::SharedMockTimeSource::new();
        let budget3 = Arc::new(BroadcastBudget::with_limits(
            Arc::new(clock3),
            4096.0,
            10_000.0,
        ));
        let claim3 = match budget3.try_acquire(err_node.key.id(), 1_024, &ns, &nl) {
            BudgetDecision::Ready(c) => c,
            BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                panic!("error-path claim must be ready")
            }
        };
        let (tx3, rx3) = tokio::sync::mpsc::channel::<P2pBridgeEvent>(1);
        drop(rx3); // Force bridge.send to fail!
        let bridge3 = P2pBridge::new_for_test(tx3, err_node.op_manager.clone());
        let fanout3: super::FanoutTargets = Arc::new(vec![err_node.target.pub_key().clone()]);
        super::broadcast_to_single_peer(
            &bridge3,
            &err_node.op_manager,
            err_node.key,
            err_state,
            err_node.target.clone(),
            Some(make_scheduling(super::QueuedPayloadClass::Small, claim3)),
            fanout3,
        )
        .await;
        assert_eq!(
            budget3.tokens_for_test(err_node.key.id()),
            Some(10_000.0),
            "failed send must drop BudgetClaim undebited (0 bytes charged)"
        );
        // Verify in_flight was released (even a large-estimated next leg is Ready, not Serialized).
        assert!(matches!(
            budget3.try_acquire(err_node.key.id(), 20_000, &ns, &nl),
            BudgetDecision::Ready(_)
        ));
        err_node.handler.abort();
    }

    /// Version-gated streamed large broadcast deltas (`BroadcastToDeltaStreaming`):
    /// 1. Post-floor (`STREAM_DELTA_MIN_VERSION`) peer with a 128 KiB delta on
    ///    a 4 MiB state streams the 128 KiB delta via `BroadcastToDeltaStreaming`
    ///    with a non-empty `covered` target list, counts `PayloadArm::Delta` +
    ///    `SentDelta` + `WireStream`, caches the sender summary on delivery,
    ///    and records `delta_incompat`.
    /// 2. Pre-floor (`0.2.170`) peer with the same 128 KiB delta falls back to
    ///    `BroadcastToStreamingV2` carrying the full 4 MiB state
    ///    (`PayloadArm::FullLargeDeltaStreamed` + `SentFull`).
    /// 3. Post-floor peer whose delta is `>= state.len()` falls back to
    ///    `BroadcastToStreamingV2` (`PayloadArm::FullNotEfficient`).
    /// 4. Post-floor peer whose delta on a 4 MiB state is `>= state.len() / 2`
    ///    (2 MiB < 4 MiB) falls back to `BroadcastToStreamingV2`
    ///    (`PayloadArm::FullLargeDeltaStreamed`) to preserve `lane_bound()`.
    /// 5. Smaller state (`512 KiB < 4 MiB`) with 128 KiB delta:
    ///    (a) post-floor with real `QueueScheduling` upgrades Small -> Large
    ///        permit, streams `BroadcastToDeltaStreaming`, and debits
    ///        `BroadcastBudget` by `stream_bytes`;
    ///    (b) pre-floor (`0.2.170`) stays inline `BroadcastToV2`;
    ///    (c) post-floor with `delta >= state` falls back to
    ///        `BroadcastToStreamingV2` (`PayloadArm::FullNotEfficient`).
    /// 6. Dropped streamed delta (`StreamSendOutcome::Dropped`) does NOT cache
    ///    the sender summary or credit `PayloadArm::Delta`, while keeping
    ///    dispatch-time `delta_incompat` attribution.
    /// 7. Mid-leg version downgrade while waiting on a lane permit fails closed
    ///    with zero wire messages and zero budget debit.
    #[tokio::test(flavor = "current_thread")]
    async fn broadcast_to_single_peer_streams_large_delta_to_capable_peer_and_falls_back_pre_floor()
    {
        use std::sync::Arc;
        use std::sync::atomic::Ordering;

        use freenet_stdlib::prelude::WrappedState;
        use tokio::sync::{Notify, Semaphore};

        use crate::message::{DeltaOrFullState, NetMessage, NetMessageV1};
        use crate::node::STREAM_DELTA_MIN_VERSION;
        use crate::node::network_bridge::broadcast_budget::BudgetDecision;
        use crate::node::network_bridge::broadcast_payload_mix::PayloadArm;
        use crate::node::network_bridge::p2p_protoc::{P2pBridge, P2pBridgeEvent};
        use crate::operations::update::propagation_stats::PropagationEvent as Ev;
        use crate::operations::update::stream_offer::OfferDecision;
        use crate::operations::update::{BroadcastStreamingPayload, UpdateMsg};
        use crate::ring::interest::SummaryPopulationSource;

        let stored = WrappedState::new(vec![0x5Au8; super::LARGE_STATE_LANE_THRESHOLD]);

        // 1. Post-floor peer: 128 KiB delta on 4 MiB state -> BroadcastToDeltaStreaming
        //    with non-empty `covered`, summary cached on delivery, and delta_incompat.
        {
            let node = one_peer_node("bq-stream-delta-post", stored.clone(), true).await;
            let op_manager = &node.op_manager;
            let peer_addr = node.target.socket_addr().expect("peer addr");
            let other_peer_pub = crate::transport::TransportPublicKey::from_bytes([8u8; 32]);
            op_manager
                .ring
                .connection_manager
                .record_remote_version(peer_addr, Some(STREAM_DELTA_MIN_VERSION));
            op_manager.interest_manager.upsert_peer_summary_from(
                &node.key,
                &node.peer_key,
                StateSummary::from(LARGE_STREAMABLE_DELTA_PEER.to_vec()),
                SummaryPopulationSource::Delivery,
            );

            let (tx, mut rx) = tokio::sync::mpsc::channel::<P2pBridgeEvent>(16);
            let bridge = P2pBridge::new_for_test(tx, op_manager.clone());
            let leg = super::broadcast_to_single_peer(
                &bridge,
                op_manager,
                node.key,
                stored.clone(),
                node.target.clone(),
                None,
                Arc::new(vec![node.target.pub_key().clone(), other_peer_pub.clone()]),
            );
            let responder = async {
                let mut saw_delta_header = false;
                let mut stream_bytes = Vec::new();
                while let Some(ev) = rx.recv().await {
                    match ev {
                        P2pBridgeEvent::Message(_, msg) => match *msg {
                            NetMessage::V1(NetMessageV1::Update(
                                UpdateMsg::BroadcastToDeltaStreaming {
                                    id, key, covered, ..
                                },
                            )) => {
                                assert_eq!(key, node.key);
                                assert!(
                                    !covered.is_empty(),
                                    "multi-peer fanout must attach non-empty covered list"
                                );
                                let resolved = covered.resolve(&id, [&other_peer_pub].into_iter());
                                assert!(
                                    resolved.contains(&PeerKey::from(other_peer_pub.clone())),
                                    "covered list must resolve sibling fanout peer"
                                );
                                saw_delta_header = true;
                            }
                            other => {
                                panic!("expected BroadcastToDeltaStreaming header, got {other:?}")
                            }
                        },
                        P2pBridgeEvent::StreamSend {
                            data,
                            completion_tx,
                            ..
                        } => {
                            stream_bytes = data.to_vec();
                            if let Some(done) = completion_tx {
                                let _ignored = done.send(StreamSendOutcome::Delivered);
                            }
                            break;
                        }
                        other @ P2pBridgeEvent::NodeAction(_)
                        | other @ P2pBridgeEvent::PipeStream { .. } => {
                            panic!("unexpected bridge event: {other:?}")
                        }
                    }
                }
                assert!(saw_delta_header, "must emit BroadcastToDeltaStreaming");
                let decoded: BroadcastStreamingPayload =
                    bincode::deserialize(&stream_bytes).expect("decode streamed delta payload");
                assert_eq!(decoded.state_bytes.len(), 128 * 1024);
                assert!(decoded.state_bytes.iter().all(|&b| b == 0xD2));
                assert_eq!(
                    decoded.sender_summary_bytes,
                    summary_of(stored.as_ref()).as_ref()
                );
            };
            tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(leg, responder)
            })
            .await
            .expect("post-floor streamed delta completed");

            assert_eq!(
                op_manager.payload_mix.arm_for_test(PayloadArm::Delta),
                (1, (128 * 1024) as u64)
            );
            assert_eq!(
                op_manager
                    .payload_mix
                    .arm_for_test(PayloadArm::FullLargeDeltaStreamed),
                (0, 0)
            );
            assert_eq!(
                op_manager
                    .interest_manager
                    .get_peer_summary(&node.key, &node.peer_key),
                Some(summary_of(stored.as_ref())),
                "delivered streamed delta must cache sender summary for the peer"
            );
            let evs = op_manager
                .update_propagation_stats
                .events_for_test(node.key.id());
            assert_eq!(evs.get(Ev::SentDelta), 1);
            assert_eq!(evs.get(Ev::SentFull), 0);
            assert_eq!(evs.get(Ev::WireStream), 1);
            assert!(
                op_manager
                    .ring
                    .delta_incompat
                    .note_resync_request(*node.key.id(), peer_addr),
                "delivered streamed delta must record delta_incompat attribution"
            );
            node.handler.abort();
        }

        // 2. Pre-floor (0.2.170) peer: same 128 KiB delta falls back to BroadcastToStreamingV2.
        {
            let node = one_peer_node("bq-stream-delta-pre", stored.clone(), true).await;
            let op_manager = &node.op_manager;
            let peer_addr = node.target.socket_addr().expect("peer addr");
            op_manager
                .ring
                .connection_manager
                .record_remote_version(peer_addr, Some((0, 2, 170)));
            op_manager.interest_manager.upsert_peer_summary_from(
                &node.key,
                &node.peer_key,
                StateSummary::from(LARGE_STREAMABLE_DELTA_PEER.to_vec()),
                SummaryPopulationSource::Delivery,
            );

            let (tx, mut rx) = tokio::sync::mpsc::channel::<P2pBridgeEvent>(16);
            let bridge = P2pBridge::new_for_test(tx, op_manager.clone());
            let leg = super::broadcast_to_single_peer(
                &bridge,
                op_manager,
                node.key,
                stored.clone(),
                node.target.clone(),
                None,
                Arc::new(vec![node.target.pub_key().clone()]),
            );
            let responder = async {
                let mut saw_full_stream_header = false;
                while let Some(ev) = rx.recv().await {
                    match ev {
                        P2pBridgeEvent::Message(_, msg) => match *msg {
                            NetMessage::V1(NetMessageV1::Update(UpdateMsg::OfferState {
                                id,
                                key,
                                ..
                            })) => {
                                op_manager.stream_offers.resolve_ref(
                                    id,
                                    peer_addr,
                                    key,
                                    &OfferDecision::WantState {
                                        receiver_summary: None,
                                    },
                                );
                            }
                            NetMessage::V1(NetMessageV1::Update(
                                UpdateMsg::BroadcastToStreamingV2 { .. },
                            )) => {
                                saw_full_stream_header = true;
                            }
                            other => {
                                panic!(
                                    "pre-floor peer must not receive BroadcastToDeltaStreaming, got {other:?}"
                                )
                            }
                        },
                        P2pBridgeEvent::StreamSend {
                            data,
                            completion_tx,
                            ..
                        } => {
                            let decoded: BroadcastStreamingPayload =
                                bincode::deserialize(&data).expect("decode full state payload");
                            assert_eq!(decoded.state_bytes.len(), stored.size());
                            if let Some(done) = completion_tx {
                                let _ignored = done.send(StreamSendOutcome::Delivered);
                            }
                            break;
                        }
                        other @ P2pBridgeEvent::NodeAction(_)
                        | other @ P2pBridgeEvent::PipeStream { .. } => {
                            panic!("unexpected bridge event: {other:?}")
                        }
                    }
                }
                assert!(saw_full_stream_header);
            };
            tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(leg, responder)
            })
            .await
            .expect("pre-floor fallback completed");

            assert_eq!(
                op_manager
                    .payload_mix
                    .arm_for_test(PayloadArm::FullLargeDeltaStreamed),
                (1, stored.size() as u64)
            );
            node.handler.abort();
        }

        // 3. Post-floor peer with oversized delta (delta.len() == state.len()):
        //    must fall back to FullNotEfficient (never stream a delta >= full state).
        {
            let node = one_peer_node("bq-stream-delta-oversized", stored.clone(), true).await;
            let op_manager = &node.op_manager;
            let peer_addr = node.target.socket_addr().expect("peer addr");
            op_manager
                .ring
                .connection_manager
                .record_remote_version(peer_addr, Some(STREAM_DELTA_MIN_VERSION));
            op_manager.interest_manager.upsert_peer_summary_from(
                &node.key,
                &node.peer_key,
                StateSummary::from(STATE_SIZED_DELTA_PEER.to_vec()),
                SummaryPopulationSource::Delivery,
            );

            let (tx, mut rx) = tokio::sync::mpsc::channel::<P2pBridgeEvent>(16);
            let bridge = P2pBridge::new_for_test(tx, op_manager.clone());
            let leg = super::broadcast_to_single_peer(
                &bridge,
                op_manager,
                node.key,
                stored.clone(),
                node.target.clone(),
                None,
                Arc::new(vec![node.target.pub_key().clone()]),
            );
            let responder = async {
                let mut saw_full_stream_header = false;
                while let Some(ev) = rx.recv().await {
                    match ev {
                        P2pBridgeEvent::Message(_, msg) => match *msg {
                            NetMessage::V1(NetMessageV1::Update(UpdateMsg::OfferState {
                                id,
                                key,
                                ..
                            })) => {
                                op_manager.stream_offers.resolve_ref(
                                    id,
                                    peer_addr,
                                    key,
                                    &OfferDecision::WantState {
                                        receiver_summary: None,
                                    },
                                );
                            }
                            NetMessage::V1(NetMessageV1::Update(
                                UpdateMsg::BroadcastToStreamingV2 { .. },
                            )) => {
                                saw_full_stream_header = true;
                            }
                            other => {
                                panic!(
                                    "oversized delta must fall back to full stream, got {other:?}"
                                )
                            }
                        },
                        P2pBridgeEvent::StreamSend { completion_tx, .. } => {
                            if let Some(done) = completion_tx {
                                let _ignored = done.send(StreamSendOutcome::Delivered);
                            }
                            break;
                        }
                        other @ P2pBridgeEvent::NodeAction(_)
                        | other @ P2pBridgeEvent::PipeStream { .. } => {
                            panic!("unexpected bridge event: {other:?}")
                        }
                    }
                }
                assert!(saw_full_stream_header);
            };
            tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(leg, responder)
            })
            .await
            .expect("oversized delta fallback completed");

            assert_eq!(
                op_manager
                    .payload_mix
                    .arm_for_test(PayloadArm::FullNotEfficient),
                (1, stored.size() as u64)
            );
            assert_eq!(
                op_manager
                    .payload_mix
                    .arm_for_test(PayloadArm::FullLargeDeltaStreamed),
                (0, 0)
            );
            node.handler.abort();
        }

        // 4. Post-floor peer with delta >= state/2 (< state) on 4 MiB state:
        //    must fall back to FullLargeDeltaStreamed so 2*delta stays inside lane_bound().
        {
            let node = one_peer_node("bq-stream-delta-over-half", stored.clone(), true).await;
            let op_manager = &node.op_manager;
            let peer_addr = node.target.socket_addr().expect("peer addr");
            op_manager
                .ring
                .connection_manager
                .record_remote_version(peer_addr, Some(STREAM_DELTA_MIN_VERSION));
            op_manager.interest_manager.upsert_peer_summary_from(
                &node.key,
                &node.peer_key,
                StateSummary::from(OVER_HALF_STATE_DELTA_PEER.to_vec()),
                SummaryPopulationSource::Delivery,
            );

            let (tx, mut rx) = tokio::sync::mpsc::channel::<P2pBridgeEvent>(16);
            let bridge = P2pBridge::new_for_test(tx, op_manager.clone());
            let leg = super::broadcast_to_single_peer(
                &bridge,
                op_manager,
                node.key,
                stored.clone(),
                node.target.clone(),
                None,
                Arc::new(vec![node.target.pub_key().clone()]),
            );
            let responder = async {
                let mut saw_full_stream_header = false;
                while let Some(ev) = rx.recv().await {
                    match ev {
                        P2pBridgeEvent::Message(_, msg) => match *msg {
                            NetMessage::V1(NetMessageV1::Update(UpdateMsg::OfferState {
                                id,
                                key,
                                ..
                            })) => {
                                op_manager.stream_offers.resolve_ref(
                                    id,
                                    peer_addr,
                                    key,
                                    &OfferDecision::WantState {
                                        receiver_summary: None,
                                    },
                                );
                            }
                            NetMessage::V1(NetMessageV1::Update(
                                UpdateMsg::BroadcastToStreamingV2 { .. },
                            )) => {
                                saw_full_stream_header = true;
                            }
                            other => {
                                panic!(
                                    ">= state/2 delta must fall back to full stream, got {other:?}"
                                )
                            }
                        },
                        P2pBridgeEvent::StreamSend {
                            data,
                            completion_tx,
                            ..
                        } => {
                            let decoded: BroadcastStreamingPayload =
                                bincode::deserialize(&data).expect("decode full state payload");
                            assert_eq!(decoded.state_bytes.len(), stored.size());
                            if let Some(done) = completion_tx {
                                let _ignored = done.send(StreamSendOutcome::Delivered);
                            }
                            break;
                        }
                        other @ P2pBridgeEvent::NodeAction(_)
                        | other @ P2pBridgeEvent::PipeStream { .. } => {
                            panic!("unexpected bridge event: {other:?}")
                        }
                    }
                }
                assert!(saw_full_stream_header);
            };
            tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(leg, responder)
            })
            .await
            .expect("over-half delta fallback completed");

            assert_eq!(
                op_manager
                    .payload_mix
                    .arm_for_test(PayloadArm::FullLargeDeltaStreamed),
                (1, stored.size() as u64)
            );
            assert_eq!(
                op_manager
                    .payload_mix
                    .arm_for_test(PayloadArm::FullNotEfficient),
                (0, 0)
            );
            assert_eq!(
                op_manager.payload_mix.arm_for_test(PayloadArm::Delta),
                (0, 0)
            );
            node.handler.abort();
        }

        // 5. Smaller state (512 KiB < 4 MiB) + 128 KiB delta:
        //    (a) post-floor with real QueueScheduling upgrades Small -> Large
        //        permit, streams BroadcastToDeltaStreaming, and debits BroadcastBudget.
        let medium_state = WrappedState::new(vec![0x5Bu8; 512 * 1024]);
        {
            let node = one_peer_node("bq-stream-delta-med-post", medium_state.clone(), true).await;
            let op_manager = &node.op_manager;
            let peer_addr = node.target.socket_addr().expect("peer addr");
            op_manager
                .ring
                .connection_manager
                .record_remote_version(peer_addr, Some(STREAM_DELTA_MIN_VERSION));
            op_manager.interest_manager.upsert_peer_summary_from(
                &node.key,
                &node.peer_key,
                StateSummary::from(LARGE_STREAMABLE_DELTA_PEER.to_vec()),
                SummaryPopulationSource::Delivery,
            );

            let large_pool = Arc::new(Semaphore::new(1));
            let lane_full = large_pool.clone().acquire_owned().await.expect("open");
            let small_pool = Arc::new(Semaphore::new(1));
            let notify_small = Arc::new(Notify::new());
            let notify_large = Arc::new(Notify::new());
            let mock_clock = crate::util::time_source::SharedMockTimeSource::new();
            let mock_budget = Arc::new(
                crate::node::network_bridge::broadcast_budget::BroadcastBudget::new(Arc::new(
                    mock_clock,
                )),
            );
            let budget_claim =
                match mock_budget.try_acquire(node.key.id(), 1024, &notify_small, &notify_large) {
                    BudgetDecision::Ready(claim) => claim,
                    BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                        panic!("fresh contract budget must admit first leg")
                    }
                };
            let tokens_before = mock_budget
                .tokens_for_test(node.key.id())
                .expect("bucket allocated");
            let scheduling = super::QueueScheduling {
                queued_class: super::QueuedPayloadClass::Small,
                permit: super::SendLanePermit::new(
                    super::QueuedPayloadClass::Small,
                    small_pool.clone().acquire_owned().await.expect("open"),
                    small_pool.clone(),
                    large_pool.clone(),
                    Arc::new(Semaphore::new(super::MAX_PARKED_LANE_UPGRADES)),
                ),
                budget_claim,
            };

            let (tx, mut rx) = tokio::sync::mpsc::channel::<P2pBridgeEvent>(16);
            let bridge = P2pBridge::new_for_test(tx, op_manager.clone());
            let leg = super::broadcast_to_single_peer(
                &bridge,
                op_manager,
                node.key,
                medium_state.clone(),
                node.target.clone(),
                Some(scheduling),
                Arc::new(vec![node.target.pub_key().clone()]),
            );
            tokio::pin!(leg);
            // Leg computes the 128 KiB delta under Small permit, then must park
            // in `ensure_capacity_for(128 KiB)` until `large_pool` is released.
            let wait_until_parked_5a = async {
                let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
                while node.queries.load(Ordering::Relaxed) < 2 {
                    assert!(
                        tokio::time::Instant::now() < deadline,
                        "leg did not reach summary + delta queries before parking"
                    );
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                tokio::task::yield_now().await;
                tokio::time::sleep(Duration::from_millis(20)).await;
            };
            tokio::select! {
                () = &mut leg => panic!("leg must park while large_pool is held"),
                _ = rx.recv() => panic!("leg must not emit wire bytes before acquiring large_pool"),
                () = wait_until_parked_5a => {}
            }
            assert!(
                node.queries.load(Ordering::Relaxed) >= 2,
                "leg should have run summary + delta queries before parking on large_pool"
            );

            drop(lane_full);
            let mut stream_len = 0usize;
            let responder = async {
                let mut saw_delta_header = false;
                while let Some(ev) = rx.recv().await {
                    match ev {
                        P2pBridgeEvent::Message(_, msg) => match *msg {
                            NetMessage::V1(NetMessageV1::Update(
                                UpdateMsg::BroadcastToDeltaStreaming { .. },
                            )) => {
                                saw_delta_header = true;
                            }
                            other => {
                                panic!("expected BroadcastToDeltaStreaming, got {other:?}")
                            }
                        },
                        P2pBridgeEvent::StreamSend {
                            data,
                            completion_tx,
                            ..
                        } => {
                            stream_len = data.len();
                            let decoded: BroadcastStreamingPayload =
                                bincode::deserialize(&data).expect("decode streamed delta");
                            assert_eq!(decoded.state_bytes.len(), 128 * 1024);
                            if let Some(done) = completion_tx {
                                let _ignored = done.send(StreamSendOutcome::Delivered);
                            }
                            break;
                        }
                        other @ P2pBridgeEvent::NodeAction(_)
                        | other @ P2pBridgeEvent::PipeStream { .. } => {
                            panic!("unexpected bridge event: {other:?}")
                        }
                    }
                }
                assert!(saw_delta_header);
            };
            tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(leg, responder)
            })
            .await
            .expect("medium-state post-floor streamed delta completed");

            assert!(stream_len > 128 * 1024);
            let tokens_after = mock_budget
                .tokens_for_test(node.key.id())
                .expect("bucket exists");
            let debited = tokens_before - tokens_after;
            assert_eq!(
                debited, stream_len as f64,
                "BroadcastBudget must debit streamed delta wire bytes: before={tokens_before}, after={tokens_after}, stream_len={stream_len}"
            );
            assert_eq!(
                op_manager.payload_mix.arm_for_test(PayloadArm::Delta),
                (1, (128 * 1024) as u64)
            );
            node.handler.abort();
        }

        //    (b) Pre-floor (0.2.170) on 512 KiB state + 128 KiB delta stays inline BroadcastToV2.
        {
            let node = one_peer_node("bq-stream-delta-med-pre", medium_state.clone(), true).await;
            let op_manager = &node.op_manager;
            let peer_addr = node.target.socket_addr().expect("peer addr");
            op_manager
                .ring
                .connection_manager
                .record_remote_version(peer_addr, Some((0, 2, 170)));
            op_manager.interest_manager.upsert_peer_summary_from(
                &node.key,
                &node.peer_key,
                StateSummary::from(LARGE_STREAMABLE_DELTA_PEER.to_vec()),
                SummaryPopulationSource::Delivery,
            );

            let (tx, mut rx) = tokio::sync::mpsc::channel::<P2pBridgeEvent>(16);
            let bridge = P2pBridge::new_for_test(tx, op_manager.clone());
            super::broadcast_to_single_peer(
                &bridge,
                op_manager,
                node.key,
                medium_state.clone(),
                node.target.clone(),
                None,
                Arc::new(vec![node.target.pub_key().clone()]),
            )
            .await;

            match rx.try_recv().expect("inline delta message sent") {
                P2pBridgeEvent::Message(_, msg) => match *msg {
                    NetMessage::V1(NetMessageV1::Update(UpdateMsg::BroadcastToV2 {
                        payload: DeltaOrFullState::Delta(bytes),
                        ..
                    })) => {
                        assert_eq!(bytes.len(), 128 * 1024);
                    }
                    other => panic!(
                        "pre-floor <4 MiB state must send inline BroadcastToV2 delta, got {other:?}"
                    ),
                },
                other @ P2pBridgeEvent::NodeAction(_)
                | other @ P2pBridgeEvent::StreamSend { .. }
                | other @ P2pBridgeEvent::PipeStream { .. } => {
                    panic!("expected inline BroadcastToV2, got {other:?}")
                }
            }
            assert!(
                rx.try_recv().is_err(),
                "inline delta must not open a follow-up stream"
            );
            node.handler.abort();
        }

        //    (c) Post-floor on 512 KiB state + 512 KiB delta (delta >= state) falls back
        //        to BroadcastToStreamingV2 (`PayloadArm::FullNotEfficient`).
        {
            let node = one_peer_node("bq-stream-delta-med-ineff", medium_state.clone(), true).await;
            let op_manager = &node.op_manager;
            let peer_addr = node.target.socket_addr().expect("peer addr");
            op_manager
                .ring
                .connection_manager
                .record_remote_version(peer_addr, Some(STREAM_DELTA_MIN_VERSION));
            op_manager.interest_manager.upsert_peer_summary_from(
                &node.key,
                &node.peer_key,
                StateSummary::from(STATE_SIZED_DELTA_PEER.to_vec()),
                SummaryPopulationSource::Delivery,
            );

            let (tx, mut rx) = tokio::sync::mpsc::channel::<P2pBridgeEvent>(16);
            let bridge = P2pBridge::new_for_test(tx, op_manager.clone());
            let leg = super::broadcast_to_single_peer(
                &bridge,
                op_manager,
                node.key,
                medium_state.clone(),
                node.target.clone(),
                None,
                Arc::new(vec![node.target.pub_key().clone()]),
            );
            let responder = async {
                let mut saw_full = false;
                while let Some(ev) = rx.recv().await {
                    match ev {
                        P2pBridgeEvent::Message(_, msg) => match *msg {
                            NetMessage::V1(NetMessageV1::Update(UpdateMsg::OfferState {
                                id,
                                key,
                                ..
                            })) => {
                                op_manager.stream_offers.resolve_ref(
                                    id,
                                    peer_addr,
                                    key,
                                    &OfferDecision::WantState {
                                        receiver_summary: None,
                                    },
                                );
                            }
                            NetMessage::V1(NetMessageV1::Update(
                                UpdateMsg::BroadcastToStreamingV2 { .. },
                            )) => {
                                saw_full = true;
                            }
                            other => panic!("expected BroadcastToStreamingV2, got {other:?}"),
                        },
                        P2pBridgeEvent::StreamSend { completion_tx, .. } => {
                            if let Some(done) = completion_tx {
                                let _ignored = done.send(StreamSendOutcome::Delivered);
                            }
                            break;
                        }
                        other @ P2pBridgeEvent::NodeAction(_)
                        | other @ P2pBridgeEvent::PipeStream { .. } => {
                            panic!("unexpected bridge event: {other:?}")
                        }
                    }
                }
                assert!(saw_full);
            };
            tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(leg, responder)
            })
            .await
            .expect("512 KiB state-sized delta fallback completed");

            assert_eq!(
                op_manager
                    .payload_mix
                    .arm_for_test(PayloadArm::FullNotEfficient),
                (1, medium_state.size() as u64)
            );
            node.handler.abort();
        }

        // 6. Dropped streamed delta (`StreamSendOutcome::Dropped`):
        //    must NOT cache sender summary or record PayloadArm::Delta, while
        //    retaining dispatch-time `delta_incompat` attribution.
        {
            let node = one_peer_node("bq-stream-delta-dropped", stored.clone(), true).await;
            let op_manager = &node.op_manager;
            let peer_addr = node.target.socket_addr().expect("peer addr");
            op_manager
                .ring
                .connection_manager
                .record_remote_version(peer_addr, Some(STREAM_DELTA_MIN_VERSION));
            op_manager.interest_manager.upsert_peer_summary_from(
                &node.key,
                &node.peer_key,
                StateSummary::from(LARGE_STREAMABLE_DELTA_PEER.to_vec()),
                SummaryPopulationSource::Delivery,
            );

            let (tx, mut rx) = tokio::sync::mpsc::channel::<P2pBridgeEvent>(16);
            let bridge = P2pBridge::new_for_test(tx, op_manager.clone());
            let leg = super::broadcast_to_single_peer(
                &bridge,
                op_manager,
                node.key,
                stored.clone(),
                node.target.clone(),
                None,
                Arc::new(vec![node.target.pub_key().clone()]),
            );
            let responder = async {
                while let Some(ev) = rx.recv().await {
                    if let P2pBridgeEvent::StreamSend { completion_tx, .. } = ev {
                        if let Some(done) = completion_tx {
                            let _ignored = done.send(StreamSendOutcome::Dropped);
                        }
                        break;
                    }
                }
            };
            tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(leg, responder)
            })
            .await
            .expect("dropped streamed delta completed");

            assert_eq!(
                op_manager
                    .interest_manager
                    .get_peer_summary(&node.key, &node.peer_key),
                Some(StateSummary::from(LARGE_STREAMABLE_DELTA_PEER.to_vec())),
                "dropped delta stream must NOT overwrite the peer's cached summary"
            );
            assert_eq!(
                op_manager.payload_mix.arm_for_test(PayloadArm::Delta),
                (0, 0),
                "dropped delta stream must NOT count as delivered in payload_mix"
            );
            assert!(
                op_manager
                    .ring
                    .delta_incompat
                    .note_resync_request(*node.key.id(), peer_addr),
                "dispatch-time delta_incompat attribution must still be present"
            );
            node.handler.abort();
        }

        // 7. Mid-leg version downgrade while waiting on large_pool:
        //    must fail closed with zero wire sends and zero BroadcastBudget debit.
        {
            let node = one_peer_node("bq-stream-delta-downgrade", medium_state.clone(), true).await;
            let op_manager = &node.op_manager;
            let peer_addr = node.target.socket_addr().expect("peer addr");
            op_manager
                .ring
                .connection_manager
                .record_remote_version(peer_addr, Some(STREAM_DELTA_MIN_VERSION));
            op_manager.interest_manager.upsert_peer_summary_from(
                &node.key,
                &node.peer_key,
                StateSummary::from(LARGE_STREAMABLE_DELTA_PEER.to_vec()),
                SummaryPopulationSource::Delivery,
            );

            let large_pool = Arc::new(Semaphore::new(1));
            let lane_full = large_pool.clone().acquire_owned().await.expect("open");
            let small_pool = Arc::new(Semaphore::new(1));
            let notify_small = Arc::new(Notify::new());
            let notify_large = Arc::new(Notify::new());
            let mock_clock = crate::util::time_source::SharedMockTimeSource::new();
            let mock_budget = Arc::new(
                crate::node::network_bridge::broadcast_budget::BroadcastBudget::new(Arc::new(
                    mock_clock,
                )),
            );
            let budget_claim =
                match mock_budget.try_acquire(node.key.id(), 1024, &notify_small, &notify_large) {
                    BudgetDecision::Ready(claim) => claim,
                    BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                        panic!("fresh contract budget must admit first leg")
                    }
                };
            let tokens_before = mock_budget
                .tokens_for_test(node.key.id())
                .expect("bucket allocated");
            let scheduling = super::QueueScheduling {
                queued_class: super::QueuedPayloadClass::Small,
                permit: super::SendLanePermit::new(
                    super::QueuedPayloadClass::Small,
                    small_pool.clone().acquire_owned().await.expect("open"),
                    small_pool.clone(),
                    large_pool.clone(),
                    Arc::new(Semaphore::new(super::MAX_PARKED_LANE_UPGRADES)),
                ),
                budget_claim,
            };

            let (tx, mut rx) = tokio::sync::mpsc::channel::<P2pBridgeEvent>(16);
            let bridge = P2pBridge::new_for_test(tx, op_manager.clone());
            let leg = super::broadcast_to_single_peer(
                &bridge,
                op_manager,
                node.key,
                medium_state.clone(),
                node.target.clone(),
                Some(scheduling),
                Arc::new(vec![node.target.pub_key().clone()]),
            );
            tokio::pin!(leg);
            // Poll deterministically until the leg has sampled the initial
            // version, run summary + delta queries, and parked on `large_pool`.
            let wait_until_parked = async {
                let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
                while node.queries.load(Ordering::Relaxed) < 2 {
                    assert!(
                        tokio::time::Instant::now() < deadline,
                        "leg did not reach summary + delta queries before parking"
                    );
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                // Let the leg advance from delta return into `ensure_capacity_for`.
                tokio::task::yield_now().await;
                tokio::time::sleep(Duration::from_millis(20)).await;
            };
            tokio::select! {
                () = &mut leg => panic!("leg must park while large_pool is held"),
                () = wait_until_parked => {}
            }

            // Peer reconnects/downgrades below STREAM_DELTA_MIN_VERSION before
            // the leg acquires its large-lane permit.
            op_manager
                .ring
                .connection_manager
                .record_remote_version(peer_addr, Some((0, 2, 170)));
            drop(lane_full);
            tokio::time::timeout(Duration::from_secs(10), leg)
                .await
                .expect("downgraded leg exits cleanly");

            assert!(
                rx.try_recv().is_err(),
                "mid-leg downgrade must fail closed without emitting index 10 or inline delta"
            );
            let tokens_after = mock_budget
                .tokens_for_test(node.key.id())
                .expect("bucket exists");
            assert_eq!(
                tokens_after, tokens_before,
                "fail-closed mid-leg downgrade must not debit BroadcastBudget"
            );
            let evs = op_manager
                .update_propagation_stats
                .events_for_test(node.key.id());
            assert_eq!(
                evs.get(Ev::SendFailed),
                1,
                "fail-closed mid-leg downgrade must record PropagationEvent::SendFailed"
            );
            node.handler.abort();
        }
    }
}
