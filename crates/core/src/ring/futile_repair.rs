//! Detector and bounded-cooldown quarantine for **futile repair** on a
//! (peer, contract) edge.
//!
//! # Why this exists
//!
//! Freenet requires a contract's merge to be commutative
//! (`crates/core/.claude/rules/contracts.md`: "Merge MUST be commutative").
//! Nothing enforces it, and nothing can: the core cannot verify contract
//! correctness. When a contract violates it, two peers hold states that no
//! exchange can reconcile: last-write-wins merges oscillate forever, and
//! mutually-rejecting merges (`merge(X, Y) == X` while `merge(Y, X) == Y`)
//! never move at all. Anti-entropy detects the divergence every heartbeat,
//! sends a heal, the heal cannot land, and the next heartbeat detects the same
//! divergence. That loop is unbounded and invisible.
//!
//! Measured on the live network on 2026-08-09, seven contract instances
//! accounted for **32.7% of all update applies** for exactly this reason.
//!
//! # What it measures and enforces
//!
//! The core cannot check a contract's merge, but it *can* check whether its own
//! repair worked. That is the signal here, and it is an OUTCOME rather than a
//! threshold on size or rate: a hostile contract cannot evade it by staying
//! small or slow, because staying small and slow while never converging still
//! registers.
//!
//! Per (contract, peer) edge:
//!
//! * A **repair attempt** is a `SyncStateToPeer` heal this node actually
//!   emitted for that edge (see `node::emit_stale_peer_syncs`). Contracts the
//!   heal loop skips (banned, quarantined, no local state, or over the
//!   per-message emit budget) are NOT attempts: no repair was sent, so the peer
//!   cannot be blamed for not converging.
//! * Emitting the heal only ENQUEUES it on the broadcast queue, and the queue
//!   may hold it for a long time: once a contract has spent its byte-budget
//!   burst (#5057) it gets one full-state leg every `state_size / rate`
//!   (about 5 minutes for a 5.5 MB state at a default peer's 20,000 B/s,
//!   about 23 minutes at the 4 KiB/s floor; sooner while the uplink is idle
//!   and it is the contract's turn, #6854), a newer
//!   heal for the same edge replaces the queued one in place, and a streamed
//!   leg can still fail in transit. So an attempt is only judged once a leg
//!   carrying our state has been DELIVERED to that peer
//!   ([`FutileRepairDetector::record_state_delivered`], called from both
//!   fan-out paths: on stream completion, or on a successful inline send). A
//!   comparison that finds the edge still stale while the attempt is
//!   undelivered leaves the attempt pending and is counted in
//!   [`FutileRepairSnapshot::outcomes_undelivered`]. The exemption is bounded:
//!   after [`UNDELIVERED_FAILURE_LIMIT`] streamed legs of this contract to the
//!   peer failed while a repair was pending, or after
//!   [`UNDELIVERED_GRACE`] with no delivery at all, stale comparisons are
//!   judged anyway. Before this (#6574) every
//!   heartbeat counted a heal still waiting in the queue as futile, so a paced
//!   contract was quarantined after five rounds, and each post-cooldown
//!   re-probe, paced the same way, doubled the cooldown up to two hours.
//! * An **outcome observation** is the next *two-sided* summary comparison on
//!   that edge: both this node and the peer reported a summary for the
//!   contract, and the anti-entropy staleness predicate ruled on them. This
//!   happens in `node::handle_interest_sync_message`, in the `Summaries` arm
//!   (full-bytes comparison) and in the `SummaryDigests` arm's
//!   `DigestVerdict::Agree` branch (the digest proved the peer's summary bytes
//!   are ours, so the same predicate runs on real operands).
//! * The attempt is **futile** when that observation still says the peer is
//!   stale, and **productive** when it says the two sides agree, but only when
//!   the verdict rests on real evidence; see [`OutcomeEvidence`].
//!
//! `consecutive_futile` counts futile outcomes back-to-back on one edge; a
//! single evidence-backed converged observation resets it to zero and clears
//! any active quarantine immediately (even when no repair attempt was
//! outstanding, for example after a live `UPDATE` converged the edge). When
//! `consecutive_futile` reaches [`QUARANTINE_THRESHOLD`], anti-entropy
//! `SyncStateToPeer` heals on that specific `(contract, peer)` edge are
//! suppressed for an exponential cooldown ([`QUARANTINE_INITIAL_COOLDOWN`] up
//! to [`QUARANTINE_MAX_COOLDOWN`]), with periodic re-probes once each cooldown
//! expires. Live `UPDATE` broadcasts and `verify_soon` forced heals for our own
//! originated writes are never suppressed.
//!
//! # Pairing an attempt with its outcome
//!
//! An attempt stays pending until the **next comparison on that edge, whenever
//! it happens.** There is deliberately no wall-clock deadline, because the
//! interval between two comparisons of one contract is NOT the anti-entropy
//! heartbeat. On links that still take the full-bytes fallback the reply is
//! byte-budgeted (`node::MAX_FALLBACK_SUMMARY_BYTES_PER_REPLY`) and carries
//! only a rotating window of the shared set, so on the heaviest links (which
//! are exactly the heavy-summary rooms this detector is hunting) a given
//! contract comes back round on the order of **ten hours**, not five minutes
//! (see the rustdoc on that constant). An earlier revision expired a pending
//! attempt after 30 minutes, justified as "six heartbeats of headroom"; on
//! those links every single attempt would have expired unsettled, so `futile`
//! and `productive` would both have stayed at zero and `would_quarantine`
//! could never fire. The detector would have been structurally blind on the
//! population it exists to find. (The post-#5238 digest path does not rotate,
//! so this bites hardest during a mixed-version rollout.)
//!
//! What the wall-clock deadline was really guarding against is a peer that
//! disconnects with a heal outstanding and comes back much later, so that an
//! unrelated comparison settles a long-dead attempt. That case is handled
//! directly rather than by a timer: peer-interest teardown discards the peer's
//! entire edge bucket (see [`FutileRepairDetector::discard_peer`], wired to
//! `InterestManager::remove_all_peer_interests_for`, which runs after the
//! disconnect grace period). An attempt's lifetime is therefore the edge's own
//! lifetime.
//!
//! The residual confound (a long gap in which something OTHER than our heal
//! changed the state) is measured rather than gated:
//! [`FutileRepairSnapshot::outcomes_after_long_gap`] counts outcomes settled
//! more than [`LONG_GAP_THRESHOLD`] after their attempt. Those are still
//! classified; the counter is there so the field data can say how much of the
//! headline is carried by them.
//!
//! # Bounded state and anti-evasion invariants (#5153)
//!
//! Per-edge state lives in a two-level bounded LRU capped at [`EDGE_CAPACITY`]
//! total edges and [`MAX_EDGES_PER_PEER`] edges per peer; the key is
//! remote-influenced (any peer can be interested in any contract), so it MUST
//! be bounded (see the per-key-collection rule in `.claude/rules/code-style.md`).
//! Both enforcement prerequisites are satisfied:
//!
//! * **Per-peer fairness**: each peer has its own sub-LRU capped at
//!   [`MAX_EDGES_PER_PEER`], so one peer flooding fresh contracts evicts only
//!   its own entries (preferring non-quarantined entries over actively
//!   quarantined ones) and cannot flush other peers' streaks. When global
//!   capacity is reached, eviction targets the peer holding the largest share
//!   of edges.
//! * **Position-independent probe budget**: the `Summaries` handler in
//!   `node.rs` prioritizes contracts returned by
//!   [`FutileRepairDetector::pending_repair_contracts`] (deduplicated by wire
//!   hash `entry.hash` and randomly rotated whenever more than one pending
//!   entry is present) so padding a message with 32 novel-byte entries or
//!   hash-colliding entries cannot hide a stuck contract behind
//!   [`OutcomeEvidence::ProbeBudgetExhausted`].
//!
//! Eviction is not silent: [`FutileRepairSnapshot::tracked_edges`],
//! [`FutileRepairSnapshot::evictions`] and
//! [`FutileRepairSnapshot::evictions_losing_streak`] make saturation directly
//! readable.

use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use freenet_stdlib::prelude::ContractKey;
use lru::LruCache;
use tokio::time::Instant;

use crate::ring::interest::PeerKey;

/// Consecutive futile repairs on one edge before anti-entropy heals on that
/// `(contract, peer)` edge are quarantined for an exponential cooldown.
///
/// Anti-entropy runs on a ~5-minute heartbeat, so on that alone five consecutive
/// futile repairs is at least ~25 minutes of an edge failing to converge despite
/// this node repeatedly shipping it state (and longer on links whose summary
/// rotation is slow). A subscriber's edge is also checked at its ~6-minute
/// renewals (#6841), which can roughly halve that. Either sits far outside ordinary transients (a lost heal,
/// a concurrent write, a peer mid-resync) while still firing inside an hour on
/// a genuinely non-convergent contract.
pub(crate) const QUARANTINE_THRESHOLD: u32 = 5;

/// Hard cap on tracked (contract, peer) edges across all peers.
pub(crate) const EDGE_CAPACITY: usize = 32_768;

/// Hard cap on tracked contracts per single peer. Prevents one peer from
/// flushing other peers' streaks out of [`EDGE_CAPACITY`].
pub(crate) const MAX_EDGES_PER_PEER: usize = 512;

/// Initial anti-entropy heal suppression window once an edge reaches
/// [`QUARANTINE_THRESHOLD`] (15 minutes, skipping ~3 heartbeat cycles).
pub(crate) const QUARANTINE_INITIAL_COOLDOWN: Duration = Duration::from_secs(15 * 60);

/// Maximum anti-entropy heal suppression window under exponential backoff
/// (15m -> 30m -> 60m -> 120m). Caps re-probes of a permanently non-convergent
/// edge at ~12/day while still allowing automatic recovery within two hours.
pub(crate) const QUARANTINE_MAX_COOLDOWN: Duration = Duration::from_secs(2 * 60 * 60);

/// Maximum doubling steps from [`QUARANTINE_INITIAL_COOLDOWN`] (15m * 2^3 = 120m).
const QUARANTINE_MAX_BACKOFF_SHIFT: u32 = 3;

/// +/-20% jitter bounds (percentage of base cooldown) applied to each quarantine
/// deadline via `GlobalRng` so both ends of a symmetrically diverged edge do not
/// expire quarantine and re-probe in lockstep.
const QUARANTINE_JITTER_MIN_PCT: u32 = 80;
const QUARANTINE_JITTER_MAX_PCT: u32 = 120;

/// Absolute age TTL bounding how long an unsettled post-cooldown re-probe
/// (`at_threshold && pending_since.is_some()`) suppresses follow-up re-probes.
/// Prevents permanent suppression if the peer drops interest, stops reporting a
/// summary, or hits `ProbeBudgetExhausted`/`ProbeUnavailable` indefinitely.
pub(crate) const REPROBE_INFLIGHT_SUPPRESSION_TTL: Duration = QUARANTINE_MAX_COOLDOWN;

/// Compute the base (pre-jitter) quarantine suppression cooldown for an edge
/// whose consecutive futile streak is `consecutive_futile`
/// (`>= QUARANTINE_THRESHOLD`).
///
/// Computed functionally from `consecutive_futile` rather than embedding a
/// stateful `ExponentialBackoff` instance per edge so `EdgeState` stays compact
/// across `EDGE_CAPACITY` (32,768) entries.
pub(crate) fn quarantine_cooldown(consecutive_futile: u32) -> Duration {
    let shift = consecutive_futile
        .saturating_sub(QUARANTINE_THRESHOLD)
        .min(QUARANTINE_MAX_BACKOFF_SHIFT);
    QUARANTINE_INITIAL_COOLDOWN
        .saturating_mul(1u32 << shift)
        .min(QUARANTINE_MAX_COOLDOWN)
}

/// Apply +/-20% deterministic-under-DST jitter (`GlobalRng`) to
/// [`quarantine_cooldown`], preventing symmetric lockstep re-probes on both ends
/// of a stuck edge.
fn jittered_quarantine_cooldown(consecutive_futile: u32) -> Duration {
    let base = quarantine_cooldown(consecutive_futile);
    let pct = crate::config::GlobalRng::random_range(
        QUARANTINE_JITTER_MIN_PCT..=QUARANTINE_JITTER_MAX_PCT,
    );
    Duration::from_secs(base.as_secs().saturating_mul(u64::from(pct)) / 100)
}

/// Upper bound of [`jittered_quarantine_cooldown`] for a given base duration
/// (+20% jitter).
#[cfg(test)]
pub(crate) fn quarantine_cooldown_max_jittered(base: Duration) -> Duration {
    Duration::from_secs(
        base.as_secs()
            .saturating_mul(u64::from(QUARANTINE_JITTER_MAX_PCT))
            / 100,
    )
}

/// An attempt settled more than this long after it was emitted is still
/// classified, but is ALSO counted in
/// [`FutileRepairSnapshot::outcomes_after_long_gap`].
///
/// This is a visibility marker, NOT a gate — see "Pairing an attempt with its
/// outcome" in the module docs for why gating on wall-clock age made the
/// detector blind on exactly the links it targets. One hour is well past the
/// ~5-minute heartbeat and past a few missed cycles, so a long gap means the
/// edge's summary rotation is slow (or the peer was quiet), and the chance that
/// something other than our heal moved the state in the meantime is materially
/// higher. If the headline futility count turns out to be carried by long-gap
/// outcomes, it is measuring rotation latency more than repair failure.
pub(crate) const LONG_GAP_THRESHOLD: Duration = Duration::from_secs(60 * 60);

/// How many streamed legs to an edge may be sent and fail to complete before
/// a stale comparison on it is judged futile anyway (#6574).
///
/// Deferring judgement until a leg is delivered must not become a permanent
/// exemption: a peer whose streams never complete would otherwise keep
/// drawing full-state legs from the contract's byte budget forever and never
/// be quarantined. A FAILED leg is what spends that budget, so failures are
/// what this counts. Time is the wrong measure for it: the byte budget is per
/// contract, so after the burst the legs to a contract's co-hosts are paced
/// one after another, and a multi-MB contract's last co-host can wait hours
/// in the queue (about 26 minutes per co-host for a 31 MB state at a default
/// peer's 20,000 B/s, about 2 h at the 4 KiB/s floor). A
/// paced leg spends nothing and must not count.
pub(crate) const UNDELIVERED_FAILURE_LIMIT: u8 = 3;

/// Backstop for an edge whose repairs never reach the wire at all (the heal
/// is skipped or dropped before dispatch, so neither a delivery nor a failure
/// is ever recorded): after this long with no delivery, stale comparisons are
/// judged futile anyway. Such repairs spend no budget, so this bounds only how
/// long the edge stays pending; it is set well past any realistic pacing
/// wait (see [`UNDELIVERED_FAILURE_LIMIT`]), which a shorter value would
/// misjudge as futile.
pub(crate) const UNDELIVERED_GRACE: Duration = Duration::from_secs(24 * 60 * 60);

/// Consecutive-futility rungs reported as a survival curve.
///
/// `ladder[i]` counts how many times any edge's consecutive-futile streak
/// REACHED `LADDER_RUNGS[i]`, at most once per rung per streak. The series is
/// monotonically non-increasing in `i`, so it reads directly as "of the streaks
/// that got to 1, how many got to 2, to 4, to 32" — which is the distribution
/// asked for, at fixed cardinality and with no per-contract or per-peer label.
pub(crate) const LADDER_RUNGS: [u32; 8] = [1, 2, 3, 4, 5, 8, 16, 32];

/// Number of rungs in [`LADDER_RUNGS`].
pub(crate) const LADDER_LEN: usize = LADDER_RUNGS.len();

/// What the staleness verdict handed to
/// [`FutileRepairDetector::record_repair_outcome`] actually rests on.
///
/// The anti-entropy handler collapses three very different situations into one
/// `is_stale: bool`, and only one of them is evidence about convergence. The
/// distinction is load-bearing for this detector because the non-evidence cases
/// default to STALE, and their frequency grows with how many contracts a peer
/// reports rather than with how broken anything is: everything past the
/// per-message probe budget (`node::MAX_STALENESS_PROBES_PER_SUMMARIES` = 32)
/// is classified stale every round with no divergence at all. Folding that into
/// `futile` would make the headline number track peer breadth and node load —
/// precisely the "metric re-derived away from the decision" failure in
/// `.claude/rules/bug-prevention-patterns.md`.
///
/// So only [`OutcomeEvidence::Verdict`] classifies. The other two are counted
/// in their own rows and leave the streak — and the outstanding attempt —
/// untouched, so a real verdict on the next exchange still settles it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OutcomeEvidence {
    /// The verdict rests on real evidence about this pair of summaries: the
    /// bytes were identical (trivially converged), or the contract's own
    /// `get_state_delta` answered (freshly probed, or served from the shared
    /// delta cache).
    Verdict,
    /// The summaries differed byte-wise and no semantic verdict was available
    /// because this message's WASM probe budget was already spent, so
    /// `interest::summary_indicates_stale_peer` fell back to the conservative
    /// bytes-differ-means-stale default. Correct as a HEAL decision (the heal
    /// is cheap and the contract is re-evaluated next heartbeat), useless as
    /// evidence that a repair failed.
    ProbeBudgetExhausted,
    /// The summaries differed byte-wise and the probe itself returned no
    /// verdict — the contract's `get_state_delta` errored, timed out, or the
    /// handler answered something unexpected. Same conservative default, same
    /// lack of evidence, different cause: this one tracks contract/runtime
    /// health rather than peer breadth.
    ProbeUnavailable,
}

/// Per-edge state. Deliberately holds no state bytes, no summary, and no
/// timing history beyond the one pending attempt and optional quarantine
/// deadline.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct EdgeState {
    /// When a repair was emitted whose outcome has not been observed yet.
    pending_since: Option<Instant>,
    /// Whether a leg carrying our state was delivered to this peer while
    /// `pending_since` was set. Only a delivered attempt can be judged futile
    /// (#6574), unless [`UNDELIVERED_FAILURE_LIMIT`] failed legs or
    /// [`UNDELIVERED_GRACE`] end the exemption. Cleared whenever the pending
    /// attempt is settled.
    delivered: bool,
    /// Start of the current run of repair attempts on this edge with no
    /// delivery to the peer since. Set when an attempt begins (new or
    /// superseding) while it is unset and the edge is not marked delivered;
    /// cleared by ANY delivery to this edge (with or without an
    /// attempt pending) and by a converged verdict. Deliberately NOT cleared
    /// by a futile settlement, so once [`UNDELIVERED_GRACE`] has passed every
    /// further stale comparison counts and the edge can reach quarantine,
    /// until a delivery shows the peer can receive our state again.
    undelivered_since: Option<Instant>,
    /// Streamed legs to this peer that were sent and did not complete WHILE a
    /// repair attempt was pending, since the last delivery or convergence.
    /// Failures with no attempt pending (ordinary fan-out during a congestion
    /// spell) are not counted, so they cannot make a later attempt be judged
    /// before its own heal has left the queue. Any streamed leg of this
    /// contract to the peer counts, not only the heal: the queue keeps one
    /// entry per (contract, peer), so whichever leg is sent stands in for the
    /// heal, the same way any delivered leg counts as its delivery. Cleared
    /// together with `undelivered_since`, and like it deliberately NOT cleared
    /// by a futile settlement: once the limit is reached, later attempts'
    /// stale comparisons are judged at once until a delivery or convergence
    /// shows the peer can receive our state again. So a peer that recovers
    /// after three failures is still judged until a leg reaches it, which for
    /// a quiet, paced contract can take one leg interval; the eventual
    /// delivery and converged verdict then clear the count and the streak.
    failed_deliveries: u8,
    /// Futile outcomes back-to-back; reset to zero by one converged verdict.
    consecutive_futile: u32,
    /// How many rungs of [`LADDER_RUNGS`] the CURRENT streak has already been
    /// counted for, so a long streak contributes to each rung once.
    ladder_recorded: u8,
    /// Whether this edge is currently at or above [`QUARANTINE_THRESHOLD`].
    /// Drives the `edges_at_threshold` gauge and stops one long streak
    /// re-counting the crossing on every further futile outcome.
    at_threshold: bool,
    /// Active suppression deadline once `consecutive_futile >= QUARANTINE_THRESHOLD`.
    /// Cleared immediately on any evidence-backed converged observation.
    quarantined_until: Option<Instant>,
}

impl EdgeState {
    fn has_streak(&self) -> bool {
        self.consecutive_futile > 0
    }

    fn is_actively_quarantined(&self, now: Instant) -> bool {
        self.quarantined_until.is_some_and(|until| now < until)
    }
}

/// Fixed-cardinality counters copied into telemetry snapshots.
///
/// Aggregate only: no contract key, no peer identity, no label whose
/// cardinality a remote peer could influence. Every counter is PER OBSERVER —
/// both ends of a diverged edge run this detector and both count it, so a fleet
/// sum is roughly double the distinct population (see the module docs).
///
/// The six outcome rows partition every outcome observation: the sum of
/// `futile`, `productive`, `observations_unpaired`,
/// `outcomes_probe_budget_exhausted`, `outcomes_probe_unavailable` and
/// `outcomes_undelivered` is the total number of comparisons that reached the
/// detector.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct FutileRepairSnapshot {
    /// Repair attempts recorded — `SyncStateToPeer` heals actually emitted.
    pub(crate) attempts: u64,
    /// Attempts whose next evidence-backed comparison still showed divergence.
    ///
    /// NOT the numerator of a repair-efficacy ratio; see `productive`.
    pub(crate) futile: u64,
    /// Attempts whose next evidence-backed comparison showed the edge
    /// converged.
    ///
    /// This says the edge HAD converged by the next comparison, not that our
    /// heal is what converged it. An edge also converges via the
    /// proximity-overlap heal or ordinary live UPDATE fan-out, neither of which
    /// records an attempt, and the next comparison credits whichever
    /// anti-entropy heal was outstanding. So `futile : productive` bounds how
    /// often repair is FOLLOWED BY convergence; it is not a measure of this
    /// node's repair efficacy.
    pub(crate) productive: u64,
    /// Two-sided comparisons on an edge with no attempt outstanding. Not an
    /// error — a converged edge is re-compared every heartbeat without anyone
    /// healing it — but it is the denominator that keeps `futile + productive`
    /// from being read as "all anti-entropy comparisons".
    pub(crate) observations_unpaired: u64,
    /// Attempts replaced by a newer attempt on the same edge before any outcome
    /// was observed. A large value means attempts and outcomes are not
    /// interleaving as assumed and the futility counts are an undercount. It is
    /// expected to be non-zero on links whose summary rotation is slow, where
    /// several heartbeats can heal the same edge before the contract comes back
    /// round to be compared.
    pub(crate) attempts_superseded: u64,
    /// Attempts dropped unsettled because the edge was torn down — the peer
    /// stayed disconnected past the interest grace period, so nothing will ever
    /// settle the attempt. Any streak on that edge is dropped with it, which
    /// costs nothing: a departed peer's streak could not have continued.
    ///
    /// This replaces an earlier wall-clock expiry that made the detector blind
    /// on slow-rotation links; see "Pairing an attempt with its outcome".
    pub(crate) attempts_discarded: u64,
    /// Comparisons where the summaries differed but the per-message WASM probe
    /// budget was spent, so "stale" was a DEFAULT rather than a verdict
    /// ([`OutcomeEvidence::ProbeBudgetExhausted`]). Neither futile nor
    /// productive; the outstanding attempt is left outstanding.
    ///
    /// **Read this before the headline.** It grows with how many contracts a
    /// peer reports per message, so a large value means load is being
    /// classified as staleness in the heal path — safe for healing, but a
    /// load-correlated false positive if it were counted as futility.
    pub(crate) outcomes_probe_budget_exhausted: u64,
    /// Comparisons where the summaries differed and the contract's delta probe
    /// produced no verdict ([`OutcomeEvidence::ProbeUnavailable`]). Neither
    /// futile nor productive; the outstanding attempt is left outstanding.
    /// Tracks contract or runtime health rather than peer breadth.
    pub(crate) outcomes_probe_unavailable: u64,
    /// Of the classified outcomes (`futile + productive`), how many were
    /// settled more than [`LONG_GAP_THRESHOLD`] after their attempt. Not a
    /// separate class — these ARE counted in `futile`/`productive` — but the
    /// longer the gap, the likelier something other than our heal moved the
    /// state. If this dominates, the headline is measuring summary-rotation
    /// latency more than repair failure.
    pub(crate) outcomes_after_long_gap: u64,
    /// Times an edge's consecutive-futile streak reached
    /// [`QUARANTINE_THRESHOLD`] — the headline "would have been quarantined"
    /// count. Counted once per streak: a streak that keeps growing past the
    /// threshold does not re-count, but an edge that converges and later
    /// crosses again does.
    ///
    /// PER OBSERVER: a fleet sum is ~2x the number of distinct stuck edges,
    /// because both ends of a diverged edge count it.
    pub(crate) would_quarantine: u64,
    /// Edges currently at or above [`QUARANTINE_THRESHOLD`]. A gauge, not a
    /// counter — this is the live population a real quarantine would hold.
    ///
    /// An edge leaves this gauge only by converging, by being torn down with
    /// its peer, or by being evicted, so a peer that goes quiet mid-streak
    /// keeps its slot until one of those happens. Read the gauge as "edges that
    /// last looked stuck", not "edges stuck right now"; `would_quarantine` is
    /// the unambiguous count.
    pub(crate) edges_at_threshold: u64,
    /// Current LRU occupancy. Sitting at [`EDGE_CAPACITY`] means saturated.
    pub(crate) tracked_edges: u64,
    /// Entries evicted from the LRU by capacity pressure. Replacing the value
    /// of a key that is already tracked is not an eviction and is not counted.
    pub(crate) evictions: u64,
    /// Evictions whose entry carried a non-zero streak, so a genuine futility
    /// streak was forgotten and restarts at zero. Non-zero means the counts
    /// above are an undercount.
    pub(crate) evictions_losing_streak: u64,
    /// Survival curve over [`LADDER_RUNGS`]; see that constant.
    pub(crate) ladder: [u64; LADDER_LEN],
    /// Anti-entropy `SyncStateToPeer` heals suppressed by active quarantine.
    /// Kept outside [`Self::to_row`] so the 14-scalar `NetworkEfficiencyV1`
    /// wire layout remains backward-compatible with collectors.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) quarantine_suppressed: u64,
    /// Evidence-backed comparisons that still showed the peer stale while the
    /// outstanding attempt had not yet been delivered to the peer (the
    /// heal was still queued, usually paced by the per-contract byte budget).
    /// Neither futile nor productive; the attempt stays outstanding (#6574).
    /// Kept outside [`Self::to_row`] for the same wire-layout reason as
    /// `quarantine_suppressed`.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) outcomes_undelivered: u64,
    /// Of `futile`, how many were judged with no delivery because the edge
    /// reached [`UNDELIVERED_FAILURE_LIMIT`] failed legs or had gone
    /// undelivered for [`UNDELIVERED_GRACE`]. A subset of `futile`, not a
    /// separate outcome row.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) futile_undelivered_expired: u64,
}

/// Number of scalar counters in [`FutileRepairSnapshot`] before the ladder.
pub(crate) const SNAPSHOT_SCALARS: usize = 14;

impl FutileRepairSnapshot {
    /// Flatten to the fixed-width row exported in
    /// `router::NetworkEfficiencyV1::futile`. Order is load-bearing — it is the
    /// wire contract for the collector — and is documented on that field.
    pub(crate) fn to_row(self) -> [u64; SNAPSHOT_SCALARS] {
        [
            self.attempts,
            self.futile,
            self.productive,
            self.observations_unpaired,
            self.attempts_superseded,
            self.attempts_discarded,
            self.outcomes_probe_budget_exhausted,
            self.outcomes_probe_unavailable,
            self.outcomes_after_long_gap,
            self.would_quarantine,
            self.edges_at_threshold,
            self.tracked_edges,
            self.evictions,
            self.evictions_losing_streak,
        ]
    }
}

struct Metrics {
    attempts: AtomicU64,
    futile: AtomicU64,
    productive: AtomicU64,
    observations_unpaired: AtomicU64,
    attempts_superseded: AtomicU64,
    attempts_discarded: AtomicU64,
    outcomes_probe_budget_exhausted: AtomicU64,
    outcomes_probe_unavailable: AtomicU64,
    outcomes_after_long_gap: AtomicU64,
    would_quarantine: AtomicU64,
    evictions: AtomicU64,
    evictions_losing_streak: AtomicU64,
    quarantine_suppressed: AtomicU64,
    outcomes_undelivered: AtomicU64,
    futile_undelivered_expired: AtomicU64,
    ladder: [AtomicU64; LADDER_LEN],
}

impl Metrics {
    fn new() -> Self {
        Self {
            attempts: AtomicU64::new(0),
            futile: AtomicU64::new(0),
            productive: AtomicU64::new(0),
            observations_unpaired: AtomicU64::new(0),
            attempts_superseded: AtomicU64::new(0),
            attempts_discarded: AtomicU64::new(0),
            outcomes_probe_budget_exhausted: AtomicU64::new(0),
            outcomes_probe_unavailable: AtomicU64::new(0),
            outcomes_after_long_gap: AtomicU64::new(0),
            would_quarantine: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            evictions_losing_streak: AtomicU64::new(0),
            quarantine_suppressed: AtomicU64::new(0),
            outcomes_undelivered: AtomicU64::new(0),
            futile_undelivered_expired: AtomicU64::new(0),
            ladder: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }
}

/// Two-level bounded table storing per-peer contract LRUs under both a
/// per-peer cap and a global edge ceiling.
struct EdgeTable {
    /// Every peer present in this map holds at least one contract edge; empty
    /// peers are removed immediately on eviction or teardown.
    peers: LruCache<PeerKey, LruCache<ContractKey, EdgeState>>,
    /// Exact sum of `peer_edges.len()` across all peers in `peers`.
    total_edges: usize,
    global_capacity: usize,
    per_peer_capacity: usize,
}

impl EdgeTable {
    fn new(global_capacity: usize, per_peer_capacity: usize) -> Self {
        assert!(global_capacity > 0, "futile-repair capacity must be > 0");
        let clamped_per_peer = per_peer_capacity.clamp(1, global_capacity);
        Self {
            peers: LruCache::sparse(
                NonZeroUsize::new(global_capacity).expect("global_capacity asserted > 0"),
            ),
            total_edges: 0,
            global_capacity,
            per_peer_capacity: clamped_per_peer,
        }
    }

    /// Evict one contract edge from `peer_edges`, strictly ordered by
    /// protection tier so a peer cannot flush its own streaks or quarantines
    /// using zero-streak filler:
    /// 1. Non-quarantined, pre-threshold edges (lowest `consecutive_futile`
    ///    first, so 0-streak filler goes before mid-streak `1..4` edges).
    /// 2. Expired-cooldown `at_threshold` edges awaiting re-probe.
    /// 3. Actively quarantined edges (`now < quarantined_until`).
    ///
    /// Ties within a tier break toward least-recently-used.
    fn evict_one_from_peer(
        peer_edges: &mut LruCache<ContractKey, EdgeState>,
        now: Instant,
    ) -> Option<EdgeState> {
        let victim_key = peer_edges
            .iter()
            .rev()
            .min_by_key(|(_, state)| {
                let active_q = state.is_actively_quarantined(now);
                (
                    active_q,
                    state.at_threshold,
                    if active_q {
                        0
                    } else {
                        state.consecutive_futile
                    },
                )
            })
            .map(|(contract, _)| *contract);
        victim_key.and_then(|key| peer_edges.pop(&key))
    }

    /// Pick the peer holding the largest number of tracked edges (breaking ties
    /// in favor of the least-recently-used peer) and evict one edge from it.
    fn evict_from_heaviest_peer(&mut self, now: Instant) -> Option<EdgeState> {
        let mut victim: Option<(PeerKey, usize)> = None;
        for (peer, peer_edges) in self.peers.iter() {
            let len = peer_edges.len();
            // `LruCache::iter()` yields MRU -> LRU, so `>=` breaks ties toward
            // the least-recently-used peer among those sharing the max count.
            if victim.as_ref().is_none_or(|(_, max_len)| len >= *max_len) {
                victim = Some((peer.clone(), len));
            }
        }
        let (victim_peer, _) = victim?;
        let mut remove_peer = false;
        let evicted = {
            let peer_edges = self.peers.peek_mut(&victim_peer)?;
            let evicted = Self::evict_one_from_peer(peer_edges, now);
            if peer_edges.is_empty() {
                remove_peer = true;
            }
            evicted
        };
        if remove_peer {
            self.peers.pop(&victim_peer);
        }
        if evicted.is_some() {
            self.total_edges -= 1;
        }
        evicted
    }
}

/// Futile-repair detector and bounded-cooldown quarantine. See the module docs.
pub(crate) struct FutileRepairDetector {
    edges: Mutex<EdgeTable>,
    /// Live count of edges at or above [`QUARANTINE_THRESHOLD`]. Maintained
    /// incrementally rather than scanned, and decremented on convergence,
    /// eviction, and teardown so a removed at-threshold edge does not leak into
    /// the gauge forever.
    edges_at_threshold: AtomicU64,
    metrics: Metrics,
}

impl Default for FutileRepairDetector {
    fn default() -> Self {
        Self::new()
    }
}

impl FutileRepairDetector {
    pub(crate) fn new() -> Self {
        Self::with_limits(EDGE_CAPACITY, MAX_EDGES_PER_PEER)
    }

    /// Construct with an explicit global capacity. Tests use a tiny cap to
    /// exercise eviction without allocating the production table.
    #[cfg(test)]
    pub(crate) fn with_capacity(capacity: usize) -> Self {
        Self::with_limits(capacity, capacity.min(MAX_EDGES_PER_PEER))
    }

    /// Construct with explicit global and per-peer caps.
    pub(crate) fn with_limits(global_capacity: usize, per_peer_capacity: usize) -> Self {
        Self {
            edges: Mutex::new(EdgeTable::new(global_capacity, per_peer_capacity)),
            edges_at_threshold: AtomicU64::new(0),
            metrics: Metrics::new(),
        }
    }

    /// Whether an edge should suppress a new anti-entropy heal at `now`:
    /// either its quarantine cooldown is still active, OR it is already at
    /// threshold with a recent unsettled re-probe attempt in flight (bounded by
    /// [`REPROBE_INFLIGHT_SUPPRESSION_TTL`] so a dropped or unclassifiable
    /// re-probe can never suppress heals indefinitely).
    ///
    /// A re-probe counts as in flight only once it was delivered (#6574). One
    /// that is still queued, or was dropped before it reached the queue, has
    /// given the peer nothing yet, so re-emitting it is allowed: the queue
    /// replaces the queued leg in place, so this costs no extra bytes, and it
    /// stops a lost re-probe from blocking the edge for the whole TTL.
    fn edge_is_suppressed(state: &EdgeState, now: Instant) -> bool {
        state.is_actively_quarantined(now)
            || (state.at_threshold
                && state.delivered
                && state.pending_since.is_some_and(|since| {
                    now.saturating_duration_since(since) < REPROBE_INFLIGHT_SUPPRESSION_TTL
                }))
    }

    /// Count a stale comparison on an edge whose attempt is not delivered yet,
    /// and surface it at `info!` on power-of-two milestones so release builds
    /// show how often heals sit paced in the queue. Call AFTER dropping
    /// `self.lock()`.
    fn note_undelivered(&self, contract: &ContractKey, peer: &PeerKey) {
        let count = self
            .metrics
            .outcomes_undelivered
            .fetch_add(1, Ordering::Relaxed)
            + 1;
        if count.is_power_of_two() {
            tracing::info!(
                %contract,
                peer = %peer.0,
                undelivered_total = count,
                "Futile-repair outcome deferred: the pending heal has not been delivered yet"
            );
        }
    }

    /// Record a quarantine suppression and surface it at `info!` on
    /// power-of-two milestones (1, 2, 4, 8, ...) so release builds show active
    /// quarantine volume without log spam. Call AFTER dropping `self.lock()`.
    fn note_suppression(&self, contract: &ContractKey) {
        let count = self
            .metrics
            .quarantine_suppressed
            .fetch_add(1, Ordering::Relaxed)
            + 1;
        if count.is_power_of_two() {
            tracing::info!(
                %contract,
                suppressed_total = count,
                "Futile-repair quarantine suppressed anti-entropy heal"
            );
        }
    }

    /// Record that a `SyncStateToPeer` heal was emitted AND delivered for this
    /// edge, without checking quarantine (test helper; production
    /// `emit_stale_peer_syncs` uses [`Self::try_begin_repair_attempt`], and the
    /// fan-out paths call [`Self::record_state_delivered`] when a leg is
    /// delivered and [`Self::record_state_delivery_failed`] when a streamed
    /// leg fails).
    #[cfg(test)]
    pub(crate) fn record_repair_attempt(
        &self,
        contract: &ContractKey,
        peer: &PeerKey,
        now: Instant,
    ) {
        let _ = self.try_begin_repair_attempt(contract, peer, now, true);
        self.record_state_delivered(contract, peer);
    }

    /// Record that a broadcast leg carrying this node's state for `contract`
    /// was delivered to `peer`: a streamed leg that completed, or an inline
    /// leg the bridge accepted (the inline path has no later signal). Any leg
    /// counts, a fan-out leg as much as a heal leg: either gives the peer the
    /// state the pending attempt wanted it to have.
    ///
    /// Marks the edge's outstanding attempt as delivered, which is what lets
    /// the next stale comparison count it as futile. A no-op when the edge is
    /// untracked, and marks nothing delivered when it has no attempt
    /// outstanding (a leg sent with no repair pending has nothing to settle);
    /// it still ends the edge's undelivered run. Never creates an edge (this
    /// runs on every broadcast leg). Does not promote the edge in LRU recency.
    pub(crate) fn record_state_delivered(&self, contract: &ContractKey, peer: &PeerKey) {
        let mut table = self.lock();
        if let Some(peer_edges) = table.peers.peek_mut(peer)
            && let Some(state) = peer_edges.peek_mut(contract)
        {
            // Any delivery proves the peer can receive our state, so it ends
            // an undelivered run even with no attempt pending: a leg that
            // completes after `UNDELIVERED_GRACE` expired (and its attempt was
            // judged) must give the next attempt a fresh grace period.
            state.undelivered_since = None;
            state.failed_deliveries = 0;
            if state.pending_since.is_some() {
                state.delivered = true;
            }
        }
    }

    /// Record that a streamed leg carrying this node's state for `contract`
    /// was sent to `peer` and did not complete (dropped or timed out). Counts
    /// toward [`UNDELIVERED_FAILURE_LIMIT`] only while a repair attempt is
    /// pending on the edge. A no-op for an untracked edge; never creates one,
    /// never promotes it in LRU recency.
    pub(crate) fn record_state_delivery_failed(&self, contract: &ContractKey, peer: &PeerKey) {
        let mut table = self.lock();
        if let Some(peer_edges) = table.peers.peek_mut(peer)
            && let Some(state) = peer_edges.peek_mut(contract)
            && state.pending_since.is_some()
        {
            state.failed_deliveries = state.failed_deliveries.saturating_add(1);
        }
    }

    /// Atomically check quarantine (unless `bypass_quarantine` is `true`) and
    /// record a `SyncStateToPeer` repair attempt under a single lock.
    ///
    /// Returns `true` when the heal is permitted and recorded as pending, or
    /// `false` (incrementing `quarantine_suppressed`) when suppressed by active
    /// quarantine or a bounded in-flight re-probe on an at-threshold edge.
    /// Calling this after `get_contract_state().await` closes the TOCTOU window
    /// between concurrent `Summaries` handlers on the same edge.
    pub(crate) fn try_begin_repair_attempt(
        &self,
        contract: &ContractKey,
        peer: &PeerKey,
        now: Instant,
        bypass_quarantine: bool,
    ) -> bool {
        let mut table = self.lock();
        if let Some(peer_edges) = table.peers.get_mut(peer)
            && let Some(state) = peer_edges.get_mut(contract)
        {
            if !bypass_quarantine && Self::edge_is_suppressed(state, now) {
                drop(table);
                self.note_suppression(contract);
                return false;
            }
            self.metrics.attempts.fetch_add(1, Ordering::Relaxed);
            if state.pending_since.is_some() {
                self.metrics
                    .attempts_superseded
                    .fetch_add(1, Ordering::Relaxed);
            }
            // A superseded attempt that was already delivered keeps `delivered`:
            // the peer did receive our state while this edge was being
            // repaired, so the next stale verdict is evidence either way.
            state.pending_since = Some(now);
            if !state.delivered && state.undelivered_since.is_none() {
                state.undelivered_since = Some(now);
            }
            return true;
        }

        self.metrics.attempts.fetch_add(1, Ordering::Relaxed);

        // Rule 1: enforce per-peer capacity first so one peer flooding fresh
        // contracts only evicts its own edges and never touches other peers.
        let per_peer_full = table
            .peers
            .peek(peer)
            .is_some_and(|peer_edges| peer_edges.len() >= table.per_peer_capacity);
        if per_peer_full {
            let evicted = table
                .peers
                .peek_mut(peer)
                .and_then(|peer_edges| EdgeTable::evict_one_from_peer(peer_edges, now));
            if let Some(displaced) = evicted {
                table.total_edges -= 1;
                self.note_eviction(displaced);
            }
        } else if table.total_edges >= table.global_capacity
            && let Some(displaced) = table.evict_from_heaviest_peer(now)
        {
            // Rule 2: global table full -> evict from the peer holding the
            // largest share of edges rather than from light, honest peers.
            self.note_eviction(displaced);
        }

        let state = EdgeState {
            pending_since: Some(now),
            undelivered_since: Some(now),
            ..EdgeState::default()
        };
        let per_peer_cap =
            NonZeroUsize::new(table.per_peer_capacity).expect("per_peer_capacity clamped to >= 1");
        if let Some(peer_edges) = table.peers.get_mut(peer) {
            let prev = peer_edges.push(*contract, state);
            if let Some((displaced_key, displaced)) = prev
                && displaced_key != *contract
            {
                self.note_eviction(displaced);
            } else if prev.is_none() {
                table.total_edges += 1;
            }
        } else {
            let mut peer_edges = LruCache::sparse(per_peer_cap);
            peer_edges.put(*contract, state);
            let prev_peer = table.peers.put(peer.clone(), peer_edges);
            debug_assert!(
                prev_peer.is_none(),
                "outer peer table capacity equals global_capacity and empty peers are removed"
            );
            table.total_edges += 1;
        }
        true
    }

    /// Fast pre-`get_contract_state` check: returns `true` (promoting the edge
    /// in LRU recency and incrementing `quarantine_suppressed`) when
    /// anti-entropy heals on `(contract, peer)` are currently suppressed by
    /// active quarantine or an in-flight re-probe on an at-threshold edge.
    pub(crate) fn should_suppress_repair(
        &self,
        contract: &ContractKey,
        peer: &PeerKey,
        now: Instant,
    ) -> bool {
        let mut table = self.lock();
        let Some(peer_edges) = table.peers.get_mut(peer) else {
            return false;
        };
        let Some(state) = peer_edges.get_mut(contract) else {
            return false;
        };
        if Self::edge_is_suppressed(state, now) {
            drop(table);
            self.note_suppression(contract);
            true
        } else {
            false
        }
    }

    /// Return all contracts currently holding an unsettled anti-entropy repair
    /// attempt for `peer`. Does not alter LRU recency; returns an empty set
    /// without allocating when the peer has no pending attempts.
    pub(crate) fn pending_repair_contracts(&self, peer: &PeerKey) -> HashSet<ContractKey> {
        let table = self.lock();
        let Some(peer_edges) = table.peers.peek(peer) else {
            return HashSet::new();
        };
        peer_edges
            .iter()
            .filter_map(|(contract, state)| state.pending_since.map(|_| *contract))
            .collect()
    }

    /// Record the result of a two-sided summary comparison for this edge.
    ///
    /// `converged` is the anti-entropy staleness verdict inverted: `true` when
    /// the predicate ruled the peer is NOT stale. Both operands must be real
    /// summaries: a comparison where either side reported nothing is not an
    /// outcome and must not be passed here, because there is no divergence to
    /// have repaired.
    ///
    /// `evidence` says what that verdict rests on, and only
    /// [`OutcomeEvidence::Verdict`] classifies the attempt or updates
    /// quarantine state.
    pub(crate) fn record_repair_outcome(
        &self,
        contract: &ContractKey,
        peer: &PeerKey,
        converged: bool,
        evidence: OutcomeEvidence,
        now: Instant,
    ) {
        // Checked BEFORE the pending attempt is consumed: a defaulted verdict
        // teaches us nothing about the outstanding heal, so the attempt stays
        // outstanding for the next comparison that does carry evidence.
        match evidence {
            OutcomeEvidence::ProbeBudgetExhausted => {
                self.metrics
                    .outcomes_probe_budget_exhausted
                    .fetch_add(1, Ordering::Relaxed);
                return;
            }
            OutcomeEvidence::ProbeUnavailable => {
                self.metrics
                    .outcomes_probe_unavailable
                    .fetch_add(1, Ordering::Relaxed);
                return;
            }
            OutcomeEvidence::Verdict => {}
        }

        let mut table = self.lock();
        let Some(peer_edges) = table.peers.get_mut(peer) else {
            self.metrics
                .observations_unpaired
                .fetch_add(1, Ordering::Relaxed);
            return;
        };
        let Some(state) = peer_edges.get_mut(contract) else {
            self.metrics
                .observations_unpaired
                .fetch_add(1, Ordering::Relaxed);
            return;
        };
        let undelivered = state.pending_since.is_some() && !state.delivered;
        let grace_expired = state.failed_deliveries >= UNDELIVERED_FAILURE_LIMIT
            || state
                .undelivered_since
                .is_some_and(|since| now.saturating_duration_since(since) >= UNDELIVERED_GRACE);
        if undelivered && !converged && !grace_expired {
            // #6574: the heal is still waiting in the broadcast queue (paced by
            // the per-contract byte budget, or replaced in place by a newer
            // heal), or its stream failed, so the peer has not received
            // anything to converge on. Keep the attempt outstanding; the
            // comparison after a delivery judges it. A converged verdict still
            // settles below: the edge converged, whichever way it got there.
            drop(table);
            self.note_undelivered(contract, peer);
            return;
        }
        let expired_total = (undelivered && !converged).then(|| {
            // Too many failed legs, or past `UNDELIVERED_GRACE`, with nothing
            // delivered: judge it, so an edge that can never receive our state
            // is still bounded. Logged
            // below, after the lock is released.
            self.metrics
                .futile_undelivered_expired
                .fetch_add(1, Ordering::Relaxed)
                + 1
        });
        if converged {
            state.undelivered_since = None;
            state.failed_deliveries = 0;
        }
        state.delivered = false;
        let Some(pending_since) = state.pending_since.take() else {
            self.metrics
                .observations_unpaired
                .fetch_add(1, Ordering::Relaxed);
            // If an edge converged out-of-band (for example via live UPDATE
            // fan-out while anti-entropy heals were quarantined), lift the
            // quarantine and reset the streak immediately.
            if converged {
                self.clear_streak(state);
            }
            return;
        };
        // Visibility only: the outcome is classified either way. See
        // `LONG_GAP_THRESHOLD`.
        if now.saturating_duration_since(pending_since) > LONG_GAP_THRESHOLD {
            self.metrics
                .outcomes_after_long_gap
                .fetch_add(1, Ordering::Relaxed);
        }

        if converged {
            self.metrics.productive.fetch_add(1, Ordering::Relaxed);
            self.clear_streak(state);
            return;
        }

        self.metrics.futile.fetch_add(1, Ordering::Relaxed);
        state.consecutive_futile = state.consecutive_futile.saturating_add(1);
        let streak = state.consecutive_futile;
        while (state.ladder_recorded as usize) < LADDER_LEN
            && streak >= LADDER_RUNGS[state.ladder_recorded as usize]
        {
            self.metrics.ladder[state.ladder_recorded as usize].fetch_add(1, Ordering::Relaxed);
            state.ladder_recorded += 1;
        }
        if streak >= QUARANTINE_THRESHOLD {
            if !state.at_threshold {
                state.at_threshold = true;
                self.metrics
                    .would_quarantine
                    .fetch_add(1, Ordering::Relaxed);
                self.edges_at_threshold.fetch_add(1, Ordering::Relaxed);
            }
            state.quarantined_until = Some(now + jittered_quarantine_cooldown(streak));
        }
        drop(table);
        // Release builds have no row for this counter, so surface it here: it
        // is what tells a quarantine caused by an undeliverable edge apart from
        // one caused by a delivered heal that did not land.
        if let Some(count) = expired_total
            && count.is_power_of_two()
        {
            tracing::info!(
                %contract,
                peer = %peer.0,
                expired_total = count,
                "Futile-repair judged an undelivered repair: its legs keep failing, or the grace period expired"
            );
        }
    }

    fn clear_streak(&self, state: &mut EdgeState) {
        state.consecutive_futile = 0;
        state.ladder_recorded = 0;
        state.quarantined_until = None;
        if std::mem::take(&mut state.at_threshold) {
            self.edges_at_threshold.fetch_sub(1, Ordering::Relaxed);
        }
    }

    /// Drop ALL tracked edges for `peer` when the peer's interest state is torn
    /// down after disconnect grace-period expiry. Popping the entire peer
    /// bucket avoids leaking edges whose contracts were previously removed from
    /// `InterestManager::peer_contracts` or rejected at cap.
    pub(crate) fn discard_peer(&self, peer: &PeerKey) {
        let mut table = self.lock();
        let Some(peer_edges) = table.peers.pop(peer) else {
            return;
        };
        table.total_edges -= peer_edges.len();
        for (_, state) in peer_edges {
            if state.pending_since.is_some() {
                self.metrics
                    .attempts_discarded
                    .fetch_add(1, Ordering::Relaxed);
            }
            if state.at_threshold {
                self.edges_at_threshold.fetch_sub(1, Ordering::Relaxed);
            }
        }
    }

    /// Drop this peer's edges for specific `contracts` (kept for targeted unit
    /// tests; production disconnect teardown uses [`Self::discard_peer`]).
    #[cfg(test)]
    pub(crate) fn discard_peer_attempts<'a>(
        &self,
        peer: &PeerKey,
        contracts: impl IntoIterator<Item = &'a ContractKey>,
    ) {
        let mut table = self.lock();
        let EdgeTable {
            peers, total_edges, ..
        } = &mut *table;
        let mut remove_peer = false;
        if let Some(peer_edges) = peers.peek_mut(peer) {
            for contract in contracts {
                let Some(state) = peer_edges.pop(contract) else {
                    continue;
                };
                *total_edges -= 1;
                if state.pending_since.is_some() {
                    self.metrics
                        .attempts_discarded
                        .fetch_add(1, Ordering::Relaxed);
                }
                if state.at_threshold {
                    self.edges_at_threshold.fetch_sub(1, Ordering::Relaxed);
                }
            }
            if peer_edges.is_empty() {
                remove_peer = true;
            }
        }
        if remove_peer {
            peers.pop(peer);
        }
    }

    pub(crate) fn snapshot(&self) -> FutileRepairSnapshot {
        let load = |value: &AtomicU64| value.load(Ordering::Relaxed);
        let tracked_edges = self.lock().total_edges as u64;
        FutileRepairSnapshot {
            attempts: load(&self.metrics.attempts),
            futile: load(&self.metrics.futile),
            productive: load(&self.metrics.productive),
            observations_unpaired: load(&self.metrics.observations_unpaired),
            attempts_superseded: load(&self.metrics.attempts_superseded),
            attempts_discarded: load(&self.metrics.attempts_discarded),
            outcomes_probe_budget_exhausted: load(&self.metrics.outcomes_probe_budget_exhausted),
            outcomes_probe_unavailable: load(&self.metrics.outcomes_probe_unavailable),
            outcomes_after_long_gap: load(&self.metrics.outcomes_after_long_gap),
            would_quarantine: load(&self.metrics.would_quarantine),
            edges_at_threshold: load(&self.edges_at_threshold),
            tracked_edges,
            evictions: load(&self.metrics.evictions),
            evictions_losing_streak: load(&self.metrics.evictions_losing_streak),
            ladder: std::array::from_fn(|i| load(&self.metrics.ladder[i])),
            quarantine_suppressed: load(&self.metrics.quarantine_suppressed),
            outcomes_undelivered: load(&self.metrics.outcomes_undelivered),
            futile_undelivered_expired: load(&self.metrics.futile_undelivered_expired),
        }
    }

    fn note_eviction(&self, evicted: EdgeState) {
        self.metrics.evictions.fetch_add(1, Ordering::Relaxed);
        if evicted.has_streak() {
            self.metrics
                .evictions_losing_streak
                .fetch_add(1, Ordering::Relaxed);
        }
        if evicted.at_threshold {
            self.edges_at_threshold.fetch_sub(1, Ordering::Relaxed);
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, EdgeTable> {
        self.edges.lock().unwrap_or_else(|poisoned| {
            // A poisoned lock must never take down the anti-entropy path.
            poisoned.into_inner()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use freenet_stdlib::prelude::{CodeHash, ContractInstanceId};

    /// Deterministic-and-distinct, mirroring the sibling helper in
    /// `crate::ring::interest`'s test module.
    fn contract(seed: u8) -> ContractKey {
        ContractKey::from_id_and_code(
            ContractInstanceId::new([seed; 32]),
            CodeHash::new([seed.wrapping_add(1); 32]),
        )
    }

    fn peer(seed: u8) -> PeerKey {
        let mut bytes = [0u8; 32];
        bytes[0] = seed;
        PeerKey(crate::transport::TransportPublicKey::from_bytes(bytes))
    }

    fn t0() -> Instant {
        Instant::now()
    }

    /// #6574: a heal that is still waiting in the broadcast queue is not a
    /// failed repair. Production records the attempt at enqueue
    /// (`try_begin_repair_attempt`); for a contract larger than its byte-budget
    /// burst the queue then holds the leg for many heartbeats. Every stale
    /// comparison in that window used to count as futile, so the edge was
    /// quarantined after five rounds without the peer ever being sent anything.
    #[test]
    fn a_heal_still_queued_is_not_judged_futile() {
        let detector = FutileRepairDetector::with_capacity(16);
        let now = t0();
        let key = contract(1);
        let p = peer(1);

        // Twice the threshold of heartbeats: each re-emits the heal (as
        // `emit_stale_peer_syncs` does) and compares again, with no leg ever
        // reaching the transport.
        for round in 0..QUARANTINE_THRESHOLD * 2 {
            let later = now + Duration::from_secs(300 * u64::from(round));
            assert!(
                detector.try_begin_repair_attempt(&key, &p, later, false),
                "round {round}: an edge whose heals never left the queue must \
                 not be quarantined"
            );
            detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, later);
        }

        let snap = detector.snapshot();
        assert_eq!(snap.futile, 0, "no heal was sent, so none can be futile");
        assert_eq!(snap.would_quarantine, 0);
        assert_eq!(snap.quarantine_suppressed, 0);
        assert_eq!(
            snap.outcomes_undelivered,
            u64::from(QUARANTINE_THRESHOLD) * 2,
            "each deferred judgement is counted, not dropped silently"
        );
        assert_eq!(
            detector.pending_repair_contracts(&p),
            HashSet::from([key]),
            "the attempt stays outstanding for the comparison after delivery"
        );
    }

    /// The other half of #6574: once a leg IS delivered, the next stale
    /// comparison counts as futile again, so a genuinely non-convergent
    /// contract is still quarantined. Without this a fix that simply stopped
    /// classifying would pass the test above.
    #[test]
    fn a_delivered_heal_that_does_not_land_is_futile() {
        let detector = FutileRepairDetector::with_capacity(16);
        let now = t0();
        let key = contract(1);
        let p = peer(1);

        for _ in 0..QUARANTINE_THRESHOLD {
            assert!(detector.try_begin_repair_attempt(&key, &p, now, false));
            // Paced: one comparison while still queued...
            detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, now);
            // ...then the leg goes out and the next comparison judges it.
            detector.record_state_delivered(&key, &p);
            detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, now);
        }

        let snap = detector.snapshot();
        assert_eq!(snap.futile, u64::from(QUARANTINE_THRESHOLD));
        assert_eq!(snap.outcomes_undelivered, u64::from(QUARANTINE_THRESHOLD));
        assert_eq!(snap.would_quarantine, 1);
        assert!(
            !detector.try_begin_repair_attempt(&key, &p, now, false),
            "a delivered-and-futile streak must still quarantine the edge"
        );

        // The delivery mark belongs to the settled attempt: the next attempt
        // after the quarantine starts undelivered again.
        let after = now + QUARANTINE_MAX_COOLDOWN * 2;
        assert!(detector.try_begin_repair_attempt(&key, &p, after, false));
        detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, after);
        assert_eq!(
            detector.snapshot().futile,
            u64::from(QUARANTINE_THRESHOLD),
            "a re-probe that has not been delivered is not judged"
        );
    }

    /// #6574 backstop: an edge whose heals never reach the wire (no delivery
    /// and no failure is ever recorded) is not judged during
    /// [`UNDELIVERED_GRACE`], then every stale comparison counts and the edge
    /// is quarantined as before.
    #[test]
    fn an_edge_that_never_receives_a_delivery_is_still_bounded() {
        let detector = FutileRepairDetector::with_capacity(16);
        let start = t0();
        let key = contract(1);
        let p = peer(1);
        // Coarse steps until the grace expires, then the real heartbeat, which
        // is shorter than the quarantine cooldown so the cooldown is observed.
        let coarse = Duration::from_secs(60 * 60);
        let heartbeat = Duration::from_secs(300);
        let mut now = start;
        let mut quarantined_at = None;
        for _ in 0..200 {
            if !detector.try_begin_repair_attempt(&key, &p, now, false) {
                quarantined_at = Some(now);
                break;
            }
            detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, now);
            if now.saturating_duration_since(start) < UNDELIVERED_GRACE {
                assert_eq!(
                    detector.snapshot().futile,
                    0,
                    "nothing is judged inside the grace period"
                );
                now += coarse;
            } else {
                now += heartbeat;
            }
        }
        let quarantined_at = quarantined_at.expect("an undeliverable edge must be quarantined");
        let elapsed = quarantined_at.saturating_duration_since(start);
        assert!(
            elapsed <= UNDELIVERED_GRACE + coarse + heartbeat * (QUARANTINE_THRESHOLD + 1),
            "quarantine must follow within a threshold of heartbeats after the \
             grace expires, took {elapsed:?}"
        );
        let snap = detector.snapshot();
        assert_eq!(snap.futile, u64::from(QUARANTINE_THRESHOLD));
        assert_eq!(
            snap.futile_undelivered_expired,
            u64::from(QUARANTINE_THRESHOLD)
        );
        assert_eq!(snap.would_quarantine, 1);
    }

    /// #6574 bound: a peer whose streams are sent and never complete is what
    /// spends the contract's byte budget, so it is judged after
    /// [`UNDELIVERED_FAILURE_LIMIT`] failed legs, long before the time
    /// backstop, and quarantined as before.
    #[test]
    fn an_edge_whose_streams_keep_failing_is_quarantined() {
        let detector = FutileRepairDetector::with_capacity(16);
        let start = t0();
        let key = contract(1);
        let p = peer(1);
        let heartbeat = Duration::from_secs(300);
        let mut now = start;
        let mut rounds = 0u32;
        while detector.try_begin_repair_attempt(&key, &p, now, false) {
            rounds += 1;
            assert!(
                rounds < 50,
                "an edge whose legs keep failing must be quarantined"
            );
            detector.record_state_delivery_failed(&key, &p);
            detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, now);
            now += heartbeat;
        }
        let snap = detector.snapshot();
        assert_eq!(
            snap.outcomes_undelivered,
            u64::from(UNDELIVERED_FAILURE_LIMIT) - 1,
            "deferred until the failure limit"
        );
        assert_eq!(snap.futile, u64::from(QUARANTINE_THRESHOLD));
        assert_eq!(snap.futile_undelivered_expired, snap.futile);
        assert_eq!(snap.would_quarantine, 1);
        assert!(now.saturating_duration_since(start) < UNDELIVERED_GRACE);
    }

    /// Failed fan-out legs with no repair pending do not count: three large
    /// streams timing out in a congestion spell must not make a later repair
    /// be judged before its own heal has left the queue.
    #[test]
    fn failures_with_no_repair_pending_do_not_count() {
        let detector = FutileRepairDetector::with_capacity(16);
        let start = t0();
        let key = contract(1);
        let p = peer(1);

        for _ in 0..UNDELIVERED_FAILURE_LIMIT {
            detector.record_state_delivery_failed(&key, &p);
        }
        assert_eq!(detector.snapshot().tracked_edges, 0, "no edge created");

        // Converge once so the edge exists with nothing pending.
        assert!(detector.try_begin_repair_attempt(&key, &p, start, false));
        detector.record_repair_outcome(&key, &p, true, OutcomeEvidence::Verdict, start);
        for _ in 0..UNDELIVERED_FAILURE_LIMIT {
            detector.record_state_delivery_failed(&key, &p);
        }
        let t1 = start + Duration::from_secs(300);
        assert!(detector.try_begin_repair_attempt(&key, &p, t1, false));
        detector.record_repair_outcome(
            &key,
            &p,
            false,
            OutcomeEvidence::Verdict,
            t1 + Duration::from_secs(300),
        );
        let snap = detector.snapshot();
        assert_eq!(snap.futile, 0, "the queued heal is not judged");
        assert_eq!(snap.outcomes_undelivered, 1);
    }

    /// A converged verdict resets the failed-leg count too, so failures from
    /// an earlier divergence do not carry into the next one.
    #[test]
    fn convergence_resets_the_failed_leg_count() {
        let detector = FutileRepairDetector::with_capacity(16);
        let start = t0();
        let key = contract(1);
        let p = peer(1);
        assert!(detector.try_begin_repair_attempt(&key, &p, start, false));
        for _ in 1..UNDELIVERED_FAILURE_LIMIT {
            detector.record_state_delivery_failed(&key, &p);
        }
        let t1 = start + Duration::from_secs(300);
        detector.record_repair_outcome(&key, &p, true, OutcomeEvidence::Verdict, t1);
        assert!(detector.try_begin_repair_attempt(&key, &p, t1, false));
        detector.record_state_delivery_failed(&key, &p);
        detector.record_repair_outcome(
            &key,
            &p,
            false,
            OutcomeEvidence::Verdict,
            t1 + Duration::from_secs(300),
        );
        let snap = detector.snapshot();
        assert_eq!(
            snap.futile, 0,
            "one failure after convergence is not enough"
        );
        assert_eq!(snap.outcomes_undelivered, 1);
    }

    /// A delivery resets the failed-leg count: failures before it say nothing
    /// about whether the peer can receive our state now, so they must not
    /// carry into the next attempt and judge it early.
    #[test]
    fn a_delivery_resets_the_failed_leg_count() {
        let detector = FutileRepairDetector::with_capacity(16);
        let start = t0();
        let key = contract(1);
        let p = peer(1);
        assert!(detector.try_begin_repair_attempt(&key, &p, start, false));
        for _ in 1..UNDELIVERED_FAILURE_LIMIT {
            detector.record_state_delivery_failed(&key, &p);
        }
        detector.record_state_delivered(&key, &p);
        let t1 = start + Duration::from_secs(300);
        detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, t1);
        assert_eq!(
            detector.snapshot().futile,
            1,
            "the delivered attempt is judged"
        );
        assert!(detector.try_begin_repair_attempt(&key, &p, t1, false));
        detector.record_state_delivery_failed(&key, &p);
        detector.record_repair_outcome(
            &key,
            &p,
            false,
            OutcomeEvidence::Verdict,
            t1 + Duration::from_secs(300),
        );
        let snap = detector.snapshot();
        assert_eq!(snap.futile, 1, "one failure after a delivery is not enough");
        assert_eq!(snap.futile_undelivered_expired, 0);
        assert_eq!(snap.outcomes_undelivered, 1);
    }

    /// The case review of the first #6574 fix found: the byte budget is per
    /// contract, so after the burst a multi-MB contract's legs to its co-hosts
    /// are paced one after another and the last co-host can wait many hours.
    /// A leg that is only waiting in the queue spends nothing and must never
    /// make its edge look futile, however long it waits.
    #[test]
    fn a_heal_paced_for_hours_is_not_judged() {
        let detector = FutileRepairDetector::with_capacity(16);
        let start = t0();
        let key = contract(1);
        let p = peer(1);
        let heartbeat = Duration::from_secs(300);
        let mut now = start;
        // Twelve hours of heartbeats with the leg still queued: well past the
        // ~2 h-per-co-host wait of a 31 MB state, short of the backstop.
        while now.saturating_duration_since(start) < Duration::from_secs(12 * 60 * 60) {
            assert!(detector.try_begin_repair_attempt(&key, &p, now, false));
            detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, now);
            now += heartbeat;
        }
        let snap = detector.snapshot();
        assert_eq!(snap.futile, 0, "a paced heal is never judged futile");
        assert_eq!(snap.would_quarantine, 0);
        assert!(snap.outcomes_undelivered > 0);
    }

    /// A delivery restarts the grace: an edge whose legs get through now and
    /// then is never judged on an undelivered attempt older than the last
    /// delivery.
    #[test]
    fn a_delivery_restarts_the_undelivered_grace() {
        let detector = FutileRepairDetector::with_capacity(16);
        let start = t0();
        let key = contract(1);
        let p = peer(1);
        assert!(detector.try_begin_repair_attempt(&key, &p, start, false));
        let near_expiry = start + UNDELIVERED_GRACE - Duration::from_secs(60);
        detector.record_state_delivered(&key, &p);
        // The delivered attempt settles futile...
        detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, near_expiry);
        // ...and the next, undelivered one is inside a fresh grace period even
        // though the first attempt began more than UNDELIVERED_GRACE ago.
        let later = start + UNDELIVERED_GRACE + Duration::from_secs(60);
        assert!(detector.try_begin_repair_attempt(&key, &p, near_expiry, false));
        detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, later);
        let snap = detector.snapshot();
        assert_eq!(snap.futile, 1, "only the delivered attempt was judged");
        assert_eq!(snap.futile_undelivered_expired, 0);
        assert_eq!(snap.outcomes_undelivered, 1);
    }

    /// A leg that completes AFTER the grace expired (its attempt already
    /// judged futile) proves the peer can receive our state, so the next
    /// attempt gets a fresh grace period instead of being judged at once.
    #[test]
    fn a_late_delivery_after_the_grace_expired_restores_the_grace() {
        let detector = FutileRepairDetector::with_capacity(16);
        let start = t0();
        let key = contract(1);
        let p = peer(1);
        assert!(detector.try_begin_repair_attempt(&key, &p, start, false));
        let expired = start + UNDELIVERED_GRACE + Duration::from_secs(1);
        detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, expired);
        assert_eq!(detector.snapshot().futile_undelivered_expired, 1);
        // The stream finishes after the attempt was judged.
        detector.record_state_delivered(&key, &p);
        let next = expired + Duration::from_secs(300);
        assert!(detector.try_begin_repair_attempt(&key, &p, next, false));
        detector.record_repair_outcome(
            &key,
            &p,
            false,
            OutcomeEvidence::Verdict,
            next + Duration::from_secs(300),
        );
        let snap = detector.snapshot();
        assert_eq!(snap.futile, 1, "the new attempt is inside a fresh grace");
        assert_eq!(snap.futile_undelivered_expired, 1);
        assert_eq!(snap.outcomes_undelivered, 1);
    }

    /// A converged verdict ends the undelivered run too: an edge that
    /// converged without our heal (live fan-out, another co-host) and later
    /// diverges again starts a fresh grace period.
    #[test]
    fn convergence_restores_the_undelivered_grace() {
        let detector = FutileRepairDetector::with_capacity(16);
        let start = t0();
        let key = contract(1);
        let p = peer(1);
        assert!(detector.try_begin_repair_attempt(&key, &p, start, false));
        let mid = start + UNDELIVERED_GRACE - Duration::from_secs(60);
        detector.record_repair_outcome(&key, &p, true, OutcomeEvidence::Verdict, mid);
        assert!(detector.try_begin_repair_attempt(&key, &p, mid, false));
        let later = start + UNDELIVERED_GRACE + Duration::from_secs(60);
        detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, later);
        let snap = detector.snapshot();
        assert_eq!(snap.productive, 1);
        assert_eq!(snap.futile, 0, "the run restarted at convergence");
        assert_eq!(snap.futile_undelivered_expired, 0);
        assert_eq!(snap.outcomes_undelivered, 1);
    }

    /// The failure count survives quarantine: a dead peer's re-probe after the
    /// cooldown is judged on its first stale comparison and re-quarantines the
    /// edge, so the cooldown keeps doubling instead of restarting from fresh
    /// failures each time. A change that resets the count on a futile
    /// settlement fails here.
    #[test]
    fn a_dead_peer_is_requarantined_after_the_cooldown() {
        let detector = FutileRepairDetector::with_capacity(16);
        let mut now = t0();
        let key = contract(1);
        let p = peer(1);
        let heartbeat = Duration::from_secs(300);
        let mut rounds = 0;
        while detector.snapshot().would_quarantine == 0 {
            rounds += 1;
            assert!(rounds < 50, "a dead peer must be quarantined");
            if detector.try_begin_repair_attempt(&key, &p, now, false) {
                detector.record_state_delivery_failed(&key, &p);
            }
            now += heartbeat;
            detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, now);
        }
        let after = now + QUARANTINE_MAX_COOLDOWN * 2;
        assert!(
            detector.try_begin_repair_attempt(&key, &p, after, false),
            "the cooldown has expired, so the re-probe is allowed"
        );
        let futile_before = detector.snapshot().futile;
        detector.record_repair_outcome(
            &key,
            &p,
            false,
            OutcomeEvidence::Verdict,
            after + heartbeat,
        );
        assert_eq!(
            detector.snapshot().futile,
            futile_before + 1,
            "the re-probe is judged at once"
        );
        assert!(
            !detector.try_begin_repair_attempt(&key, &p, after + heartbeat * 2, false),
            "the edge is quarantined again"
        );
    }

    /// #6574 residual: after the cooldown, a re-probe that has not been
    /// delivered (still queued, or dropped before it reached the queue) must
    /// not suppress the next heal for the whole
    /// [`REPROBE_INFLIGHT_SUPPRESSION_TTL`]. A delivered re-probe still does.
    #[test]
    fn an_undelivered_re_probe_does_not_block_the_edge() {
        let detector = FutileRepairDetector::with_capacity(16);
        let now = t0();
        let key = contract(1);
        let p = peer(1);
        for _ in 0..QUARANTINE_THRESHOLD {
            detector.record_repair_attempt(&key, &p, now);
            detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, now);
        }
        let after = now + QUARANTINE_MAX_COOLDOWN * 2;
        assert!(
            detector.try_begin_repair_attempt(&key, &p, after, false),
            "the cooldown has expired, so the re-probe is allowed"
        );
        let next = after + Duration::from_secs(300);
        assert!(
            detector.try_begin_repair_attempt(&key, &p, next, false),
            "an undelivered re-probe must not suppress the next heartbeat's heal"
        );
        detector.record_state_delivered(&key, &p);
        assert!(
            !detector.try_begin_repair_attempt(&key, &p, next + Duration::from_secs(300), false),
            "once delivered, the unsettled re-probe suppresses further heals"
        );
    }

    /// An edge that converges while its heal is still queued (for example via
    /// another co-host) settles as productive and clears its streak: the
    /// deferral applies only to a STALE verdict.
    #[test]
    fn convergence_while_the_heal_is_queued_still_settles() {
        let detector = FutileRepairDetector::with_capacity(16);
        let now = t0();
        let key = contract(1);
        let p = peer(1);

        for _ in 0..QUARANTINE_THRESHOLD - 1 {
            detector.record_repair_attempt(&key, &p, now);
            detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, now);
        }
        assert!(detector.try_begin_repair_attempt(&key, &p, now, false));
        detector.record_repair_outcome(&key, &p, true, OutcomeEvidence::Verdict, now);

        let snap = detector.snapshot();
        assert_eq!(snap.productive, 1);
        assert_eq!(snap.outcomes_undelivered, 0);
        assert!(detector.pending_repair_contracts(&p).is_empty());
        // The streak was reset, so THRESHOLD - 1 further futile rounds do not
        // reach the threshold.
        for _ in 0..QUARANTINE_THRESHOLD - 1 {
            detector.record_repair_attempt(&key, &p, now);
            detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, now);
        }
        assert_eq!(detector.snapshot().would_quarantine, 0);
    }

    /// `record_state_delivered` runs on every broadcast leg, so it must not
    /// create edges or mark an edge with nothing outstanding: a fan-out leg
    /// sent before a heal is attempted must not count as that heal's delivery.
    #[test]
    fn a_delivery_with_no_attempt_pending_marks_nothing() {
        let detector = FutileRepairDetector::with_capacity(16);
        let now = t0();
        let key = contract(1);
        let p = peer(1);

        detector.record_state_delivered(&key, &p);
        assert_eq!(detector.snapshot().tracked_edges, 0, "no edge created");

        // Settle one attempt so the edge exists with nothing pending, then
        // deliver, then attempt: the new attempt is still undelivered.
        detector.record_repair_attempt(&key, &p, now);
        detector.record_repair_outcome(&key, &p, true, OutcomeEvidence::Verdict, now);
        detector.record_state_delivered(&key, &p);
        assert!(detector.try_begin_repair_attempt(&key, &p, now, false));
        detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, now);

        let snap = detector.snapshot();
        assert_eq!(snap.futile, 0);
        assert_eq!(snap.outcomes_undelivered, 1);
    }

    /// The load-bearing test: futility is an OUTCOME, not a count of attempts.
    ///
    /// Two edges receive the SAME number of repair attempts. The only
    /// difference is what the following comparison said. If the detector
    /// counted attempts (or counted every outcome as futile), both edges would
    /// look identical and this test fails — which is the mutation documented in
    /// the PR: replacing `converged` with `false` at the outcome site makes
    /// `productive` 0, `futile` 6, and `would_quarantine` 2.
    #[test]
    fn futility_counts_the_outcome_not_the_attempt() {
        let detector = FutileRepairDetector::with_capacity(16);
        let now = t0();
        let converging = contract(1);
        let stuck = contract(2);
        let p = peer(1);

        // Edge that converges: every repair lands.
        for _ in 0..QUARANTINE_THRESHOLD {
            detector.record_repair_attempt(&converging, &p, now);
            detector.record_repair_outcome(&converging, &p, true, OutcomeEvidence::Verdict, now);
        }
        // Edge that never converges: identical attempt count, opposite outcome.
        for _ in 0..QUARANTINE_THRESHOLD {
            detector.record_repair_attempt(&stuck, &p, now);
            detector.record_repair_outcome(&stuck, &p, false, OutcomeEvidence::Verdict, now);
        }

        let snap = detector.snapshot();
        assert_eq!(
            snap.attempts,
            u64::from(QUARANTINE_THRESHOLD) * 2,
            "both edges attempted the same number of repairs"
        );
        assert_eq!(
            snap.productive,
            u64::from(QUARANTINE_THRESHOLD),
            "the converging edge's repairs must all count as productive"
        );
        assert_eq!(
            snap.futile,
            u64::from(QUARANTINE_THRESHOLD),
            "only the non-convergent edge's repairs are futile"
        );
        assert_eq!(
            snap.would_quarantine, 1,
            "exactly one edge reached the threshold — a detector counting \
             attempts rather than outcomes would report two"
        );
        assert_eq!(
            snap.edges_at_threshold, 1,
            "the converging edge must never be at the threshold"
        );
    }

    /// A single productive repair clears the streak, so an edge that converges
    /// just before the threshold never reaches it however many times it has
    /// already failed.
    #[test]
    fn one_productive_repair_resets_the_streak() {
        let detector = FutileRepairDetector::with_capacity(16);
        let now = t0();
        let key = contract(3);
        let p = peer(1);

        for _ in 0..(QUARANTINE_THRESHOLD - 1) {
            detector.record_repair_attempt(&key, &p, now);
            detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, now);
        }
        detector.record_repair_attempt(&key, &p, now);
        detector.record_repair_outcome(&key, &p, true, OutcomeEvidence::Verdict, now);
        assert_eq!(detector.snapshot().would_quarantine, 0);

        // ...and the streak restarts from zero, so it takes the full threshold
        // again rather than one more failure.
        for _ in 0..(QUARANTINE_THRESHOLD - 1) {
            detector.record_repair_attempt(&key, &p, now);
            detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, now);
        }
        assert_eq!(
            detector.snapshot().would_quarantine,
            0,
            "the streak must restart at zero after a productive repair"
        );
        detector.record_repair_attempt(&key, &p, now);
        detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, now);
        let snap = detector.snapshot();
        assert_eq!(snap.would_quarantine, 1);
        assert_eq!(
            snap.productive, 1,
            "the one landed repair stays visible as productive"
        );
    }

    /// An unhealed edge is not evidence. Comparisons with no outstanding
    /// attempt are counted separately and move no streak.
    #[test]
    fn observations_without_an_attempt_are_unpaired() {
        let detector = FutileRepairDetector::with_capacity(16);
        let now = t0();
        let key = contract(4);
        let p = peer(1);

        for _ in 0..10 {
            detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, now);
        }
        let snap = detector.snapshot();
        assert_eq!(snap.observations_unpaired, 10);
        assert_eq!(
            snap.futile, 0,
            "no repair was attempted, so none was futile"
        );
        assert_eq!(snap.would_quarantine, 0);
        assert_eq!(snap.tracked_edges, 0, "observations must not create edges");

        // A second observation after the attempt is settled is also unpaired.
        detector.record_repair_attempt(&key, &p, now);
        detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, now);
        detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, now);
        let snap = detector.snapshot();
        assert_eq!(snap.futile, 1, "one attempt, one futile outcome");
        assert_eq!(snap.observations_unpaired, 11);
    }

    /// HIGH-1 regression: an attempt is settled by the NEXT comparison on the
    /// edge, however long that takes.
    ///
    /// The heavy-summary links this detector hunts are exactly the ones whose
    /// full-bytes summary rotation is byte-budgeted, so one contract comes back
    /// round on the order of ten hours rather than at the ~5-minute heartbeat
    /// (see `node::MAX_FALLBACK_SUMMARY_BYTES_PER_REPLY`). Under the 30-minute
    /// wall-clock expiry this replaces, every attempt on such a link expired
    /// unsettled: `futile` and `productive` both stayed 0 and
    /// `would_quarantine` could never fire.
    ///
    /// Mutation that must fail this test: reinstate any wall-clock gate that
    /// drops the attempt (`if now - pending_since > THIRTY_MINUTES { return; }`)
    /// ahead of classification.
    #[test]
    fn a_slow_rotation_still_settles_the_attempt() {
        let detector = FutileRepairDetector::with_capacity(16);
        let now = t0();
        let key = contract(5);
        let p = peer(1);
        // The reconstructed worst case from the fallback-rotation rustdoc.
        let ten_hours = Duration::from_secs(10 * 60 * 60);

        for _ in 0..QUARANTINE_THRESHOLD {
            detector.record_repair_attempt(&key, &p, now);
            detector.record_repair_outcome(
                &key,
                &p,
                false,
                OutcomeEvidence::Verdict,
                now + ten_hours,
            );
        }

        let snap = detector.snapshot();
        assert_eq!(
            snap.futile,
            u64::from(QUARANTINE_THRESHOLD),
            "an outcome observed a rotation period later must still settle its \
             attempt — a wall-clock expiry here blinds the detector on exactly \
             the heavy-summary links it exists to find"
        );
        assert_eq!(
            snap.would_quarantine, 1,
            "the streak must be able to reach the threshold on a slow link"
        );
        assert_eq!(
            snap.outcomes_after_long_gap,
            u64::from(QUARANTINE_THRESHOLD),
            "long-gap settlements are classified, but must stay separately \
             visible so the field data can say how much of the headline they \
             carry"
        );
        assert_eq!(
            snap.attempts_discarded, 0,
            "nothing was torn down, so nothing was discarded"
        );
    }

    /// The other half of HIGH-1: a settlement inside the long-gap window is not
    /// flagged, so `outcomes_after_long_gap` genuinely discriminates instead of
    /// counting everything.
    #[test]
    fn a_prompt_settlement_is_not_flagged_as_a_long_gap() {
        let detector = FutileRepairDetector::with_capacity(16);
        let now = t0();
        let key = contract(6);
        let p = peer(1);

        detector.record_repair_attempt(&key, &p, now);
        detector.record_repair_outcome(
            &key,
            &p,
            false,
            OutcomeEvidence::Verdict,
            now + LONG_GAP_THRESHOLD,
        );
        let snap = detector.snapshot();
        assert_eq!(snap.futile, 1);
        assert_eq!(
            snap.outcomes_after_long_gap, 0,
            "at the threshold exactly is not past it"
        );

        detector.record_repair_attempt(&key, &p, now);
        detector.record_repair_outcome(
            &key,
            &p,
            false,
            OutcomeEvidence::Verdict,
            now + LONG_GAP_THRESHOLD + Duration::from_secs(1),
        );
        assert_eq!(detector.snapshot().outcomes_after_long_gap, 1);
    }

    /// Peer teardown, not a timer, is what bounds an attempt's lifetime: after
    /// the edge is discarded a later comparison is unpaired rather than being
    /// settled as if the long-dead heal had just failed.
    #[test]
    fn peer_teardown_discards_the_outstanding_attempt() {
        let detector = FutileRepairDetector::with_capacity(16);
        let now = t0();
        let key = contract(7);
        let p = peer(1);
        let other = peer(2);

        detector.record_repair_attempt(&key, &p, now);
        detector.record_repair_attempt(&key, &other, now);
        detector.discard_peer_attempts(&p, [&key]);

        let snap = detector.snapshot();
        assert_eq!(snap.attempts_discarded, 1);
        assert_eq!(
            snap.tracked_edges, 1,
            "only the departing peer's edge is dropped"
        );

        // A comparison after the teardown has nothing to settle.
        detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, now);
        let snap = detector.snapshot();
        assert_eq!(
            snap.futile, 0,
            "a heal to a peer that left must not be settled by a comparison \
             made after it came back"
        );
        assert_eq!(snap.observations_unpaired, 1);

        // The surviving peer's edge is untouched.
        detector.record_repair_outcome(&key, &other, false, OutcomeEvidence::Verdict, now);
        assert_eq!(detector.snapshot().futile, 1);
    }

    /// Tearing down an at-threshold edge must release the live gauge, exactly
    /// as eviction does, or `edges_at_threshold` drifts upward forever.
    #[test]
    fn teardown_releases_the_at_threshold_gauge() {
        let detector = FutileRepairDetector::with_capacity(16);
        let now = t0();
        let key = contract(8);
        let p = peer(1);
        for _ in 0..QUARANTINE_THRESHOLD {
            detector.record_repair_attempt(&key, &p, now);
            detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, now);
        }
        assert_eq!(detector.snapshot().edges_at_threshold, 1);

        detector.discard_peer_attempts(&p, [&key]);
        let snap = detector.snapshot();
        assert_eq!(snap.edges_at_threshold, 0);
        assert_eq!(
            snap.would_quarantine, 1,
            "the crossing already happened and stays counted"
        );
        assert_eq!(
            snap.attempts_discarded, 0,
            "the last outcome settled the attempt, so there was nothing \
             outstanding to discard"
        );
    }

    /// HIGH-2: a verdict that is really the conservative default must not be
    /// counted as futility.
    ///
    /// Past `node::MAX_STALENESS_PROBES_PER_SUMMARIES` (32) byte-differing
    /// contracts in one `Summaries` message, `summary_indicates_stale_peer`
    /// defaults to STALE with no probe run. That frequency grows with peer
    /// breadth and node load, not with brokenness, so folding it into `futile`
    /// would make the headline number a load metric.
    ///
    /// Mutation that must fail this test: pass `OutcomeEvidence::Verdict` at
    /// the outcome sites regardless of how the verdict was reached — which is
    /// exactly the pre-fix behaviour, where `is_stale` alone was passed.
    #[test]
    fn a_defaulted_verdict_is_not_futility() {
        let detector = FutileRepairDetector::with_capacity(16);
        let now = t0();
        let key = contract(9);
        let p = peer(1);

        detector.record_repair_attempt(&key, &p, now);
        for _ in 0..QUARANTINE_THRESHOLD {
            // "stale", but only because the probe budget was spent.
            detector.record_repair_outcome(
                &key,
                &p,
                false,
                OutcomeEvidence::ProbeBudgetExhausted,
                now,
            );
        }
        for _ in 0..QUARANTINE_THRESHOLD {
            // "stale", but only because the contract's delta probe failed.
            detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::ProbeUnavailable, now);
        }

        let snap = detector.snapshot();
        assert_eq!(
            snap.futile, 0,
            "a default is not evidence that a repair failed"
        );
        assert_eq!(snap.would_quarantine, 0);
        assert_eq!(
            snap.outcomes_probe_budget_exhausted,
            u64::from(QUARANTINE_THRESHOLD),
            "budget-exhausted defaults get their own row so the headline is \
             readable against them"
        );
        assert_eq!(
            snap.outcomes_probe_unavailable,
            u64::from(QUARANTINE_THRESHOLD),
            "probe failures are a distinct cause from budget exhaustion"
        );
        assert_eq!(
            snap.observations_unpaired, 0,
            "an evidence-free comparison is its own class, not an unpaired one"
        );

        // The attempt is still outstanding: the first comparison that DOES
        // carry evidence settles it.
        detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, now);
        let snap = detector.snapshot();
        assert_eq!(
            snap.futile, 1,
            "a defaulted comparison must not consume the outstanding attempt"
        );
        assert_eq!(snap.attempts, 1, "one heal was emitted, so one attempt");
    }

    /// The evidence-free classes must not silently swallow a real convergence
    /// either — the streak is untouched in BOTH directions.
    #[test]
    fn a_defaulted_verdict_does_not_reset_a_streak() {
        let detector = FutileRepairDetector::with_capacity(16);
        let now = t0();
        let key = contract(10);
        let p = peer(1);

        for _ in 0..(QUARANTINE_THRESHOLD - 1) {
            detector.record_repair_attempt(&key, &p, now);
            detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, now);
        }
        // A "converged" reading with no evidence behind it must not clear the
        // streak that four real verdicts built.
        detector.record_repair_outcome(&key, &p, true, OutcomeEvidence::ProbeUnavailable, now);
        detector.record_repair_attempt(&key, &p, now);
        detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, now);

        assert_eq!(
            detector.snapshot().would_quarantine,
            1,
            "an evidence-free reading must move the streak in neither direction"
        );
    }

    #[test]
    fn repeated_attempts_without_an_outcome_are_counted_as_superseded() {
        let detector = FutileRepairDetector::with_capacity(16);
        let now = t0();
        let key = contract(11);
        let p = peer(1);

        detector.record_repair_attempt(&key, &p, now);
        detector.record_repair_attempt(&key, &p, now);
        detector.record_repair_attempt(&key, &p, now);
        let snap = detector.snapshot();
        assert_eq!(snap.attempts, 3);
        assert_eq!(snap.attempts_superseded, 2);
        assert_eq!(snap.futile, 0);
        assert_eq!(
            snap.evictions, 0,
            "re-recording an attempt on a tracked edge replaces its value; \
             that is not an eviction and must never be counted as one — \
             `note_eviction` decrements an unsigned gauge"
        );
    }

    /// Re-recording an attempt on an edge that is ALREADY at the threshold must
    /// not be mistaken for an eviction.
    ///
    /// `LruCache::push` returns the displaced entry for a plain replacement as
    /// well as for a capacity eviction, and `note_eviction` decrements
    /// `edges_at_threshold`, which is unsigned: charging a replacement as an
    /// eviction drives the gauge below the population it is counting and then
    /// wraps it to ~1.8e19, and inflates `evictions` /
    /// `evictions_losing_streak` — the two rows a reader is told to check
    /// FIRST to decide whether the counts are trustworthy. Today the `get_mut`
    /// fast path returns before `push` is reached, so the guard at the push
    /// site is what makes this safe structurally rather than by the ordering of
    /// two statements. This test states the invariant so a refactor of that
    /// fast path has something to break.
    #[test]
    fn re_recording_an_attempt_on_an_at_threshold_edge_is_not_an_eviction() {
        let detector = FutileRepairDetector::with_capacity(16);
        let now = t0();
        let key = contract(12);
        let p = peer(1);

        for _ in 0..QUARANTINE_THRESHOLD {
            detector.record_repair_attempt(&key, &p, now);
            detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, now);
        }
        assert_eq!(detector.snapshot().edges_at_threshold, 1);

        // The next heartbeat heals the same stuck edge again.
        detector.record_repair_attempt(&key, &p, now);

        let snap = detector.snapshot();
        assert_eq!(
            snap.evictions, 0,
            "replacing a tracked edge's value is not an eviction: {snap:?}"
        );
        assert_eq!(
            snap.evictions_losing_streak, 0,
            "nothing was forgotten, so the undercount signal must stay clean: \
             {snap:?}"
        );
        assert_eq!(
            snap.edges_at_threshold, 1,
            "the at-threshold gauge must survive re-healing a stuck edge: \
             {snap:?}"
        );
        assert_eq!(snap.tracked_edges, 1);
    }

    /// The ladder is a survival curve: each streak counts once per rung it
    /// reaches, so the series is monotonically non-increasing.
    #[test]
    fn ladder_is_a_monotone_survival_curve() {
        let detector = FutileRepairDetector::with_capacity(16);
        let now = t0();
        let p = peer(1);
        // Three edges with streaks of 1, 4 and 32.
        for (seed, streak) in [(20u8, 1u32), (21, 4), (22, 32)] {
            let key = contract(seed);
            for _ in 0..streak {
                detector.record_repair_attempt(&key, &p, now);
                detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, now);
            }
        }
        let ladder = detector.snapshot().ladder;
        // Rungs are 1, 2, 3, 4, 5, 8, 16, 32.
        assert_eq!(ladder, [3, 2, 2, 2, 1, 1, 1, 1]);
        for window in ladder.windows(2) {
            assert!(
                window[0] >= window[1],
                "survival curve must be non-increasing, got {ladder:?}"
            );
        }
    }

    /// LRU eviction is visible, not silent — the `ms_unt_age` lesson.
    #[test]
    fn eviction_is_observable() {
        let detector = FutileRepairDetector::with_capacity(2);
        let now = t0();
        let p = peer(1);

        // Build a streak on edge 30, then fill the second slot with a 0-streak
        // edge (31) and insert edge 32: tiered eviction must evict 0-streak 31
        // first (`evictions == 1`, `evictions_losing_streak == 0`).
        let victim = contract(30);
        detector.record_repair_attempt(&victim, &p, now);
        detector.record_repair_outcome(&victim, &p, false, OutcomeEvidence::Verdict, now);
        detector.record_repair_attempt(&contract(31), &p, now);
        let second = contract(32);
        detector.record_repair_attempt(&second, &p, now);
        let snap_mid = detector.snapshot();
        assert_eq!(snap_mid.tracked_edges, 2, "occupancy is capped");
        assert_eq!(snap_mid.evictions, 1);
        assert_eq!(
            snap_mid.evictions_losing_streak, 0,
            "0-streak edge must be evicted ahead of a streaked edge"
        );

        // Give edge 32 a streak too so both slots hold streaks, then insert
        // edge 33: LRU tie-break now evicts edge 30 and reports the lost streak.
        detector.record_repair_outcome(&second, &p, false, OutcomeEvidence::Verdict, now);
        detector.record_repair_attempt(&contract(33), &p, now);
        let snap = detector.snapshot();
        assert_eq!(snap.tracked_edges, 2, "occupancy is capped");
        assert_eq!(snap.evictions, 2);
        assert_eq!(
            snap.evictions_losing_streak, 1,
            "an evicted streak must be reported, or futility counts silently \
             undercount"
        );
    }

    /// An at-threshold edge evicted from the LRU must leave the live gauge,
    /// otherwise `edges_at_threshold` drifts upward forever.
    #[test]
    fn eviction_releases_the_at_threshold_gauge() {
        let detector = FutileRepairDetector::with_capacity(1);
        let now = t0();
        let p = peer(1);
        let victim = contract(40);
        for _ in 0..QUARANTINE_THRESHOLD {
            detector.record_repair_attempt(&victim, &p, now);
            detector.record_repair_outcome(&victim, &p, false, OutcomeEvidence::Verdict, now);
        }
        assert_eq!(detector.snapshot().edges_at_threshold, 1);
        detector.record_repair_attempt(&contract(41), &p, now);
        let snap = detector.snapshot();
        assert_eq!(snap.edges_at_threshold, 0);
        assert_eq!(
            snap.would_quarantine, 1,
            "the crossing already happened and stays counted"
        );
    }

    /// Distinct peers on the same contract are distinct edges: one peer failing
    /// to converge must not be charged to another that did.
    #[test]
    fn edges_are_per_peer_not_per_contract() {
        let detector = FutileRepairDetector::with_capacity(16);
        let now = t0();
        let key = contract(50);
        let stuck = peer(1);
        let healthy = peer(2);

        for _ in 0..QUARANTINE_THRESHOLD {
            detector.record_repair_attempt(&key, &stuck, now);
            detector.record_repair_outcome(&key, &stuck, false, OutcomeEvidence::Verdict, now);
            detector.record_repair_attempt(&key, &healthy, now);
            detector.record_repair_outcome(&key, &healthy, true, OutcomeEvidence::Verdict, now);
        }
        let snap = detector.snapshot();
        assert_eq!(snap.would_quarantine, 1);
        assert_eq!(snap.edges_at_threshold, 1);
        assert_eq!(snap.futile, u64::from(QUARANTINE_THRESHOLD));
        assert_eq!(snap.productive, u64::from(QUARANTINE_THRESHOLD));
    }

    #[test]
    fn snapshot_row_order_is_the_documented_wire_contract() {
        let snap = FutileRepairSnapshot {
            attempts: 1,
            futile: 2,
            productive: 3,
            observations_unpaired: 4,
            attempts_superseded: 5,
            attempts_discarded: 6,
            outcomes_probe_budget_exhausted: 7,
            outcomes_probe_unavailable: 8,
            outcomes_after_long_gap: 9,
            would_quarantine: 10,
            edges_at_threshold: 11,
            tracked_edges: 12,
            evictions: 13,
            evictions_losing_streak: 14,
            ladder: [0; LADDER_LEN],
            quarantine_suppressed: 99,
            outcomes_undelivered: 98,
            futile_undelivered_expired: 97,
        };
        assert_eq!(
            snap.to_row(),
            [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14]
        );
    }

    #[test]
    fn quarantine_suppresses_during_cooldown_and_backs_off_exponentially() {
        let detector = FutileRepairDetector::with_capacity(16);
        let mut now = t0();
        let key = contract(70);
        let p = peer(1);

        // Before reaching threshold, repairs are never suppressed.
        for _ in 0..(QUARANTINE_THRESHOLD - 1) {
            assert!(!detector.should_suppress_repair(&key, &p, now));
            detector.record_repair_attempt(&key, &p, now);
            detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, now);
        }
        assert!(!detector.should_suppress_repair(&key, &p, now));

        // 5th consecutive futile outcome activates initial 15-minute cooldown.
        detector.record_repair_attempt(&key, &p, now);
        detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, now);
        assert_eq!(
            quarantine_cooldown(QUARANTINE_THRESHOLD),
            QUARANTINE_INITIAL_COOLDOWN
        );

        let expected_bases = [
            Duration::from_secs(15 * 60),
            Duration::from_secs(30 * 60),
            Duration::from_secs(60 * 60),
            Duration::from_secs(120 * 60),
            Duration::from_secs(120 * 60),
        ];
        let mut suppressed_total = 0u64;
        for (i, expected_base) in expected_bases.into_iter().enumerate() {
            assert_eq!(
                quarantine_cooldown(QUARANTINE_THRESHOLD + i as u32),
                expected_base
            );
            let min_jittered = Duration::from_secs(
                expected_base.as_secs() * u64::from(QUARANTINE_JITTER_MIN_PCT) / 100,
            );
            let max_jittered = quarantine_cooldown_max_jittered(expected_base);
            // Still suppressed strictly inside the -20% lower jitter bound.
            assert!(detector.should_suppress_repair(
                &key,
                &p,
                now + min_jittered - Duration::from_secs(1),
            ));
            suppressed_total += 1;
            // Re-probe guaranteed allowed once +20% upper jitter bound elapses.
            now += max_jittered;
            assert!(!detector.should_suppress_repair(&key, &p, now));
            // Continued futility doubles the base cooldown up to QUARANTINE_MAX_COOLDOWN.
            detector.record_repair_attempt(&key, &p, now);
            detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, now);
        }
        let snap = detector.snapshot();
        assert_eq!(snap.quarantine_suppressed, suppressed_total);
        assert_eq!(snap.would_quarantine, 1);
        assert_eq!(snap.edges_at_threshold, 1);

        // Verify jitter produces spread across the [80%, 120%] range under GlobalRng.
        let _seed = crate::config::GlobalRng::seed_guard(0x5153_0001);
        let min_b = Duration::from_secs(
            QUARANTINE_INITIAL_COOLDOWN.as_secs() * u64::from(QUARANTINE_JITTER_MIN_PCT) / 100,
        );
        let max_b = quarantine_cooldown_max_jittered(QUARANTINE_INITIAL_COOLDOWN);
        let samples: HashSet<Duration> = (0..16)
            .map(|_| jittered_quarantine_cooldown(QUARANTINE_THRESHOLD))
            .collect();
        assert!(samples.iter().all(|d| *d >= min_b && *d <= max_b));
        assert!(
            samples.len() > 1,
            "jittered cooldowns must spread across multiple values to avoid lockstep"
        );
    }

    #[test]
    fn converged_verdict_clears_quarantine_even_without_pending_attempt() {
        let detector = FutileRepairDetector::with_capacity(16);
        let now = t0();
        let key = contract(71);
        let p = peer(1);

        for _ in 0..QUARANTINE_THRESHOLD {
            detector.record_repair_attempt(&key, &p, now);
            detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, now);
        }
        assert!(detector.should_suppress_repair(&key, &p, now + Duration::from_secs(60)));
        assert_eq!(detector.snapshot().edges_at_threshold, 1);

        // No pending attempt is outstanding (heals are suppressed), yet a real
        // converged verdict (for example after a live UPDATE converged the edge)
        // must lift quarantine immediately while preserving unpaired accounting.
        detector.record_repair_outcome(
            &key,
            &p,
            true,
            OutcomeEvidence::Verdict,
            now + Duration::from_secs(120),
        );
        assert!(
            !detector.should_suppress_repair(&key, &p, now + Duration::from_secs(120)),
            "live convergence must lift quarantine immediately"
        );
        let snap = detector.snapshot();
        assert_eq!(snap.edges_at_threshold, 0);
        assert_eq!(snap.observations_unpaired, 1);

        // Must require a full QUARANTINE_THRESHOLD streak again to re-quarantine.
        for _ in 0..(QUARANTINE_THRESHOLD - 1) {
            detector.record_repair_attempt(&key, &p, now + Duration::from_secs(180));
            detector.record_repair_outcome(
                &key,
                &p,
                false,
                OutcomeEvidence::Verdict,
                now + Duration::from_secs(180),
            );
        }
        assert!(!detector.should_suppress_repair(&key, &p, now + Duration::from_secs(180)));
    }

    /// Prerequisite 1 (#5153): a single peer flooding fresh contracts hits its
    /// own per-peer cap and evicts only its own entries, leaving other peers'
    /// streaks and quarantines untouched.
    #[test]
    fn per_peer_cap_prevents_one_peer_from_evicting_other_peers_streaks() {
        let detector = FutileRepairDetector::with_limits(16, 4);
        let now = t0();
        let victim_peer = peer(1);
        let attacker = peer(2);
        let stuck_contract = contract(80);

        for _ in 0..QUARANTINE_THRESHOLD {
            detector.record_repair_attempt(&stuck_contract, &victim_peer, now);
            detector.record_repair_outcome(
                &stuck_contract,
                &victim_peer,
                false,
                OutcomeEvidence::Verdict,
                now,
            );
        }
        assert!(detector.should_suppress_repair(&stuck_contract, &victim_peer, now));

        // Attacker creates 50 distinct contracts, far exceeding both per_peer (4)
        // and global (16) caps.
        for seed in 100..150u8 {
            detector.record_repair_attempt(&contract(seed), &attacker, now);
        }

        // Victim peer's quarantined edge must survive intact.
        assert!(
            detector.should_suppress_repair(&stuck_contract, &victim_peer, now),
            "one peer flooding contracts must never evict another peer's quarantine"
        );
        let snap = detector.snapshot();
        assert_eq!(snap.edges_at_threshold, 1);
        assert_eq!(
            snap.tracked_edges, 5,
            "1 victim edge + 4 capped attacker edges"
        );
        assert_eq!(snap.evictions, 46);
    }

    /// Prerequisite 1 (#5153): when global capacity fills across multiple peers,
    /// eviction targets the peer holding the largest share of edges, and within
    /// a peer non-quarantined entries are evicted before actively quarantined ones.
    #[test]
    fn global_eviction_targets_heaviest_peer_and_protects_active_quarantine() {
        let detector = FutileRepairDetector::with_limits(6, 4);
        let now = t0();
        let heavy_peer = peer(1);
        let light_peer = peer(2);
        let third_peer = peer(3);

        // Light peer gets 1 quarantined edge.
        let light_stuck = contract(90);
        for _ in 0..QUARANTINE_THRESHOLD {
            detector.record_repair_attempt(&light_stuck, &light_peer, now);
            detector.record_repair_outcome(
                &light_stuck,
                &light_peer,
                false,
                OutcomeEvidence::Verdict,
                now,
            );
        }

        // Heavy peer gets 1 quarantined edge plus 3 non-quarantined edges (4 total).
        let heavy_stuck = contract(91);
        for _ in 0..QUARANTINE_THRESHOLD {
            detector.record_repair_attempt(&heavy_stuck, &heavy_peer, now);
            detector.record_repair_outcome(
                &heavy_stuck,
                &heavy_peer,
                false,
                OutcomeEvidence::Verdict,
                now,
            );
        }
        for seed in 92..95u8 {
            detector.record_repair_attempt(&contract(seed), &heavy_peer, now);
        }
        // Even if heavy_peer floods more of its own contracts, its own actively
        // quarantined edge is preserved ahead of non-quarantined filler edges.
        for seed in 95..100u8 {
            detector.record_repair_attempt(&contract(seed), &heavy_peer, now);
        }
        assert!(
            detector.should_suppress_repair(&heavy_stuck, &heavy_peer, now),
            "peer must not flush its own active quarantine with filler contracts"
        );

        // Third peer adds 2 edges, crossing global_capacity (6 -> 7): eviction
        // must come from heavy_peer (4 edges), leaving light_peer (1 edge) intact.
        detector.record_repair_attempt(&contract(200), &third_peer, now);
        detector.record_repair_attempt(&contract(201), &third_peer, now);

        assert!(detector.should_suppress_repair(&light_stuck, &light_peer, now));
        assert!(detector.should_suppress_repair(&heavy_stuck, &heavy_peer, now));
        assert_eq!(detector.snapshot().tracked_edges, 6);
        assert_eq!(detector.snapshot().edges_at_threshold, 2);
    }

    #[test]
    fn pending_repair_contracts_returns_only_edges_with_outstanding_attempts() {
        let detector = FutileRepairDetector::with_capacity(16);
        let now = t0();
        let p1 = peer(1);
        let p2 = peer(2);
        let c1 = contract(101);
        let c2 = contract(102);
        let c3 = contract(103);

        assert!(detector.pending_repair_contracts(&p1).is_empty());

        detector.record_repair_attempt(&c1, &p1, now);
        detector.record_repair_attempt(&c2, &p1, now);
        detector.record_repair_attempt(&c3, &p2, now);
        // Settle c2 on p1 so only c1 remains pending for p1.
        detector.record_repair_outcome(&c2, &p1, false, OutcomeEvidence::Verdict, now);

        let p1_pending = detector.pending_repair_contracts(&p1);
        assert_eq!(p1_pending.len(), 1);
        assert!(p1_pending.contains(&c1));
        assert!(!p1_pending.contains(&c2));

        let p2_pending = detector.pending_repair_contracts(&p2);
        assert_eq!(p2_pending.len(), 1);
        assert!(p2_pending.contains(&c3));
    }

    #[test]
    fn eviction_protects_mid_streak_and_expired_cooldown_ahead_of_zero_streak_filler() {
        let detector = FutileRepairDetector::with_limits(16, 4);
        let now = t0();
        let p = peer(1);
        let mid_streak = contract(110);
        let expired_q = contract(111);

        // Build streak = 3 on mid_streak and full quarantine on expired_q.
        for _ in 0..3 {
            detector.record_repair_attempt(&mid_streak, &p, now);
            detector.record_repair_outcome(&mid_streak, &p, false, OutcomeEvidence::Verdict, now);
        }
        for _ in 0..QUARANTINE_THRESHOLD {
            detector.record_repair_attempt(&expired_q, &p, now);
            detector.record_repair_outcome(&expired_q, &p, false, OutcomeEvidence::Verdict, now);
        }

        // Advance past expired_q's max jittered initial cooldown so it is
        // awaiting re-probe (at_threshold == true, is_actively_quarantined == false),
        // then flood 20 zero-streak filler contracts.
        let later = now
            + quarantine_cooldown_max_jittered(QUARANTINE_INITIAL_COOLDOWN)
            + Duration::from_secs(1);
        for seed in 120..140u8 {
            detector.record_repair_attempt(&contract(seed), &p, later);
        }

        // Both mid_streak and expired_q must have survived zero-streak filler!
        // One more futile attempt on expired_q advances streak 5 -> 6 (30m base,
        // >= 24m with -20% jitter, strictly > 18m max of 15m base).
        assert!(detector.try_begin_repair_attempt(&expired_q, &p, later, false));
        detector.record_state_delivered(&expired_q, &p);
        detector.record_repair_outcome(&expired_q, &p, false, OutcomeEvidence::Verdict, later);
        assert!(
            detector.should_suppress_repair(
                &expired_q,
                &p,
                later
                    + quarantine_cooldown_max_jittered(QUARANTINE_INITIAL_COOLDOWN)
                    + Duration::from_secs(1),
            ),
            "expired-cooldown quarantine must keep its backoff streak across filler flood"
        );
        // Two more futile outcomes on mid_streak reach QUARANTINE_THRESHOLD (3 -> 5).
        for _ in 0..2 {
            detector.record_repair_attempt(&mid_streak, &p, later);
            detector.record_repair_outcome(&mid_streak, &p, false, OutcomeEvidence::Verdict, later);
        }
        assert!(
            detector.should_suppress_repair(&mid_streak, &p, later),
            "mid-streak edge must survive zero-streak filler flood and reach quarantine"
        );
        assert_eq!(detector.snapshot().edges_at_threshold, 2);

        // Direct tier ordering with ZERO 0-streak entries, deliberately placing
        // each expected lower-tier victim at MRU so plain LRU eviction fails:
        // active_quarantine > expired_cooldown > mid_streak.
        let tiered = FutileRepairDetector::with_limits(3, 3);
        let c_mid = contract(141);
        let c_exp = contract(142);
        let c_act = contract(143);
        let c_new = contract(144);
        let c_new2 = contract(145);
        // Populate LRU -> MRU: [c_exp, c_act, c_mid] so c_mid is MRU!
        for _ in 0..QUARANTINE_THRESHOLD {
            tiered.record_repair_attempt(&c_exp, &p, now);
            tiered.record_repair_outcome(&c_exp, &p, false, OutcomeEvidence::Verdict, now);
        }
        let t_late = now
            + quarantine_cooldown_max_jittered(QUARANTINE_INITIAL_COOLDOWN)
            + Duration::from_secs(1);
        for _ in 0..QUARANTINE_THRESHOLD {
            tiered.record_repair_attempt(&c_act, &p, t_late);
            tiered.record_repair_outcome(&c_act, &p, false, OutcomeEvidence::Verdict, t_late);
        }
        for _ in 0..2 {
            tiered.record_repair_attempt(&c_mid, &p, t_late);
            tiered.record_repair_outcome(&c_mid, &p, false, OutcomeEvidence::Verdict, t_late);
        }
        // Full at 3 edges (LRU -> MRU: [c_exp, c_act, c_mid]). Inserting c_new
        // must evict MRU c_mid ahead of LRU c_exp (proving expired_cooldown > mid_streak).
        tiered.record_repair_attempt(&c_new, &p, t_late);
        assert_eq!(tiered.snapshot().edges_at_threshold, 2);
        // Make c_new active-quarantined, then promote c_exp to MRU (LRU -> MRU:
        // [c_act, c_new, c_exp]) without altering its expired state. Inserting
        // c_new2 must evict MRU c_exp ahead of LRU c_act (proving active_quarantine > expired_cooldown).
        for _ in 0..QUARANTINE_THRESHOLD {
            tiered.record_repair_attempt(&c_new, &p, t_late);
            tiered.record_repair_outcome(&c_new, &p, false, OutcomeEvidence::Verdict, t_late);
        }
        assert_eq!(tiered.snapshot().edges_at_threshold, 3);
        assert!(!tiered.should_suppress_repair(&c_exp, &p, t_late));
        tiered.record_repair_attempt(&c_new2, &p, t_late);
        assert!(tiered.should_suppress_repair(&c_act, &p, t_late));
        assert!(tiered.should_suppress_repair(&c_new, &p, t_late));
        assert_eq!(tiered.snapshot().edges_at_threshold, 2);
    }

    #[test]
    fn paired_productive_recovery_clears_active_quarantine_and_allows_re_quarantine() {
        let detector = FutileRepairDetector::with_capacity(16);
        let now = t0();
        let key = contract(150);
        let p = peer(1);

        for _ in 0..QUARANTINE_THRESHOLD {
            detector.record_repair_attempt(&key, &p, now);
            detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, now);
        }
        assert_eq!(detector.snapshot().would_quarantine, 1);
        assert_eq!(detector.snapshot().edges_at_threshold, 1);

        // Post-cooldown re-probe attempt succeeds (paired productive recovery).
        let after_cooldown = now + quarantine_cooldown_max_jittered(QUARANTINE_INITIAL_COOLDOWN);
        assert!(detector.try_begin_repair_attempt(&key, &p, after_cooldown, false));
        detector.record_repair_outcome(&key, &p, true, OutcomeEvidence::Verdict, after_cooldown);

        assert!(!detector.should_suppress_repair(&key, &p, after_cooldown));
        let snap = detector.snapshot();
        assert_eq!(snap.productive, 1);
        assert_eq!(snap.edges_at_threshold, 0);

        // Reaching threshold a second time requires a full streak and bumps would_quarantine to 2.
        for _ in 0..(QUARANTINE_THRESHOLD - 1) {
            assert!(detector.try_begin_repair_attempt(&key, &p, after_cooldown, false));
            detector.record_state_delivered(&key, &p);
            detector.record_repair_outcome(
                &key,
                &p,
                false,
                OutcomeEvidence::Verdict,
                after_cooldown,
            );
        }
        assert!(!detector.should_suppress_repair(&key, &p, after_cooldown));
        assert!(detector.try_begin_repair_attempt(&key, &p, after_cooldown, false));
        detector.record_state_delivered(&key, &p);
        detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, after_cooldown);
        assert!(detector.should_suppress_repair(&key, &p, after_cooldown));
        assert_eq!(detector.snapshot().would_quarantine, 2);
        assert_eq!(detector.snapshot().edges_at_threshold, 1);
    }

    #[test]
    fn at_threshold_in_flight_reprobe_suppresses_concurrent_and_unsettled_retries() {
        let detector = FutileRepairDetector::with_capacity(16);
        let now = t0();
        let key = contract(151);
        let p = peer(1);

        for _ in 0..QUARANTINE_THRESHOLD {
            detector.record_repair_attempt(&key, &p, now);
            detector.record_repair_outcome(&key, &p, false, OutcomeEvidence::Verdict, now);
        }

        let after_cooldown = now + quarantine_cooldown_max_jittered(QUARANTINE_INITIAL_COOLDOWN);
        // First re-probe after cooldown is admitted, and delivered (#6574: an
        // undelivered re-probe does not suppress; see
        // `an_undelivered_re_probe_does_not_block_the_edge`).
        assert!(detector.try_begin_repair_attempt(&key, &p, after_cooldown, false));
        detector.record_state_delivered(&key, &p);
        // Concurrent or sequential retry while that re-probe is unsettled
        // (including after ProbeBudgetExhausted / ProbeUnavailable) is suppressed
        // within REPROBE_INFLIGHT_SUPPRESSION_TTL.
        assert!(detector.should_suppress_repair(&key, &p, after_cooldown));
        assert!(!detector.try_begin_repair_attempt(&key, &p, after_cooldown, false));
        detector.record_repair_outcome(
            &key,
            &p,
            false,
            OutcomeEvidence::ProbeBudgetExhausted,
            after_cooldown,
        );
        assert!(!detector.try_begin_repair_attempt(&key, &p, after_cooldown, false));
        assert!(detector.should_suppress_repair(
            &key,
            &p,
            after_cooldown + REPROBE_INFLIGHT_SUPPRESSION_TTL - Duration::from_secs(1),
        ));
        // Once REPROBE_INFLIGHT_SUPPRESSION_TTL elapses with no verdict,
        // suppression MUST expire so another re-probe is admitted (bounded TTL).
        let after_ttl = after_cooldown + REPROBE_INFLIGHT_SUPPRESSION_TTL;
        assert!(
            !detector.should_suppress_repair(&key, &p, after_ttl),
            "in-flight re-probe suppression must expire after REPROBE_INFLIGHT_SUPPRESSION_TTL"
        );
        assert!(detector.try_begin_repair_attempt(&key, &p, after_ttl, false));
        // bypass_quarantine = true (verify_soon) is still permitted immediately.
        assert!(detector.try_begin_repair_attempt(&key, &p, after_ttl, true));
        assert_eq!(detector.snapshot().quarantine_suppressed, 4);
    }

    #[test]
    fn discard_peer_clears_entire_peer_bucket_and_releases_gauges() {
        let detector = FutileRepairDetector::with_capacity(16);
        let now = t0();
        let departing = peer(1);
        let staying = peer(2);
        let c1 = contract(160);
        let c2 = contract(161);

        for _ in 0..QUARANTINE_THRESHOLD {
            detector.record_repair_attempt(&c1, &departing, now);
            detector.record_repair_outcome(&c1, &departing, false, OutcomeEvidence::Verdict, now);
        }
        detector.record_repair_attempt(&c2, &departing, now);
        detector.record_repair_attempt(&c1, &staying, now);
        assert_eq!(detector.snapshot().tracked_edges, 3);
        assert_eq!(detector.snapshot().edges_at_threshold, 1);

        detector.discard_peer(&departing);
        let snap = detector.snapshot();
        assert_eq!(snap.tracked_edges, 1);
        assert_eq!(snap.edges_at_threshold, 0);
        assert_eq!(snap.attempts_discarded, 1);
        assert!(!detector.should_suppress_repair(&c1, &departing, now));
        assert_eq!(detector.pending_repair_contracts(&staying).len(), 1);
    }

    #[test]
    fn evict_from_heaviest_peer_breaks_ties_toward_lru_and_removes_emptied_peer() {
        let detector = FutileRepairDetector::with_limits(2, 2);
        let now = t0();
        let p_old = peer(1);
        let p_new = peer(2);
        let p_third = peer(3);

        // p_old and p_new tie at 1 edge each; p_old is LRU.
        detector.record_repair_attempt(&contract(170), &p_old, now);
        detector.record_repair_attempt(&contract(171), &p_new, now);
        // Inserting p_third evicts p_old's single edge and removes p_old cleanly.
        detector.record_repair_attempt(&contract(172), &p_third, now);

        assert!(detector.pending_repair_contracts(&p_old).is_empty());
        assert_eq!(detector.pending_repair_contracts(&p_new).len(), 1);
        assert_eq!(detector.pending_repair_contracts(&p_third).len(), 1);
        assert_eq!(detector.snapshot().tracked_edges, 2);
        assert_eq!(detector.snapshot().evictions, 1);
    }

    /// The five outcome rows must partition every outcome observation, which is
    /// what lets a reader check the headline against the rows that qualify it.
    #[test]
    fn outcome_rows_partition_every_observation() {
        let detector = FutileRepairDetector::with_capacity(16);
        let now = t0();
        let p = peer(1);
        let mut observations = 0u64;

        for (seed, converged, evidence) in [
            (60u8, false, OutcomeEvidence::Verdict),
            (61, true, OutcomeEvidence::Verdict),
            (62, false, OutcomeEvidence::ProbeBudgetExhausted),
            (63, false, OutcomeEvidence::ProbeUnavailable),
        ] {
            let key = contract(seed);
            detector.record_repair_attempt(&key, &p, now);
            for _ in 0..3 {
                detector.record_repair_outcome(&key, &p, converged, evidence, now);
                observations += 1;
            }
        }

        let snap = detector.snapshot();
        assert_eq!(
            snap.futile
                + snap.productive
                + snap.observations_unpaired
                + snap.outcomes_probe_budget_exhausted
                + snap.outcomes_probe_unavailable
                + snap.outcomes_undelivered,
            observations,
            "every call to record_repair_outcome must land in exactly one of \
             the six outcome rows: {snap:?}"
        );
    }
}
