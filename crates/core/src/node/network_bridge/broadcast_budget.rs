//! Per-contract outbound broadcast byte budget (#5057).
//!
//! Any third-party WASM contract can impose unbounded outbound broadcast cost
//! on its co-hosts, either accidentally (broken `get_state_delta`, non-converging
//! merge, or frequently republished multi-MB web containers) or deliberately.
//! Cost-pressure eviction (#4861) only acts on zero-demand contracts so it
//! cannot break live subscribed apps.
//!
//! This module enforces a non-destructive per-contract token bucket on actual
//! wire broadcast bytes, independent of subscriber count and independent of
//! whether the contract labels its payload a delta or full state:
//!
//! - When a contract has credit (`tokens >= 0`), its queued legs send normally.
//! - When a contract commits bytes to the wire, its bucket is debited by the
//!   exact wire length (`tokens` may go negative down to `-MAX_DEBT_BYTES` so
//!   a legitimate state larger than the burst never deadlocks).
//! - While `tokens < 0`, `BroadcastQueue::pop_ready` skips that contract's legs
//!   (except small ones, see the next bullet) without blocking healthy
//!   contracts in the same lane. Because
//!   `BroadcastQueue` holds at most one pending entry per `(contract, peer)`,
//!   any newer updates arriving while deferred overwrite the queued state in
//!   place (`SkipSuperseded`) and coalesce automatically into a single send
//!   once tokens refill.
//! - Small-leg fast path (#6841): while `tokens < 0`, a leg whose queued state
//!   is at most [`SMALL_LEG_BYTES`] may still go, one at a time per contract,
//!   against a separate per-contract allowance ([`SMALL_LEG_BURST_BYTES`]
//!   burst, [`SMALL_LEG_RATE_BYTES_PER_SEC`] refill). The allowance is charged
//!   the leg's real wire bytes in full, so an oversize leg closes the fast
//!   path until repaid; anything beyond `SMALL_LEG_BYTES` (a larger state
//!   substituted at send time, a large summary) is also charged to the main
//!   bucket so it is paced like any large leg. Over any window of `t`
//!   seconds a contract therefore sends at most `burst + rate x t` bytes this
//!   way plus one leg. That leg is normally small, but a state written after
//!   admission and substituted at send time can make it a full state: it is
//!   charged after the fact, and both clamps sit at `-MAX_DEBT_BYTES`, so
//!   this can happen once per repayment of the allowance (up to about 28 h
//!   for a maximum-size state). A leg within `SMALL_LEG_BYTES` on the wire
//!   never touches the main bucket, so large legs are paced exactly as before.
//!   Without it, a tombstone queued behind one 5 MB leg on a 100 KB/s relay
//!   waited out the whole debt, about 20 minutes.
//! - Idle share (#6854): while no other queued leg may be sent and the node's
//!   other traffic has recently used less than half its upload cap, ONE leg at
//!   a time of a contract in debt may still go, against a single node-wide
//!   allowance that refills at [`IDLE_UPLINK_SHARE`] of the cap. Legs sent this
//!   way are not part of that other traffic. Contracts share it equally by
//!   bytes: the turn goes to the one that has used the fewest. Without the
//!   share a relay with an idle uplink sat on a 5 MB leg for about 20 minutes.
//!   The allowance is shared, so creating contracts does not enlarge it. A leg
//!   to a slow reader stops counting as the one in progress after
//!   `STREAM_PERMIT_HOLD`, so such legs can overlap; the allowance still bounds
//!   their bytes. See [`IdleShare`].
//! - When a contract has spent over half its burst (`tokens < burst / 2`) or
//!   when admitting another leg could overshoot remaining tokens based on its
//!   queued `state_size`, at most one un-debited leg probes at a time so a
//!   large or near-zero contract cannot launch a full lane of concurrent sends
//!   before the first leg debits its wire bytes.
//! - Pacing is enforced in the production `BroadcastQueue` only; the inline
//!   `simulation_tests` fan-out (`p2p_protoc/broadcast.rs`) does not consult
//!   the budget so deterministic convergence sims are not stalled on token
//!   refill windows.

#![cfg_attr(feature = "simulation_tests", allow(dead_code))]

#[cfg(test)]
use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use dashmap::DashMap;
use freenet_stdlib::prelude::ContractInstanceId;
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::transport::global_bandwidth::GlobalBandwidthManager;
use crate::util::time_source::DynTimeSource;

/// Share of the node's configured upload cap (#6375 / #6465) that one
/// contract's sustained broadcast budget refills at (#6583). The rate is a
/// quantity the node controls, never one the contract can raise: a contract
/// choosing a larger state gets the same rate.
///
/// At the default 1 MB/s peer cap this is 20,000 B/s, so a relay that ends
/// 50 MiB in debt (one maximum-size leg) is clear again in about 44 minutes,
/// where the former flat 4 KiB/s took about 3.6 hours (#6592). The share
/// binds for caps between about 200 KiB/s and 1.6 MB/s; below that the 4 KiB/s
/// floor does, above it the 32 KiB/s ceiling. `NODE_CAP_SINGLE_CONTRACT_SHARE`
/// binds between about 2.5 KiB/s and 20 KiB/s, and
/// `MIN_CONTRACT_BUDGET_BYTES_PER_SEC` below that.
///
/// The bound is per contract, not per node: about 50 contracts paced at the
/// same time can claim a default peer's whole uplink (about 250 at the former
/// 4 KiB/s). The offline replay of live traffic behind this choice is in
/// PR #6628 (which implemented #6583).
pub(crate) const NODE_CAP_CONTRACT_RATE_SHARE: f64 = 0.02;

/// Lower floor on the cap-derived rate: 4 KiB/s (~14.7 MB/h, ~350 MB/day per
/// contract per node), the flat rate #5057 shipped with. It applies to caps
/// below 200 KiB/s, except that `NODE_CAP_SINGLE_CONTRACT_SHARE` takes a cap
/// below about 20 KiB/s under it (`total-bandwidth-limit` has no minimum).
pub(crate) const CONTRACT_BUDGET_FLOOR_BYTES_PER_SEC: f64 = 4.0 * 1024.0;

/// Sustained per-contract rate on a node WITHOUT an upload cap, and the
/// ceiling for a capped one: 32 KiB/s (~2.8 GB/day per contract per node).
/// Applying it to capped nodes too means that setting a cap never gives a
/// contract a higher rate of its own than an uncapped node would. (The idle
/// share, [`IDLE_UPLINK_SHARE`], does grow with the cap.)
///
/// "Without an upload cap" means no total cap: gateways, hosted-mode servers,
/// `total-bandwidth-limit = 0`, and a peer that set only the per-connection
/// `bandwidth-limit` (`NetworkApiConfig::effective_total_bandwidth_limit`).
/// A per-connection limit bounds each connection, not the node's total
/// uplink, so there is no total for the share to be taken from.
pub(crate) const UNCAPPED_CONTRACT_BUDGET_BYTES_PER_SEC: f64 = 32.0 * 1024.0;

/// Default per-contract burst capacity: 64 MiB, about 11 full-state legs of a
/// 5.5 MB web container.
///
/// Web containers always send full state (a delta is impractical for them),
/// so one republish costs `state_size` per co-host. With the former 2 MiB
/// burst a single 5.5 MB republish could reach one co-host per ~23 minutes
/// per node, serially, so an update took hours to spread (#6574). 64 MiB lets
/// an occasional republish reach every co-host immediately. A contract
/// republishing continuously is still paced to the sustained rate (see
/// [`NODE_CAP_CONTRACT_RATE_SHARE`]): a full refill takes about 56 minutes at
/// the default peer's 20,000 B/s and about 34 minutes uncapped. The one-shot
/// exposure grows from 2 MiB to 64 MiB per contract per node (plus one leg,
/// which could already be up to `MAX_STATE_SIZE`).
/// This is the burst of a node WITHOUT an upload cap; a capped node's burst
/// is sized from its uplink instead (see `BURST_UPLINK_SECONDS`).
pub(crate) const DEFAULT_CONTRACT_BURST_BYTES: f64 = 64.0 * 1024.0 * 1024.0;

/// Maximum share of a node's configured upload cap (#6375 / #6465) that any
/// single contract's sustained broadcast budget may claim.
pub(crate) const NODE_CAP_SINGLE_CONTRACT_SHARE: f64 = 0.20;

/// Hard lower floor on sustained per-contract rate (512 B/s) so a low upload
/// cap can never divide by zero or freeze convergence.
pub(crate) const MIN_CONTRACT_BUDGET_BYTES_PER_SEC: f64 = 512.0;

/// Burst capacity, in seconds of sustained rate, on a node with no upload cap:
/// 16384 s * 4 KiB/s = 64 MiB, so any uncapped rate of at least the floor gets
/// the full [`DEFAULT_CONTRACT_BURST_BYTES`]. Only a test budget built with a
/// smaller rate gets a proportionally smaller burst.
const BURST_SECONDS: f64 = DEFAULT_CONTRACT_BURST_BYTES / CONTRACT_BUDGET_FLOOR_BYTES_PER_SEC;

/// On a node with an upload cap, one contract's burst may use at most this
/// many seconds of the node's WHOLE uplink, or the pre-#6574 burst
/// (`LEGACY_BURST_SECONDS` of the per-contract rate) if that is larger: at a
/// 20 KiB/s cap that floor is 2 MiB, about 102 s. Without it the 64 MiB burst
/// would occupy a 20 KiB/s uplink for about 55 minutes, because the
/// per-contract rate sits at its 4 KiB/s floor for any cap between 20 and
/// 200 KiB/s.
const BURST_UPLINK_SECONDS: f64 = 100.0;

/// Floor for a capped node's burst, in seconds of its per-contract rate: the
/// pre-#6574 scaling (2 MiB at the 4 KiB/s floor), so no capped node gets a
/// smaller burst than it had before.
const LEGACY_BURST_SECONDS: f64 = 512.0;

/// Hard ceiling on negative token debt per contract (50 MiB, matching
/// `MAX_STATE_SIZE`). Prevents unbounded debt accumulation while still letting
/// any valid single state send once its bucket reaches zero.
const MAX_DEBT_BYTES: f64 = 50.0 * 1024.0 * 1024.0;

/// Largest leg (estimated by its queued state size) that may use the
/// small-leg fast path while its contract is in debt (#6841).
///
/// The budget debits a leg after it is sent, so the NEXT leg of the contract
/// pays for it. Without a fast path an 8-byte tombstone queued behind one
/// 5 MB leg on a relay capped at 100 KB/s (4096 B/s per contract) waits the
/// whole 5 MB of debt, about 20 minutes, although its own cost is
/// negligible. A leg at most this size is admitted while the contract is in
/// debt if the contract's separate small-leg allowance is positive and no
/// other fast-path leg of the contract is in flight; it debits that
/// allowance by its real wire bytes, not the main bucket, so the pacing of
/// large legs is unchanged.
///
/// The size is only an admission estimate: the wire message also carries the
/// sender's summary and fan-out list, and the send may substitute a newer
/// stored state. The allowance is therefore charged the full wire bytes,
/// wire bytes beyond this size are also charged to the main bucket, and
/// fast-path legs are serialized per contract so each is charged before the
/// next is admitted.
pub(crate) const SMALL_LEG_BYTES: usize = 4 * 1024;

/// Burst of the per-contract small-leg allowance: sixteen maximum-size small
/// legs, enough to fan a tombstone or a small state out to a relay's
/// co-hosts at once even with a wide fan-out list on each leg. Small next to
/// the main bucket's burst (at least `512 s x rate`: 256 KiB at the lowest
/// rate, 2 MiB from the usual 4 KiB/s floor).
pub(crate) const SMALL_LEG_BURST_BYTES: f64 = 64.0 * 1024.0;

/// Refill rate of the per-contract small-leg allowance. This bounds what a
/// contract that keeps itself in debt can send through the fast path: at
/// most `SMALL_LEG_BURST_BYTES + SMALL_LEG_RATE_BYTES_PER_SEC x t` bytes over
/// any window of `t` seconds (plus one leg), on top of its main-bucket
/// pacing: an eighth of the usual 4 KiB/s floor, and equal to the main rate
/// of a node capped so low that its per-contract rate sits at
/// [`MIN_CONTRACT_BUDGET_BYTES_PER_SEC`] (so at most doubling that contract's
/// combined rate). The bound is per contract per node, like the main bucket:
/// if every one of the `MAX_TRACKED` contracts were in debt and sending small
/// states the aggregate could reach about 2 MiB/s after a one-off 256 MiB of
/// bursts (each contract must first spend its own main burst to get into
/// debt), which the node's own egress cap still bounds. A contract that moves
/// from the overflow bucket to its own bucket can use both allowances once.
pub(crate) const SMALL_LEG_RATE_BYTES_PER_SEC: f64 = 512.0;

/// Share of the node's upload cap at which the idle share (#6854) refills, and
/// the recent rate of all other sending, as a share of the cap, below which the
/// uplink counts as idle. One number for both, so the idle share plus the
/// traffic it yields to fit in the cap.
///
/// This is what contracts already over their own budget can add, all together,
/// by updating without pause: about 43 GB a day on a default 1 MB/s peer. The
/// operator chooses the cap, so a peer with a larger one lends more.
///
/// Besides bytes, an idle leg occupies one of the large lane's two permits for
/// up to `STREAM_PERMIT_HOLD`, so large legs of contracts within their budget
/// that arrive meanwhile share the other.
///
/// Turns are by bytes, not by leg (start-time fair queueing): contracts that
/// keep legs waiting get equal bytes, so one with 600 KB legs gets one turn for
/// about twelve of one with 50 KB legs. A leg is never split, so a contract may
/// still wait for one maximum-size leg of each other contract in debt, and
/// after such a leg of its own until the others have caught up. Contracts that
/// fall into debt meanwhile go first too, but each must spend its whole burst
/// to get there.
pub(crate) const IDLE_UPLINK_SHARE: f64 = 0.5;

/// A leg counts as at least this share of the idle rate for the time it held
/// the idle slot, whatever it sent. Others wait meanwhile, so without this a
/// contract whose legs are slow and send little or nothing (an offer that times
/// out, a peer that stops reading) would keep the turn for as long as it had
/// legs. Low enough that most legs count as their bytes only: at the default
/// 1 MB/s cap, a 50 KB leg that holds the slot for up to a second.
const IDLE_HOLD_CHARGE_SHARE: f64 = 0.1;

/// Upload cap assumed for the idle share on a node without a total cap: the
/// default peer cap. Such a node's real uplink is unknown, so it lends what a
/// default peer lends and no more.
const UNCAPPED_IDLE_BASIS_BYTES_PER_SEC: usize = crate::config::DEFAULT_PEER_TOTAL_BANDWIDTH_LIMIT;

/// Shortest interval over which the sending rate is measured to decide whether
/// the uplink is idle.
const UPLINK_WINDOW: Duration = Duration::from_secs(2);

/// A measurement that began longer ago than this is not averaged: over a long
/// gap, a burst that is still running would look idle. It counts as idle only
/// if the whole gap's bytes, sent within one [`UPLINK_WINDOW`], would. Longer
/// than [`MAX_WAKE_POLL_INTERVAL`], so a waiting lane's own polling completes
/// a measurement in time, except while an idle leg is being sent.
const UPLINK_WINDOW_MAX: Duration = Duration::from_secs(10);

/// What a leg takes on the wire for packet headers, as a share of the bytes it
/// is charged. Measured at 3.3% for 48 KB legs on an isolated test network.
const PACKET_OVERHEAD_SHARE: f64 = 0.05;

/// Cap on the sleep duration returned to `drain_lane` for a paced contract.
/// Ensures that raising or clearing the node's live upload cap in the
/// dashboard takes effect within a few seconds without cross-module notify
/// plumbing.
pub(crate) const MAX_WAKE_POLL_INTERVAL: Duration = Duration::from_secs(5);

/// Lower bound on any non-ready wait duration so sub-millisecond floating-point
/// rounding can never return `Duration::ZERO` and busy-spin `drain_lane`.
const MIN_NONZERO_WAIT: Duration = Duration::from_millis(1);

/// Prune fully-refilled idle buckets once the map reaches this size.
const PRUNE_AT: usize = 1024;

/// Hard ceiling on tracked contracts in the budget map (AGENTS.md GC rule).
const MAX_TRACKED: usize = 4096;

/// Number of idle, non-indebted entries batch-evicted if `prune()` alone
/// cannot bring `buckets.len()` below `MAX_TRACKED`.
const EVICT_BATCH: usize = 256;

/// Minimum interval between full table prune/eviction sweeps while saturated
/// with active or indebted contracts, preventing O(`MAX_TRACKED`) scan storms.
const OVERFLOW_PRUNE_COOLDOWN: Duration = Duration::from_secs(1);

#[derive(Debug)]
struct ContractBucket {
    tokens: f64,
    last_refill: Instant,
    in_flight: u32,
    /// Sum of `estimated_bytes` across currently un-debited in-flight legs.
    /// Reset to `0.0` whenever `in_flight == 0` so floating-point drift never
    /// accumulates.
    in_flight_estimated_bytes: f64,
    /// Small-leg fast-path allowance (#6841): bytes legs of at most
    /// [`SMALL_LEG_BYTES`] may spend while `tokens < 0`. Debited at admission
    /// by the estimate, corrected to the full wire length on commit (it may go
    /// deeply negative, never forgiven beyond `-MAX_DEBT_BYTES`), refunded if
    /// the leg is dropped unsent.
    small_tokens: f64,
    /// Fast-path legs currently in flight (at most one: they are serialized
    /// per contract so a leg whose wire size overshoots its estimate is
    /// charged before the next is admitted). Counted apart from `in_flight` so
    /// they never serialize or delay main-bucket legs; also keeps the bucket
    /// from being pruned while a leg is outstanding.
    fast_in_flight: u32,
    paced: bool,
    /// Where this contract stands in the idle share, in bytes: where its last
    /// idle leg started, plus what that leg was charged. Read it through
    /// [`Self::idle_start`].
    idle_used: u64,
    /// Set when a sibling leg was parked on `InFlightSerialized` (`wake_in: None`).
    /// Cleared and signaled on the next `finish_claim` regardless of whether
    /// tokens stay positive or go negative, so parked lanes transition promptly
    /// to either sending or a timed `Deferred` sleep without spurious wakeups
    /// on healthy unserialized broadcasts.
    has_serialized_waiter: bool,
}

impl ContractBucket {
    fn new(burst: f64, now: Instant) -> Self {
        Self {
            tokens: burst,
            last_refill: now,
            in_flight: 0,
            in_flight_estimated_bytes: 0.0,
            small_tokens: SMALL_LEG_BURST_BYTES,
            fast_in_flight: 0,
            paced: false,
            idle_used: 0,
            has_serialized_waiter: false,
        }
    }

    /// Where this contract's next idle leg starts; the lowest goes next. Never
    /// behind `clock` ([`BroadcastBudget::idle_clock`]), so a contract that is
    /// new or sent nothing for a while has saved up no turns. Nor is it ahead
    /// of the clock by more than the charge for its own last leg.
    fn idle_start(&self, clock: u64) -> u64 {
        self.idle_used.max(clock)
    }

    fn refill(&mut self, now: Instant, rate_bps: f64, burst: f64) {
        let elapsed = now
            .saturating_duration_since(self.last_refill)
            .as_secs_f64();
        if elapsed > 0.0 {
            self.tokens = (self.tokens + elapsed * rate_bps).min(burst);
            self.small_tokens = (self.small_tokens + elapsed * SMALL_LEG_RATE_BYTES_PER_SEC)
                .min(SMALL_LEG_BURST_BYTES);
            self.last_refill = now;
        } else if now >= self.last_refill && self.tokens > burst {
            self.tokens = burst;
        }
    }

    /// Whether the small-leg allowance is still repaying anything. `prune`
    /// keeps such a bucket, so routine pruning does not forgive the debt with
    /// a fresh burst. Capacity eviction (`evict_idle_positive_batch`) ignores
    /// it, so an owed allowance can never pin a table slot: a recreated
    /// bucket's allowance is only usable once its main bucket is back in
    /// debt, which costs a full main burst of egress first.
    fn small_allowance_owed(&self, now: Instant) -> bool {
        let elapsed = now
            .saturating_duration_since(self.last_refill)
            .as_secs_f64();
        self.small_tokens + elapsed * SMALL_LEG_RATE_BYTES_PER_SEC < SMALL_LEG_BURST_BYTES
    }

    fn projected_tokens(&self, now: Instant, rate_bps: f64, burst: f64) -> f64 {
        let elapsed = now
            .saturating_duration_since(self.last_refill)
            .as_secs_f64();
        (self.tokens + elapsed * rate_bps).min(burst)
    }

    fn should_serialize(&self, burst: f64, estimated_bytes: usize) -> bool {
        if self.in_flight == 0 {
            return false;
        }
        if self.tokens < burst * 0.5 {
            return true;
        }
        let projected_in_flight = self.in_flight_estimated_bytes + estimated_bytes as f64;
        projected_in_flight > self.tokens
    }

    fn check_state(
        &mut self,
        now: Instant,
        rate_bps: f64,
        burst: f64,
        estimated_bytes: usize,
    ) -> BudgetCheck {
        self.refill(now, rate_bps, burst);
        let check = self.verdict(rate_bps, burst, estimated_bytes);
        match check {
            // Note: `paced` / `newly_paced` mark a deferral episode of this
            // contract, which can also be a small leg waiting on the small
            // allowance. Fast-path and idle-share admissions do not end the
            // episode: the main bucket is still in debt.
            BudgetCheck::Deferred { .. } => self.paced = true,
            // Woken by the in-flight leg's `finish` / `finish_fast_path`.
            BudgetCheck::InFlightSerialized => self.has_serialized_waiter = true,
            BudgetCheck::Ready => {}
        }
        check
    }

    /// Whether this (refilled) bucket's debt holds back a leg, when small legs
    /// totalling `small_bytes_ahead` are to go before it. Small legs may go
    /// despite the debt for as long as the small allowance covers them (#6841).
    fn debt_defers(&self, estimated_bytes: usize, small_bytes_ahead: usize) -> bool {
        self.tokens < 0.0
            && (estimated_bytes > SMALL_LEG_BYTES
                || (small_bytes_ahead + estimated_bytes) as f64 > self.small_tokens)
    }

    /// What `check_state` answers for a refilled bucket, without recording
    /// that a leg was held back.
    fn verdict(&self, rate_bps: f64, burst: f64, estimated_bytes: usize) -> BudgetCheck {
        if self.tokens < 0.0 {
            if !self.debt_defers(estimated_bytes, 0) {
                if self.fast_in_flight > 0 {
                    return BudgetCheck::InFlightSerialized;
                }
                // Small-leg fast path (#6841): `try_acquire` debits the
                // small allowance, never the main bucket.
                return BudgetCheck::Ready;
            }
            let mut wake_in = clamped_wait(-self.tokens, rate_bps);
            if estimated_bytes <= SMALL_LEG_BYTES {
                let shortfall = estimated_bytes as f64 - self.small_tokens;
                wake_in = wake_in.min(clamped_wait(shortfall, SMALL_LEG_RATE_BYTES_PER_SEC));
            }
            return BudgetCheck::Deferred {
                wake_in,
                newly_paced: !self.paced,
            };
        }
        if self.should_serialize(burst, estimated_bytes) {
            return BudgetCheck::InFlightSerialized;
        }
        BudgetCheck::Ready
    }

    /// Whether a leg admitted by `check_state` right now takes the small-leg
    /// fast path. Call only after `check_state` returned `Ready` (which
    /// refilled the bucket under the same lock).
    fn is_fast_path(&self) -> bool {
        self.tokens < 0.0
    }

    fn begin_fast_path(&mut self, estimated_bytes: usize) {
        self.fast_in_flight = self.fast_in_flight.saturating_add(1);
        self.small_tokens -= estimated_bytes as f64;
    }

    /// Settle a fast-path leg. Returns whether a sibling fast-path leg was
    /// serialized behind it and must be woken.
    fn finish_fast_path(
        &mut self,
        now: Instant,
        rate_bps: f64,
        burst: f64,
        estimated_bytes: usize,
        wire_bytes: Option<usize>,
    ) -> bool {
        self.refill(now, rate_bps, burst);
        self.fast_in_flight = self.fast_in_flight.saturating_sub(1);
        // Charge the REAL wire bytes (summary, fan-out list, a substituted
        // newer state) to the allowance in full: an oversize leg closes the
        // fast path for this contract until it is repaid at
        // SMALL_LEG_RATE_BYTES_PER_SEC, so oversize legs cannot follow one
        // another. Only this contract loses its fast path (it falls back to
        // main pacing), and capacity eviction ignores an owed allowance, so
        // the long repayment cannot pin a table slot.
        let charged = wire_bytes.unwrap_or(0);
        self.small_tokens = (self.small_tokens + estimated_bytes as f64 - charged as f64)
            .clamp(-MAX_DEBT_BYTES, SMALL_LEG_BURST_BYTES);
        // Bytes beyond SMALL_LEG_BYTES were not small at all (for example a
        // large state written between admission and send and substituted at
        // send time): charge them to the main bucket as well, so large bytes
        // never get past main-bucket pacing. A leg within SMALL_LEG_BYTES on
        // the wire leaves the main bucket untouched.
        let excess = charged.saturating_sub(SMALL_LEG_BYTES);
        if excess > 0 {
            self.tokens = (self.tokens - excess as f64).max(-MAX_DEBT_BYTES);
        }
        // `has_serialized_waiter` is shared with main-path serialization: a
        // settle of either kind wakes both lanes, which costs at most a
        // spurious rescan (every blocked waiter sets the flag again).
        std::mem::take(&mut self.has_serialized_waiter)
    }

    fn begin_in_flight(&mut self, estimated_bytes: usize) {
        self.in_flight = self.in_flight.saturating_add(1);
        self.in_flight_estimated_bytes += estimated_bytes as f64;
        self.paced = false;
    }

    fn finish(
        &mut self,
        now: Instant,
        rate_bps: f64,
        burst: f64,
        estimated_bytes: usize,
        wire_bytes: Option<usize>,
    ) -> bool {
        self.refill(now, rate_bps, burst);
        self.in_flight = self.in_flight.saturating_sub(1);
        if self.in_flight == 0 {
            self.in_flight_estimated_bytes = 0.0;
        } else {
            self.in_flight_estimated_bytes =
                (self.in_flight_estimated_bytes - estimated_bytes as f64).max(0.0);
        }
        if let Some(bytes) = wire_bytes {
            self.tokens = (self.tokens - bytes as f64).max(-MAX_DEBT_BYTES);
        }
        std::mem::take(&mut self.has_serialized_waiter)
    }
}

/// Reads the node's total bytes sent so far.
type UplinkCounter = Arc<dyn Fn() -> u64 + Send + Sync>;

/// The node-wide allowance that lets contracts in debt use an idle uplink
/// (#6854).
///
/// Legs admitted here are charged to this allowance only, not to their
/// contract's bucket, which keeps repaying its debt at the usual rate. The
/// allowance has no burst: a leg goes when nothing is owed, is charged its
/// wire bytes afterwards, and the next leg of ANY contract waits until that is
/// repaid. Over any window of `t` seconds all contracts together therefore
/// send at most `rate x t` bytes this way plus one leg.
struct IdleShare {
    uplink_bytes_sent: UplinkCounter,
    /// Never positive.
    tokens: f64,
    last_refill: Instant,
    /// An [`IdleSlot`] is held.
    in_flight: bool,
    /// Start of the current measurement of other traffic and the bytes sent by
    /// then.
    window: Option<(Instant, u64)>,
    /// What legs of this share charged since then, with
    /// [`PACKET_OVERHEAD_SHARE`] added, apart from streams.
    own_bytes: u64,
    /// The same for the leg that holds the slot.
    leg_bytes: u64,
    /// Result of the measurement before the current one.
    quiet: bool,
}

/// Whether a leg of a contract in debt may use the idle share right now.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum IdleCheck {
    Open,
    /// Not now. `wake_in` is when to ask again; `None` when only the end of
    /// the leg using the share can change the answer (or there is no share).
    NotYet {
        wake_in: Option<Duration>,
    },
}

impl IdleShare {
    fn check(&mut self, now: Instant, rate_bps: f64) -> IdleCheck {
        let elapsed = now
            .saturating_duration_since(self.last_refill)
            .as_secs_f64();
        self.tokens = (self.tokens + elapsed * rate_bps).min(0.0);
        self.last_refill = self.last_refill.max(now);
        if self.in_flight {
            // The end of the leg wakes the lanes, which then ask again.
            return IdleCheck::NotYet { wake_in: None };
        }
        // Also while a leg is being repaid, which can take minutes, so that
        // the answer is ready and recent when it has been.
        let busy_for = self.uplink_busy_for(now, rate_bps);
        if self.tokens < 0.0 {
            return IdleCheck::NotYet {
                wake_in: Some(clamped_wait(-self.tokens, rate_bps)),
            };
        }
        match busy_for {
            Some(wait) => IdleCheck::NotYet {
                wake_in: Some(wait.max(MIN_NONZERO_WAIT)),
            },
            None => IdleCheck::Open,
        }
    }

    /// The leg holding the slot gives it up. A stream is settled now: its bytes
    /// have left the node (any still to come after `STREAM_PERMIT_HOLD` count
    /// as other traffic), and what it did not send must not pass for other
    /// traffic before or after it. `stream` is when it started and the bytes
    /// the node had sent by then; `None` for a leg that is not a stream.
    fn end_leg(&mut self, now: Instant, rate_bps: f64, stream: Option<(Instant, u64)>) {
        self.in_flight = false;
        let leg = std::mem::take(&mut self.leg_bytes);
        let Some((since, sent_then)) = stream else {
            self.own_bytes = self.own_bytes.saturating_add(leg);
            return;
        };
        let took = now.saturating_duration_since(since);
        if took >= UPLINK_WINDOW && took.as_secs_f64() * rate_bps > leg as f64 {
            // It took longer to send than to repay. If it stalled, the bytes
            // sent are other traffic, which may be filling the cap by now, so
            // give no credit for it. A shorter one can hide less than a busy
            // window, and slow peers would close the share for everyone.
            return;
        }
        if let Some((_, sent_before)) = &mut self.window {
            let sent = (self.uplink_bytes_sent)().saturating_sub(sent_then);
            *sent_before = sent_before.saturating_add(sent.min(leg));
        }
    }

    /// `None` if the node's other traffic stayed below `limit_bps` over the
    /// last measurement window, else how long until the next answer. Measured
    /// on demand. The first call ever starts a window and says busy, and so
    /// does one after a gap in which a busy window may have gone unseen.
    ///
    /// Other traffic is all bytes sent less what the share's own legs charged:
    /// those alone use all of `limit_bps`, so they would close the share every
    /// other window. That is an estimate, with these limits:
    /// - A leg that takes fewer bytes on the wire than it was charged (it may be
    ///   compressed there, and a send can fail) hides as many bytes of
    ///   other traffic in its window. A stream does so only while it is being
    ///   sent ([`Self::end_leg`]). It is charged to the allowance in full too, so
    ///   on average the share and all other traffic still fit in the cap.
    /// - Any other leg gives up the slot before its bytes leave the node. If a
    ///   window ends in between, they count as other traffic in the next.
    /// - Nothing is measured while a stream is being sent. After one that took
    ///   longer to send than to repay, its own bytes can cost one more
    ///   [`UPLINK_WINDOW`] of waiting.
    fn uplink_busy_for(&mut self, now: Instant, limit_bps: f64) -> Option<Duration> {
        let sent = (self.uplink_bytes_sent)();
        let busy_window = limit_bps * UPLINK_WINDOW.as_secs_f64();
        if let Some((start, sent_before)) = self.window {
            let age = now.saturating_duration_since(start);
            let others = sent
                .saturating_sub(sent_before)
                .saturating_sub(self.own_bytes) as f64;
            if age < UPLINK_WINDOW {
                // Traffic that began since the last measurement counts at once.
                self.quiet &= others < busy_window;
                return (!self.quiet).then(|| UPLINK_WINDOW - age);
            }
            self.quiet = if age <= UPLINK_WINDOW_MAX {
                others < limit_bps * age.as_secs_f64()
            } else {
                others < busy_window
            };
        }
        self.window = Some((now, sent));
        self.own_bytes = 0;
        (!self.quiet).then_some(UPLINK_WINDOW)
    }
}

/// Held while a leg admitted through the idle share occupies the node's one
/// idle slot. The queue ties it to the send's lane permit, so it lasts until
/// the send ends or its stream has run for `STREAM_PERMIT_HOLD`, whichever is
/// first: a peer that reads a stream slowly cannot keep the slot for longer.
/// Time the send spends before its stream starts (negotiating an offer,
/// waiting for a large-lane permit) comes on top.
pub(crate) struct IdleSlot {
    budget: Arc<BroadcastBudget>,
    contract: ContractInstanceId,
    /// The leg's [`ContractBucket::idle_start`].
    start: u64,
    admitted: Instant,
    /// When the leg's stream was handed to the transport and the bytes the node
    /// had sent by then; `None` for a leg that is not a stream.
    stream: Option<(Instant, u64)>,
}

impl IdleSlot {
    /// The leg is being sent as a stream, and the slot is now held until that
    /// ends. Any other leg gives the slot up before its bytes leave the node.
    pub(crate) fn stream_started(&mut self) {
        let budget = &self.budget;
        if let Some(idle) = &budget.idle {
            let sent = (idle.lock().uplink_bytes_sent)();
            self.stream = Some((budget.time_source.now(), sent));
        }
    }
}

impl Drop for IdleSlot {
    fn drop(&mut self) {
        let budget = &self.budget;
        let (now, rate) = (budget.time_source.now(), budget.idle_rate());
        let held = now.saturating_duration_since(self.admitted);
        let charge = held.as_secs_f64() * rate * IDLE_HOLD_CHARGE_SHARE;
        let at_least = self.start.saturating_add(charge as u64);
        // Before the slot is free, so the next turn is chosen knowing this.
        budget.with_bucket(&self.contract, |bucket| {
            bucket.idle_used = bucket.idle_used.max(at_least);
        });
        if let Some(idle) = &budget.idle {
            idle.lock().end_leg(now, rate, self.stream);
        }
    }
}

/// How a queued leg stands, for choosing whose turn the idle share is.
pub(crate) enum IdleCandidacy {
    /// May be sent within its contract's own budget.
    WithinBudget,
    /// Held back by its contract's debt.
    /// The lowest `idle_start` goes next.
    InDebt { idle_start: u64 },
    /// Waits for another leg of its contract to settle.
    Serialized,
}

/// Non-acquiring readiness result used by `BroadcastQueue::pop_ready` before
/// waiting on a lane's concurrency semaphore, so waiting on `large_pool` never
/// holds `in_flight` and stalls sibling-lane deltas for the same contract.
#[must_use]
pub(crate) enum BudgetCheck {
    Ready,
    Deferred {
        wake_in: Duration,
        newly_paced: bool,
    },
    InFlightSerialized,
}

/// Outcome of acquiring an in-flight claim after holding a lane permit.
#[must_use]
pub(crate) enum BudgetDecision {
    /// Contract has budget credit; carry the RAII claim into the send task and
    /// commit actual wire bytes once handed to the transport.
    Ready(BudgetClaim),
    /// Contract's bucket is in debt (`tokens < 0`). `newly_paced` is `true`
    /// only on the first deferral of a pacing episode so telemetry counts
    /// episodes rather than every queue scan. Wake timing is computed by
    /// [`Self::check_ready_at`] inside `BroadcastQueue::pop_ready`.
    Deferred { newly_paced: bool },
    /// Contract is serialized behind an active un-debited probing leg; wait
    /// for that leg's [`BudgetClaim`] to commit or drop (which wakes both
    /// lanes).
    InFlightSerialized,
}

#[derive(Clone, Copy)]
enum ClaimTarget {
    Contract(ContractInstanceId),
    Overflow,
    /// Admitted through the idle share (#6854): charged to it alone.
    Idle(ContractInstanceId),
    Noop,
}

/// Per-contract outbound broadcast byte budget shared by `OpManager` and
/// `BroadcastQueue`.
pub(crate) struct BroadcastBudget {
    buckets: DashMap<ContractInstanceId, ContractBucket>,
    /// Shared fail-closed bucket used only if all `MAX_TRACKED` entries are
    /// simultaneously in-flight or in debt and none can be pruned or evicted.
    overflow: Mutex<ContractBucket>,
    last_overflow_prune: Mutex<Option<Instant>>,
    time_source: DynTimeSource,
    global_bandwidth: OnceLock<Arc<GlobalBandwidthManager>>,
    default_rate_bps: f64,
    default_burst_bytes: f64,
    prune_at: AtomicUsize,
    overflow_total: AtomicU64,
    /// `None` (no idle sending) unless built with [`Self::with_idle_share`].
    /// Lock order: a bucket's guard may be held while taking this lock, never
    /// the reverse.
    idle: Option<Mutex<IdleShare>>,
    /// How far the idle share has got, in bytes per contract using it: the
    /// [`ContractBucket::idle_start`] of the last leg admitted. Never falls.
    idle_clock: AtomicU64,
    #[cfg(test)]
    disabled: AtomicBool,
}

impl BroadcastBudget {
    pub(crate) fn new(time_source: DynTimeSource) -> Self {
        Self::with_limits(
            time_source,
            UNCAPPED_CONTRACT_BUDGET_BYTES_PER_SEC,
            DEFAULT_CONTRACT_BURST_BYTES,
        )
    }

    /// `default_rate_bps` is the uncapped rate and the ceiling of the
    /// cap-derived rate; `default_burst_bytes` is the uncapped burst.
    pub(crate) fn with_limits(
        time_source: DynTimeSource,
        default_rate_bps: f64,
        default_burst_bytes: f64,
    ) -> Self {
        let rate = if default_rate_bps.is_finite() {
            default_rate_bps.max(MIN_CONTRACT_BUDGET_BYTES_PER_SEC)
        } else {
            UNCAPPED_CONTRACT_BUDGET_BYTES_PER_SEC
        };
        let burst = if default_burst_bytes.is_finite() {
            default_burst_bytes.max(1.0)
        } else {
            DEFAULT_CONTRACT_BURST_BYTES
        };
        let now = time_source.now();
        Self {
            buckets: crate::util::compact_dashmap(),
            overflow: Mutex::new(ContractBucket::new(burst, now)),
            last_overflow_prune: Mutex::new(None),
            time_source,
            global_bandwidth: OnceLock::new(),
            default_rate_bps: rate,
            default_burst_bytes: burst,
            prune_at: AtomicUsize::new(PRUNE_AT),
            overflow_total: AtomicU64::new(0),
            idle: None,
            idle_clock: AtomicU64::new(0),
            #[cfg(test)]
            disabled: AtomicBool::new(false),
        }
    }

    /// Let contracts in debt use an idle uplink (#6854). `uplink_bytes_sent`
    /// reads the node's total bytes sent so far.
    pub(crate) fn with_idle_share(
        mut self,
        uplink_bytes_sent: impl Fn() -> u64 + Send + Sync + 'static,
    ) -> Self {
        self.idle = Some(Mutex::new(IdleShare {
            uplink_bytes_sent: Arc::new(uplink_bytes_sent),
            tokens: 0.0,
            last_refill: self.time_source.now(),
            in_flight: false,
            window: None,
            own_bytes: 0,
            leg_bytes: 0,
            quiet: false,
        }));
        self
    }

    /// Refill rate of the idle share, and the rate of other sending below which
    /// the uplink counts as idle.
    fn idle_rate(&self) -> f64 {
        let cap = self
            .global_bandwidth
            .get()
            .and_then(|mgr| mgr.effective_total_limit())
            .unwrap_or(UNCAPPED_IDLE_BASIS_BYTES_PER_SEC);
        (cap as f64 * IDLE_UPLINK_SHARE).max(1.0)
    }

    /// Whether the idle share would admit a leg now. The caller must also know
    /// that no other queued leg may be sent.
    pub(crate) fn idle_check(&self) -> IdleCheck {
        let now = self.time_source.now();
        match &self.idle {
            Some(idle) => idle.lock().check(now, self.idle_rate()),
            None => IdleCheck::NotYet { wake_in: None },
        }
    }

    /// How a leg stands for the idle share. Unlike [`Self::check_ready_at`] it
    /// records no deferral, so it may be asked about the other lane's legs.
    pub(crate) fn idle_candidacy(
        &self,
        contract: &ContractInstanceId,
        estimated_bytes: usize,
        now: Instant,
        rate: f64,
        burst: f64,
    ) -> IdleCandidacy {
        let stand = |bucket: &mut ContractBucket| {
            bucket.refill(now, rate, burst);
            match bucket.verdict(rate, burst, estimated_bytes) {
                BudgetCheck::Ready => IdleCandidacy::WithinBudget,
                BudgetCheck::Deferred { .. } => IdleCandidacy::InDebt {
                    idle_start: bucket.idle_start(self.idle_clock.load(Ordering::Relaxed)),
                },
                BudgetCheck::InFlightSerialized => IdleCandidacy::Serialized,
            }
        };
        if let Some(mut bucket) = self.buckets.get_mut(contract) {
            return stand(&mut bucket);
        }
        if self.buckets.len() >= MAX_TRACKED {
            return stand(&mut self.overflow.lock());
        }
        IdleCandidacy::WithinBudget
    }

    /// Like [`Self::try_acquire`], but a leg its contract's debt would defer
    /// is admitted against the idle share if that is open.
    pub(crate) fn try_acquire_idle(
        self: &Arc<Self>,
        contract: &ContractInstanceId,
        estimated_bytes: usize,
        notify_small: &Arc<Notify>,
        notify_large: &Arc<Notify>,
    ) -> BudgetDecision {
        let decision = self.try_acquire(contract, estimated_bytes, notify_small, notify_large);
        let (BudgetDecision::Deferred { .. }, Some(idle)) = (&decision, &self.idle) else {
            return decision;
        };
        let now = self.time_source.now();
        {
            let mut idle = idle.lock();
            if idle.check(now, self.idle_rate()) != IdleCheck::Open {
                return decision;
            }
            idle.in_flight = true;
        }
        // Only the holder of the idle slot, taken above, moves the clock.
        let clock = self.idle_clock.load(Ordering::Relaxed);
        let start = self
            .with_bucket(contract, |bucket| {
                bucket.idle_used = bucket.idle_start(clock);
                bucket.idle_used
            })
            .unwrap_or(clock);
        self.idle_clock.store(start, Ordering::Relaxed);
        BudgetDecision::Ready(BudgetClaim {
            budget: Arc::clone(self),
            target: ClaimTarget::Idle(*contract),
            estimated_bytes,
            fast_path: false,
            idle_slot: Some(IdleSlot {
                budget: Arc::clone(self),
                contract: *contract,
                start,
                admitted: now,
                stream: None,
            }),
            notify_small: Arc::clone(notify_small),
            notify_large: Arc::clone(notify_large),
        })
    }

    /// Run `f` on the bucket that stands for `contract`: its own, or the
    /// shared one while the table is full. `None` if it has
    /// neither (its bucket was pruned).
    fn with_bucket<R>(
        &self,
        contract: &ContractInstanceId,
        f: impl FnOnce(&mut ContractBucket) -> R,
    ) -> Option<R> {
        if let Some(mut bucket) = self.buckets.get_mut(contract) {
            return Some(f(&mut bucket));
        }
        (self.buckets.len() >= MAX_TRACKED).then(|| f(&mut self.overflow.lock()))
    }

    /// Wire the node's live `GlobalBandwidthManager` so per-contract ceilings
    /// scale down automatically whenever the operator sets an upload cap.
    pub(crate) fn attach_global_bandwidth(&self, manager: Arc<GlobalBandwidthManager>) {
        drop(self.global_bandwidth.set(manager));
    }

    /// Disable budget pacing in synthetic unit/lane-bound tests that
    /// intentionally blast hundreds of MiB on a single contract.
    #[cfg(test)]
    pub(crate) fn disable_for_test(&self) {
        self.disabled.store(true, Ordering::Relaxed);
    }

    /// Effective `(rate_bps, burst_bytes)` given the node's current live
    /// upload cap. Lock-free (`AtomicUsize::load`). A bucket refills lazily,
    /// so a cap change also applies to the time since that bucket was last
    /// touched.
    pub(crate) fn effective_limits(&self) -> (f64, f64) {
        let cap = self
            .global_bandwidth
            .get()
            .and_then(|mgr| mgr.effective_total_limit());
        let rate = contract_rate_for_cap(cap, self.default_rate_bps);
        let burst = match cap {
            Some(cap_bps) => (cap_bps as f64 * BURST_UPLINK_SECONDS)
                .max(rate * LEGACY_BURST_SECONDS)
                .min(self.default_burst_bytes),
            None => self.default_burst_bytes.min(rate * BURST_SECONDS),
        };
        (rate, burst.max(1.0))
    }

    /// Snapshot `(now, rate_bps, burst_bytes)` once for batch queue scans.
    /// Samples `now` before `effective_limits()` (matching `try_acquire` and
    /// `finish_claim`) so a snapshot cannot pair a pre-cap-raise burst with a
    /// post-cap-raise timestamp.
    pub(crate) fn snapshot(&self) -> (Instant, f64, f64) {
        let now = self.time_source.now();
        let (rate, burst) = self.effective_limits();
        (now, rate, burst)
    }

    /// Whether a leg of `estimated_bytes` is held back by its contract's debt,
    /// used by `QueueState::evict_oldest`. A small leg is not, if the contract's
    /// small allowance (#6841) covers it as well as the `small_bytes_ahead` of
    /// small legs queued before it, even if it has to wait for those to finish.
    /// Unlike [`Self::check_ready_at`] it records no deferral, and it always
    /// asks the overflow bucket about an untracked contract while the table is
    /// full.
    pub(crate) fn is_deferred_at(
        &self,
        contract: &ContractInstanceId,
        estimated_bytes: usize,
        small_bytes_ahead: usize,
        now: Instant,
        rate: f64,
        burst: f64,
    ) -> bool {
        #[cfg(test)]
        if self.disabled.load(Ordering::Relaxed) {
            return false;
        }
        self.with_bucket(contract, |bucket| {
            bucket.refill(now, rate, burst);
            bucket.debt_defers(estimated_bytes, small_bytes_ahead)
        })
        .unwrap_or(false)
    }

    /// Whether `contract`'s main bucket is in debt, which defers every leg too
    /// big for the small-leg fast path.
    #[cfg(test)]
    pub(crate) fn is_deferred(&self, contract: &ContractInstanceId) -> bool {
        let (now, rate, burst) = self.snapshot();
        self.is_deferred_at(contract, SMALL_LEG_BYTES + 1, 0, now, rate, burst)
    }

    /// Non-acquiring readiness check called inside `BroadcastQueue::pop_ready`.
    /// Never runs O(`MAX_TRACKED`) table sweeps and never allocates a bucket
    /// for an unseen contract; actual table maintenance and `in_flight`
    /// reservation run in [`Self::try_acquire`] after the lane permit is held.
    pub(crate) fn check_ready_at(
        &self,
        contract: &ContractInstanceId,
        estimated_bytes: usize,
        now: Instant,
        rate: f64,
        burst: f64,
    ) -> BudgetCheck {
        #[cfg(test)]
        if self.disabled.load(Ordering::Relaxed) {
            return BudgetCheck::Ready;
        }
        if let Some(mut bucket) = self.buckets.get_mut(contract) {
            return bucket.check_state(now, rate, burst, estimated_bytes);
        }
        if self.buckets.len() >= MAX_TRACKED && !self.prune_cooldown_elapsed(now) {
            return self
                .overflow
                .lock()
                .check_state(now, rate, burst, estimated_bytes);
        }
        BudgetCheck::Ready
    }

    /// Try to admit one broadcast leg for `contract` and acquire its RAII
    /// [`BudgetClaim`]. Called outside `BroadcastQueue`'s mutex after the lane
    /// semaphore permit is acquired.
    pub(crate) fn try_acquire(
        self: &Arc<Self>,
        contract: &ContractInstanceId,
        estimated_bytes: usize,
        notify_small: &Arc<Notify>,
        notify_large: &Arc<Notify>,
    ) -> BudgetDecision {
        #[cfg(test)]
        if self.disabled.load(Ordering::Relaxed) {
            return BudgetDecision::Ready(BudgetClaim::noop(
                Arc::clone(self),
                Arc::clone(notify_small),
                Arc::clone(notify_large),
            ));
        }

        let now = self.time_source.now();
        let (rate, burst) = self.effective_limits();

        if !self.buckets.contains_key(contract) {
            let len = self.buckets.len();
            if len >= self.prune_at.load(Ordering::Relaxed)
                && (len < MAX_TRACKED || self.try_claim_prune_cooldown(now))
            {
                self.prune(now, rate, burst);
                if self.buckets.len() >= MAX_TRACKED {
                    self.evict_idle_positive_batch(now, rate, burst, EVICT_BATCH);
                }
                let survivors = self.buckets.len();
                self.prune_at.store(
                    (survivors * 2).clamp(PRUNE_AT, MAX_TRACKED),
                    Ordering::Relaxed,
                );
            }

            if self.buckets.len() >= MAX_TRACKED {
                let total = self.overflow_total.fetch_add(1, Ordering::Relaxed) + 1;
                if total.is_power_of_two() {
                    tracing::info!(
                        tracked = MAX_TRACKED,
                        overflow_total = total,
                        "Broadcast budget table saturated with active/indebted contracts: \
                         routing untracked contract through shared fail-closed overflow bucket (#5057)"
                    );
                }
                let mut overflow = self.overflow.lock();
                match overflow.check_state(now, rate, burst, estimated_bytes) {
                    BudgetCheck::Ready => {
                        let fast_path = overflow.is_fast_path();
                        if fast_path {
                            overflow.begin_fast_path(estimated_bytes);
                        } else {
                            overflow.begin_in_flight(estimated_bytes);
                        }
                        drop(overflow);
                        return BudgetDecision::Ready(BudgetClaim {
                            budget: Arc::clone(self),
                            target: ClaimTarget::Overflow,
                            estimated_bytes,
                            fast_path,
                            idle_slot: None,
                            notify_small: Arc::clone(notify_small),
                            notify_large: Arc::clone(notify_large),
                        });
                    }
                    BudgetCheck::Deferred { newly_paced, .. } => {
                        return BudgetDecision::Deferred { newly_paced };
                    }
                    BudgetCheck::InFlightSerialized => {
                        return BudgetDecision::InFlightSerialized;
                    }
                }
            }
        }

        let mut bucket = self
            .buckets
            .entry(*contract)
            .or_insert_with(|| ContractBucket::new(burst, now));
        match bucket.check_state(now, rate, burst, estimated_bytes) {
            BudgetCheck::Ready => {
                let fast_path = bucket.is_fast_path();
                if fast_path {
                    bucket.begin_fast_path(estimated_bytes);
                } else {
                    bucket.begin_in_flight(estimated_bytes);
                }
                drop(bucket);
                BudgetDecision::Ready(BudgetClaim {
                    budget: Arc::clone(self),
                    target: ClaimTarget::Contract(*contract),
                    estimated_bytes,
                    fast_path,
                    idle_slot: None,
                    notify_small: Arc::clone(notify_small),
                    notify_large: Arc::clone(notify_large),
                })
            }
            BudgetCheck::Deferred { newly_paced, .. } => BudgetDecision::Deferred { newly_paced },
            BudgetCheck::InFlightSerialized => BudgetDecision::InFlightSerialized,
        }
    }

    fn finish_claim(
        &self,
        target: ClaimTarget,
        estimated_bytes: usize,
        wire_bytes: Option<usize>,
        fast_path: bool,
    ) -> bool {
        let now = self.time_source.now();
        let (rate, burst) = self.effective_limits();
        if fast_path {
            // A fast-path leg never touched `in_flight`; `finish_fast_path`
            // settles the allowance (and charges the main bucket any wire
            // bytes beyond SMALL_LEG_BYTES), then wakes a serialized sibling.
            return match target {
                ClaimTarget::Contract(contract) => {
                    self.buckets.get_mut(&contract).is_some_and(|mut bucket| {
                        bucket.finish_fast_path(now, rate, burst, estimated_bytes, wire_bytes)
                    })
                }
                ClaimTarget::Overflow => self.overflow.lock().finish_fast_path(
                    now,
                    rate,
                    burst,
                    estimated_bytes,
                    wire_bytes,
                ),
                ClaimTarget::Idle(_) | ClaimTarget::Noop => false,
            };
        }
        match target {
            ClaimTarget::Contract(contract) => {
                self.buckets.get_mut(&contract).is_some_and(|mut bucket| {
                    bucket.finish(now, rate, burst, estimated_bytes, wire_bytes)
                })
            }
            ClaimTarget::Overflow => {
                self.overflow
                    .lock()
                    .finish(now, rate, burst, estimated_bytes, wire_bytes)
            }
            ClaimTarget::Idle(contract) => {
                if let (Some(idle), Some(bytes)) = (&self.idle, wire_bytes) {
                    // In full, unlike a contract's own bucket: a leg can be
                    // twice `MAX_DEBT_BYTES` (a state plus a summary as
                    // large), and forgiving the rest would double the share.
                    // One leg at a time, admitted when nothing is owed, is
                    // all the bound this debt needs.
                    let mut idle = idle.lock();
                    idle.tokens -= bytes as f64;
                    let on_wire = bytes as f64 * (1.0 + PACKET_OVERHEAD_SHARE);
                    idle.leg_bytes = on_wire as u64;
                    drop(idle);
                    self.with_bucket(&contract, |bucket| {
                        bucket.idle_used = bucket.idle_used.saturating_add(bytes as u64);
                    });
                }
                // Nothing waits on this commit: lanes held back by the idle
                // share poll, and the end of the send wakes both.
                false
            }
            ClaimTarget::Noop => false,
        }
    }

    fn prune_cooldown_elapsed(&self, now: Instant) -> bool {
        let guard = self.last_overflow_prune.lock();
        guard.is_none_or(|prev| now.saturating_duration_since(prev) >= OVERFLOW_PRUNE_COOLDOWN)
    }

    fn try_claim_prune_cooldown(&self, now: Instant) -> bool {
        let mut guard = self.last_overflow_prune.lock();
        if guard.is_some_and(|prev| now.saturating_duration_since(prev) < OVERFLOW_PRUNE_COOLDOWN) {
            return false;
        }
        *guard = Some(now);
        true
    }

    fn prune(&self, now: Instant, rate: f64, burst: f64) {
        self.buckets.retain(|_, b| {
            if b.in_flight > 0 || b.fast_in_flight > 0 || b.small_allowance_owed(now) {
                return true;
            }
            let elapsed = now.saturating_duration_since(b.last_refill).as_secs_f64();
            let projected = b.tokens + elapsed * rate;
            projected < burst
        });
    }

    /// Batch-evict up to `count` idle (`in_flight == 0`) non-indebted
    /// (`projected >= 0.0`) buckets with the highest projected tokens,
    /// preserving all indebted and in-flight contracts.
    fn evict_idle_positive_batch(&self, now: Instant, rate: f64, burst: f64, count: usize) {
        let mut candidates: Vec<(ContractInstanceId, f64)> = self
            .buckets
            .iter()
            .filter_map(|entry| {
                let b = entry.value();
                if b.in_flight > 0 || b.fast_in_flight > 0 {
                    return None;
                }
                let projected = b.projected_tokens(now, rate, burst);
                (projected >= 0.0).then_some((*entry.key(), projected))
            })
            .collect();
        if candidates.is_empty() {
            return;
        }
        let cmp_desc =
            |a: &(ContractInstanceId, f64), b: &(ContractInstanceId, f64)| b.1.total_cmp(&a.1);
        if candidates.len() > count {
            candidates.select_nth_unstable_by(count, cmp_desc);
            candidates.truncate(count);
        }
        for (cid, _) in candidates {
            self.buckets.remove_if(&cid, |_, b| {
                b.in_flight == 0
                    && b.fast_in_flight == 0
                    && b.projected_tokens(now, rate, burst) >= 0.0
            });
        }
    }

    #[cfg(test)]
    pub(crate) fn tracked(&self) -> usize {
        self.buckets.len()
    }

    #[cfg(test)]
    pub(crate) fn tokens_for_test(&self, contract: &ContractInstanceId) -> Option<f64> {
        let (now, rate, burst) = self.snapshot();
        self.buckets
            .get(contract)
            .map(|b| b.projected_tokens(now, rate, burst))
    }

    #[cfg(test)]
    pub(crate) fn overflow_tokens_for_test(&self) -> f64 {
        let (now, rate, burst) = self.snapshot();
        self.overflow.lock().projected_tokens(now, rate, burst)
    }
}

/// RAII claim for an admitted broadcast leg.
///
/// Call [`Self::commit_wire_bytes`] when bytes are actually handed to the
/// transport. Dropping without committing (e.g. converged skip, `OfferState`
/// `SkipAlreadyHave`, send failure before wire commit, or task abort) releases
/// `in_flight` with zero bytes debited and wakes any serialized sibling legs.
#[must_use]
pub(crate) struct BudgetClaim {
    budget: Arc<BroadcastBudget>,
    target: ClaimTarget,
    estimated_bytes: usize,
    /// Admitted through the small-leg fast path (#6841): settles against the
    /// small allowance, not the main bucket.
    fast_path: bool,
    /// Set while the claim holds the idle slot (#6854).
    idle_slot: Option<IdleSlot>,
    notify_small: Arc<Notify>,
    notify_large: Arc<Notify>,
}

impl BudgetClaim {
    #[cfg(test)]
    pub(crate) fn noop_for_test() -> Self {
        let clock: DynTimeSource = Arc::new(crate::util::time_source::InstantTimeSrc::new());
        Self::noop(
            Arc::new(BroadcastBudget::new(clock)),
            Arc::new(Notify::new()),
            Arc::new(Notify::new()),
        )
    }

    #[cfg(test)]
    fn noop(
        budget: Arc<BroadcastBudget>,
        notify_small: Arc<Notify>,
        notify_large: Arc<Notify>,
    ) -> Self {
        Self {
            budget,
            target: ClaimTarget::Noop,
            estimated_bytes: 0,
            fast_path: false,
            idle_slot: None,
            notify_small,
            notify_large,
        }
    }

    /// Take the idle slot out of a claim admitted by the idle share (`None`
    /// for any other claim). The claim settles when bytes are handed to the
    /// transport; the slot must last as long as they are being sent.
    pub(crate) fn take_idle_slot(&mut self) -> Option<IdleSlot> {
        self.idle_slot.take()
    }

    pub(crate) fn commit_wire_bytes(mut self, bytes: usize) {
        let target = std::mem::replace(&mut self.target, ClaimTarget::Noop);
        if matches!(target, ClaimTarget::Noop) {
            return;
        }
        if self
            .budget
            .finish_claim(target, self.estimated_bytes, Some(bytes), self.fast_path)
        {
            self.notify_small.notify_one();
            self.notify_large.notify_one();
        }
    }
}

impl Drop for BudgetClaim {
    fn drop(&mut self) {
        let target = std::mem::replace(&mut self.target, ClaimTarget::Noop);
        if matches!(target, ClaimTarget::Noop) {
            return;
        }
        if self
            .budget
            .finish_claim(target, self.estimated_bytes, None, self.fast_path)
        {
            self.notify_small.notify_one();
            self.notify_large.notify_one();
        }
    }
}

/// Sustained per-contract rate for a node whose configured upload cap is
/// `cap` bytes/s (`None` = uncapped): [`NODE_CAP_CONTRACT_RATE_SHARE`] of the
/// cap, at least [`CONTRACT_BUDGET_FLOOR_BYTES_PER_SEC`] and at most
/// `ceiling`, then never above [`NODE_CAP_SINGLE_CONTRACT_SHARE`] of the cap
/// nor below [`MIN_CONTRACT_BUDGET_BYTES_PER_SEC`]. An uncapped node gets
/// `ceiling`. Its inputs are node configuration only, nothing a contract
/// controls.
fn contract_rate_for_cap(cap: Option<usize>, ceiling: f64) -> f64 {
    debug_assert!(
        ceiling.is_finite() && ceiling >= MIN_CONTRACT_BUDGET_BYTES_PER_SEC,
        "ceiling must be finite and at least MIN_CONTRACT_BUDGET_BYTES_PER_SEC"
    );
    match cap {
        Some(cap_bps) => {
            let cap_bps = cap_bps as f64;
            (cap_bps * NODE_CAP_CONTRACT_RATE_SHARE)
                .max(CONTRACT_BUDGET_FLOOR_BYTES_PER_SEC)
                .min(ceiling)
                .min(cap_bps * NODE_CAP_SINGLE_CONTRACT_SHARE)
                .max(MIN_CONTRACT_BUDGET_BYTES_PER_SEC)
        }
        None => ceiling,
    }
}

fn clamped_wait(deficit_bytes: f64, rate_bps: f64) -> Duration {
    let min_secs = MIN_NONZERO_WAIT.as_secs_f64();
    let max_secs = MAX_WAKE_POLL_INTERVAL.as_secs_f64();
    let raw_secs = deficit_bytes / rate_bps;
    if !raw_secs.is_finite() {
        return MAX_WAKE_POLL_INTERVAL;
    }
    Duration::from_secs_f64(raw_secs.clamp(min_secs, max_secs))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::time_source::SharedMockTimeSource;
    use freenet_stdlib::prelude::StateSummary;

    fn cid(seed: u8) -> ContractInstanceId {
        ContractInstanceId::new([seed; 32])
    }

    fn cid_u32(idx: u32) -> ContractInstanceId {
        let mut bytes = [0u8; 32];
        bytes[..4].copy_from_slice(&idx.to_le_bytes());
        ContractInstanceId::new(bytes)
    }

    fn notifies() -> (Arc<Notify>, Arc<Notify>) {
        (Arc::new(Notify::new()), Arc::new(Notify::new()))
    }

    /// A leg just over the small-leg fast path (#6841), so it is paced by the
    /// main bucket: what these tests mean by "a leg" when probing deferral.
    const PROBE: usize = SMALL_LEG_BYTES + 1;

    /// 5.5 MiB, the web-container state size in #6574.
    const WEB_APP_STATE: usize = 5_767_168;

    /// Admit and commit one full-state leg, the way the queue does when legs
    /// for one contract run one after another. Returns whether it was admitted.
    fn send_leg(budget: &Arc<BroadcastBudget>, c: &ContractInstanceId, bytes: usize) -> bool {
        let (ns, nl) = notifies();
        match budget.try_acquire(c, bytes, &ns, &nl) {
            BudgetDecision::Ready(claim) => {
                claim.commit_wire_bytes(bytes);
                true
            }
            BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => false,
        }
    }

    /// 5 MB on a relay capped at 100 KB/s: the case in #6854.
    const RELAY_CAP: usize = 100_000;
    const RELAY_LEG: usize = 5_000_000;

    /// A budget with an idle share on a node capped at `cap`, its clock, and
    /// the counter standing in for the node's bytes sent.
    fn idle_budget(cap: usize) -> (Arc<BroadcastBudget>, SharedMockTimeSource, Arc<AtomicU64>) {
        let clock = SharedMockTimeSource::new();
        let sent = Arc::new(AtomicU64::new(0));
        let counter = Arc::clone(&sent);
        let budget = Arc::new(
            BroadcastBudget::new(Arc::new(clock.clone()))
                .with_idle_share(move || counter.load(Ordering::Relaxed)),
        );
        budget.attach_global_bandwidth(Arc::new(GlobalBandwidthManager::new(cap, None)));
        (budget, clock, sent)
    }

    /// Put `c` as deep in debt as a contract can be.
    fn sink_into_debt(budget: &Arc<BroadcastBudget>, c: &ContractInstanceId) {
        let burst = budget.effective_limits().1;
        assert!(send_leg(budget, c, (burst + MAX_DEBT_BYTES) as usize));
        assert!(budget.is_deferred(c));
    }

    fn idle_claim(
        budget: &Arc<BroadcastBudget>,
        c: &ContractInstanceId,
        bytes: usize,
    ) -> Option<BudgetClaim> {
        let (ns, nl) = notifies();
        match budget.try_acquire_idle(c, bytes, &ns, &nl) {
            BudgetDecision::Ready(claim) => Some(claim),
            BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => None,
        }
    }

    /// Wait out one quiet measurement window.
    fn open_idle_share(budget: &BroadcastBudget, clock: &SharedMockTimeSource) {
        assert_ne!(budget.idle_check(), IdleCheck::Open);
        clock.advance_time(UPLINK_WINDOW);
        assert_eq!(budget.idle_check(), IdleCheck::Open);
    }

    const ROOM_STATE: usize = 1_330_000;
    const ROOM_SUMMARY: usize = 43_000;
    const ROOM_DELTA: usize = 10_000;
    const ROOM_PEERS: u32 = 40;

    /// A room summary that only `peer` holds, at the room's `version`.
    fn room_summary(version: u32, peer: u32) -> StateSummary<'static> {
        let mut bytes = vec![0u8; ROOM_SUMMARY];
        bytes[..4].copy_from_slice(&version.to_le_bytes());
        bytes[4..8].copy_from_slice(&peer.to_le_bytes());
        StateSummary::from(bytes)
    }

    /// Longest wait of any peer for a small update, and the full states and
    /// bytes sent, in ten minutes of a busy room on a gateway whose budget for
    /// it is spent but whose uplink carries nothing else, so that every send
    /// uses the idle share. The room has a 1.33 MB state, 40 peers each on a
    /// version of its own, and six small updates a minute. Drives the real
    /// summary bookkeeping and the real send budget; the queue is reduced to
    /// "longest waiting peer first".
    fn busy_room() -> (Duration, u32, u64) {
        use crate::ring::PeerKey;
        use crate::ring::interest::{InterestManager, SummaryPopulationSource};
        use crate::transport::TransportPublicKey;
        use freenet_stdlib::prelude::{CodeHash, ContractKey};
        const STEP: Duration = Duration::from_millis(50);
        const STEPS_PER_SEC: u32 = 20;
        let clock = SharedMockTimeSource::new();
        let manager = InterestManager::new(clock.clone());
        manager.set_neighbour_summary_budget(16 * 1024 * 1024);
        let sent = Arc::new(AtomicU64::new(0));
        let uplink = Arc::clone(&sent);
        let budget = Arc::new(
            BroadcastBudget::new(Arc::new(clock.clone()))
                .with_idle_share(move || uplink.load(Ordering::Relaxed)),
        );
        let notify = Arc::new(Notify::new());
        let room = ContractKey::from_id_and_code(cid(1), CodeHash::new([2; 32]));
        let peer = |i: u32| {
            let mut key = [0u8; 32];
            key[..4].copy_from_slice(&i.to_le_bytes());
            PeerKey::from(TransportPublicKey::from_bytes(key))
        };
        match budget.try_acquire(room.id(), ROOM_STATE, &notify, &notify) {
            BudgetDecision::Ready(claim) => claim.commit_wire_bytes(200 * 1024 * 1024),
            BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                panic!("a new contract has credit")
            }
        }

        let mut version = 0;
        let report = |version: u32, i: u32| {
            manager.upsert_peer_summary_bounded(
                &room,
                &peer(i),
                room_summary(version, i),
                SummaryPopulationSource::InterestSummary,
                Some(&room_summary(version, u32::MAX)),
            );
        };
        (0..ROOM_PEERS).for_each(|i| report(version, i));

        let mut waiting_since: Vec<Option<u32>> = vec![None; ROOM_PEERS as usize];
        let (mut longest, mut full_sends) = (0, 0);
        for step in 0..600 * STEPS_PER_SEC {
            if step % (10 * STEPS_PER_SEC) == 0 {
                version += 1;
                for since in &mut waiting_since {
                    since.get_or_insert(step);
                }
            }
            if step % (60 * STEPS_PER_SEC) == 0 {
                manager.enforce_summary_bounds(1024 * 1024, |_| true);
            }
            while let Some((since, i)) = (0..ROOM_PEERS)
                .filter_map(|i| waiting_since[i as usize].map(|since| (since, i)))
                .min()
            {
                longest = longest.max(step - since);
                let BudgetDecision::Ready(mut claim) =
                    budget.try_acquire_idle(room.id(), ROOM_STATE, &notify, &notify)
                else {
                    break;
                };
                let slot = claim.take_idle_slot();
                let payload = if manager.has_peer_summary(&room, &peer(i)) {
                    ROOM_DELTA + ROOM_SUMMARY
                } else {
                    full_sends += 1;
                    ROOM_STATE + ROOM_SUMMARY
                };
                claim.commit_wire_bytes(payload);
                sent.fetch_add(payload as u64, Ordering::Relaxed);
                drop(slot);
                manager.upsert_peer_summary_from(
                    &room,
                    &peer(i),
                    room_summary(version, u32::MAX),
                    SummaryPopulationSource::Delivery,
                );
                report(version, i);
                waiting_since[i as usize] = None;
            }
            clock.advance_time(STEP);
        }
        (STEP * longest, full_sends, sent.load(Ordering::Relaxed))
    }

    /// The case seen on a live gateway: before the cap grew with the number of
    /// neighbours, most sends of small updates were the full 1.33 MB state and
    /// peers waited minutes.
    #[test]
    fn small_updates_to_a_busy_room_arrive_within_seconds() {
        let (longest, full_sends, bytes) = busy_room();
        assert_eq!(
            full_sends, 0,
            "every peer's summary is known, so deltas only"
        );
        let one_delta_each = u64::from(ROOM_PEERS) * (ROOM_DELTA + ROOM_SUMMARY) as u64;
        assert!(bytes <= 60 * one_delta_each, "sent {bytes}");
        assert!(longest <= Duration::from_secs(15), "waited {longest:?}");
    }

    /// Bytes `contracts` get through the idle share in `horizon`, each always
    /// having another leg of `leg` bytes.
    fn idle_bytes_sent(contracts: u8, cap: usize, leg: usize, horizon: Duration) -> usize {
        let (budget, clock, _sent) = idle_budget(cap);
        let all: Vec<_> = (1..=contracts).map(cid).collect();
        for c in &all {
            sink_into_debt(&budget, c);
        }
        let step = Duration::from_secs(1);
        let (mut elapsed, mut total) = (Duration::ZERO, 0);
        while elapsed < horizon {
            for c in &all {
                if let Some(mut claim) = idle_claim(&budget, c, leg) {
                    assert!(claim.take_idle_slot().is_some(), "admitted within budget");
                    claim.commit_wire_bytes(leg);
                    total += leg;
                }
            }
            clock.advance_time(step);
            elapsed += step;
        }
        total
    }

    /// #6854: on an idle 100 KB/s relay a contract in debt sends a 5 MB leg
    /// about every 100 s (half the cap), not every 1,221 s.
    #[test]
    fn a_contract_in_debt_uses_half_of_an_idle_uplink() {
        let horizon = Duration::from_secs(1200);
        let total = idle_bytes_sent(1, RELAY_CAP, RELAY_LEG, horizon);
        let share = RELAY_CAP as f64 * IDLE_UPLINK_SHARE * horizon.as_secs_f64();
        assert!(total as f64 >= 0.9 * share, "sent only {total} of {share}");
        assert!(
            total as f64 <= share + RELAY_LEG as f64,
            "sent {total}, above {share} plus one leg"
        );
    }

    /// The #5057 protection: the idle allowance belongs to the node, so forty
    /// contracts in debt get no more out of it than one does.
    #[test]
    fn more_contracts_do_not_enlarge_the_idle_share() {
        let horizon = Duration::from_secs(1200);
        let total = idle_bytes_sent(40, RELAY_CAP, RELAY_LEG, horizon);
        let share = RELAY_CAP as f64 * IDLE_UPLINK_SHARE * horizon.as_secs_f64();
        assert!(total as f64 <= share + RELAY_LEG as f64, "sent {total}");
    }

    /// A leg can carry a maximum-size state and a summary as large. All of it
    /// must be repaid: with the per-contract debt clamp of 50 MiB such legs got
    /// twice the share, the whole uplink.
    #[test]
    fn legs_above_the_contract_debt_clamp_are_charged_in_full() {
        let cap = crate::config::DEFAULT_PEER_TOTAL_BANDWIDTH_LIMIT;
        let leg = 2 * MAX_DEBT_BYTES as usize;
        // Shorter than the 2,621 s in which the contract repays its own debt
        // and could send within its budget again.
        let horizon = Duration::from_secs(2400);
        let total = idle_bytes_sent(1, cap, leg, horizon);
        let share = cap as f64 * IDLE_UPLINK_SHARE * horizon.as_secs_f64();
        assert!(
            total as f64 <= share + leg as f64,
            "sent {total} of {share}"
        );
        assert!(total as f64 >= 0.9 * share, "sent only {total} of {share}");
    }

    /// Where `c` stands in the idle share. Panics unless it is in debt.
    fn idle_start(budget: &BroadcastBudget, c: &ContractInstanceId) -> u64 {
        let (now, rate, burst) = budget.snapshot();
        match budget.idle_candidacy(c, RELAY_LEG, now, rate, burst) {
            IdleCandidacy::InDebt { idle_start } => idle_start,
            IdleCandidacy::WithinBudget | IdleCandidacy::Serialized => {
                panic!("the contract is in debt")
            }
        }
    }

    /// Wait until the idle share admits a leg of `c`.
    fn next_idle_claim(
        budget: &Arc<BroadcastBudget>,
        clock: &SharedMockTimeSource,
        c: &ContractInstanceId,
    ) -> BudgetClaim {
        for _ in 0..300 {
            if let Some(claim) = idle_claim(budget, c, RELAY_LEG) {
                return claim;
            }
            clock.advance_time(Duration::from_secs(1));
        }
        panic!("an idle uplink must admit a leg")
    }

    /// A contract in debt that has not used the share yet starts where the
    /// others have got to, not at zero, so it cannot catch up on the turns
    /// they had before it came.
    /// FALSIFY: in `ContractBucket::idle_start`, return `idle_used`.
    #[test]
    fn a_new_contract_starts_level_with_the_others_in_the_idle_share() {
        let (budget, clock, _sent) = idle_budget(RELAY_CAP);
        let (first, second, newcomer) = (cid(1), cid(2), cid(3));
        for c in [&first, &second, &newcomer] {
            sink_into_debt(&budget, c);
        }
        for _ in 0..3 {
            for c in [&first, &second] {
                next_idle_claim(&budget, &clock, c).commit_wire_bytes(RELAY_LEG);
            }
        }
        let leg = RELAY_LEG as u64;
        assert_eq!(idle_start(&budget, &first), 3 * leg);
        assert_eq!(idle_start(&budget, &second), 3 * leg);
        assert_eq!(idle_start(&budget, &newcomer), 2 * leg);
        next_idle_claim(&budget, &clock, &newcomer).commit_wire_bytes(RELAY_LEG);
        assert_eq!(idle_start(&budget, &newcomer), 3 * leg, "one leg, no more");
    }

    /// A leg that sends nothing costs its contract no turn, unless it kept the
    /// others waiting: then it counts for the time it held the slot, or a
    /// contract whose legs all time out would keep the turn.
    /// FALSIFY: set `IDLE_HOLD_CHARGE_SHARE` to 0.
    #[test]
    fn an_unsent_idle_leg_is_charged_only_for_the_time_it_held_the_slot() {
        let (budget, clock, _sent) = idle_budget(RELAY_CAP);
        let (skips, waits) = (cid(1), cid(2));
        sink_into_debt(&budget, &skips);
        sink_into_debt(&budget, &waits);

        drop(next_idle_claim(&budget, &clock, &skips));
        assert_eq!(idle_start(&budget, &skips), 0);

        let mut claim = next_idle_claim(&budget, &clock, &skips);
        let slot = claim.take_idle_slot();
        clock.advance_time(Duration::from_secs(60));
        drop(claim);
        drop(slot);
        // A tenth of 50 KB/s for 60 s.
        assert_eq!(idle_start(&budget, &skips), 300_000);
        assert_eq!(idle_start(&budget, &waits), 0);

        // A leg that sent more than that is charged its bytes alone.
        let mut claim = next_idle_claim(&budget, &clock, &waits);
        let slot = claim.take_idle_slot();
        claim.commit_wire_bytes(RELAY_LEG);
        clock.advance_time(Duration::from_secs(60));
        drop(slot);
        assert_eq!(idle_start(&budget, &waits), RELAY_LEG as u64);
    }

    /// While the table is full, contracts without a bucket of their own take
    /// idle turns as one.
    #[test]
    fn untracked_contracts_share_one_place_in_the_idle_share() {
        let (budget, clock, _sent) = idle_budget(RELAY_CAP);
        let id = |i: u32| {
            let mut bytes = [0xEE; 32];
            bytes[..4].copy_from_slice(&i.to_le_bytes());
            ContractInstanceId::new(bytes)
        };
        for i in 0..MAX_TRACKED as u32 {
            sink_into_debt(&budget, &id(i));
        }
        let (one, other) = (id(u32::MAX), id(u32::MAX - 1));
        sink_into_debt(&budget, &one);
        assert_eq!(budget.tracked(), MAX_TRACKED);
        next_idle_claim(&budget, &clock, &one).commit_wire_bytes(RELAY_LEG);
        assert_eq!(idle_start(&budget, &other), RELAY_LEG as u64);
        assert_eq!(idle_start(&budget, &id(0)), 0);
    }

    /// The idle share follows the node's cap; without one it is what a default
    /// peer lends.
    #[test]
    fn idle_share_is_half_the_cap_or_half_the_default_peer_cap() {
        assert_eq!(idle_budget(4_000_000).0.idle_rate(), 2_000_000.0);
        assert_eq!(idle_budget(RELAY_CAP).0.idle_rate(), 50_000.0);
        assert_eq!(idle_budget(0).0.idle_rate(), 500_000.0);
    }

    #[test]
    fn a_budget_without_an_idle_share_never_opens() {
        let clock = SharedMockTimeSource::new();
        let budget = Arc::new(BroadcastBudget::new(Arc::new(clock.clone())));
        sink_into_debt(&budget, &cid(1));
        for _ in 0..10 {
            assert_eq!(budget.idle_check(), IdleCheck::NotYet { wake_in: None });
            assert!(idle_claim(&budget, &cid(1), RELAY_LEG).is_none());
            clock.advance_time(UPLINK_WINDOW);
        }
    }

    /// The share opens only after a measured window below half the cap, closes
    /// at once on a burst inside a window, and does not trust an average taken
    /// over a long gap.
    #[test]
    fn idle_share_yields_to_other_traffic() {
        let (budget, clock, sent) = idle_budget(RELAY_CAP);
        let busy_window = 2 * 50_000;
        open_idle_share(&budget, &clock);

        // Exactly half the cap over a window counts as busy.
        sent.fetch_add(busy_window, Ordering::Relaxed);
        clock.advance_time(UPLINK_WINDOW);
        assert_ne!(budget.idle_check(), IdleCheck::Open);
        // Just under it does not.
        sent.fetch_add(busy_window - 1, Ordering::Relaxed);
        clock.advance_time(UPLINK_WINDOW);
        assert_eq!(budget.idle_check(), IdleCheck::Open);

        // A burst 100 ms into the next window closes it before that ends.
        clock.advance_time(Duration::from_millis(100));
        assert_eq!(budget.idle_check(), IdleCheck::Open);
        sent.fetch_add(busy_window, Ordering::Relaxed);
        assert_eq!(
            budget.idle_check(),
            IdleCheck::NotYet {
                wake_in: Some(Duration::from_millis(1900))
            }
        );
        clock.advance_time(UPLINK_WINDOW);
        assert_eq!(budget.idle_check(), IdleCheck::Open, "the burst is over");

        // After a long gap: 5 s of full-rate sending averages out below half
        // the cap over 60 s, but may still be going on.
        clock.advance_time(Duration::from_secs(60));
        sent.fetch_add(5 * RELAY_CAP as u64, Ordering::Relaxed);
        open_idle_share(&budget, &clock);
    }

    /// A busy chat room's leg on a default peer.
    const ROOM_LEG: usize = 48_000;
    const PEER_CAP: usize = crate::config::DEFAULT_PEER_TOTAL_BANDWIDTH_LIMIT;

    /// When idle legs of `ROOM_LEG` bytes start in a minute on a node with this
    /// upload cap, one always waiting, while other traffic sends `other_bps` from
    /// `others_from` on. Each leg takes 5% more on the wire than it was
    /// charged, as packet headers do.
    fn room_leg_starts(cap: usize, other_bps: u64, others_from: Duration) -> Vec<Duration> {
        let (budget, clock, sent) = idle_budget(cap);
        let room = cid(1);
        sink_into_debt(&budget, &room);
        let step = Duration::from_millis(10);
        let (mut elapsed, mut starts) = (Duration::ZERO, Vec::new());
        while elapsed < Duration::from_secs(60) {
            if let Some(claim) = idle_claim(&budget, &room, ROOM_LEG) {
                claim.commit_wire_bytes(ROOM_LEG);
                sent.fetch_add(ROOM_LEG as u64 * 105 / 100, Ordering::Relaxed);
                starts.push(elapsed);
            }
            if elapsed >= others_from {
                sent.fetch_add(other_bps / 100, Ordering::Relaxed);
            }
            clock.advance_time(step);
            elapsed += step;
        }
        starts
    }

    /// The share's own legs do not count as the other traffic it yields to.
    /// When they did, it closed for two seconds after every two it was used,
    /// so a round of sends to many peers took twice as long.
    /// FALSIFY: in `uplink_busy_for`, do not subtract `own_bytes`.
    #[test]
    fn idle_legs_alone_never_make_the_uplink_busy() {
        let starts = room_leg_starts(PEER_CAP, 0, Duration::ZERO);
        let share = 500_000 * 60;
        let bytes = starts.len() * ROOM_LEG;
        assert!(bytes >= share * 9 / 10, "only {bytes} of {share} bytes");
        assert!(bytes <= share + ROOM_LEG, "{bytes} of {share} bytes");
        // 48 KB at 500 KB/s, rounded up to the 10 ms step.
        let longest = longest_gap(&starts);
        assert!(longest <= Duration::from_millis(110), "{longest:?}");
    }

    /// The same where one leg is more than a busy window's worth, so that it
    /// matters that a leg sent inline leaves the node after giving up its slot.
    /// FALSIFY: in `end_leg`, treat every leg as a stream.
    #[test]
    fn an_inline_leg_is_not_other_traffic_on_a_slow_node() {
        // 48 KB at 20 KB/s.
        let longest = longest_gap(&room_leg_starts(40_000, 0, Duration::ZERO));
        assert!(longest <= Duration::from_millis(2410), "{longest:?}");
    }

    /// Streams to slow peers, each shorter than a measurement window, leave the
    /// share open beside light other traffic.
    /// FALSIFY: in `end_leg`, drop the `UPLINK_WINDOW` condition.
    #[test]
    fn short_streams_to_slow_peers_do_not_close_the_share() {
        let (budget, clock, sent) = idle_budget(PEER_CAP);
        for leg in 0..50 {
            // 100 KB at 250 KB/s, beside 300 KB/s.
            let slot = start_stream(&budget, &clock, 100_000);
            clock.advance_time(Duration::from_millis(400));
            sent.fetch_add(105_000 + 120_000, Ordering::Relaxed);
            drop(slot);
            assert_eq!(budget.idle_check(), IdleCheck::Open, "after {leg}");
        }
    }

    /// Longest time from one of these starts to the next.
    fn longest_gap(starts: &[Duration]) -> Duration {
        let gaps = starts.windows(2).map(|w| w[1] - w[0]);
        gaps.max().expect("more than one leg")
    }

    /// Other traffic that begins while the share is in use still counts: a
    /// little under half the cap leaves the share open, half the cap closes it
    /// within one measurement window and for as long as it lasts.
    #[test]
    fn other_traffic_still_closes_the_share_while_it_is_in_use() {
        let begins = Duration::from_secs(30);
        let light = longest_gap(&room_leg_starts(PEER_CAP, 450_000, begins));
        assert!(light <= Duration::from_millis(110), "{light:?}");
        let yields = room_leg_starts(PEER_CAP, 500_000, begins);
        let last = yields.last().expect("open before the other traffic");
        assert!(*last >= Duration::from_secs(29), "{last:?}");
        assert!(*last <= begins + 2 * UPLINK_WINDOW, "{last:?}");
    }

    /// When legs of `RELAY_LEG` start on a `RELAY_CAP` node, one always
    /// waiting, if each is sent at `leg_bps` and takes 5% more on the wire than
    /// it was charged, while other traffic sends `other_bps`.
    fn long_leg_starts(leg_bps: u64, other_bps: u64) -> Vec<u64> {
        let (budget, clock, sent) = idle_budget(RELAY_CAP);
        let c = cid(1);
        sink_into_debt(&budget, &c);
        let mut starts = Vec::new();
        // The leg being sent: its slot and the wire bytes still to go.
        let mut sending: Option<(IdleSlot, u64)> = None;
        for second in 0..450 {
            if let Some(mut claim) = idle_claim(&budget, &c, RELAY_LEG) {
                let mut slot = claim.take_idle_slot().expect("on the idle share");
                claim.commit_wire_bytes(RELAY_LEG);
                slot.stream_started();
                sending = Some((slot, RELAY_LEG as u64 * 105 / 100));
                starts.push(second);
            }
            clock.advance_time(Duration::from_secs(1));
            sent.fetch_add(other_bps, Ordering::Relaxed);
            if let Some((slot, left)) = sending.take() {
                let step = left.min(leg_bps);
                sent.fetch_add(step, Ordering::Relaxed);
                if left > step {
                    sending = Some((slot, left - step));
                }
            }
        }
        starts
    }

    /// A leg that takes longer than `UPLINK_WINDOW_MAX` to send and repay is
    /// followed by the next as soon as it has been sent and repaid, though its
    /// packet headers and light other traffic exceed a busy window in total.
    /// FALSIFY: in `IdleShare::check`, measure only once nothing is owed; or
    /// set `PACKET_OVERHEAD_SHARE` to 0.
    #[test]
    fn a_long_idle_leg_does_not_close_the_share_behind_it() {
        // 5 MB at 50 KB/s: repaid after 100 s.
        assert_eq!(long_leg_starts(90_000, 5_000), [2, 102, 202, 302, 402]);
        // Sent at half the cap, so the headers take it 5 s past that.
        assert_eq!(long_leg_starts(50_000, 0), [2, 107, 212, 317, 422]);
    }

    /// A streamed leg of `bytes`, charged and holding the slot.
    fn start_stream(
        budget: &Arc<BroadcastBudget>,
        clock: &SharedMockTimeSource,
        bytes: usize,
    ) -> IdleSlot {
        let c = cid(1);
        if !budget.is_deferred(&c) {
            sink_into_debt(budget, &c);
        }
        let mut claim = next_idle_claim(budget, clock, &c);
        let mut slot = claim.take_idle_slot().expect("on the idle share");
        claim.commit_wire_bytes(bytes);
        slot.stream_started();
        slot
    }

    /// What the share says to an update that arrives after a leg of
    /// `RELAY_LEG`, which put `wire_bytes` on the wire at the full cap and was
    /// the last one queued, and a pause that nobody measured. Other traffic
    /// filled the whole cap for the last `busy_secs` of the pause.
    fn check_after_unwatched_leg(wire_bytes: usize, busy_secs: u64) -> IdleCheck {
        let (budget, clock, sent) = idle_budget(RELAY_CAP);
        let slot = start_stream(&budget, &clock, RELAY_LEG);
        clock.advance_time(Duration::from_secs((wire_bytes / RELAY_CAP) as u64));
        sent.fetch_add(wire_bytes as u64, Ordering::Relaxed);
        drop(slot);
        clock.advance_time(Duration::from_secs(150));
        sent.fetch_add(busy_secs * RELAY_CAP as u64, Ordering::Relaxed);
        budget.idle_check()
    }

    /// Nobody asks the share anything while nothing is queued, so a round's
    /// last leg must be accounted for when it ends.
    /// FALSIFY: in `end_leg`, give no stream credit.
    #[test]
    fn the_last_leg_of_a_round_does_not_delay_the_next_round() {
        let delivered = RELAY_LEG * 105 / 100;
        assert_eq!(check_after_unwatched_leg(delivered, 0), IdleCheck::Open);
        assert_ne!(check_after_unwatched_leg(delivered, 5), IdleCheck::Open);

        // A node without a cap can send more than that within one window.
        let (budget, clock, sent) = idle_budget(0);
        let slot = start_stream(&budget, &clock, RELAY_LEG);
        clock.advance_time(Duration::from_secs(1));
        sent.fetch_add(delivered as u64, Ordering::Relaxed);
        drop(slot);
        clock.advance_time(Duration::from_secs(60));
        assert_eq!(budget.idle_check(), IdleCheck::Open);
    }

    /// A leg that put less on the wire than it was charged, because it was
    /// compressed there or never sent, does not hide the traffic after it.
    /// FALSIFY: in `end_leg`, add every `leg` to `own_bytes`.
    #[test]
    fn bytes_a_leg_never_sent_do_not_hide_later_traffic() {
        for wire_bytes in [RELAY_LEG * 3 / 10, 0] {
            assert_eq!(check_after_unwatched_leg(wire_bytes, 0), IdleCheck::Open);
            for busy_secs in [1, 5, 49] {
                let check = check_after_unwatched_leg(wire_bytes, busy_secs);
                assert_ne!(check, IdleCheck::Open, "{wire_bytes}, {busy_secs} s");
            }
        }
    }

    /// The same while another leg waits, so that the share is asked at least
    /// every `MAX_WAKE_POLL_INTERVAL`, and the other traffic begins just
    /// before the leg is repaid.
    /// FALSIFY: in `end_leg`, add every `leg` to `own_bytes`, and never reset that.
    #[test]
    fn an_aborted_leg_does_not_hide_traffic_while_another_waits() {
        for (polls, busy_polls) in [(20, 1), (20, 10), (100, 2), (100, 50)] {
            let (budget, clock, sent) = idle_budget(RELAY_CAP);
            drop(start_stream(&budget, &clock, RELAY_LEG));
            // The debt is repaid at the last poll.
            let step = Duration::from_secs(100) / polls;
            for poll in 1..=polls {
                clock.advance_time(step);
                if poll > polls - busy_polls {
                    let bytes = step.as_secs() * RELAY_CAP as u64 * 9 / 10;
                    sent.fetch_add(bytes, Ordering::Relaxed);
                }
                let check = budget.idle_check();
                assert_ne!(check, IdleCheck::Open, "poll {poll} of {polls}");
            }
        }
    }

    /// The same for a leg repaid before it is next asked: 2.5 MB at 500 KB/s,
    /// failed 100 ms after it started, with the cap full for the last 2.5 s.
    /// FALSIFY: in `end_leg`, add every `leg` to `own_bytes`.
    #[test]
    fn a_leg_that_fails_at_once_does_not_hide_traffic() {
        let (budget, clock, sent) = idle_budget(1_000_000);
        let slot = start_stream(&budget, &clock, 2_500_000);
        clock.advance_time(Duration::from_millis(100));
        drop(slot);
        assert_ne!(budget.idle_check(), IdleCheck::Open, "still owed");
        clock.advance_time(Duration::from_millis(4900));
        sent.fetch_add(2_500_000, Ordering::Relaxed);
        assert_ne!(budget.idle_check(), IdleCheck::Open);
    }

    /// A stream that stalls, or is much smaller on the wire, and keeps the slot
    /// long after it is repaid does not hide other traffic that filled the cap
    /// for the last `busy_secs` before it ended. A slow stream alone costs the
    /// next leg nothing if it was short enough to be measured.
    /// FALSIFY: in `end_leg`, do not return early.
    #[test]
    fn a_stream_that_outlasts_its_repayment_does_not_hide_traffic() {
        // Cap, leg, its wire bytes, how long it holds the slot, busy for.
        for (cap, leg, wire, held, busy_secs) in [
            (1_000_000, RELAY_LEG, 0, 30, 5),
            (1_000_000, RELAY_LEG, RELAY_LEG / 10, 30, 5),
            (1_000_000, 2_000_000, 0, 7, 5),
            (RELAY_CAP, RELAY_LEG, 0, 120, 20),
            (RELAY_CAP, RELAY_LEG, 0, 120, 50),
        ] {
            let (budget, clock, sent) = idle_budget(cap);
            let slot = start_stream(&budget, &clock, leg);
            clock.advance_time(Duration::from_secs(held));
            sent.fetch_add((wire + busy_secs * cap) as u64, Ordering::Relaxed);
            drop(slot);
            let check = budget.idle_check();
            assert_ne!(check, IdleCheck::Open, "{cap} {leg} {wire} {held}");
        }
        let (budget, clock, sent) = idle_budget(1_000_000);
        let slot = start_stream(&budget, &clock, 2_000_000);
        clock.advance_time(Duration::from_secs(8));
        sent.fetch_add(2_100_000, Ordering::Relaxed);
        drop(slot);
        assert_eq!(budget.idle_check(), IdleCheck::Open);
    }

    /// A stream takes only what the node sent since it started out of the
    /// measurement, so streams that are compressed on the wire or fail do not
    /// keep the share open beside other traffic above half the cap, including
    /// what was sent while they negotiated an offer.
    /// FALSIFY: in `end_leg`, credit `leg` whatever was sent since the start.
    #[test]
    fn small_streams_do_not_hide_steady_traffic() {
        for (wire, other_bps) in [(20_000, 700_000), (20_000, 900_000), (0, 700_000)] {
            let (budget, clock, sent) = idle_budget(PEER_CAP);
            let c = cid(1);
            sink_into_debt(&budget, &c);
            open_idle_share(&budget, &clock);
            let wait = |ms: u64| {
                clock.advance_time(Duration::from_millis(ms));
                sent.fetch_add(other_bps * ms / 1000, Ordering::Relaxed);
            };
            let mut legs = 0;
            for _ in 0..6000 {
                wait(10);
                if let Some(mut claim) = idle_claim(&budget, &c, 200_000) {
                    let mut slot = claim.take_idle_slot().expect("on the idle share");
                    wait(100);
                    claim.commit_wire_bytes(200_000);
                    slot.stream_started();
                    wait(50);
                    sent.fetch_add(wire, Ordering::Relaxed);
                    legs += 1;
                }
            }
            assert!(legs <= 5, "{legs} legs, {wire} {other_bps}");
        }
    }

    /// Inline legs sent just before a stream, in the same measurement window.
    /// They neither lengthen the time a stalled stream is given, nor lose
    /// their own credit when a slow one is given none.
    /// FALSIFY: in `end_leg`, compare with `own_bytes + leg`, and reset
    /// `own_bytes` before the early return.
    #[test]
    fn inline_legs_before_a_stream_are_accounted_for_separately() {
        let inline_legs = |cap, leg: usize, count: u32, other_bps: u64| {
            let (budget, clock, sent) = idle_budget(cap);
            let c = cid(1);
            sink_into_debt(&budget, &c);
            open_idle_share(&budget, &clock);
            let gap = Duration::from_secs_f64(leg as f64 / budget.idle_rate());
            for _ in 0..count {
                let claim = idle_claim(&budget, &c, leg).expect("repaid");
                claim.commit_wire_bytes(leg);
                clock.advance_time(gap);
                let other = other_bps as f64 * gap.as_secs_f64();
                sent.fetch_add(leg as u64 * 105 / 100 + other as u64, Ordering::Relaxed);
            }
            (budget, clock, sent)
        };
        let stream = |budget: &Arc<BroadcastBudget>, bytes| {
            let mut claim = idle_claim(budget, &cid(1), bytes).expect("repaid");
            let mut slot = claim.take_idle_slot().expect("on the idle share");
            claim.commit_wire_bytes(bytes);
            slot.stream_started();
            slot
        };

        // Stalled for 7 s past repayment, with the cap full for the last 52 s.
        let (budget, clock, sent) = inline_legs(RELAY_CAP, 9_600, 10, 0);
        let slot = stream(&budget, RELAY_LEG);
        clock.advance_time(Duration::from_secs(107));
        sent.fetch_add(52 * RELAY_CAP as u64, Ordering::Relaxed);
        drop(slot);
        assert_ne!(budget.idle_check(), IdleCheck::Open);

        // 70 KB to a slow peer, beside 400 KB/s.
        let (budget, clock, sent) = inline_legs(PEER_CAP, ROOM_LEG, 19, 400_000);
        let slot = stream(&budget, 70_000);
        clock.advance_time(Duration::from_millis(2100));
        sent.fetch_add(73_500 + 840_000, Ordering::Relaxed);
        drop(slot);
        assert_eq!(budget.idle_check(), IdleCheck::Open);
    }

    /// Legs sent within their contract's budget are other traffic to the share.
    #[test]
    fn legs_within_budget_count_as_other_traffic() {
        let (budget, clock, sent) = idle_budget(RELAY_CAP);
        open_idle_share(&budget, &clock);
        assert!(send_leg(&budget, &cid(1), RELAY_LEG));
        sent.fetch_add(RELAY_LEG as u64, Ordering::Relaxed);
        assert_ne!(budget.idle_check(), IdleCheck::Open);
    }

    /// After a pause in which the node sent less than a busy window's worth in
    /// total, no part of it can have been busy, so the next update goes at
    /// once instead of waiting for a new measurement.
    /// FALSIFY: in `uplink_busy_for`, call every window older than
    /// `UPLINK_WINDOW_MAX` busy.
    #[test]
    fn the_share_is_open_at_once_after_a_quiet_pause() {
        let (budget, clock, sent) = idle_budget(RELAY_CAP);
        let busy_window = 2 * 50_000;
        open_idle_share(&budget, &clock);

        clock.advance_time(Duration::from_secs(600));
        sent.fetch_add(busy_window - 1, Ordering::Relaxed);
        assert_eq!(budget.idle_check(), IdleCheck::Open);

        // One byte more could all have been sent just now.
        clock.advance_time(Duration::from_secs(600));
        sent.fetch_add(busy_window, Ordering::Relaxed);
        open_idle_share(&budget, &clock);
    }

    /// One idle leg at a time: the slot outlives the commit, and is free again
    /// when dropped.
    #[test]
    fn idle_slot_admits_one_leg_until_dropped() {
        let (budget, clock, _sent) = idle_budget(RELAY_CAP);
        let (a, b) = (cid(1), cid(2));
        sink_into_debt(&budget, &a);
        sink_into_debt(&budget, &b);
        open_idle_share(&budget, &clock);

        let mut claim = idle_claim(&budget, &a, RELAY_LEG).expect("idle uplink");
        let slot = claim.take_idle_slot().expect("admitted on the idle share");
        claim.commit_wire_bytes(1);
        for _ in 0..60 {
            clock.advance_time(UPLINK_WINDOW);
            assert_eq!(budget.idle_check(), IdleCheck::NotYet { wake_in: None });
            assert!(idle_claim(&budget, &b, RELAY_LEG).is_none());
        }
        drop(slot);
        assert!(idle_claim(&budget, &b, RELAY_LEG).is_some());
    }

    /// An idle leg leaves its contract's own debt alone, and one that is never
    /// sent costs the share nothing.
    #[test]
    fn idle_legs_are_charged_to_the_idle_share_only() {
        let (budget, clock, _sent) = idle_budget(RELAY_CAP);
        let c = cid(1);
        sink_into_debt(&budget, &c);
        open_idle_share(&budget, &clock);

        let before = budget.tokens_for_test(&c);
        drop(idle_claim(&budget, &c, RELAY_LEG).expect("idle uplink"));
        assert_eq!(budget.idle_check(), IdleCheck::Open, "nothing was sent");
        idle_claim(&budget, &c, RELAY_LEG)
            .expect("idle uplink")
            .commit_wire_bytes(RELAY_LEG);
        assert_eq!(budget.tokens_for_test(&c), before);
        assert_ne!(budget.idle_check(), IdleCheck::Open, "the leg is owed");
    }

    /// While its contract has credit a leg goes on the contract's own budget,
    /// even if the queue offered it the idle share.
    #[test]
    fn a_contract_with_credit_does_not_use_the_idle_share() {
        let (budget, clock, _sent) = idle_budget(RELAY_CAP);
        open_idle_share(&budget, &clock);
        let mut claim = idle_claim(&budget, &cid(1), RELAY_LEG).expect("full bucket");
        assert!(claim.take_idle_slot().is_none());
        claim.commit_wire_bytes(RELAY_LEG);
        assert_eq!(budget.idle_check(), IdleCheck::Open);
    }

    /// #6574: one republish of a 5.5 MB web container (always full state)
    /// must reach a node's co-hosts without waiting on the budget. With the
    /// former 2 MiB burst only the first leg went out and each further one
    /// waited ~23 minutes. FALSIFY: set `DEFAULT_CONTRACT_BURST_BYTES` back to
    /// 2 MiB and the second leg is deferred.
    #[test]
    fn a_web_app_republish_reaches_every_co_host_at_once() {
        let clock = SharedMockTimeSource::new();
        let budget = Arc::new(BroadcastBudget::new(Arc::new(clock)));
        let c = cid(1);
        for leg in 0..11 {
            assert!(
                send_leg(&budget, &c, WEB_APP_STATE),
                "leg {leg} of a 5.5 MB republish must not be paced"
            );
        }
    }

    /// The other half of #6574's burst change: the sustained rate still bounds
    /// a contract that republishes continuously. Over six hours it may send at
    /// most burst + rate * t + one leg (a leg is admitted at `tokens >= 0`),
    /// and it must keep sending (never frozen).
    #[test]
    fn a_continuously_republishing_contract_is_still_paced() {
        let clock = SharedMockTimeSource::new();
        let budget = Arc::new(BroadcastBudget::new(Arc::new(clock.clone())));
        let c = cid(2);
        let horizon = Duration::from_secs(6 * 3600);
        let step = Duration::from_secs(60);
        let mut sent = 0usize;
        let mut elapsed = Duration::ZERO;
        while elapsed <= horizon {
            while send_leg(&budget, &c, WEB_APP_STATE) {
                sent += WEB_APP_STATE;
            }
            clock.advance_time(step);
            elapsed += step;
        }
        let bound = DEFAULT_CONTRACT_BURST_BYTES
            + UNCAPPED_CONTRACT_BUDGET_BYTES_PER_SEC * elapsed.as_secs_f64()
            + WEB_APP_STATE as f64;
        assert!(
            (sent as f64) <= bound,
            "sent {sent} bytes in {elapsed:?}, above the {bound} byte bound"
        );
        let floor = UNCAPPED_CONTRACT_BUDGET_BYTES_PER_SEC * horizon.as_secs_f64();
        assert!(
            (sent as f64) >= floor,
            "sent {sent} bytes, below the sustained rate's {floor}: pacing froze"
        );

        // Once the burst is spent, a further two hours carry only the
        // sustained rate (plus the one leg admitted at `tokens >= 0`), and at
        // least one leg still goes out.
        let window = Duration::from_secs(2 * 3600);
        let mut window_sent = 0usize;
        let mut waited = Duration::ZERO;
        while waited < window {
            while send_leg(&budget, &c, WEB_APP_STATE) {
                window_sent += WEB_APP_STATE;
            }
            clock.advance_time(step);
            waited += step;
        }
        let window_bound =
            UNCAPPED_CONTRACT_BUDGET_BYTES_PER_SEC * window.as_secs_f64() + WEB_APP_STATE as f64;
        assert!(
            (window_sent as f64) <= window_bound,
            "after the burst, {window_sent} bytes in two hours exceeds {window_bound}"
        );
        assert!(window_sent > 0, "pacing must not freeze after the burst");
    }

    /// #6574 review: on a node with an upload cap the burst is sized from the
    /// node's uplink (at most `BURST_UPLINK_SECONDS` of it), never below the
    /// pre-#6574 scaling, and an uncapped node gets the full default. Without
    /// the uplink bound a 20 KiB/s node would give one contract a 64 MiB burst,
    /// about 55 minutes of its whole uplink.
    #[test]
    fn capped_node_burst_is_bounded_by_its_uplink() {
        let budget = Arc::new(BroadcastBudget::new(Arc::new(SharedMockTimeSource::new())));
        let mgr = Arc::new(GlobalBandwidthManager::new(0, None));
        budget.attach_global_bandwidth(Arc::clone(&mgr));

        assert_eq!(budget.effective_limits().1, DEFAULT_CONTRACT_BURST_BYTES);

        // 20 KiB/s: the rate sits at the 4 KiB/s floor, and the burst stays
        // at the legacy 2 MiB, not 64 MiB.
        mgr.set_total_limit(20 * 1024);
        let (rate, burst) = budget.effective_limits();
        assert_eq!(rate, CONTRACT_BUDGET_FLOOR_BYTES_PER_SEC);
        assert_eq!(burst, rate * LEGACY_BURST_SECONDS);
        assert!(
            burst <= 20.0 * 1024.0 * 120.0,
            "burst must not outlast ~100s of uplink (the legacy floor is ~102s)"
        );

        // 200 KiB/s: 100 s of uplink, between the legacy floor and the default.
        mgr.set_total_limit(200 * 1024);
        assert_eq!(
            budget.effective_limits().1,
            200.0 * 1024.0 * BURST_UPLINK_SECONDS
        );

        // 1 MiB/s: capped at the default burst.
        mgr.set_total_limit(1024 * 1024);
        assert_eq!(budget.effective_limits().1, DEFAULT_CONTRACT_BURST_BYTES);
    }

    #[test]
    fn healthy_small_delta_contract_never_throttles_and_runs_concurrently() {
        let clock = SharedMockTimeSource::new();
        let budget = Arc::new(BroadcastBudget::new(Arc::new(clock)));
        let (ns, nl) = notifies();
        let c = cid(1);

        // 12 concurrent 1.5 KiB deltas (River-scale) all admitted concurrently.
        let mut claims = Vec::new();
        for _ in 0..12 {
            match budget.try_acquire(&c, 1500, &ns, &nl) {
                BudgetDecision::Ready(claim) => claims.push(claim),
                BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                    panic!("healthy contract with full burst must not be throttled");
                }
            }
        }
        for claim in claims {
            claim.commit_wire_bytes(1500);
        }
        assert!(!budget.is_deferred(&c));
        let rem = budget.tokens_for_test(&c).unwrap();
        assert_eq!(rem, DEFAULT_CONTRACT_BURST_BYTES - 18_000.0);
    }

    #[test]
    fn heavy_contract_defers_recovers_and_counts_second_episode() {
        let clock = SharedMockTimeSource::new();
        let budget = Arc::new(BroadcastBudget::with_limits(
            Arc::new(clock.clone()),
            4096.0,
            8192.0,
        ));
        let (ns, nl) = notifies();
        let c = cid(2);

        // Single 20 KiB send (> 8 KiB burst!) is admitted when tokens >= 0,
        // leaving -12 KiB deficit (3 seconds at 4 KiB/s).
        let claim = match budget.try_acquire(&c, 20 * 1024, &ns, &nl) {
            BudgetDecision::Ready(c) => c,
            BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                panic!("initial send must be admitted")
            }
        };
        claim.commit_wire_bytes(20 * 1024);
        assert!(budget.is_deferred(&c));

        // First deferred check reports newly_paced = true, wake_in = 3s.
        let (now, rate, burst) = budget.snapshot();
        match budget.check_ready_at(&c, PROBE, now, rate, burst) {
            BudgetCheck::Deferred {
                wake_in,
                newly_paced,
            } => {
                assert!(
                    newly_paced,
                    "first deferral of episode must flag newly_paced"
                );
                assert_eq!(wake_in, Duration::from_secs(3));
            }
            BudgetCheck::Ready | BudgetCheck::InFlightSerialized => {
                panic!("expected Deferred while in debt")
            }
        }

        // Second check in same pacing episode reports newly_paced = false.
        match budget.try_acquire(&c, PROBE, &ns, &nl) {
            BudgetDecision::Deferred { newly_paced } => {
                assert!(!newly_paced, "repeat scan must not re-flag newly_paced");
            }
            BudgetDecision::Ready(_) | BudgetDecision::InFlightSerialized => {
                panic!("expected Deferred while still in debt")
            }
        }

        // Advance 3s: bucket refills to 0.0 -> contract is admitted again,
        // resetting `paced = false`. Dropping without committing debits 0 bytes.
        clock.advance_time(Duration::from_secs(3));
        assert!(!budget.is_deferred(&c));
        match budget.try_acquire(&c, PROBE, &ns, &nl) {
            BudgetDecision::Ready(claim) => drop(claim),
            BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                panic!("contract must recover once tokens refill to 0")
            }
        }
        assert!(!budget.is_deferred(&c));

        // Re-entering debt starts a NEW pacing episode (`newly_paced == true`).
        let claim2 = match budget.try_acquire(&c, 4096, &ns, &nl) {
            BudgetDecision::Ready(c) => c,
            BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                panic!("recovered contract must admit next leg")
            }
        };
        claim2.commit_wire_bytes(4096);
        let (now, rate, burst) = budget.snapshot();
        match budget.check_ready_at(&c, PROBE, now, rate, burst) {
            BudgetCheck::Deferred {
                newly_paced,
                wake_in,
            } => {
                assert!(
                    newly_paced,
                    "re-entering debt after recovery must flag newly_paced again"
                );
                assert_eq!(wake_in, Duration::from_secs(1));
            }
            BudgetCheck::Ready | BudgetCheck::InFlightSerialized => {
                panic!("expected Deferred on second episode")
            }
        }
    }

    #[tokio::test]
    async fn serializes_in_flight_legs_and_wakes_both_lanes_on_drop_and_debt_commit() {
        let clock = SharedMockTimeSource::new();
        let budget = Arc::new(BroadcastBudget::with_limits(
            Arc::new(clock),
            4096.0,
            10_000.0,
        ));
        let (ns, nl) = notifies();
        let c = cid(3);

        // Drain 6000 B so tokens = 4000 B (< half burst = 5000 B).
        let first = match budget.try_acquire(&c, 1000, &ns, &nl) {
            BudgetDecision::Ready(c) => c,
            BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                panic!("first send ready")
            }
        };
        first.commit_wire_bytes(6000);

        // Probe leg admitted (in_flight becomes 1).
        let probe = match budget.try_acquire(&c, 1000, &ns, &nl) {
            BudgetDecision::Ready(c) => c,
            BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                panic!("probe leg should be admitted")
            }
        };
        // Sibling leg serialized; registers `has_serialized_waiter`.
        assert!(matches!(
            budget.try_acquire(&c, 1000, &ns, &nl),
            BudgetDecision::InFlightSerialized
        ));

        // Dropping probe undebited must wake BOTH notify channels.
        let small_fut = ns.notified();
        let large_fut = nl.notified();
        tokio::pin!(small_fut);
        tokio::pin!(large_fut);
        small_fut.as_mut().enable();
        large_fut.as_mut().enable();
        drop(probe);
        tokio::time::timeout(Duration::from_millis(100), small_fut)
            .await
            .expect("drop of serialized probe must wake small_notify");
        tokio::time::timeout(Duration::from_millis(100), large_fut)
            .await
            .expect("drop of serialized probe must wake large_notify");

        // Second probe commits enough bytes to push tokens < 0.0 (debt!).
        // Both notify channels MUST still wake so parked lanes transition from
        // InFlightSerialized (wake_in: None) to a timed Deferred sleep.
        let probe2 = match budget.try_acquire(&c, 1000, &ns, &nl) {
            BudgetDecision::Ready(c) => c,
            BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                panic!("second probe must be admitted")
            }
        };
        assert!(matches!(
            budget.try_acquire(&c, 1000, &ns, &nl),
            BudgetDecision::InFlightSerialized
        ));
        let small_debt = ns.notified();
        let large_debt = nl.notified();
        tokio::pin!(small_debt);
        tokio::pin!(large_debt);
        small_debt.as_mut().enable();
        large_debt.as_mut().enable();
        probe2.commit_wire_bytes(20_000);
        assert!(budget.is_deferred(&c));
        tokio::time::timeout(Duration::from_millis(100), small_debt)
            .await
            .expect("debt-entering commit must wake small_notify");
        tokio::time::timeout(Duration::from_millis(100), large_debt)
            .await
            .expect("debt-entering commit must wake large_notify");
    }

    #[test]
    fn large_estimated_state_serializes_to_single_probe_even_at_full_burst() {
        let clock = SharedMockTimeSource::new();
        let budget = Arc::new(BroadcastBudget::new(Arc::new(clock)));
        let (ns, nl) = notifies();
        let c = cid(5);

        // A contract whose state is over half the burst, at full burst: first
        // leg is admitted, but a second concurrent leg would overshoot the
        // remaining tokens before the first debits, so it is serialized and
        // OfferState/upgrade_slots cannot launch concurrent multi-MB sends past
        // the budget. Sized from the burst so the property survives a change
        // to the default (#6574 raised it from 2 MiB).
        let large = (DEFAULT_CONTRACT_BURST_BYTES * 0.6) as usize;
        assert!((large as f64) < DEFAULT_CONTRACT_BURST_BYTES);
        assert!(2.0 * large as f64 > DEFAULT_CONTRACT_BURST_BYTES);
        let first = match budget.try_acquire(&c, large, &ns, &nl) {
            BudgetDecision::Ready(c) => c,
            BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                panic!("first large leg must be admitted")
            }
        };
        assert!(matches!(
            budget.try_acquire(&c, large, &ns, &nl),
            BudgetDecision::InFlightSerialized
        ));
        drop(first);
        assert!(matches!(
            budget.try_acquire(&c, large, &ns, &nl),
            BudgetDecision::Ready(_)
        ));
    }

    /// #6583 option B: the sustained rate is 2% of the node's configured
    /// upload cap, at least 4 KiB/s and at most 32 KiB/s; an uncapped node
    /// gets 32 KiB/s. FALSIFY: set `NODE_CAP_CONTRACT_RATE_SHARE` to `0.0001`
    /// and the 1 MB/s case falls back to the 4 KiB/s floor.
    #[test]
    fn contract_rate_is_two_percent_of_the_cap_between_floor_and_ceiling() {
        let ceiling = UNCAPPED_CONTRACT_BUDGET_BYTES_PER_SEC;
        // Uncapped: the ceiling.
        assert_eq!(contract_rate_for_cap(None, ceiling), 32.0 * 1024.0);
        // Capped, default peer (1 MB/s): 2% = 20,000 B/s.
        assert_eq!(contract_rate_for_cap(Some(1_000_000), ceiling), 20_000.0);
        // Capped, 2% above the ceiling (10 MB/s -> 200 KB/s): the ceiling.
        assert_eq!(contract_rate_for_cap(Some(10_000_000), ceiling), ceiling);
        // Below the floor (100 KB/s -> 2,000 B/s): the 4 KiB/s floor.
        assert_eq!(
            contract_rate_for_cap(Some(100_000), ceiling),
            CONTRACT_BUDGET_FLOOR_BYTES_PER_SEC
        );
        // Around the two boundaries, derived from the constants so a change
        // of share moves them with it: the rate rises strictly with the cap
        // between floor and ceiling, and is clamped outside.
        let floor_cap =
            (CONTRACT_BUDGET_FLOOR_BYTES_PER_SEC / NODE_CAP_CONTRACT_RATE_SHARE) as usize;
        let ceiling_cap = (ceiling / NODE_CAP_CONTRACT_RATE_SHARE) as usize;
        assert_eq!(
            contract_rate_for_cap(Some(floor_cap - 1_000), ceiling),
            CONTRACT_BUDGET_FLOOR_BYTES_PER_SEC
        );
        let just_above_floor = contract_rate_for_cap(Some(floor_cap + 1_000), ceiling);
        assert_eq!(
            just_above_floor,
            (floor_cap + 1_000) as f64 * NODE_CAP_CONTRACT_RATE_SHARE
        );
        assert!(just_above_floor > CONTRACT_BUDGET_FLOOR_BYTES_PER_SEC);
        let just_below_ceiling = contract_rate_for_cap(Some(ceiling_cap - 1_000), ceiling);
        assert_eq!(
            just_below_ceiling,
            (ceiling_cap - 1_000) as f64 * NODE_CAP_CONTRACT_RATE_SHARE
        );
        assert!(just_below_ceiling < ceiling && just_below_ceiling > just_above_floor);
        assert_eq!(contract_rate_for_cap(Some(1_600_000), ceiling), 32_000.0);
        assert_eq!(
            contract_rate_for_cap(Some(ceiling_cap + 1_000), ceiling),
            ceiling
        );
        // Boundary between the 20% share and the 4 KiB/s floor (20 KiB/s = 20,480 B/s).
        assert_eq!(
            contract_rate_for_cap(Some(20 * 1024 - 1), ceiling),
            (20 * 1024 - 1) as f64 * NODE_CAP_SINGLE_CONTRACT_SHARE
        );
        assert_eq!(
            contract_rate_for_cap(Some(20 * 1024), ceiling),
            CONTRACT_BUDGET_FLOOR_BYTES_PER_SEC
        );
        // A very small cap: 20% of the cap binds below the floor.
        assert_eq!(contract_rate_for_cap(Some(10_000), ceiling), 2_000.0);
        // Boundary between the 512 B/s minimum and 20% of the cap (2,560 B/s).
        assert_eq!(
            contract_rate_for_cap(Some(2_560), ceiling),
            MIN_CONTRACT_BUDGET_BYTES_PER_SEC
        );
        assert!(contract_rate_for_cap(Some(2_561), ceiling) > MIN_CONTRACT_BUDGET_BYTES_PER_SEC);
        // Tiny / zero caps clamp safely to the hard 512 B/s minimum; usize::MAX stays finite.
        assert_eq!(
            contract_rate_for_cap(Some(100), ceiling),
            MIN_CONTRACT_BUDGET_BYTES_PER_SEC
        );
        assert_eq!(
            contract_rate_for_cap(Some(0), ceiling),
            MIN_CONTRACT_BUDGET_BYTES_PER_SEC
        );
        assert_eq!(contract_rate_for_cap(Some(usize::MAX), ceiling), ceiling);
        // A test budget whose ceiling is below the floor keeps its ceiling.
        assert_eq!(contract_rate_for_cap(Some(1_000_000), 1_000.0), 1_000.0);

        // The live budget reads the node's cap, and follows a live change.
        // The burst is unchanged by #6583: 64 MiB uncapped and at 1 MB/s
        // (100 s of uplink exceeds it), 100 s of uplink at 100 KB/s.
        let budget = Arc::new(BroadcastBudget::new(Arc::new(SharedMockTimeSource::new())));
        let mgr = Arc::new(GlobalBandwidthManager::new(0, None));
        budget.attach_global_bandwidth(Arc::clone(&mgr));
        assert_eq!(
            budget.effective_limits(),
            (ceiling, DEFAULT_CONTRACT_BURST_BYTES)
        );
        mgr.set_total_limit(1_000_000);
        assert_eq!(
            budget.effective_limits(),
            (20_000.0, DEFAULT_CONTRACT_BURST_BYTES)
        );
        mgr.set_total_limit(100_000);
        assert_eq!(
            budget.effective_limits(),
            (
                CONTRACT_BUDGET_FLOOR_BYTES_PER_SEC,
                100_000.0 * BURST_UPLINK_SECONDS
            )
        );
        mgr.set_total_limit(usize::MAX);
        assert_eq!(
            budget.effective_limits(),
            (ceiling, DEFAULT_CONTRACT_BURST_BYTES)
        );
    }

    /// #6592: a relay that has sent a maximum-size leg sits `MAX_DEBT_BYTES`
    /// (50 MiB) in debt and defers every further leg for that contract until
    /// the debt is repaid. At the default 1 MB/s cap that takes
    /// 50 MiB / 20,000 B/s = 2621.44 s (about 44 minutes); uncapped,
    /// 50 MiB / 32 KiB/s = 1600 s. The former flat 4 KiB/s took 12,800 s.
    /// FALSIFY: set `NODE_CAP_CONTRACT_RATE_SHARE` to `0.0001` and the capped
    /// relay is still deferred at 2622 s.
    #[test]
    fn a_maximum_size_relay_debt_clears_in_the_expected_time() {
        fn assert_clears(cap: Option<usize>, expected_secs: f64) {
            let clock = SharedMockTimeSource::new();
            let budget = Arc::new(BroadcastBudget::new(Arc::new(clock.clone())));
            let mgr = Arc::new(GlobalBandwidthManager::new(cap.unwrap_or(0), None));
            budget.attach_global_bandwidth(Arc::clone(&mgr));
            let c = cid(9);
            let (ns, nl) = notifies();
            // Spend the whole burst and one maximum-size leg on top of it.
            let (_, _, burst) = budget.snapshot();
            match budget.try_acquire(&c, PROBE, &ns, &nl) {
                BudgetDecision::Ready(claim) => {
                    claim.commit_wire_bytes(burst as usize + MAX_DEBT_BYTES as usize)
                }
                BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                    panic!("a full bucket must admit the first leg")
                }
            }
            assert_eq!(budget.tokens_for_test(&c), Some(-MAX_DEBT_BYTES));

            // One second before the debt is repaid: still deferred.
            clock.advance_time(Duration::from_secs_f64(expected_secs - 1.0));
            let (now, rate, burst) = budget.snapshot();
            assert!(
                matches!(
                    budget.check_ready_at(&c, PROBE, now, rate, burst),
                    BudgetCheck::Deferred { .. }
                ),
                "cap {cap:?}: must still be deferred at {}s",
                expected_secs - 1.0
            );
            // One second after: the next main-bucket leg goes out.
            clock.advance_time(Duration::from_secs(2));
            let (now, rate, burst) = budget.snapshot();
            assert!(
                matches!(
                    budget.check_ready_at(&c, PROBE, now, rate, burst),
                    BudgetCheck::Ready
                ),
                "cap {cap:?}: debt must be clear by {}s",
                expected_secs + 1.0
            );
            assert!(
                matches!(
                    budget.try_acquire(&c, PROBE, &ns, &nl),
                    BudgetDecision::Ready(_)
                ),
                "cap {cap:?}: try_acquire must admit a follow-up main-bucket leg once debt clears"
            );
        }
        assert_clears(Some(1_000_000), MAX_DEBT_BYTES / 20_000.0);
        assert_clears(None, MAX_DEBT_BYTES / (32.0 * 1024.0));
        // A high cap hits the 32 KiB/s ceiling and clears in 1600 s, not faster.
        assert_clears(Some(100_000_000), MAX_DEBT_BYTES / (32.0 * 1024.0));
        // A cap with 2% below the floor keeps the floor's 12,800 s.
        assert_clears(Some(100_000), MAX_DEBT_BYTES / (4.0 * 1024.0));

        // Live cap transitions while a bucket is in debt (with a periodic check
        // standing in for `BroadcastQueue`'s `MAX_WAKE_POLL_INTERVAL` polling):
        // 1. Cap raised (100 KB/s -> 1 MB/s): remaining debt clears at 20,000 B/s.
        // 2. Cap lowered (1 MB/s -> 100 KB/s): remaining debt slows to 4 KiB/s.
        // 3. Cap cleared to uncapped (1 MB/s -> 0): remaining debt clears at 32 KiB/s.
        fn assert_cap_change_while_in_debt(
            initial_cap: usize,
            initial_rate: f64,
            elapsed_before_change: f64,
            new_cap: usize,
            new_rate: f64,
        ) {
            let clock = SharedMockTimeSource::new();
            let budget = Arc::new(BroadcastBudget::new(Arc::new(clock.clone())));
            let mgr = Arc::new(GlobalBandwidthManager::new(initial_cap, None));
            budget.attach_global_bandwidth(Arc::clone(&mgr));
            let c = cid(10);
            let (ns, nl) = notifies();
            let (_, _, burst) = budget.snapshot();
            match budget.try_acquire(&c, PROBE, &ns, &nl) {
                BudgetDecision::Ready(claim) => {
                    claim.commit_wire_bytes(burst as usize + MAX_DEBT_BYTES as usize)
                }
                BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                    panic!("a full bucket must admit the first leg")
                }
            }
            // While a deferred contract has queued legs, the queue re-checks it
            // at least every `MAX_WAKE_POLL_INTERVAL`, which refills the bucket
            // at the rate in force; one check here stands in for those.
            clock.advance_time(Duration::from_secs_f64(elapsed_before_change));
            let (now, rate, burst) = budget.snapshot();
            assert!(matches!(
                budget.check_ready_at(&c, PROBE, now, rate, burst),
                BudgetCheck::Deferred { .. }
            ));
            mgr.set_total_limit(new_cap);
            let rest = (MAX_DEBT_BYTES - elapsed_before_change * initial_rate) / new_rate;
            clock.advance_time(Duration::from_secs_f64(rest - 1.0));
            let (now, rate, burst) = budget.snapshot();
            assert!(matches!(
                budget.check_ready_at(&c, PROBE, now, rate, burst),
                BudgetCheck::Deferred { .. }
            ));
            clock.advance_time(Duration::from_secs(2));
            let (now, rate, burst) = budget.snapshot();
            assert!(matches!(
                budget.check_ready_at(&c, PROBE, now, rate, burst),
                BudgetCheck::Ready
            ));
        }
        assert_cap_change_while_in_debt(
            100_000,
            CONTRACT_BUDGET_FLOOR_BYTES_PER_SEC,
            1000.0,
            1_000_000,
            20_000.0,
        );
        assert_cap_change_while_in_debt(
            1_000_000,
            20_000.0,
            1000.0,
            100_000,
            CONTRACT_BUDGET_FLOOR_BYTES_PER_SEC,
        );
        assert_cap_change_while_in_debt(
            1_000_000,
            20_000.0,
            1000.0,
            0,
            UNCAPPED_CONTRACT_BUDGET_BYTES_PER_SEC,
        );
    }

    #[test]
    fn scales_with_live_global_bandwidth_cap_and_clamps_bounds() {
        let clock = SharedMockTimeSource::new();
        let budget = Arc::new(BroadcastBudget::new(Arc::new(clock)));
        let mgr = Arc::new(GlobalBandwidthManager::new(0, None));
        budget.attach_global_bandwidth(Arc::clone(&mgr));

        // Uncapped -> 32 KiB/s, 64 MiB burst.
        let (rate, burst) = budget.effective_limits();
        assert_eq!(rate, UNCAPPED_CONTRACT_BUDGET_BYTES_PER_SEC);
        assert_eq!(burst, DEFAULT_CONTRACT_BURST_BYTES);

        // Live cap 10,000 B/s -> 20% = 2,000 B/s, burst scaled proportionally.
        mgr.set_total_limit(10_000);
        let (rate_capped, burst_capped) = budget.effective_limits();
        assert_eq!(rate_capped, 2_000.0);
        assert_eq!(burst_capped, 2_000.0 * LEGACY_BURST_SECONDS);

        // Tiny live cap (100 B/s) clamps to MIN_CONTRACT_BUDGET_BYTES_PER_SEC (512 B/s).
        mgr.set_total_limit(100);
        assert_eq!(
            budget.effective_limits().0,
            MIN_CONTRACT_BUDGET_BYTES_PER_SEC
        );

        // Huge live cap (100 MiB/s) stays at the uncapped ceiling (32 KiB/s).
        mgr.set_total_limit(100 * 1024 * 1024);
        assert_eq!(
            budget.effective_limits().0,
            UNCAPPED_CONTRACT_BUDGET_BYTES_PER_SEC
        );

        // Debt clamp at -MAX_DEBT_BYTES and wake_in clamp at MAX_WAKE_POLL_INTERVAL.
        let (ns, nl) = notifies();
        let c = cid(4);
        if let BudgetDecision::Ready(claim) = budget.try_acquire(&c, PROBE, &ns, &nl) {
            claim.commit_wire_bytes(200 * 1024 * 1024);
        }
        assert_eq!(budget.tokens_for_test(&c), Some(-MAX_DEBT_BYTES));
        let (now, rate, burst) = budget.snapshot();
        match budget.check_ready_at(&c, PROBE, now, rate, burst) {
            BudgetCheck::Deferred { wake_in, .. } => {
                assert_eq!(wake_in, MAX_WAKE_POLL_INTERVAL);
            }
            BudgetCheck::Ready | BudgetCheck::InFlightSerialized => {
                panic!("expected clamped Deferred wake")
            }
        }

        // Sub-millisecond deficit clamps to MIN_NONZERO_WAIT (1 ms).
        let c_tiny = cid(6);
        let tiny_budget = Arc::new(BroadcastBudget::with_limits(
            Arc::new(SharedMockTimeSource::new()),
            100_000.0,
            1000.0,
        ));
        if let BudgetDecision::Ready(claim) = tiny_budget.try_acquire(&c_tiny, 1001, &ns, &nl) {
            claim.commit_wire_bytes(1001);
        }
        let (now, rate, burst) = tiny_budget.snapshot();
        match tiny_budget.check_ready_at(&c_tiny, PROBE, now, rate, burst) {
            BudgetCheck::Deferred { wake_in, .. } => {
                assert_eq!(wake_in, MIN_NONZERO_WAIT);
            }
            BudgetCheck::Ready | BudgetCheck::InFlightSerialized => {
                panic!("expected MIN_NONZERO_WAIT clamp on tiny deficit")
            }
        }

        // Reducing burst clamps existing tokens down even at elapsed == 0
        // inside `ContractBucket::refill` (not merely `projected_tokens`).
        let c_clamp = cid(7);
        mgr.set_total_limit(0);
        let claim = match budget.try_acquire(&c_clamp, 100, &ns, &nl) {
            BudgetDecision::Ready(c) => c,
            BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                panic!("expected ready")
            }
        };
        drop(claim);
        assert_eq!(
            budget.tokens_for_test(&c_clamp),
            Some(DEFAULT_CONTRACT_BURST_BYTES)
        );
        mgr.set_total_limit(10_000);
        let expected_smaller_burst = 2_000.0 * LEGACY_BURST_SECONDS;
        let clamp_claim = match budget.try_acquire(&c_clamp, 100, &ns, &nl) {
            BudgetDecision::Ready(c) => c,
            BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                panic!("expected ready after cap reduction")
            }
        };
        // Commit 1 byte more than the reduced burst at elapsed == 0; if
        // `refill` failed to clamp `self.tokens` down to `burst`, tokens would
        // remain positive instead of -1.0.
        clamp_claim.commit_wire_bytes(expected_smaller_burst as usize + 1);
        assert!(budget.is_deferred(&c_clamp));
        assert_eq!(budget.tokens_for_test(&c_clamp), Some(-1.0));

        // A stale `pop_ready` snapshot `(stale_now, old_rate, old_burst)` taken
        // before a concurrent cap raise must not truncate a bucket refilled at
        // a later timestamp `t1 > stale_now` back down to `old_burst`.
        // FALSIFY: remove `now >= self.last_refill` from `ContractBucket::refill`
        // and `tokens_for_test(&c_stale)` drops to `old_burst`.
        let stale_clock = SharedMockTimeSource::new();
        let stale_budget = Arc::new(BroadcastBudget::new(Arc::new(stale_clock.clone())));
        let stale_mgr = Arc::new(GlobalBandwidthManager::new(100_000, None));
        stale_budget.attach_global_bandwidth(Arc::clone(&stale_mgr));
        let (stale_now, old_rate, old_burst) = stale_budget.snapshot();
        assert!(old_burst < DEFAULT_CONTRACT_BURST_BYTES);
        stale_mgr.set_total_limit(0);
        stale_clock.advance_time(Duration::from_secs(1));
        let c_stale = cid(8);
        match stale_budget.try_acquire(&c_stale, 100, &ns, &nl) {
            BudgetDecision::Ready(c) => drop(c),
            BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                panic!("expected ready after cap raise")
            }
        }
        assert!(matches!(
            stale_budget.check_ready_at(&c_stale, 100, stale_now, old_rate, old_burst),
            BudgetCheck::Ready
        ));
        assert_eq!(
            stale_budget.tokens_for_test(&c_stale),
            Some(DEFAULT_CONTRACT_BURST_BYTES)
        );
    }

    #[test]
    fn prunes_fully_refilled_idle_buckets_and_preserves_active_and_indebted() {
        let clock = SharedMockTimeSource::new();
        let budget = Arc::new(BroadcastBudget::with_limits(
            Arc::new(clock.clone()),
            4096.0,
            4096.0,
        ));
        let (ns, nl) = notifies();

        // Keep one contract in flight and one in deep debt.
        let active_c = cid_u32(10_000);
        let active_claim = match budget.try_acquire(&active_c, 100, &ns, &nl) {
            BudgetDecision::Ready(c) => c,
            BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                panic!("active contract ready")
            }
        };
        let indebted_c = cid_u32(10_001);
        if let BudgetDecision::Ready(claim) = budget.try_acquire(&indebted_c, 100_000, &ns, &nl) {
            claim.commit_wire_bytes(100_000);
        }

        // Fill remaining slots up to PRUNE_AT with idle slightly-used contracts.
        for i in 0..(PRUNE_AT - 2) {
            let c = cid_u32(i as u32);
            if let BudgetDecision::Ready(claim) = budget.try_acquire(&c, 100, &ns, &nl) {
                claim.commit_wire_bytes(100);
            }
        }
        assert_eq!(budget.tracked(), PRUNE_AT);

        // Advance 2s: idle contracts fully refill (4096 B/s), indebted stays < 0.
        clock.advance_time(Duration::from_secs(2));
        let trigger = cid(0xFF);
        let trigger_claim = match budget.try_acquire(&trigger, 100, &ns, &nl) {
            BudgetDecision::Ready(c) => c,
            BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                panic!("trigger ready")
            }
        };
        drop(trigger_claim);
        // Survivors: active_c, indebted_c, trigger.
        assert_eq!(budget.tracked(), 3);
        assert!(budget.is_deferred(&indebted_c));
        drop(active_claim);
    }

    #[test]
    fn max_tracked_batch_evicts_idle_positive_and_fails_closed_when_all_indebted() {
        let clock = SharedMockTimeSource::new();
        let budget = Arc::new(BroadcastBudget::with_limits(
            Arc::new(clock.clone()),
            4096.0,
            8192.0,
        ));
        let (ns, nl) = notifies();

        // Phase 1: fill MAX_TRACKED with idle positive-token buckets (none
        // fully refilled so prune() removes 0). Contract #4097 must trigger
        // EVICT_BATCH eviction and get tracked normally (not bypass!).
        for i in 0..MAX_TRACKED {
            let c = cid_u32(i as u32);
            if let BudgetDecision::Ready(claim) = budget.try_acquire(&c, 100, &ns, &nl) {
                claim.commit_wire_bytes(100);
            }
        }
        assert_eq!(budget.tracked(), MAX_TRACKED);
        let extra = cid_u32(99_999);
        if let BudgetDecision::Ready(claim) = budget.try_acquire(&extra, 100, &ns, &nl) {
            claim.commit_wire_bytes(20_000);
        } else {
            panic!("extra contract should be admitted after batch eviction");
        }
        assert!(
            budget.tracked() <= MAX_TRACKED - EVICT_BATCH + 1,
            "batch eviction must free EVICT_BATCH idle positive buckets"
        );
        assert!(
            budget.is_deferred(&extra),
            "eviction must preserve tracking and debt on newly admitted contract"
        );

        // Phase 2: fill ALL MAX_TRACKED buckets with genuinely indebted
        // contracts. Contract #4097+ must route through the shared fail-closed
        // overflow bucket (NOT BudgetClaim::noop) and get deferred once
        // overflow burst is spent!
        let indebted_budget = Arc::new(BroadcastBudget::with_limits(
            Arc::new(clock),
            4096.0,
            4096.0,
        ));
        for i in 0..MAX_TRACKED {
            let c = cid_u32(i as u32);
            if let BudgetDecision::Ready(claim) = indebted_budget.try_acquire(&c, 20_000, &ns, &nl)
            {
                claim.commit_wire_bytes(20_000);
            }
        }
        assert_eq!(indebted_budget.tracked(), MAX_TRACKED);
        let attacker1 = cid_u32(500_000);
        let attacker2 = cid_u32(500_001);
        match indebted_budget.try_acquire(&attacker1, 20_000, &ns, &nl) {
            BudgetDecision::Ready(claim) => claim.commit_wire_bytes(20_000),
            BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                panic!("first overflow send starts with full overflow burst")
            }
        }
        assert!(indebted_budget.overflow_tokens_for_test() < 0.0);
        assert!(
            matches!(
                indebted_budget.try_acquire(&attacker2, PROBE, &ns, &nl),
                BudgetDecision::Deferred { .. }
            ),
            "saturated table must fail closed via shared overflow bucket, never fail open"
        );
    }

    /// Budget on a relay capped at 100 KB/s: per-contract rate 4096 B/s (the
    /// floor binds), burst 10 MB. Returns the budget, its clock and the rate.
    fn capped_100kbps() -> (Arc<BroadcastBudget>, SharedMockTimeSource, f64) {
        let clock = SharedMockTimeSource::new();
        let budget = Arc::new(BroadcastBudget::new(Arc::new(clock.clone())));
        budget.attach_global_bandwidth(Arc::new(GlobalBandwidthManager::new(100_000, None)));
        assert_eq!(budget.effective_limits(), (4096.0, 10_000_000.0));
        (budget, clock, 4096.0)
    }

    /// #6841 (a): a contract that keeps itself in debt and spams small legs
    /// gains at most the fast-path allowance: `SMALL_LEG_BURST_BYTES +
    /// SMALL_LEG_RATE_BYTES_PER_SEC x t` bytes over a window of `t` seconds
    /// (one more leg of rounding). It is never frozen either: it gets at least
    /// the refill. FALSIFY: drop the `small_tokens` check in `check_state` and
    /// the spam is unbounded.
    #[test]
    fn small_leg_spam_in_debt_gets_at_most_the_fast_path_allowance() {
        let (budget, clock, _rate) = capped_100kbps();
        let c = cid(0x41);
        // Burst plus one 5 MB leg: 5 MB in debt.
        assert!(send_leg(&budget, &c, 10_000_000 + 5_000_000));
        let window = Duration::from_secs(600);
        let step = Duration::from_millis(100);
        let mut sent = 0usize;
        let mut elapsed = Duration::ZERO;
        // Upper bound on legs per step, so a broken bound fails the assertion
        // below instead of hanging the test.
        let max_legs_per_step = 2 + (SMALL_LEG_BURST_BYTES as usize / SMALL_LEG_BYTES);
        while elapsed < window {
            // Keep the main bucket in debt the whole time, as a hostile
            // contract would: one large leg would only deepen it, so re-check.
            assert!(
                budget.is_deferred(&c),
                "contract must stay in debt for the test"
            );
            for _ in 0..max_legs_per_step {
                if !send_leg(&budget, &c, SMALL_LEG_BYTES) {
                    break;
                }
                sent += SMALL_LEG_BYTES;
            }
            clock.advance_time(step);
            elapsed += step;
        }
        let allowance = SMALL_LEG_BURST_BYTES + SMALL_LEG_RATE_BYTES_PER_SEC * window.as_secs_f64();
        assert!(
            sent as f64 <= allowance + SMALL_LEG_BYTES as f64,
            "fast path sent {sent} B in {window:?}, allowance {allowance} B"
        );
        assert!(
            sent as f64 >= allowance - 2.0 * SMALL_LEG_BYTES as f64,
            "fast path must keep admitting at its refill rate: sent {sent} B, allowance {allowance} B"
        );
    }

    /// #6841 (b): fast-path legs never touch the main bucket, so a large leg
    /// is paced exactly as before: deferred until debt / rate, admitted then,
    /// whatever small legs went out in between. FALSIFY: debit the main
    /// bucket in `finish_fast_path` and the large leg is still deferred at
    /// `debt / rate`.
    #[test]
    fn large_leg_pacing_is_unchanged_by_fast_path_legs() {
        let (budget, clock, rate) = capped_100kbps();
        let c = cid(0x42);
        let debt = 5_000_040usize;
        assert!(send_leg(&budget, &c, 10_000_000 + debt));
        let tokens_before = budget.tokens_for_test(&c).unwrap();
        assert!((tokens_before + debt as f64).abs() < 1.0);

        // Small legs go out at once and leave the main bucket untouched.
        for _ in 0..4 {
            assert!(
                send_leg(&budget, &c, 8),
                "tombstone-sized leg must not wait"
            );
        }
        assert_eq!(budget.tokens_for_test(&c).unwrap(), tokens_before);

        let clear_at = Duration::from_secs_f64(debt as f64 / rate);
        clock.advance_time(clear_at - Duration::from_secs(1));
        assert!(
            send_leg(&budget, &c, 8),
            "small legs keep flowing on the refill"
        );
        let (ns, nl) = notifies();
        assert!(
            matches!(
                budget.try_acquire(&c, 5_000_000, &ns, &nl),
                BudgetDecision::Deferred { .. }
            ),
            "large leg must still be deferred one second before debt / rate"
        );
        clock.advance_time(Duration::from_secs(2));
        assert!(
            send_leg(&budget, &c, 5_000_000),
            "large leg must be admitted once debt / rate has passed"
        );
    }

    /// #6841: a fast-path claim dropped unsent refunds its estimate, so a
    /// failed send does not use up the allowance.
    #[test]
    fn dropped_fast_path_claim_refunds_the_small_allowance() {
        let (budget, _clock, _rate) = capped_100kbps();
        let c = cid(0x43);
        assert!(send_leg(&budget, &c, 15_000_000));
        let (ns, nl) = notifies();
        for _ in 0..20 {
            match budget.try_acquire(&c, SMALL_LEG_BYTES, &ns, &nl) {
                BudgetDecision::Ready(claim) => drop(claim),
                BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                    panic!("a refunded allowance must keep admitting")
                }
            }
        }
        // The full burst is still there: burst / 4 KiB maximum-size legs, then none.
        for _ in 0..(SMALL_LEG_BURST_BYTES as usize / SMALL_LEG_BYTES) {
            assert!(send_leg(&budget, &c, SMALL_LEG_BYTES));
        }
        assert!(!send_leg(&budget, &c, SMALL_LEG_BYTES));
    }

    /// #6841 review: a fast-path leg admitted on a small estimate but putting
    /// far more on the wire (a large contract-defined summary, the fan-out
    /// list, or a newer stored state substituted at send time) is charged in
    /// full to the allowance and never forgiven: the next fast-path leg waits
    /// until it is repaid at `SMALL_LEG_RATE_BYTES_PER_SEC`. FALSIFY: clamp
    /// `small_tokens` at `-SMALL_LEG_BURST_BYTES` in `finish_fast_path` and
    /// the next leg goes out after ~128 s.
    #[test]
    fn fast_path_wire_overshoot_is_charged_in_full() {
        let (budget, clock, _rate) = capped_100kbps();
        let c = cid(0x44);
        // Maximum debt (50 MiB, ~3.6 h at 4096 B/s) so the main bucket stays
        // in debt for the whole repayment window.
        assert!(send_leg(&budget, &c, 10_000_000 + MAX_DEBT_BYTES as usize));
        let main_before = budget.tokens_for_test(&c).unwrap();
        let (ns, nl) = notifies();
        let overshoot = 1024 * 1024;
        match budget.try_acquire(&c, 8, &ns, &nl) {
            BudgetDecision::Ready(claim) => claim.commit_wire_bytes(overshoot),
            BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                panic!("8-byte leg must take the fast path")
            }
        }
        // Main is already at the -50 MiB floor, so the excess charge is clamped.
        assert_eq!(budget.tokens_for_test(&c).unwrap(), main_before);
        // Allowance is now 64 KiB - 1 MiB; an 8-byte leg needs it back at +8.
        let repay = Duration::from_secs_f64(
            (overshoot as f64 - SMALL_LEG_BURST_BYTES + 8.0) / SMALL_LEG_RATE_BYTES_PER_SEC,
        );
        clock.advance_time(repay - Duration::from_secs(2));
        assert!(
            !send_leg(&budget, &c, 8),
            "the overshoot must be repaid before the next fast-path leg"
        );
        clock.advance_time(Duration::from_secs(3));
        assert!(send_leg(&budget, &c, 8), "fast path resumes once repaid");
    }

    /// #6841 review: fast-path legs of one contract go one at a time, so an
    /// overshooting leg is charged before the next is admitted; the next is
    /// woken (not left to a timer) when the first settles.
    #[test]
    fn fast_path_legs_are_serialized_per_contract_and_woken_on_settle() {
        let (budget, _clock, _rate) = capped_100kbps();
        let c = cid(0x45);
        assert!(send_leg(&budget, &c, 15_000_000));
        let (ns, nl) = notifies();
        let first = match budget.try_acquire(&c, 8, &ns, &nl) {
            BudgetDecision::Ready(claim) => claim,
            BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                panic!("first small leg takes the fast path")
            }
        };
        assert!(matches!(
            budget.try_acquire(&c, 8, &ns, &nl),
            BudgetDecision::InFlightSerialized
        ));
        let woken = ns.notified();
        tokio::pin!(woken);
        woken.as_mut().enable();
        first.commit_wire_bytes(8);
        assert!(
            futures::FutureExt::now_or_never(woken).is_some(),
            "settling the first leg must wake the serialized sibling"
        );
        assert!(send_leg(&budget, &c, 8));
    }

    /// #6841 review: the shared overflow bucket (table saturated with
    /// indebted contracts) gets ONE small allowance for all overflowed
    /// contracts: small legs pass while it lasts, large legs stay deferred.
    #[test]
    fn overflow_bucket_shares_one_small_allowance() {
        let clock = SharedMockTimeSource::new();
        let budget = Arc::new(BroadcastBudget::with_limits(
            Arc::new(clock),
            4096.0,
            4096.0,
        ));
        let (ns, nl) = notifies();
        for i in 0..MAX_TRACKED {
            let c = cid_u32(i as u32);
            if let BudgetDecision::Ready(claim) = budget.try_acquire(&c, 20_000, &ns, &nl) {
                claim.commit_wire_bytes(20_000);
            }
        }
        assert_eq!(budget.tracked(), MAX_TRACKED);
        // Indebt the overflow bucket through one untracked contract.
        assert!(send_leg(&budget, &cid_u32(600_000), 20_000));
        assert!(budget.overflow_tokens_for_test() < 0.0);
        let legs = SMALL_LEG_BURST_BYTES as usize / SMALL_LEG_BYTES;
        for i in 0..legs {
            assert!(
                send_leg(&budget, &cid_u32(600_001 + i as u32), SMALL_LEG_BYTES),
                "overflow small leg {i} must pass on the shared allowance"
            );
        }
        assert!(
            !send_leg(&budget, &cid_u32(700_000), SMALL_LEG_BYTES),
            "the shared allowance is spent for every overflowed contract"
        );
        assert!(
            !send_leg(&budget, &cid_u32(700_001), PROBE),
            "large legs stay deferred on the indebted overflow bucket"
        );
        // #6854: such a contract competes for the idle share like any other
        // in debt. Counted as within budget, it would keep the share shut.
        let (now, rate, burst) = budget.snapshot();
        assert!(matches!(
            budget.idle_candidacy(&cid_u32(700_001), PROBE, now, rate, burst),
            IdleCandidacy::InDebt { .. }
        ));
    }

    /// #6841 review: wire bytes of a fast-path leg beyond `SMALL_LEG_BYTES`
    /// (for example a large state substituted at send time) are charged to
    /// the main bucket as well, so a fast leg cannot move large bytes past
    /// main-bucket pacing; a leg within `SMALL_LEG_BYTES` leaves it untouched.
    /// FALSIFY: drop the excess charge in `finish_fast_path` and the main
    /// tokens do not move.
    #[test]
    fn fast_path_excess_over_small_leg_is_charged_to_main_bucket() {
        let (budget, _clock, _rate) = capped_100kbps();
        let c = cid(0x46);
        assert!(send_leg(&budget, &c, 15_000_000));
        let main_before = budget.tokens_for_test(&c).unwrap();
        let (ns, nl) = notifies();
        match budget.try_acquire(&c, 8, &ns, &nl) {
            BudgetDecision::Ready(claim) => claim.commit_wire_bytes(SMALL_LEG_BYTES),
            BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                panic!("8-byte leg must take the fast path")
            }
        }
        assert_eq!(budget.tokens_for_test(&c).unwrap(), main_before);
        let big = 3_000_000;
        match budget.try_acquire(&c, 8, &ns, &nl) {
            BudgetDecision::Ready(claim) => claim.commit_wire_bytes(big),
            BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                panic!("allowance still positive: fast path")
            }
        }
        let main_after = budget.tokens_for_test(&c).unwrap();
        assert!(
            (main_before - main_after - (big - SMALL_LEG_BYTES) as f64).abs() < 1.0,
            "excess must be charged to main: before {main_before}, after {main_after}"
        );
        // The oversize leg is also charged to the allowance in full, so the
        // fast path is closed: oversize legs cannot follow one another.
        assert!(
            !send_leg(&budget, &c, 8),
            "an oversize fast-path leg must close the fast path until repaid"
        );
    }

    /// #6841 review: a bucket whose small allowance is still repaying an
    /// overshoot survives `prune` even after its main bucket has refilled, so
    /// table maintenance cannot forgive the debt with a fresh burst. Also
    /// checks the allowance-short `wake_in` is the small refill, not the main.
    #[test]
    fn small_allowance_debt_survives_prune_and_sets_wake_in() {
        let clock = SharedMockTimeSource::new();
        let budget = Arc::new(BroadcastBudget::with_limits(
            Arc::new(clock.clone()),
            4096.0,
            8192.0,
        ));
        let c = cid(0x47);
        // 56 KiB of main debt (14 s to clear), then spend the whole 64 KiB
        // small allowance on sixteen 4 KiB fast legs.
        assert!(send_leg(&budget, &c, 64 * 1024));
        let mut legs = 0;
        while send_leg(&budget, &c, SMALL_LEG_BYTES) {
            legs += 1;
            assert!(legs <= 16, "allowance must run out");
        }
        assert_eq!(legs, 16);
        // A 1 KiB leg is short 1024 B of allowance: wake at the small refill
        // (2 s), not the main one (clamped to MAX_WAKE_POLL_INTERVAL).
        let (now, rate, burst) = budget.snapshot();
        match budget.check_ready_at(&c, 1024, now, rate, burst) {
            BudgetCheck::Deferred { wake_in, .. } => assert!(
                wake_in > Duration::from_millis(1900) && wake_in < Duration::from_millis(2100),
                "allowance-short wake must be the small refill: {wake_in:?}"
            ),
            BudgetCheck::Ready | BudgetCheck::InFlightSerialized => {
                panic!("allowance is spent: must defer")
            }
        }
        // Main refills to its burst after 16 s; the small allowance (64 KiB
        // at 512 B/s = 128 s) is still owed at 20 s.
        clock.advance_time(Duration::from_secs(20));
        let (now, rate, burst) = budget.snapshot();
        budget.prune(now, rate, burst);
        assert!(
            budget.tokens_for_test(&c).is_some(),
            "prune must keep a bucket whose small allowance is still owed"
        );
        // Fully repaid: now it may go.
        clock.advance_time(Duration::from_secs(200));
        let (now, rate, burst) = budget.snapshot();
        budget.prune(now, rate, burst);
        assert!(budget.tokens_for_test(&c).is_none());
    }

    /// #6841 review: an outstanding fast-path claim pins its bucket against
    /// both `prune` and capacity eviction (a removed bucket would settle the
    /// claim on a fresh one); once settled, capacity eviction may take the
    /// bucket even though its allowance is still owed, so an owed allowance
    /// never pins a `MAX_TRACKED` slot. FALSIFY: drop a `fast_in_flight` check
    /// in `prune` or `evict_idle_positive_batch`, or add the owed-allowance
    /// check back to eviction.
    #[test]
    fn fast_claim_pins_bucket_but_owed_allowance_does_not_block_eviction() {
        let clock = SharedMockTimeSource::new();
        let budget = Arc::new(BroadcastBudget::with_limits(
            Arc::new(clock.clone()),
            4096.0,
            8192.0,
        ));
        let c = cid(0x48);
        assert!(send_leg(&budget, &c, 16 * 1024));
        let (ns, nl) = notifies();
        let claim = match budget.try_acquire(&c, 8, &ns, &nl) {
            BudgetDecision::Ready(claim) => claim,
            BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                panic!("fast path")
            }
        };
        // Main refilled past its burst; only the fast claim holds the bucket.
        clock.advance_time(Duration::from_secs(60));
        let (now, rate, burst) = budget.snapshot();
        budget.prune(now, rate, burst);
        budget.evict_idle_positive_batch(now, rate, burst, usize::MAX);
        assert!(
            budget.tokens_for_test(&c).is_some(),
            "an outstanding fast-path claim must pin its bucket"
        );
        claim.commit_wire_bytes(SMALL_LEG_BYTES);
        let (now, rate, burst) = budget.snapshot();
        budget.prune(now, rate, burst);
        assert!(
            budget.tokens_for_test(&c).is_some(),
            "prune keeps a bucket whose allowance is owed"
        );
        budget.evict_idle_positive_batch(now, rate, burst, usize::MAX);
        assert!(
            budget.tokens_for_test(&c).is_none(),
            "capacity eviction must not be blocked by an owed allowance"
        );
    }
}
