//! Sender-side memo of contracts whose deltas are known-doomed.
//!
//! ## Why
//!
//! Some deployed contracts cannot apply *any* delta: their `update_state`
//! accepts only `UpdateData::State` and rejects `UpdateData::Delta` outright
//! with `InvalidUpdate`. The canonical case is the HQk7 web-container (built
//! against freenet-stdlib 0.1.35): every delta the summary-diff fan-out sends
//! it is rejected, so each broadcast produces
//!
//! ```text
//! delta send → "Invalid update" → delta_apply_failed → ResyncRequest →
//! full-state ResyncResponse → (state changes) → next delta send → …
//! ```
//!
//! a self-sustaining resync loop (3,102 `delta_apply_failed` events for one
//! contract in a 2h production window). The existing defenses don't break the
//! cycle:
//!
//! - [`crate::ring::merge_backoff`] is RECEIVER-side: it stops the receiver
//!   re-running doomed merges, but the sender keeps computing and sending
//!   fresh doomed deltas.
//! - The merge backoff's failed-payload memo can't help either, because every
//!   state change produces fresh delta bytes — the memo never matches.
//! - The resync rate limiters bound the full-state amplification, not the
//!   doomed delta sends that trigger it.
//!
//! What is missing is a SENDER-side memo: "this contract can't take deltas —
//! send full state directly." That is this module.
//!
//! ## Mechanism
//!
//! Two signals strike against a contract:
//!
//! 1. **Resync-after-our-delta** (sender-side observation): a `ResyncRequest`
//!    arrives from a peer we sent a delta to for that contract within the
//!    attribution window ([`DELTA_ATTRIBUTION_WINDOW`]). A receiver that
//!    fails a delta apply immediately ResyncRequests the delta's sender
//!    (`operations/update/op_ctx_task.rs`), so this is the wire-visible form
//!    of the receiver's `delta_apply_failed`. The wire signal is AMBIGUOUS,
//!    however: a receiver also ResyncRequests after a queue-full drop
//!    (#4857) or a Timeout-class WASM failure — pure LOAD, indistinguishable
//!    at the sender. Resync strikes therefore only count toward arming once
//!    they have come from **at least two DISTINCT peer addresses**: two
//!    independent receivers bouncing our deltas is strong evidence the
//!    CONTRACT rejects deltas, while any number of resyncs from a single
//!    peer says only that that one peer is overloaded (or malicious — this
//!    also closes the single-peer false-arm vector, since attribution is
//!    per-`(contract, peer)` and one address can never arm alone).
//! 2. **Local delta-apply failure** (receiver-side observation): our own WASM
//!    apply of a received delta failed with an `Invalid`-class contract
//!    rejection. We fan the same contract out to *our* downstreams, so what
//!    we just learned applies to our own delta sends too. This is genuine
//!    per-node evidence (the contract itself rejected the delta on OUR
//!    executor), so it counts toward ARMING contract-wide with no
//!    corroboration requirement: a delta-incapable contract with a single
//!    upstream must still arm. It is evidence about the DELTA as much as about
//!    the contract, though: one sender's deltas can all be bad (it is on a
//!    fork, or stale) while everyone else's apply. So how LONG the memo stays
//!    armed depends on how many senders the failures came from, see below.
//!
//! The memo arms when the EFFECTIVE strike count (local strikes plus resync
//! strikes if corroborated by >=2 distinct peers, else 0) reaches
//! [`INCOMPAT_TRIP_THRESHOLD`], with no intervening successful delta apply.
//! Trip-at-1 would flip a healthy contract to full-state fan-out on a single
//! benign stale-version rejection (the same rationale as
//! `merge_backoff::INVALID_TRIP_THRESHOLD`); a delta-incapable contract fails
//! every delta from every peer, so it trips within one or two broadcast rounds
//! anyway. When armed, per-cycle strike and corroboration counters reset so
//! each re-arm after expiry must re-prove [`INCOMPAT_TRIP_THRESHOLD`].
//! Wire-ambiguous resync arms stay capped at [`DELTA_INCOMPAT_TTL`], and so do
//! arms proved by the deltas of a single sender. Only repeated
//! locally-verified rejections of deltas from **at least two distinct
//! senders** in the same cycle escalate along [`DELTA_INCOMPAT_TTL_LADDER`]
//! (`10m -> 30m -> 2h -> 12h`). Senders are told apart by host
//! ([`Source`]: an IPv4 address or IPv6 /64), not by port. One of the strikes
//! coming from a second host is enough; a machine with two such addresses
//! counts as two. Any delta that applies cleanly resets all of it.
//!
//! While armed, [`DeltaIncompat::suppress_deltas`] tells the broadcast path
//! (`broadcast_queue::broadcast_to_single_peer`) to skip delta computation
//! and send full state directly.
//!
//! ## Self-healing
//!
//! - A successful delta apply for the contract clears the memo, failure
//!   counters, and escalation streak ([`DeltaIncompat::record_delta_success`]),
//!   proving the contract takes deltas.
//! - Otherwise the memo expires after its active TTL ([`DELTA_INCOMPAT_TTL`]
//!   for wire-ambiguous or single-sender arms, or the current step of
//!   [`DELTA_INCOMPAT_TTL_LADDER`] for multi-sender arms); the next delta
//!   either succeeds (clearing the entry) or re-proves the threshold to re-arm.
//!
//! ## Bounded growth
//!
//! Same discipline as the sibling ring maps ([`crate::ring::merge_backoff`],
//! [`crate::ring::resync_rate_limit`]): strict size caps enforced at insert
//! (vacant-at-capacity is skipped — an attacker churning contract ids or
//! source ports cannot grow the maps; the failure mode is "no suppression /
//! no attribution", never unbounded memory), plus a periodic TTL sweep hooked
//! into the Ring reaper.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use dashmap::DashMap;
use freenet_stdlib::prelude::ContractInstanceId;
use tokio::time::Instant;

use crate::operations::put::stream_admission::Source;
use crate::util::time_source::TimeSource;

/// Base duration a contract stays in full-state-only mode once the memo arms.
///
/// Long enough to kill the resync loop's steady state (~1 cycle/min per peer
/// in the HQk7 incident); short enough that a spuriously-armed healthy
/// contract pays at most 10 min of full-state fan-out before deltas are
/// retried. Wire-ambiguous resync arms and arms proved by one sender's deltas
/// are always capped at this duration; only locally-verified rejections of
/// deltas from two or more senders escalate along
/// [`DELTA_INCOMPAT_TTL_LADDER`]. Matches `merge_backoff::FAILED_PAYLOAD_TTL`.
pub(crate) const DELTA_INCOMPAT_TTL: Duration = Duration::from_secs(10 * 60);

/// Escalating TTL ladder applied when a contract re-arms via locally-verified
/// rejections of deltas from at least two distinct senders
/// (`note_delta_apply_failed`) without an intervening successful delta apply
/// (`10m -> 30m -> 2h -> 12h` cap).
///
/// Contract WASM is immutable under its `ContractKey`, so a delta-incapable
/// contract will keep rejecting deltas after the initial 10-minute window
/// expires. Escalating the suppression window eliminates recurring resync loops
/// while still resetting immediately on any successful delta apply. Wire-ambiguous
/// `note_resync_request` arms and single-sender arms never escalate past
/// [`DELTA_INCOMPAT_TTL`].
pub(crate) const DELTA_INCOMPAT_TTL_LADDER: [Duration; 4] = [
    DELTA_INCOMPAT_TTL,             // 10 min (1st arm)
    Duration::from_secs(30 * 60),   // 30 min (2nd arm)
    Duration::from_secs(2 * 3600),  // 2 hours (3rd arm)
    Duration::from_secs(12 * 3600), // 12 hours (4th+ arm cap)
];

/// Maximum TTL in [`DELTA_INCOMPAT_TTL_LADDER`].
#[cfg(test)]
pub(crate) const DELTA_INCOMPAT_MAX_TTL: Duration =
    DELTA_INCOMPAT_TTL_LADDER[DELTA_INCOMPAT_TTL_LADDER.len() - 1];

/// How long after sending a delta an incoming `ResyncRequest` from that peer
/// is attributed to the delta failing to apply. Receivers ResyncRequest the
/// sender immediately on a failed delta apply, so the true gap is round-trip
/// plus queueing; 60s matches `resync_rate_limit::OUTSTANDING_RESYNC_TTL`.
pub(crate) const DELTA_ATTRIBUTION_WINDOW: Duration = Duration::from_secs(60);

/// EFFECTIVE strikes (no intervening successful delta apply) required to arm
/// the memo: local strikes plus resync strikes, the latter counting only once
/// corroborated by ≥2 distinct peers (see module docs). The strike that
/// brings the effective count to this value arms — the check runs uniformly
/// on every strike (including the very first), so a value of 1 means
/// trip-at-1, not trip-at-2.
pub(crate) const INCOMPAT_TRIP_THRESHOLD: u32 = 3;

/// Hard cap on tracked contracts. At ~64 bytes/entry ≈ 0.5 MB worst case.
pub(crate) const MAX_TRACKED_CONTRACTS: usize = 8_192;

/// Hard cap on tracked `(contract, peer)` delta-send attributions.
pub(crate) const MAX_TRACKED_DELTA_SENDS: usize = 16_384;

/// Idle grace age after which unarmed/expired contract entries are swept.
/// Armed entries are always retained regardless of how long their active TTL is;
/// once expired, an entry stays around for this grace window so a promptly
/// re-failing delta-incapable contract preserves its escalation streak.
const CONTRACT_CLEANUP_AGE: Duration = Duration::from_secs(20 * 60);

struct ContractEntry {
    /// Strikes from OUR OWN failed delta applies (`Invalid`-class contract
    /// rejections) since the last successful delta apply. Genuine per-node
    /// evidence: counts toward arming with no corroboration requirement.
    local_strikes: u32,
    /// The sender of the first delta counted in `local_strikes`; used to
    /// detect the second DISTINCT sender.
    first_failed_sender: Option<Source>,
    /// Set once local strikes have come from deltas of >=2 distinct senders.
    /// Required for the arm to escalate past [`DELTA_INCOMPAT_TTL`].
    multi_sender_failures: bool,
    /// Strikes from attributed `ResyncRequest`s since the last successful
    /// delta apply. Wire-ambiguous evidence (also fires on receiver
    /// queue-full/timeout, i.e. pure load): only counts toward arming once
    /// `multi_peer_resync` is set.
    resync_strikes: u32,
    /// The first peer address that contributed a resync strike; used to
    /// detect the second DISTINCT address.
    first_resync_peer: Option<SocketAddr>,
    /// Set once resync strikes have come from ≥2 distinct peer addresses —
    /// the corroboration that upgrades them from "one peer is overloaded or
    /// lying" to "the contract rejects deltas".
    multi_peer_resync: bool,
    /// While `Some(t)` with `t > now`, deltas for this contract are
    /// suppressed in favor of full state.
    armed_until: Option<Instant>,
    /// Number of consecutive times this contract has armed via locally-verified
    /// rejections of deltas from >=2 distinct senders
    /// (`note_delta_apply_failed`) without an intervening successful delta
    /// apply. Indexes [`DELTA_INCOMPAT_TTL_LADDER`]. Wire-ambiguous resync
    /// arms and single-sender arms do not increment this counter and remain
    /// capped at [`DELTA_INCOMPAT_TTL`].
    local_arm_count: u32,
    /// Last failure signal, for idle cleanup.
    last_event: Instant,
}

impl ContractEntry {
    fn new(now: Instant) -> Self {
        Self {
            local_strikes: 0,
            first_failed_sender: None,
            multi_sender_failures: false,
            resync_strikes: 0,
            first_resync_peer: None,
            multi_peer_resync: false,
            armed_until: None,
            local_arm_count: 0,
            last_event: now,
        }
    }

    fn ttl_for_arm_count(arm_count: u32) -> Duration {
        let idx = (arm_count.saturating_sub(1) as usize).min(DELTA_INCOMPAT_TTL_LADDER.len() - 1);
        DELTA_INCOMPAT_TTL_LADDER[idx]
    }

    /// Strikes that count toward arming: local strikes always; resync
    /// strikes only once corroborated by ≥2 distinct peers.
    fn effective_strikes(&self) -> u32 {
        let resync = if self.multi_peer_resync {
            self.resync_strikes
        } else {
            0
        };
        self.local_strikes.saturating_add(resync)
    }
}

#[derive(Clone, Copy)]
struct DeltaSendAttribution {
    sent_at: Instant,
    /// Bounded deadline while a streamed delta is still in flight so slow
    /// (> 60s) transfers are not swept by `cleanup()` before delivery or
    /// pre-FIN rejection.
    pending_until: Option<Instant>,
}

impl DeltaSendAttribution {
    fn is_live(self, now: Instant) -> bool {
        now.saturating_duration_since(self.sent_at) <= DELTA_ATTRIBUTION_WINDOW
            || self.pending_until.is_some_and(|until| now <= until)
    }
}

/// Whose evidence a strike is, and so which counter it goes to.
#[derive(Clone, Copy)]
enum Strike {
    /// This peer sent a `ResyncRequest` after our delta.
    Resync(SocketAddr),
    /// Our own apply of a delta from this sender failed.
    LocalApply(SocketAddr),
}

/// Sender-side "this contract can't take deltas" memo. See module docs.
pub(crate) struct DeltaIncompat {
    contracts: DashMap<ContractInstanceId, ContractEntry>,
    contracts_size: AtomicUsize,
    /// `(contract, peer) -> when we last delivered (or dispatched a stream of)
    /// a delta to that peer`, consulted and consumed on `ResyncRequest`.
    recent_delta_sends: DashMap<(ContractInstanceId, SocketAddr), DeltaSendAttribution>,
    sends_size: AtomicUsize,
    time_source: Arc<dyn TimeSource + Send + Sync>,
    /// Total times the memo armed (telemetry/testing).
    armed_total: AtomicU64,
    /// Total delta sends suppressed in favor of full state (telemetry/testing).
    suppressed_total: AtomicU64,
}

impl DeltaIncompat {
    pub fn new(time_source: Arc<dyn TimeSource + Send + Sync>) -> Self {
        Self {
            contracts: crate::util::compact_dashmap(),
            contracts_size: AtomicUsize::new(0),
            recent_delta_sends: crate::util::compact_dashmap(),
            sends_size: AtomicUsize::new(0),
            time_source,
            armed_total: AtomicU64::new(0),
            suppressed_total: AtomicU64::new(0),
        }
    }

    fn insert_attribution(
        &self,
        contract: ContractInstanceId,
        peer: SocketAddr,
        attr: DeltaSendAttribution,
    ) {
        match self.recent_delta_sends.entry((contract, peer)) {
            dashmap::mapref::entry::Entry::Occupied(mut e) => {
                *e.get_mut() = attr;
            }
            dashmap::mapref::entry::Entry::Vacant(e) => {
                // Strict cap: at capacity, skip. Failure mode is a missed
                // attribution (no arming from this peer), never map growth.
                if self.sends_size.load(Ordering::Relaxed) >= MAX_TRACKED_DELTA_SENDS {
                    return;
                }
                // Increment while holding the VacantEntry shard lock (matching
                // `note_failure`) so concurrent `cleanup()` cannot observe the
                // inserted entry before `sends_size` accounts for it.
                self.sends_size.fetch_add(1, Ordering::Relaxed);
                e.insert(attr);
            }
        }
    }

    /// Record that we delivered an inline DELTA broadcast for `contract` to `peer`.
    ///
    /// Called from the broadcast send path on a delivered delta so a
    /// subsequent `ResyncRequest` from that peer can be attributed to the
    /// delta failing to apply.
    pub fn record_delta_sent(&self, contract: ContractInstanceId, peer: SocketAddr) {
        let now = self.time_source.now();
        self.insert_attribution(
            contract,
            peer,
            DeltaSendAttribution {
                sent_at: now,
                pending_until: None,
            },
        );
    }

    /// Record that we dispatched a streamed DELTA broadcast whose transfer is
    /// bounded by `transfer_timeout`. Keeps the attribution live across
    /// `cleanup()` and pre-FIN rejections during slow (> 60s) transfers.
    pub fn record_delta_stream_dispatched(
        &self,
        contract: ContractInstanceId,
        peer: SocketAddr,
        transfer_timeout: Duration,
    ) {
        let now = self.time_source.now();
        self.insert_attribution(
            contract,
            peer,
            DeltaSendAttribution {
                sent_at: now,
                pending_until: Some(now + transfer_timeout),
            },
        );
    }

    /// Finalize an in-flight streamed delta attribution without re-inserting
    /// one that `note_resync_request` already consumed.
    ///
    /// On `delivered = true`, stamps `sent_at = now` and clears `pending_until`
    /// so a prompt post-delivery `ResyncRequest` gets a full
    /// [`DELTA_ATTRIBUTION_WINDOW`]. On `delivered = false`, clears
    /// `pending_until` so `cleanup()` reaps the entry normally.
    pub fn finish_delta_stream(
        &self,
        contract: ContractInstanceId,
        peer: SocketAddr,
        delivered: bool,
    ) {
        if let Some(mut entry) = self.recent_delta_sends.get_mut(&(contract, peer)) {
            if delivered {
                entry.sent_at = self.time_source.now();
            }
            entry.pending_until = None;
        }
    }

    /// A `ResyncRequest` for `contract` arrived from `peer`. If we delivered
    /// a delta to that peer within [`DELTA_ATTRIBUTION_WINDOW`] (or while a
    /// streamed delta transfer is still pending), count it as a
    /// delta-incompatibility failure signal (consuming the attribution so a
    /// replayed/duplicate request cannot double-count). Returns `true` if the
    /// signal was counted.
    pub fn note_resync_request(&self, contract: ContractInstanceId, peer: SocketAddr) -> bool {
        let now = self.time_source.now();
        let Some((_, attr)) = self.recent_delta_sends.remove(&(contract, peer)) else {
            return false;
        };
        self.sends_size.fetch_sub(1, Ordering::Relaxed);
        if !attr.is_live(now) {
            // Stale attribution: not evidence about the delta we sent.
            return false;
        }
        self.note_failure(contract, now, Strike::Resync(peer));
        true
    }

    /// Our own WASM apply of a delta RECEIVED from `sender` for `contract`
    /// failed with an `Invalid`-class contract rejection (the receiver-side
    /// form of the same signal; see module docs).
    ///
    /// Failures from one sender are enough to arm, for
    /// [`DELTA_INCOMPAT_TTL`]: a delta-incapable contract may have only one
    /// upstream. Escalating past that takes failures from two distinct
    /// senders in the same cycle, because one sender's deltas failing does
    /// not show that everyone's do.
    pub fn note_delta_apply_failed(&self, contract: ContractInstanceId, sender: SocketAddr) {
        let now = self.time_source.now();
        self.note_failure(contract, now, Strike::LocalApply(sender));
    }

    /// Apply one strike. A [`Strike::Resync`] counts only once ≥2 distinct
    /// peers have contributed (see module docs); a [`Strike::LocalApply`]
    /// always counts. The arm check runs uniformly on every strike — including
    /// the one that creates the entry — so the threshold constant means exactly
    /// "arm at N effective strikes".
    fn note_failure(&self, contract: ContractInstanceId, now: Instant, strike: Strike) {
        let mut armed_info: Option<(Duration, u32)> = None;
        {
            let mut entry = match self.contracts.entry(contract) {
                dashmap::mapref::entry::Entry::Occupied(e) => e.into_ref(),
                dashmap::mapref::entry::Entry::Vacant(e) => {
                    // Strict cap: at capacity, skip (no suppression for the
                    // new contract, but no unbounded growth either).
                    if self.contracts_size.load(Ordering::Relaxed) >= MAX_TRACKED_CONTRACTS {
                        return;
                    }
                    self.contracts_size.fetch_add(1, Ordering::Relaxed);
                    e.insert(ContractEntry::new(now))
                }
            };
            let was_armed = matches!(entry.armed_until, Some(until) if until > now);
            if was_armed {
                // Never slide an active suppression window or accumulate strikes
                // while already armed; let the active window expire cleanly so
                // re-arming must re-prove INCOMPAT_TRIP_THRESHOLD.
                return;
            }
            match strike {
                Strike::Resync(peer) => {
                    entry.resync_strikes = entry.resync_strikes.saturating_add(1);
                    match entry.first_resync_peer {
                        None => entry.first_resync_peer = Some(peer),
                        Some(first) if first != peer => entry.multi_peer_resync = true,
                        Some(_) => {}
                    }
                }
                Strike::LocalApply(sender) => {
                    entry.local_strikes = entry.local_strikes.saturating_add(1);
                    let sender = Source::of(sender);
                    match entry.first_failed_sender {
                        None => entry.first_failed_sender = Some(sender),
                        Some(first) if first != sender => entry.multi_sender_failures = true,
                        Some(_) => {}
                    }
                }
            }
            entry.last_event = now;
            if entry.effective_strikes() >= INCOMPAT_TRIP_THRESHOLD {
                // Restrict TTL escalation past DELTA_INCOMPAT_TTL strictly to
                // locally-verified rejections of deltas from two or more
                // senders, so neither wire-ambiguous ResyncRequests
                // (queue-full/rate-limit load) nor one sender's bad deltas can
                // lock a healthy contract into multi-hour full-state fan-out.
                let ttl = if entry.local_strikes >= INCOMPAT_TRIP_THRESHOLD
                    && entry.multi_sender_failures
                {
                    entry.local_arm_count = entry.local_arm_count.saturating_add(1);
                    ContractEntry::ttl_for_arm_count(entry.local_arm_count)
                } else {
                    DELTA_INCOMPAT_TTL
                };
                entry.armed_until = Some(now + ttl);
                // Reset per-cycle strike and corroboration counters so every
                // re-arm after expiry must re-prove INCOMPAT_TRIP_THRESHOLD
                // (and 2 distinct peers for wire-ambiguous resyncs, 2 distinct
                // senders for escalation).
                entry.local_strikes = 0;
                entry.first_failed_sender = None;
                entry.multi_sender_failures = false;
                entry.resync_strikes = 0;
                entry.first_resync_peer = None;
                entry.multi_peer_resync = false;
                armed_info = Some((ttl, entry.local_arm_count));
            }
        }
        if let Some((ttl, arm_count)) = armed_info {
            self.armed_total.fetch_add(1, Ordering::Relaxed);
            tracing::info!(
                contract = %contract,
                ttl_secs = ttl.as_secs(),
                arm_count,
                event = "delta_incompat_armed",
                "Contract repeatedly rejects deltas; sending full state instead for the TTL"
            );
        }
    }

    /// Should the broadcast path skip delta computation and send full state
    /// for `contract`? `true` while the memo is armed and unexpired.
    pub fn suppress_deltas(&self, contract: &ContractInstanceId) -> bool {
        let suppressed = self.deltas_suppressed_peek(contract);
        if suppressed {
            self.suppressed_total.fetch_add(1, Ordering::Relaxed);
        }
        suppressed
    }

    /// The same question as [`Self::suppress_deltas`], but WITHOUT counting a
    /// suppression against `suppressed_total`.
    ///
    /// `suppressed_total` counts send attempts that reached payload selection
    /// while the memo was armed. (Not "sends the memo forced to full state":
    /// `suppress_deltas` is called before the payload match, and a send with no
    /// cached summary would have gone full state regardless — see the
    /// `FullDeltaSuppressed` scoping comment in `broadcast_queue.rs`.)
    ///
    /// A caller that merely *predicts* the payload shape must use this instead.
    /// The broadcast queue's lane classification runs at ENQUEUE time and the
    /// real `suppress_deltas` runs again at send time, so counting the
    /// prediction would inflate the total — by more than 2x, since dedup
    /// replacement can enqueue many times per eventual send and a queued entry
    /// can be evicted without ever sending.
    pub fn deltas_suppressed_peek(&self, contract: &ContractInstanceId) -> bool {
        let now = self.time_source.now();
        self.contracts
            .get(contract)
            .is_some_and(|e| matches!(e.armed_until, Some(until) if until > now))
    }

    /// A delta for `contract` applied cleanly — the contract demonstrably
    /// takes deltas, so drop the memo and the failure counter.
    pub fn record_delta_success(&self, contract: &ContractInstanceId) {
        if self.contracts.remove(contract).is_some() {
            self.contracts_size.fetch_sub(1, Ordering::Relaxed);
        }
    }

    /// Periodic sweep (Ring reaper): drop stale delta-send attributions and
    /// idle, unarmed contract entries.
    pub fn cleanup(&self) {
        let now = self.time_source.now();
        let mut removed_sends = 0usize;
        self.recent_delta_sends.retain(|_, attr| {
            let keep = attr.is_live(now);
            if !keep {
                removed_sends += 1;
            }
            keep
        });
        if removed_sends > 0 {
            self.sends_size.fetch_sub(removed_sends, Ordering::Relaxed);
        }
        let mut removed_contracts = 0usize;
        self.contracts.retain(|_, e| {
            let armed = matches!(e.armed_until, Some(until) if until > now);
            let idle_since = match e.armed_until {
                Some(until) => until.max(e.last_event),
                None => e.last_event,
            };
            let keep = armed || now.saturating_duration_since(idle_since) <= CONTRACT_CLEANUP_AGE;
            if !keep {
                removed_contracts += 1;
            }
            keep
        });
        if removed_contracts > 0 {
            self.contracts_size
                .fetch_sub(removed_contracts, Ordering::Relaxed);
        }
    }

    /// How far up [`DELTA_INCOMPAT_TTL_LADDER`] `contract` has climbed.
    #[cfg(test)]
    pub(crate) fn local_arm_count(&self, contract: &ContractInstanceId) -> u32 {
        self.contracts
            .get(contract)
            .map_or(0, |e| e.local_arm_count)
    }

    /// Total times the memo armed (telemetry/testing).
    #[allow(dead_code)]
    pub fn armed_total(&self) -> u64 {
        self.armed_total.load(Ordering::Relaxed)
    }

    /// Total delta sends suppressed (telemetry/testing).
    #[allow(dead_code)]
    pub fn suppressed_total(&self) -> u64 {
        self.suppressed_total.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::time_source::SharedMockTimeSource;

    fn contract(byte: u8) -> ContractInstanceId {
        ContractInstanceId::new([byte; 32])
    }

    fn peer(port: u16) -> SocketAddr {
        format!("127.0.0.1:{port}").parse().unwrap()
    }

    /// A sender on its own host (local strikes tell senders apart by host).
    fn host(n: u8) -> SocketAddr {
        SocketAddr::from(([10, 0, 0, n], 31337))
    }

    fn setup() -> (SharedMockTimeSource, DeltaIncompat) {
        let ts = SharedMockTimeSource::new();
        let memo = DeltaIncompat::new(Arc::new(ts.clone()));
        (ts, memo)
    }

    /// `deltas_suppressed_peek` answers the same question as
    /// `suppress_deltas` but must NOT count a suppression: the broadcast
    /// queue calls it once per enqueue to predict the payload shape, and the
    /// real send calls `suppress_deltas` again. Counting both would report
    /// twice as many full-state fallbacks as actually happened.
    #[test]
    fn peek_does_not_count_a_suppression() {
        let (_ts, memo) = setup();
        let c = contract(3);
        for i in 0..INCOMPAT_TRIP_THRESHOLD {
            memo.record_delta_sent(c, peer(5000 + i as u16));
            memo.note_resync_request(c, peer(5000 + i as u16));
        }

        assert!(memo.deltas_suppressed_peek(&c), "the memo is armed");
        assert!(memo.deltas_suppressed_peek(&c), "...and stays armed");
        assert_eq!(
            memo.suppressed_total(),
            0,
            "a peek is a prediction, not a suppressed send"
        );

        assert!(memo.suppress_deltas(&c));
        assert_eq!(memo.suppressed_total(), 1, "only the real send path counts");
    }

    /// The core Bug-2 repro: repeated resync-after-delta signals from
    /// DISTINCT peers arm the memo, after which delta sends are suppressed
    /// (full-state fallback).
    #[test]
    fn resync_after_delta_arms_after_threshold() {
        let (_ts, memo) = setup();
        let c = contract(1);
        for i in 0..INCOMPAT_TRIP_THRESHOLD {
            assert!(
                !memo.suppress_deltas(&c),
                "must not suppress before the threshold trips (i={i})"
            );
            memo.record_delta_sent(c, peer(4000 + i as u16));
            assert!(
                memo.note_resync_request(c, peer(4000 + i as u16)),
                "attributed resync must count as a failure signal"
            );
        }
        assert!(
            memo.suppress_deltas(&c),
            "after {INCOMPAT_TRIP_THRESHOLD} attributed resyncs from distinct \
             peers the sender must fall back to full-state sends"
        );
        assert_eq!(memo.armed_total(), 1);
    }

    /// Single-peer resync strikes must NEVER arm — the wire ResyncRequest is
    /// ambiguous (queue-full drops and Timeout-class WASM failures fire it
    /// too, i.e. pure load), so one overloaded or malicious peer bouncing
    /// our deltas is not evidence about the CONTRACT. A second DISTINCT peer
    /// corroborating is, and arms.
    #[test]
    fn single_peer_resyncs_do_not_arm_but_two_distinct_peers_do() {
        let (_ts, memo) = setup();
        let c = contract(11);
        let lone = peer(4300);
        // Far past the threshold, all from ONE peer: never arms.
        for i in 0..(INCOMPAT_TRIP_THRESHOLD * 3) {
            memo.record_delta_sent(c, lone);
            assert!(
                memo.note_resync_request(c, lone),
                "attributed resync must still be consumed/counted (i={i})"
            );
            assert!(
                !memo.suppress_deltas(&c),
                "resync strikes from a single peer must NOT arm (i={i}) — \
                 one peer bouncing deltas is load/malice, not contract evidence"
            );
        }
        assert_eq!(memo.armed_total(), 0);

        // One strike from a second DISTINCT peer corroborates: the whole
        // resync strike count now applies and the memo arms.
        let second = peer(4301);
        memo.record_delta_sent(c, second);
        assert!(memo.note_resync_request(c, second));
        assert!(
            memo.suppress_deltas(&c),
            "a second distinct peer must corroborate the resync strikes and arm"
        );
        assert_eq!(memo.armed_total(), 1);
    }

    /// A ResyncRequest with no recent delta send to that peer is NOT evidence
    /// of delta incompatibility (resyncs also fire for staleness heals).
    #[test]
    fn unattributed_resync_does_not_count() {
        let (_ts, memo) = setup();
        let c = contract(2);
        for _ in 0..10 {
            assert!(!memo.note_resync_request(c, peer(4100)));
        }
        assert!(!memo.suppress_deltas(&c));
        assert_eq!(memo.armed_total(), 0);
    }

    /// Attribution expires after the window: a late ResyncRequest (e.g. a
    /// periodic staleness heal long after our delta) does not count.
    #[test]
    fn stale_attribution_does_not_count() {
        let (ts, memo) = setup();
        let c = contract(3);
        memo.record_delta_sent(c, peer(4200));
        ts.advance_time(DELTA_ATTRIBUTION_WINDOW + Duration::from_secs(1));
        assert!(!memo.note_resync_request(c, peer(4200)));
        assert!(!memo.suppress_deltas(&c));
    }

    /// Receiver-side arm: local delta-apply failures count toward the same
    /// threshold.
    #[test]
    fn local_delta_apply_failures_arm() {
        let (_ts, memo) = setup();
        let c = contract(4);
        for _ in 0..INCOMPAT_TRIP_THRESHOLD {
            assert!(!memo.suppress_deltas(&c));
            memo.note_delta_apply_failed(c, host(1));
        }
        assert!(memo.suppress_deltas(&c));
    }

    /// Self-healing #1: a successful delta apply clears both the memo and the
    /// failure counter — the next failure starts the count from scratch.
    #[test]
    fn delta_success_clears_memo_and_counter() {
        let (_ts, memo) = setup();
        let c = contract(5);
        for _ in 0..INCOMPAT_TRIP_THRESHOLD {
            memo.note_delta_apply_failed(c, host(1));
        }
        assert!(memo.suppress_deltas(&c));

        memo.record_delta_success(&c);
        assert!(
            !memo.suppress_deltas(&c),
            "a successful delta apply must clear the memo"
        );

        // Counter reset too: threshold-1 further failures must not re-arm.
        for _ in 0..(INCOMPAT_TRIP_THRESHOLD - 1) {
            memo.note_delta_apply_failed(c, host(1));
        }
        assert!(
            !memo.suppress_deltas(&c),
            "the failure counter must restart from zero after a success"
        );
    }

    /// Self-healing #2: the memo expires after the TTL so deltas are retried.
    #[test]
    fn memo_expires_after_ttl() {
        let (ts, memo) = setup();
        let c = contract(6);
        for _ in 0..INCOMPAT_TRIP_THRESHOLD {
            memo.note_delta_apply_failed(c, host(1));
        }
        assert!(memo.suppress_deltas(&c));
        ts.advance_time(DELTA_INCOMPAT_TTL + Duration::from_secs(1));
        assert!(
            !memo.suppress_deltas(&c),
            "the memo must expire after DELTA_INCOMPAT_TTL"
        );
    }

    /// Re-arming after expiry requires re-proving `INCOMPAT_TRIP_THRESHOLD`
    /// fresh failures so a single transient rejection cannot immediately
    /// re-suppress deltas.
    #[test]
    fn refailure_after_expiry_rearms() {
        let (ts, memo) = setup();
        let c = contract(7);
        for _ in 0..INCOMPAT_TRIP_THRESHOLD {
            memo.note_delta_apply_failed(c, host(1));
        }
        ts.advance_time(DELTA_INCOMPAT_TTL + Duration::from_secs(1));
        assert!(!memo.suppress_deltas(&c));
        for _ in 0..(INCOMPAT_TRIP_THRESHOLD - 1) {
            memo.note_delta_apply_failed(c, host(1));
            assert!(
                !memo.suppress_deltas(&c),
                "fewer than INCOMPAT_TRIP_THRESHOLD failures after expiry must not re-arm"
            );
        }
        memo.note_delta_apply_failed(c, host(1));
        assert!(
            memo.suppress_deltas(&c),
            "reaching INCOMPAT_TRIP_THRESHOLD fresh failures after expiry must re-arm"
        );
        assert_eq!(memo.armed_total(), 2);
    }

    /// Strict size caps: neither map grows past its ceiling under key churn.
    #[test]
    fn maps_are_capacity_capped() {
        let (_ts, memo) = setup();
        for i in 0..(MAX_TRACKED_DELTA_SENDS + 100) {
            let mut id = [0u8; 32];
            id[..8].copy_from_slice(&(i as u64).to_be_bytes());
            memo.record_delta_sent(ContractInstanceId::new(id), peer(5000));
        }
        assert!(memo.recent_delta_sends.len() <= MAX_TRACKED_DELTA_SENDS);

        for i in 0..(MAX_TRACKED_CONTRACTS + 100) {
            let mut id = [0u8; 32];
            id[..8].copy_from_slice(&(i as u64).to_be_bytes());
            memo.note_delta_apply_failed(ContractInstanceId::new(id), host(1));
        }
        assert!(memo.contracts.len() <= MAX_TRACKED_CONTRACTS);
    }

    /// Cleanup sweeps stale attributions and idle unarmed entries but never
    /// an armed one.
    #[test]
    fn cleanup_sweeps_stale_but_keeps_armed() {
        let (ts, memo) = setup();
        let armed = contract(8);
        for _ in 0..INCOMPAT_TRIP_THRESHOLD {
            memo.note_delta_apply_failed(armed, host(1));
        }
        let idle = contract(9);
        memo.note_delta_apply_failed(idle, host(1));
        memo.record_delta_sent(contract(10), peer(6000));

        ts.advance_time(DELTA_ATTRIBUTION_WINDOW + Duration::from_secs(1));
        memo.cleanup();
        assert!(
            memo.recent_delta_sends.is_empty(),
            "stale delta-send attributions must be swept"
        );
        assert!(memo.suppress_deltas(&armed), "armed entry must survive");

        ts.advance_time(CONTRACT_CLEANUP_AGE);
        memo.cleanup();
        assert!(
            !memo.contracts.contains_key(&idle),
            "idle unarmed entry must be swept"
        );
    }

    /// Streamed delta attribution survives `cleanup()` and pre-FIN rejections
    /// across slow (> 60s) transfers bounded by `transfer_timeout`, refreshes
    /// `sent_at` and clears `pending_until` on delivery without re-arming a
    /// consumed entry, and clears `pending_until` on drop or timeout expiry so
    /// `cleanup()` reaps the map and `sends_size`.
    #[test]
    fn streamed_delta_attribution_survives_slow_transfer_and_cleanup() {
        let (ts, memo) = setup();
        let c = contract(11);
        let p_slow = peer(7001);
        let p_fast_deliver = peer(7002);
        let p_pre_fin = peer(7003);
        let p_drop = peer(7004);
        let p_abandoned = peer(7005);

        // 1. Slow stream (> 60s transfer) with cleanup() firing mid-transfer:
        //    dispatched at t=0 (120s timeout), cleanup at t=70s keeps entry,
        //    delivered at t=100s (refreshes sent_at to t=100s), rejected at
        //    t=140s (> 120s original timeout, <= 100s + 60s) -> attributed.
        //    Fails if finish_delta_stream(..., true) does not refresh sent_at.
        memo.record_delta_stream_dispatched(c, p_slow, Duration::from_secs(120));
        ts.advance_time(Duration::from_secs(70));
        memo.cleanup();
        assert_eq!(memo.recent_delta_sends.len(), 1);
        ts.advance_time(Duration::from_secs(30));
        memo.finish_delta_stream(c, p_slow, true);
        ts.advance_time(Duration::from_secs(40));
        assert!(
            memo.note_resync_request(c, p_slow),
            "slow streamed delta (>60s with mid-transfer cleanup) must still attribute past original transfer_timeout after delivery"
        );
        assert_eq!(memo.sends_size.load(Ordering::Relaxed), 0);

        // 2. Delivered stream clears pending_until: dispatched with 180s timeout,
        //    delivered at +10s, then 61s later (+71s < 180s) cleanup() must reap it.
        memo.record_delta_stream_dispatched(c, p_fast_deliver, Duration::from_secs(180));
        ts.advance_time(Duration::from_secs(10));
        memo.finish_delta_stream(c, p_fast_deliver, true);
        ts.advance_time(DELTA_ATTRIBUTION_WINDOW + Duration::from_secs(1));
        memo.cleanup();
        assert!(
            memo.recent_delta_sends.is_empty(),
            "delivered stream must clear pending_until so it expires after DELTA_ATTRIBUTION_WINDOW"
        );
        assert_eq!(memo.sends_size.load(Ordering::Relaxed), 0);

        // 3. Slow stream where receiver rejects BEFORE FIN ACK arrives:
        //    cleanup at +70s keeps entry, pre-FIN rejection consumes it at +90s,
        //    and finish_delta_stream on delivery does NOT re-arm it.
        memo.record_delta_stream_dispatched(c, p_pre_fin, Duration::from_secs(180));
        ts.advance_time(Duration::from_secs(70));
        memo.cleanup();
        ts.advance_time(Duration::from_secs(20));
        assert!(
            memo.note_resync_request(c, p_pre_fin),
            "pre-FIN rejection during slow >60s transfer must be attributed"
        );
        memo.finish_delta_stream(c, p_pre_fin, true);
        assert!(
            !memo.note_resync_request(c, p_pre_fin),
            "finish_delta_stream must not re-arm an already-consumed attribution"
        );
        assert_eq!(memo.sends_size.load(Ordering::Relaxed), 0);

        // 4. Dropped stream clears pending_until so cleanup() reaps past 60s.
        memo.record_delta_stream_dispatched(c, p_drop, Duration::from_secs(180));
        ts.advance_time(Duration::from_secs(70));
        memo.finish_delta_stream(c, p_drop, false);
        memo.cleanup();
        assert!(
            memo.recent_delta_sends.is_empty(),
            "dropped stream attribution older than DELTA_ATTRIBUTION_WINDOW must be swept by cleanup"
        );
        assert_eq!(memo.sends_size.load(Ordering::Relaxed), 0);
        assert!(!memo.note_resync_request(c, p_drop));

        // 5. Unfinished/abandoned stream is bounded by transfer_timeout and reaped once past it.
        memo.record_delta_stream_dispatched(c, p_abandoned, Duration::from_secs(120));
        ts.advance_time(Duration::from_secs(121));
        memo.cleanup();
        assert!(
            memo.recent_delta_sends.is_empty(),
            "unfinished stream attribution must be reaped once transfer_timeout elapses"
        );
        assert_eq!(memo.sends_size.load(Ordering::Relaxed), 0);
    }

    /// Re-arming via locally-verified delta rejections without an intervening
    /// `record_delta_success` escalates along `DELTA_INCOMPAT_TTL_LADDER`
    /// (10m -> 30m -> 2h -> 12h cap), while strikes arriving mid-window must
    /// NOT slide `armed_until` or prematurely advance the ladder.
    #[test]
    fn exponential_ttl_escalation_and_cap() {
        let (ts, memo) = setup();
        let c = contract(21);

        // 1st arm: 10 min.
        for i in 0..INCOMPAT_TRIP_THRESHOLD {
            memo.note_delta_apply_failed(c, host(i as u8 % 2));
        }
        assert!(memo.deltas_suppressed_peek(&c));
        assert_eq!(memo.armed_total(), 1);

        // Advance halfway through the 1st TTL and send extra strikes: they must
        // neither escalate arm_count nor slide armed_until past the original 10m.
        let half = DELTA_INCOMPAT_TTL_LADDER[0] / 2;
        ts.advance_time(half);
        for i in 0..5 {
            memo.note_delta_apply_failed(c, host(i as u8 % 2));
        }
        assert_eq!(memo.armed_total(), 1);
        ts.advance_time(half - Duration::from_secs(1));
        assert!(
            memo.deltas_suppressed_peek(&c),
            "must remain armed just before 1st TTL expires"
        );
        ts.advance_time(Duration::from_secs(2));
        assert!(
            !memo.deltas_suppressed_peek(&c),
            "strikes arriving mid-window must not slide armed_until or escalate past the 1st TTL"
        );

        // Walk the remaining ladder steps: 2nd (30m), 3rd (2h), 4th (12h),
        // and verify a 5th re-arm stays capped at 12h. Each cycle must
        // re-prove INCOMPAT_TRIP_THRESHOLD fresh local failures.
        let expected_ttls = [
            DELTA_INCOMPAT_TTL_LADDER[1],
            DELTA_INCOMPAT_TTL_LADDER[2],
            DELTA_INCOMPAT_TTL_LADDER[3],
            DELTA_INCOMPAT_MAX_TTL,
        ];
        for (step, ttl) in expected_ttls.iter().enumerate() {
            for i in 0..(INCOMPAT_TRIP_THRESHOLD - 1) {
                memo.note_delta_apply_failed(c, host(i as u8 % 2));
                assert!(
                    !memo.deltas_suppressed_peek(&c),
                    "step {} must require full threshold before re-arming",
                    step + 2
                );
            }
            memo.note_delta_apply_failed(c, host(1));
            assert!(
                memo.deltas_suppressed_peek(&c),
                "re-arm step {} must arm once threshold is met",
                step + 2
            );
            assert_eq!(memo.armed_total(), (step + 2) as u64);

            // Mid-window strikes must not slide the escalated window either.
            let mid = *ttl / 2;
            ts.advance_time(mid);
            memo.note_delta_apply_failed(c, host(1));
            ts.advance_time((*ttl - mid) - Duration::from_secs(1));
            assert!(
                memo.deltas_suppressed_peek(&c),
                "step {} must stay armed for full TTL {:?}",
                step + 2,
                ttl
            );
            ts.advance_time(Duration::from_secs(2));
            assert!(
                !memo.deltas_suppressed_peek(&c),
                "step {} must expire after original TTL {:?} without sliding",
                step + 2,
                ttl
            );
        }
    }

    /// Wire-ambiguous `note_resync_request` re-arms reset corroboration on
    /// every arm and stay capped at the base 10-minute `DELTA_INCOMPAT_TTL`
    /// so queue-full or rate-limit resyncs can never escalate a healthy
    /// contract into multi-hour full-state fan-out.
    #[test]
    fn wire_ambiguous_resync_rearms_reset_corroboration_and_stay_at_base_ttl() {
        let (ts, memo) = setup();
        let c = contract(24);
        let p1 = peer(8100);
        let p2 = peer(8101);

        // Repeat 3 full resync arm/expire cycles.
        for cycle in 1..=3u64 {
            // Single-peer resyncs must NEVER arm, even on cycles 2 and 3.
            for _ in 0..(INCOMPAT_TRIP_THRESHOLD * 2) {
                memo.record_delta_sent(c, p1);
                assert!(memo.note_resync_request(c, p1));
                assert!(
                    !memo.deltas_suppressed_peek(&c),
                    "cycle {cycle}: single-peer resyncs must not arm after corroboration reset"
                );
            }
            // Second distinct peer corroborates and arms.
            memo.record_delta_sent(c, p2);
            assert!(memo.note_resync_request(c, p2));
            assert!(
                memo.deltas_suppressed_peek(&c),
                "cycle {cycle}: second distinct peer must corroborate and arm"
            );
            assert_eq!(memo.armed_total(), cycle);

            // Must expire after base DELTA_INCOMPAT_TTL (10m), NEVER escalating.
            ts.advance_time(DELTA_INCOMPAT_TTL - Duration::from_secs(1));
            assert!(memo.deltas_suppressed_peek(&c));
            ts.advance_time(Duration::from_secs(2));
            assert!(
                !memo.deltas_suppressed_peek(&c),
                "cycle {cycle}: wire-ambiguous resync arm must stay capped at base 10m TTL"
            );
        }

        // Even after a contract has locally escalated (2 local arms -> 30m),
        // a subsequent wire-ambiguous resync arm must still stay capped at 10m.
        let c2 = contract(25);
        for i in 0..INCOMPAT_TRIP_THRESHOLD {
            memo.note_delta_apply_failed(c2, host(i as u8 % 2));
        }
        ts.advance_time(DELTA_INCOMPAT_TTL_LADDER[0] + Duration::from_secs(1));
        for i in 0..INCOMPAT_TRIP_THRESHOLD {
            memo.note_delta_apply_failed(c2, host(i as u8 % 2));
        }
        ts.advance_time(DELTA_INCOMPAT_TTL_LADDER[1] + Duration::from_secs(1));
        assert!(!memo.deltas_suppressed_peek(&c2));

        // Now arm via 2-peer resync requests instead of local rejections.
        for i in 0..INCOMPAT_TRIP_THRESHOLD {
            let p = if i == 0 { p1 } else { p2 };
            memo.record_delta_sent(c2, p);
            assert!(memo.note_resync_request(c2, p));
        }
        assert!(memo.deltas_suppressed_peek(&c2));
        ts.advance_time(DELTA_INCOMPAT_TTL + Duration::from_secs(1));
        assert!(
            !memo.deltas_suppressed_peek(&c2),
            "wire-ambiguous resync arm must stay at 10m even when prior local_arm_count > 1"
        );
    }

    /// Periodic `cleanup()` keeps an escalated entry alive through its active
    /// backoff window and a bounded post-expiry grace period so re-arming
    /// escalates, then sweeps it once idle past `CONTRACT_CLEANUP_AGE`.
    #[test]
    fn cleanup_preserves_escalation_streak_through_grace_then_sweeps() {
        let (ts, memo) = setup();
        let c = contract(22);

        // Arm once (10m), expire, arm a second time (30m).
        for i in 0..INCOMPAT_TRIP_THRESHOLD {
            memo.note_delta_apply_failed(c, host(i as u8 % 2));
        }
        ts.advance_time(DELTA_INCOMPAT_TTL_LADDER[0] + Duration::from_secs(1));
        for i in 0..INCOMPAT_TRIP_THRESHOLD {
            memo.note_delta_apply_failed(c, host(i as u8 % 2));
        }

        // Advance past CONTRACT_CLEANUP_AGE while still inside the 30m window.
        ts.advance_time(CONTRACT_CLEANUP_AGE + Duration::from_secs(1));
        memo.cleanup();
        assert!(
            memo.deltas_suppressed_peek(&c),
            "entry must survive cleanup while armed on an escalated TTL"
        );

        // Expire the 30m window and run cleanup within the post-expiry grace.
        ts.advance_time(Duration::from_secs(10 * 60 + 5));
        assert!(!memo.deltas_suppressed_peek(&c));
        memo.cleanup();
        assert!(
            memo.contracts.contains_key(&c),
            "entry must survive cleanup during post-expiry grace so next failure escalates"
        );

        // Re-arming inside grace advances to step 3 (2h).
        for i in 0..INCOMPAT_TRIP_THRESHOLD {
            memo.note_delta_apply_failed(c, host(i as u8 % 2));
        }
        ts.advance_time(DELTA_INCOMPAT_TTL_LADDER[1] + Duration::from_secs(1));
        assert!(
            memo.deltas_suppressed_peek(&c),
            "re-arm inside grace must escalate past 30m to 2h"
        );

        // Expire the 2h window and stay idle past CONTRACT_CLEANUP_AGE: swept.
        ts.advance_time(
            DELTA_INCOMPAT_TTL_LADDER[2] - DELTA_INCOMPAT_TTL_LADDER[1]
                + CONTRACT_CLEANUP_AGE
                + Duration::from_secs(5),
        );
        memo.cleanup();
        assert!(
            !memo.contracts.contains_key(&c),
            "idle entry past expiry + CONTRACT_CLEANUP_AGE must be swept"
        );
        assert_eq!(memo.contracts_size.load(Ordering::Relaxed), 0);
    }

    /// A successful delta apply immediately resets the escalation streak so a
    /// future failure starts over from zero strikes and the initial 10m TTL.
    #[test]
    fn record_delta_success_resets_escalation_streak() {
        let (ts, memo) = setup();
        let c = contract(23);

        // Escalate to 2nd step (30m).
        for i in 0..INCOMPAT_TRIP_THRESHOLD {
            memo.note_delta_apply_failed(c, host(i as u8 % 2));
        }
        ts.advance_time(DELTA_INCOMPAT_TTL_LADDER[0] + Duration::from_secs(1));
        for i in 0..INCOMPAT_TRIP_THRESHOLD {
            memo.note_delta_apply_failed(c, host(i as u8 % 2));
        }
        assert!(memo.deltas_suppressed_peek(&c));

        // Healthy delta apply clears memo and escalation streak.
        memo.record_delta_success(&c);
        assert!(!memo.deltas_suppressed_peek(&c));
        assert_eq!(memo.contracts_size.load(Ordering::Relaxed), 0);

        // Must require full threshold again and arm at the initial 10m TTL.
        for i in 0..INCOMPAT_TRIP_THRESHOLD {
            memo.note_delta_apply_failed(c, host(i as u8 % 2));
        }
        assert!(memo.deltas_suppressed_peek(&c));
        ts.advance_time(DELTA_INCOMPAT_TTL + Duration::from_secs(1));
        assert!(
            !memo.deltas_suppressed_peek(&c),
            "after record_delta_success, re-arming must use the initial 10m TTL"
        );
    }

    /// Arm `c` with local failures whose senders come from `sender`, then
    /// return how long it stays armed (it is expired on return).
    fn arm_and_measure(
        ts: &SharedMockTimeSource,
        memo: &DeltaIncompat,
        c: ContractInstanceId,
        sender: impl Fn(u32) -> SocketAddr,
    ) -> Duration {
        assert!(!memo.deltas_suppressed_peek(&c));
        for i in 0..INCOMPAT_TRIP_THRESHOLD {
            memo.note_delta_apply_failed(c, sender(i));
        }
        assert!(memo.deltas_suppressed_peek(&c), "threshold must arm");
        let step = Duration::from_secs(60);
        let mut armed_for = Duration::ZERO;
        while memo.deltas_suppressed_peek(&c) {
            ts.advance_time(step);
            armed_for += step;
        }
        armed_for
    }

    /// One sender's failed deltas arm the memo (a delta-incapable contract
    /// may have a single upstream) but never past the base TTL, however many
    /// cycles they go on for and whichever port they come from.
    #[test]
    fn single_sender_failures_arm_but_never_escalate() {
        let (ts, memo) = setup();
        let c = contract(30);
        for cycle in 0..5u16 {
            let armed_for = arm_and_measure(&ts, &memo, c, |i| {
                SocketAddr::from(([10, 0, 0, 9], 4000 + cycle * 10 + i as u16))
            });
            assert_eq!(armed_for, DELTA_INCOMPAT_TTL, "cycle {cycle}");
        }
    }

    /// Only cycles with two distinct senders climb the ladder; a
    /// single-sender cycle in between neither climbs nor resets it.
    #[test]
    fn only_multi_sender_cycles_climb_the_ladder() {
        let (ts, memo) = setup();
        let c = contract(31);
        let two = |i: u32| host(i as u8 % 2);
        let one = |_: u32| host(7);
        let ladder = DELTA_INCOMPAT_TTL_LADDER;
        assert_eq!(arm_and_measure(&ts, &memo, c, two), ladder[0]);
        assert_eq!(arm_and_measure(&ts, &memo, c, two), ladder[1]);
        assert_eq!(arm_and_measure(&ts, &memo, c, one), ladder[0]);
        assert_eq!(arm_and_measure(&ts, &memo, c, two), ladder[2]);
    }

    /// The second sender must show up in the SAME cycle: arming clears the
    /// sender record, so different lone senders in successive cycles do not
    /// add up to corroboration.
    #[test]
    fn lone_senders_in_successive_cycles_do_not_escalate() {
        let (ts, memo) = setup();
        let c = contract(32);
        for n in 1..=4u8 {
            assert_eq!(
                arm_and_measure(&ts, &memo, c, |_| host(n)),
                DELTA_INCOMPAT_TTL,
                "lone sender {n}"
            );
        }
    }
}
