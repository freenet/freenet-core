//! Unified interest tracking for delta-based state synchronization.
//!
//! NOTE: This module provides foundation infrastructure for delta-based updates.
//! Many items are marked `#[allow(dead_code)]` because they will be used in
//! follow-up PRs that integrate the full delta sync workflow.
#![allow(dead_code)]
//!
//! This module provides the infrastructure for tracking which peers are interested
//! in which contracts, along with their state summaries. This enables delta-based
//! updates where we send only the changes rather than full contract state.
//!
//! # Core Concepts
//!
//! ## Interest vs Subscribe
//!
//! - **Interest** (neighbor-scoped): "Update me if you have it"
//!   - Exchanged between directly connected peers
//!   - No network propagation if peer doesn't have state
//!   - Used for proximity-style coordination
//!
//! - **Subscribe** (network-scoped): "Update me, and subscribe upstream if needed"
//!   - May propagate through the network
//!   - Establishes subscription tree
//!   - Used when client explicitly requests a contract
//!
//! Both result in summary exchange for delta computation. The update/delta mechanism
//! doesn't care WHY a peer is interested - only which peers want updates and their
//! current state summaries.
//!
//! ## Interest Lifecycle
//!
//! Interests expire after a TTL (20 minutes) unless refreshed. A background
//! heartbeat task sends `Interests { hashes }` to each connected peer every
//! 5 minutes, which refreshes the TTL. The TTL is 4x the heartbeat interval
//! to tolerate up to 3 consecutive missed heartbeats before expiry.
//!
//! Additional refresh triggers:
//! - Sending/receiving updates
//! - Summaries exchange (the TTL refresh rides `PeerInterest::set_summary`,
//!   so it happens wherever a summary is stored, not as a separate step)
//! - Receiving `ChangeInterests { added }`
//!
//! Caveat for the hash-first exchange (#4965): a digest that AGREES stores the
//! summary and therefore refreshes the TTL as usual, but a digest that needs
//! bytes DEFERS both by one round trip — the refresh lands when the requested
//! `Summaries` arrives. If that request or its reply is lost, the refresh is
//! lost for the cycle too. Harmless at a 4x-heartbeat TTL (three consecutive
//! losses are tolerated), but worth knowing before assuming every digest
//! exchange refreshes.
//!
//! This self-healing mechanism catches forgotten cleanup and prevents zombie interests.

use dashmap::DashMap;
use freenet_stdlib::prelude::{ContractInstanceId, ContractKey, StateDelta, StateSummary};
use lru::LruCache;
use parking_lot::Mutex;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::time::Instant;

use crate::ring::futile_repair::{FutileRepairDetector, FutileRepairSnapshot, OutcomeEvidence};
use crate::transport::TransportPublicKey;
use crate::util::byte_bounded_lru::ByteBoundedLruCache;
use crate::util::time_source::TimeSource;

mod peer_records;
pub use peer_records::PeerInterest;
use peer_records::{ContractPeers, RoomRequest};

/// Interval between interest heartbeat messages sent to each peer.
/// Each heartbeat sends a full `Interests { hashes }` message which refreshes
/// the peer's interest entries on the remote side.
pub const INTEREST_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(300); // 5 minutes

/// TTL for peer interests. Set to 4x the heartbeat interval so that up to
/// 3 consecutive missed heartbeats are tolerated before expiry.
pub const INTEREST_TTL: Duration = Duration::from_secs(INTEREST_HEARTBEAT_INTERVAL.as_secs() * 4); // 20 minutes

/// Interval for background sweep to clean up expired interests.
pub const INTEREST_SWEEP_INTERVAL: Duration = Duration::from_secs(60); // 1 minute

/// Max distinct peers tracked as interested in a single contract.
/// Matches MAX_DOWNSTREAM_SUBSCRIBERS_PER_CONTRACT (hosting.rs) so the two
/// broadcast-target sources are symmetrically bounded (#3798 Gap 2).
pub(crate) const MAX_INTERESTED_PEERS_PER_CONTRACT: usize = 512;

/// How long a contract must stay neither hosted nor in use before
/// [`InterestManager::reconcile_with_hosting`] drops its neighbour records
/// (#5780). Two hosting-sweep intervals (60s each): long enough for an
/// in-flight registration, a GET/PUT re-host or a spawned unsubscribe to land,
/// and measured as elapsed time so stalled-then-burst sweep ticks cannot
/// collapse it.
pub(crate) const RECONCILE_MIN_UNUSED_AGE: Duration = Duration::from_secs(120);

/// Most tracked contracts one reconcile pass examines (#5780). The per-key
/// checks take hosting-manager locks, so a pass examines at most this many, in
/// key order from where the previous pass stopped. Collecting and sorting the
/// tracked ids is still proportional to the whole tracked set (32 bytes per
/// contract, a small fraction of the records being cleaned up).
pub(crate) const MAX_RECONCILE_KEYS_PER_PASS: usize = 4096;

/// Fixed bytes charged for one neighbour's interest record, excluding its
/// summary bytes (counted separately by [`InterestManager::resident_bytes_for`]).
///
/// Derived from the stored types: the `interested_peers` map entry
/// (`PeerKey` + `PeerInterest`), the matching `peer_contracts` reverse-index
/// entry (`ContractKey`), and one hash-table control word for each. A small
/// floor from the types, so a contract with many summaryless records still
/// costs something; allocator slack is not included. A record whose summary
/// counts toward the node budget also costs [`peer_records::LEDGER_RECORD_BYTES`].
pub(crate) const PEER_INTEREST_ENTRY_BYTES: u64 = (std::mem::size_of::<PeerKey>()
    + std::mem::size_of::<PeerInterest>()
    + std::mem::size_of::<ContractKey>()
    + 2 * std::mem::size_of::<u64>()) as u64;

/// The node-wide limits a summary write is checked against.
#[derive(Clone, Copy)]
struct SummaryWriteBounds {
    /// Most distinct neighbour-summary bytes the node may hold (#5781).
    node_budget: u64,
    /// Most summary bytes one peer may be charged for across all contracts.
    peer_share: u64,
}

/// Which bound refused a neighbour's summary.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SummaryRefusal {
    /// Longer than any legal state.
    TooLong,
    /// The peer would be charged more than its share.
    PeerShare,
    /// The contract would hold more distinct summary bytes than its cap.
    ContractCap,
    /// The node would hold more distinct neighbour-summary bytes than its
    /// budget.
    NodeBudget,
}

impl SummaryRefusal {
    const COUNT: usize = 4;

    fn index(self) -> usize {
        match self {
            Self::TooLong => 0,
            Self::PeerShare => 1,
            Self::ContractCap => 2,
            Self::NodeBudget => 3,
        }
    }
}

/// Neighbour summaries not stored, dropped or not sent since startup, by
/// reason, for telemetry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SummaryLimitTotals {
    pub refused_too_long: u64,
    pub refused_peer_share: u64,
    pub refused_contract_cap: u64,
    pub refused_node_budget: u64,
    /// Stored summaries dropped so that another peer's fits the node budget.
    pub cleared_for_room: u64,
    /// Refusals for the node budget where no search for room was made, because
    /// the peer had used up its allowance. Included in `refused_node_budget`.
    pub room_searches_skipped: u64,
    /// Summaries left out of replies to `ChangeInterests`.
    pub change_replies_omitted: u64,
}

/// The bound, if any, that storing `summary` as `peer`'s neighbour summary
/// would exceed (#5647, #5781): the legal maximum, the peer's share, the
/// contract's distinct bytes going over [`summary_cap_for_len`], or the
/// node-wide distinct neighbour-summary bytes going over the node budget. Bytes
/// this contract already holds add nothing to the last two, so only the first
/// two can refuse them.
///
/// The node budget is checked last: it is the only bound that clearing other
/// peers' summaries can help with ([`InterestManager::make_room_for`]).
fn summary_over_bound(
    peers: &ContractPeers,
    peer: &PeerKey,
    summary: &StateSummary<'_>,
    bounds: SummaryWriteBounds,
) -> Option<SummaryRefusal> {
    let SummaryWriteBounds {
        node_budget,
        peer_share,
    } = bounds;
    let bytes = summary.as_ref();
    if bytes.len() > crate::wasm_runtime::MAX_STATE_SIZE {
        return Some(SummaryRefusal::TooLong);
    }
    if peers.exceeds_peer_share(peer, bytes, peer_share) {
        return Some(SummaryRefusal::PeerShare);
    }
    if peers.holds_bytes(bytes) {
        return None;
    }
    if peers.projected_summary_bytes(peer, bytes)
        > peers.summary_cap(bytes.len(), peers.len(), node_budget)
    {
        return Some(SummaryRefusal::ContractCap);
    }
    (peers.projected_node_neighbour_bytes(peer, bytes) > node_budget)
        .then_some(SummaryRefusal::NodeBudget)
}

/// [`summary_over_bound`] for a summary this node delivered to `peer`. One that
/// will not be recorded as our own summary (ours has moved on since) is
/// counted like a neighbour's, so it must fit the node-wide budget (#5781). The
/// peer's share does not refuse it: these are bytes this node chose to send.
fn delivery_over_bound(
    peers: &ContractPeers,
    peer: &PeerKey,
    summary: &StateSummary<'_>,
    bounds: SummaryWriteBounds,
) -> Option<SummaryRefusal> {
    let bytes = summary.as_ref();
    if bytes.len() > crate::wasm_runtime::MAX_STATE_SIZE {
        return Some(SummaryRefusal::TooLong);
    }
    let counted =
        !peers.delivery_marks_ours() && !peers.is_own_bytes(bytes) && !peers.holds_bytes(bytes);
    (counted && peers.projected_node_neighbour_bytes(peer, bytes) > bounds.node_budget)
        .then_some(SummaryRefusal::NodeBudget)
}

/// Most repetitions of the per-peer share pass in one sweep (#5781). Each
/// repetition that changes anything clears at least one summary, so this only
/// bounds the work of an adversarial set of holders; whatever is left over is
/// trimmed by the next sweep.
const MAX_SHARE_PASSES: usize = 8;

/// One summary charged to a peer: `(charge, allocation, contract)`. The
/// `Weak` keeps the allocation's address from being reused while the share
/// pass compares it, without keeping the bytes alive.
type ChargedSummary = (u64, std::sync::Weak<StateSummary<'static>>, ContractKey);

/// Drop one peer's largest charges until its total is within `share_bytes`
/// (#5781). `held` lists `(charge, identity, contract)` as collected; `clear`
/// drops that exact summary if the peer still holds it.
///
/// The counted bytes leave the total whether or not `clear` dropped them: a
/// summary that vanished or was replaced between collection and now is no
/// longer held either, so keeping it in the total would trim the peer below
/// its share. Returns the summaries cleared, their bytes, and the total after.
fn trim_peer_to_share<I>(
    mut total: u64,
    mut held: Vec<(u64, I, ContractKey)>,
    share_bytes: u64,
    mut clear: impl FnMut(&ContractKey, I) -> bool,
) -> (u64, u64, u64) {
    // Largest first, contract key as the tiebreak, so the fewest summaries
    // are dropped.
    held.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| a.2.id().as_bytes().cmp(b.2.id().as_bytes()))
    });
    let (mut cleared, mut bytes) = (0u64, 0u64);
    for (len, ptr, contract) in held {
        if total <= share_bytes {
            break;
        }
        if clear(&contract, ptr) {
            cleared += 1;
            bytes = bytes.saturating_add(len);
        }
        total = total.saturating_sub(len);
    }
    (cleared, bytes, total)
}

/// Bytes held for one contract's neighbour records (#5647):
/// [`PEER_INTEREST_ENTRY_BYTES`] per record plus each DISTINCT summary once,
/// since identical summaries from several neighbours share one allocation
/// (#5786), plus the ledger's entries for the records.
fn records_resident_bytes(peers: &ContractPeers) -> u64 {
    (peers.len() as u64)
        .saturating_mul(PEER_INTEREST_ENTRY_BYTES)
        .saturating_add(peers.held_summary_bytes())
        .saturating_add(peers.ledger_bytes())
}

/// Most distinct neighbour-summary bytes a contract may hold when this node
/// has not yet seen its own summary of it (#5647, #5781): 128 KiB.
///
/// The largest summaries known on the network are River rooms at about 43 KB,
/// so this holds about three distinct versions of one. Our own summary's
/// length is recorded whenever a path has it (the anti-entropy `Summaries`
/// exchange, a delivery, a digest match), after which
/// [`summary_cap_for_len`] applies instead.
pub(crate) const FALLBACK_CONTRACT_SUMMARY_CAP: u64 = 128 * 1024;

/// However few neighbours it has, a contract may hold distinct neighbour
/// summaries totalling this many times the length of this node's own summary
/// of it, plus [`RELATIVE_SUMMARY_SLACK`] (#5647, #5781). Neighbours in sync
/// with us send our bytes, which are stored once; four times ours leaves room
/// for several peers on other versions. [`summary_cap_for_len`] adds room per
/// neighbour.
pub(crate) const RELATIVE_SUMMARY_FACTOR: u64 = 4;

/// Absolute slack added to the relative cap, so a contract whose own summary
/// is tiny or empty still accepts a peer's modestly larger one.
pub(crate) const RELATIVE_SUMMARY_SLACK: u64 = 64 * 1024;

/// The hosting budget divided by this is the most summary bytes one peer may
/// make this node hold on its own (#5781), across the contracts this node
/// hosts: summaries that no other neighbour also sent and that are not our
/// own. At the default 256 MiB budget of a 2 GiB node that is 4 MiB. A
/// second line of defence behind the per-contract cap: it limits how much of
/// many contracts' caps one identity can fill.
///
/// Checked when a peer's summary is written, and again by the sweep. The write
/// check covers every contract and charges a peer in full for bytes other peers
/// also sent (the sweep splits those), so a peer's room never depends on other
/// peers. It leaves out old versions of our own summary, which count toward the
/// node-wide budget and are charged by the sweep.
pub(crate) const PEER_SUMMARY_SHARE_DIVISOR: u64 = 64;

/// The hosting resident budget divided by this is the most distinct
/// neighbour-summary bytes the whole node may hold (#5781), enforced when a
/// summary is written. Our own summary's bytes are not counted and never
/// refused. Summaries can therefore take at most a quarter of the resident
/// budget, so no neighbour or group of neighbours can force a contract's
/// eviction through the summaries they send. Beyond this, peers that hold more
/// give up summaries for peers that hold less
/// ([`InterestManager::make_room_for`]), or the summary is refused; whoever's
/// summary is not kept gets full-state sends. At the 64 MiB floor
/// budget this is 16 MiB; at a 2 GiB node's 256 MiB, 64 MiB.
pub(crate) const NEIGHBOUR_SUMMARY_BUDGET_DIVISOR: u64 = 4;

/// The node-wide neighbour-summary budget divided by this is the most that the
/// room per neighbour in [`summary_cap_for_len`] may give one
/// contract. At the smallest budget (16 MiB) that is 2 MiB, enough for about
/// 48 neighbours on different versions of a room with a 43 KB summary.
pub(crate) const CONTRACT_SUMMARY_BUDGET_DIVISOR: u64 = 8;

/// Most distinct neighbour-summary bytes a contract with `records` neighbours
/// may hold, as it applies to storing or keeping one summary of `len` bytes.
///
/// A summary up to a quarter longer than ours may use [`contract_summary_cap`]
/// plus that length for every neighbour. In a busy contract every neighbour can
/// be on a version of its own. Dropping a neighbour's summary saves its few KB
/// of memory but makes our next send to it the whole state, so a fixed cap of
/// about five versions made a gateway send a 1.3 MB River room in full over and
/// over, and small updates waited minutes behind those sends.
///
/// A longer summary may use only [`contract_summary_cap`]. Together such
/// summaries therefore never take the room kept for the others, and below the
/// ceiling no neighbour, or group of them, can crowd out the rest.
///
/// Neighbours acting together can raise the cap by adding records, so the part
/// above [`contract_summary_cap`] ends at a ceiling of `node_budget` /
/// [`CONTRACT_SUMMARY_BUDGET_DIVISOR`]. A contract at its ceiling stores
/// summaries first come, first served.
pub(crate) fn summary_cap_for_len(
    own_summary_len: Option<usize>,
    len: usize,
    records: usize,
    node_budget: u64,
) -> u64 {
    let base = contract_summary_cap(own_summary_len);
    let Some(own) = own_summary_len else {
        return base;
    };
    let longest_usual = (own as u64).saturating_add(own as u64 / 4);
    if len as u64 > longest_usual {
        return base;
    }
    longest_usual
        .saturating_mul(records as u64)
        .saturating_add(base)
        .min(node_budget / CONTRACT_SUMMARY_BUDGET_DIVISOR)
        .min(crate::wasm_runtime::MAX_STATE_SIZE as u64)
        .max(base)
}

/// The part of a contract's cap that does not depend on how many neighbours it
/// has (#5647, #5781): [`RELATIVE_SUMMARY_FACTOR`] times our own summary's
/// length plus [`RELATIVE_SUMMARY_SLACK`] when that length is known, otherwise
/// [`FALLBACK_CONTRACT_SUMMARY_CAP`]; never above
/// [`crate::wasm_runtime::MAX_STATE_SIZE`].
///
/// Identities acting together cannot raise this part. What they can add to it
/// is described at [`summary_cap_for_len`].
pub(crate) fn contract_summary_cap(own_summary_len: Option<usize>) -> u64 {
    let cap = match own_summary_len {
        Some(own) => (own as u64)
            .saturating_mul(RELATIVE_SUMMARY_FACTOR)
            .saturating_add(RELATIVE_SUMMARY_SLACK),
        None => FALLBACK_CONTRACT_SUMMARY_CAP,
    };
    cap.min(crate::wasm_runtime::MAX_STATE_SIZE as u64)
}

/// Whether `source` stores this node's OWN summary as the peer's: after a
/// delivery we know the peer holds what we sent, and a digest match proves
/// the bytes are ours. Such bytes are limited only by `MAX_STATE_SIZE`.
fn source_is_our_summary(source: SummaryPopulationSource) -> bool {
    match source {
        SummaryPopulationSource::Delivery | SummaryPopulationSource::DigestAgreement => true,
        SummaryPopulationSource::InterestSummary
        | SummaryPopulationSource::InboundBroadcast
        | SummaryPopulationSource::ResyncResponse
        | SummaryPopulationSource::Unknown => false,
    }
}

/// Totals from one [`InterestManager::enforce_summary_bounds`] pass.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SummaryBoundTrim {
    /// Hosted contracts that had summaries dropped by [`summary_cap_for_len`].
    pub contracts_over_cap: usize,
    /// Peers over their share.
    pub peers_over_share: usize,
    /// Distinct summaries dropped by the node-wide trim.
    pub node_budget_drops: usize,
    /// Summaries dropped (records cleared) by any bound.
    pub summaries_cleared: u64,
    /// Bytes of those drops: a summary's length for the per-contract and
    /// node-wide trims, the dropping peer's charge for the per-peer trim.
    pub bytes_cleared: u64,
}

/// Grace period before removing a disconnected peer's interests.
///
/// When a peer disconnects, we defer interest removal for this duration instead of
/// wiping immediately. If the peer reconnects within the grace period, the pending
/// removal is cancelled and interests are preserved. This prevents permanent interest
/// loss for peers with unstable connections (e.g., stale pending reservations causing
/// ~60s disconnect/reconnect cycles). Set to 90s to comfortably survive such cycles.
pub const INTEREST_DISCONNECT_GRACE_PERIOD: Duration = Duration::from_secs(90);

use crate::config::GlobalExecutor;
use crate::config::GlobalRng;

/// COUNT target for the delta memoization cache.
///
/// This is a coverage target, NOT the RAM bound: the cache's values are
/// contract-produced `StateDelta`s, so 1024 entries is an unbounded number of
/// BYTES (a delta may reach `MAX_STATE_SIZE`, 50 MiB, making the count-only
/// worst case ~51 GiB). [`INTEREST_DELTA_CACHE_MAX_BYTES`] and the
/// [`ByteBoundedLruCache`] backstop are what bound RAM; see #4805.
///
// TODO(fast-follow): size this by hosted×neighbors rather than a flat 1024, so
// the interest-heartbeat staleness probes (`peer_summary_has_pending_state`)
// and broadcast deltas keep their working set cached across cycles on
// large-hosted-set peers. Deferred: the per-message probe budget
// (`MAX_STALENESS_PROBES_PER_SUMMARIES`) already bounds the cold-cache
// worst-case load, and summaries are memoized outside WASM so byte keys stay
// stable while state is unchanged.
const DELTA_CACHE_SIZE: usize = 1024;

// ============================================================================
// Delta-cache byte backstop (#4805)
//
// `DELTA_CACHE_SIZE` bounds the ENTRY COUNT. It does not bound RAM, because
// every value is a contract-produced `StateDelta` whose size the contract
// chooses (up to `wasm_runtime::MAX_STATE_SIZE` = 50 MiB). A contract emitting
// large deltas could therefore pin ~51 GiB in this one cache — the #4565
// OOM class, and the code-style rule that per-key collections influenced by
// external actors MUST be size-bounded. #4804 fixed the identical shape in the
// executor's summary/delta caches; this applies the same primitive
// (`util::byte_bounded_lru::ByteBoundedLruCache`) here.
//
// Both bounds are kept, and whichever binds first evicts:
//   - COUNT (coverage): the pre-existing 1024-entry target, unchanged.
//   - BYTES (safety): a hard ceiling on retained bytes, independent of how
//     large the contract makes its deltas.
//
// Under pressure the cache EVICTS (LRU); it never refuses to serve. A miss is
// always safe: `compute_delta` and `peer_summary_has_pending_state` fall back
// to a `GetDeltaQuery` contract round-trip on the live state, and if even that
// fails `summary_indicates_stale_peer` treats the peer as STALE
// (`delta_indicates_change.unwrap_or(true)`), which heals with full state.
// So eviction can cost work — never freshness, and never a silently-missed
// divergence.
// ============================================================================

/// Fraction of "the memory the node may use" that sizes the delta cache's byte
/// budget. Half the share the executor's SUMMARY cache takes (`/64`) because,
/// unlike the executor's caches, there is exactly ONE `InterestManager` per
/// node rather than one per pool worker, and this cache is pure memoization
/// with a safe miss path.
const INTEREST_DELTA_CACHE_RAM_DIVISOR: usize = 128;

/// Floor for the delta-cache byte budget (4 MiB).
///
/// Sized so the byte bound never degrades the small-entry case on a small node:
/// at the [`crate::util::byte_bounded_lru::CACHE_ENTRY_OVERHEAD_BYTES`] (512 B)
/// per-entry floor, 4 MiB holds
/// ~8192 entries — 8x the [`DELTA_CACHE_SIZE`] count target. That matters
/// because the entries this cache most needs to keep are the EMPTY deltas that
/// record "this peer is converged"; losing those is what re-arms the #4857
/// summarize storm. Below this the count target would stop binding even for
/// empty deltas, so 4 MiB is the point at which the byte bound is still purely
/// a backstop.
const INTEREST_DELTA_CACHE_MIN_BYTES: usize = 4 * 1024 * 1024;

/// Ceiling for the delta-cache byte budget (16 MiB).
///
/// Sized against what the cache is FOR rather than picked round:
/// `DELTA_CACHE_SIZE` (1024) × 16 KiB. 16 KiB is the per-entry size at which
/// the COUNT target and the BYTE budget bind at the same moment, so for deltas
/// up to that size behaviour is exactly what it was before this bound existed
/// — full 1024-entry coverage — and bytes bind only above it. 16 KiB is a
/// generous allowance for a DELTA specifically: the measured mean FULL-STATE
/// broadcast payload on this fleet is ~60-95 KiB (see
/// [`MISSING_SUMMARY_SIZE_BUCKETS`]), and a delta is the diff against that
/// state, not the state.
///
/// This is deliberately NOT sized to the worst case a contract can produce
/// (50 MiB × 1024): that number is the vector being closed, not a working-set
/// requirement.
const INTEREST_DELTA_CACHE_MAX_BYTES: usize = 16 * 1024 * 1024;

/// Fallback total-RAM estimate (1 GiB) when the OS query fails, mirroring
/// the executor's `SUMMARY_CACHE_FALLBACK_TOTAL_RAM_BYTES`.
pub(crate) const INTEREST_DELTA_CACHE_FALLBACK_TOTAL_RAM_BYTES: usize = 1024 * 1024 * 1024;

/// Byte budget for the interest manager's delta cache, scaled to the memory the
/// node may use (host RAM, or a smaller cgroup limit when containerized).
///
/// Node-wide, not per-executor: there is one `InterestManager` per node, so
/// unlike the executor's caches this figure is NOT multiplied by the pool size.
#[cfg(test)]
pub(crate) fn interest_delta_cache_budget_bytes() -> usize {
    interest_delta_budget_for(
        crate::wasm_runtime::read_total_ram_bytes()
            .unwrap_or(INTEREST_DELTA_CACHE_FALLBACK_TOTAL_RAM_BYTES),
    )
}

/// Pure sizing math for the interest manager's delta cache, split out so
/// the aggregate-commitment tests can ask what a hypothetical host would get
/// instead of depending on the test machine's own RAM.
///
/// Resolved budgets: 512 MiB host → 4 MiB (floor); 1 GiB → 8 MiB; 2 GiB (the
/// `MemoryMax=2G` of older service units and of small hosts) → 16 MiB;
/// anything larger → 16 MiB (ceiling).
pub(crate) fn interest_delta_budget_for(total_ram: usize) -> usize {
    (total_ram / INTEREST_DELTA_CACHE_RAM_DIVISOR).clamp(
        INTEREST_DELTA_CACHE_MIN_BYTES,
        INTEREST_DELTA_CACHE_MAX_BYTES,
    )
}

/// Minimum interval between queue-full `ResyncRequest`s to the same peer for
/// the same contract (issue #4857).
///
/// A `ContractQueueFull` broadcast drop is silent: the receiver never applied
/// the delta, but the SENDER cached its own summary as ours on send-Ok
/// (`broadcast_queue.rs::record_delivery_to_interest`), so it believes we are
/// current and will never re-send the dropped change. Left unhealed, a
/// rarely-changing field diverges permanently until the ~5-min InterestSync
/// heartbeat happens to correct it. Emitting a `ResyncRequest` makes the sender
/// clear its cached summary of us and re-send full state — but issue #4251
/// showed that one request per dropped delta amplifies into a full-state storm
/// onto the same saturated queue. This interval bounds that amplification to at
/// most one request per (contract, peer) window while still healing far faster
/// than the heartbeat backstop.
///
/// `pub(crate)` so the UPDATE queue-full retry (#4857 P2) can size its own
/// tokio-clock liveness backstop to exactly one reservation window — see
/// `operations::update::op_ctx_task::resend_dropped_broadcast_resync_request`.
pub(crate) const RESYNC_REQUEST_MIN_INTERVAL: Duration = Duration::from_secs(30);

/// Minimum interval between replies to `InterestMessage::InterestsRequest` from
/// the same peer (#5157). Bounds amplification if a peer repeatedly asks for
/// our full interest hash list.
pub(crate) const INTERESTS_REQUEST_MIN_INTERVAL: Duration = Duration::from_secs(30);

/// Minimum interval between handling `InterestMessage::InterestsDigest` from
/// the same peer (#5157). Bounds CPU/summary-probe amplification from flooded
/// 16-byte digest packets while sitting well below `INTEREST_HEARTBEAT_INTERVAL`.
pub(crate) const INTERESTS_DIGEST_MIN_INTERVAL: Duration = Duration::from_secs(30);

/// Bound on the number of peers whose full interest hash set is cached for
/// digest-first heartbeat checks (#5157). Exceeds `DEFAULT_GATEWAY_MAX_CONNECTIONS`
/// (200); LRU eviction fails safe by triggering one `InterestsRequest` round-trip.
const PEER_INTEREST_HASH_CACHE_SIZE: usize = 256;

/// Bound on distinct interest hashes cached per peer (16,384 hashes = 64 KiB
/// exact payload in a sorted `Box<[u32]>`). Above this cap the peer's cache
/// entry is dropped and future digests fall back safely to `InterestsRequest`.
pub(crate) const MAX_CACHED_INTEREST_HASHES_PER_PEER: usize = 16_384;

/// Most interest hashes one `Interests` or `ChangeInterests` list may carry
/// (131,072 hashes, 512 KiB). A message with a longer list is dropped unread.
///
/// Eight times [`MAX_CACHED_INTEREST_HASHES_PER_PEER`], because a list over
/// that cap is legitimate: its sender only loses the digest shortcut. The
/// hosting cache keeps at most half that cap's worth of contracts nobody
/// subscribes to, so a real node's list stays far below this.
pub(crate) const MAX_INTEREST_HASHES_PER_MESSAGE: usize = 8 * MAX_CACHED_INTEREST_HASHES_PER_PEER;

/// How many full `Interests` messages one address may have handled in quick
/// succession, and how often it earns another. A peer sends one when it
/// connects, one per heartbeat (every 5 minutes) if it predates digests, and
/// one per `InterestsRequest`, which we send at most every
/// [`INTERESTS_DIGEST_MIN_INTERVAL`]. The burst covers quick reconnects.
pub(crate) const INTERESTS_BURST: u32 = 4;
pub(crate) const INTERESTS_REFILL_INTERVAL: Duration = Duration::from_secs(30);

/// How many summaries one peer may be sent in quick succession in reply to its
/// `ChangeInterests` messages, and how often it earns another. A real peer
/// names a contract when it first becomes interested in it, usually one per
/// message; the burst covers one that takes up many contracts at once, such as
/// after a restart.
///
/// A summary over the limit is left out of the reply, but the peer's interest
/// is always recorded. The periodic interest exchange works through every shared
/// contract, so the peer gets the summary there instead: one bounded window per
/// heartbeat, so for a peer sharing thousands of contracts that can take hours.
/// Until then it sends us whole states for those contracts.
pub(crate) const CHANGE_SUMMARIES_BURST: u32 = 256;
pub(crate) const CHANGE_SUMMARIES_REFILL_INTERVAL: Duration = Duration::from_secs(1);

/// How many records a search for room may check before it judges no more
/// summaries. Judging one checks every record of its contract, and counts as at
/// least [`MIN_ROOM_CHECKS`]. Copies of the same bytes are judged and chosen
/// together, so meeting another copy is not counted: there are no more of those
/// than records already checked.
const MAX_ROOM_CHECKS: usize = 16 * 1024;
const MIN_ROOM_CHECKS: usize = 16;

/// How many times in quick succession one peer's summaries may have a full node
/// search for room, and how often it earns another. A search that fails changes
/// nothing, so it is not repeated for every summary a peer reports. The burst
/// covers the entries of one ordinary message.
pub(crate) const ROOM_SEARCHES_BURST: u32 = 64;
pub(crate) const ROOM_SEARCHES_REFILL_INTERVAL: Duration = Duration::from_secs(1);

/// Take one token from a bucket that holds at most `burst` and earns one every
/// `refill`. `bucket` is `(tokens left, last refill)`, or `None` for a full one.
/// Returns whether there was a token, and the bucket afterwards.
fn take_token(
    bucket: Option<(u32, Instant)>,
    now: Instant,
    burst: u32,
    refill: Duration,
) -> (bool, (u32, Instant)) {
    let (tokens, last) = bucket.unwrap_or((burst, now));
    let elapsed = now.saturating_duration_since(last);
    let earned = u32::try_from(elapsed.as_millis() / refill.as_millis()).unwrap_or(u32::MAX);
    let tokens = tokens.saturating_add(earned);
    let (tokens, last) = if tokens >= burst {
        (burst, now)
    } else {
        // `earned` < `burst` here. Time towards the next token is kept.
        (tokens, last + refill * earned)
    };
    (tokens > 0, (tokens.saturating_sub(1), last))
}

/// Hard byte cap for `InterestManager::peer_interest_hashes` (2 MiB, matching
/// the `<= 2 MiB` ceiling of `VERDICT_CACHE_MAX_BYTES`; holds ~524k `u32`
/// hashes across connected peers, e.g. ~80 peers at 6,500 contracts each).
/// Excluded from `declared_cache_ceiling` in `NOT_SUMMED` because it is a
/// fixed <=2 MiB cap at any host size and LRU eviction fails safe to
/// `InterestsRequest`.
const PEER_INTEREST_HASH_CACHE_MAX_BYTES: usize = 2 * 1024 * 1024;

/// Deterministic 64-bit hash of a 32-bit FNV-1a contract interest hash for
/// order-independent XOR set digests (#5157).
pub(crate) fn interest_hash_digest64(hash: u32) -> u64 {
    let h = blake3::hash(&hash.to_le_bytes());
    // infallible: blake3::Hash::as_bytes() is always 32 bytes.
    u64::from_le_bytes(h.as_bytes()[..8].try_into().expect("blake3 is 32 bytes"))
}

/// Compute `(xor_digest, unique_count)` over a slice of interest hashes
/// (#5157). Deduplicates if the slice is sorted or unsorted so sender and
/// receiver always agree on the set digest.
pub(crate) fn interest_hashes_digest(hashes: &[u32]) -> (u64, u32) {
    let mut seen = HashSet::with_capacity(hashes.len());
    let mut digest = 0u64;
    for &h in hashes {
        if seen.insert(h) {
            digest ^= interest_hash_digest64(h);
        }
    }
    (digest, u32::try_from(seen.len()).unwrap_or(u32::MAX))
}

/// Cached interest hash set for one connected peer, stored as a compact sorted,
/// deduplicated slice paired with its XOR digest (#5157). Wrapped in `Arc` in
/// the cache so `matching_peer_interest_hashes` clones in O(1) under the lock
/// and membership checks use binary search with zero extra `HashSet` allocation.
pub(crate) struct PeerInterestHashView {
    hashes: Box<[u32]>,
    digest: u64,
}

impl PeerInterestHashView {
    fn from_sorted_unique(hashes: Vec<u32>) -> Self {
        let mut digest = 0u64;
        for &h in &hashes {
            digest ^= interest_hash_digest64(h);
        }
        Self {
            hashes: hashes.into_boxed_slice(),
            digest,
        }
    }

    pub(crate) fn hashes(&self) -> &[u32] {
        &self.hashes
    }

    pub(crate) fn contains(&self, hash: u32) -> bool {
        self.hashes.binary_search(&hash).is_ok()
    }
}

fn peer_interest_hash_view_bytes(view: &Arc<PeerInterestHashView>) -> usize {
    view.hashes.len().saturating_mul(std::mem::size_of::<u32>())
}

/// Bound on the number of (contract, peer) entries in the queue-full
/// `ResyncRequest` throttle. The key is influenced by remote peers (any peer
/// can broadcast any contract to us), so it MUST be bounded — see the
/// per-key-collection rule in `.claude/rules/code-style.md`. LRU eviction fails
/// open: forgetting an entry merely permits one extra healing `ResyncRequest`,
/// which is safe.
const RESYNC_THROTTLE_CACHE_SIZE: usize = 4096;

/// Bounded capacity for proactive summary-notification throttle timestamps.
const SUMMARY_NOTIFY_THROTTLE_CACHE_SIZE: usize = 4096;

/// Minimum interval between proactive summary notifications for the same contract.
const SUMMARY_NOTIFY_MIN_INTERVAL: Duration = Duration::from_millis(100);

/// Least time between two requests to one peer for its summary of a contract
/// after its broadcast's digest did not match ours.
pub(crate) const DIGEST_SUMMARY_REQUEST_PEER_INTERVAL: Duration = Duration::from_secs(60);

/// Least time between two such requests for one contract, to any peer. Each
/// reply carries a whole summary, so this bounds what mismatches can cost: a
/// 43 KB summary every 10 s is about 4 KB/s.
pub(crate) const DIGEST_SUMMARY_REQUEST_CONTRACT_INTERVAL: Duration = Duration::from_secs(10);

/// Bound on the number of peers tracked by the periodic summary rotation
/// cursor (#5155; every peer since #5238, not just the full-bytes minority).
/// Keyed by remote peer, so it MUST be bounded — see the per-key-collection
/// rule in `.claude/rules/code-style.md`.
///
/// Eviction costs a peer its place in the cycle, not coverage: a forgotten
/// cursor restarts that peer's rotation at a random offset, so the contracts
/// re-sent are ones it may have seen recently rather than ones it is owed.
///
/// The random restart is load-bearing here, not decoration. Under a fixed
/// restart, a single eviction would be harmless, but SUSTAINED eviction — more
/// concurrently-syncing peers than cache slots — would return every peer to the
/// head of its set every round and starve the tail permanently. The cap is well
/// above `max_connections`, so that is not the expected regime; the
/// randomisation is what makes it a slow cycle rather than a silent hole if it
/// ever is. See [`InterestManager::begin_summary_window`].
///
/// #5238 widened the tracked population from the full-bytes minority to every
/// connected peer. That does not change the conclusion — 4096 still clears
/// `max_connections` by an order of magnitude — but it does mean the headroom
/// is no longer as large as the original margin suggested, so re-check it
/// against `max_connections` rather than against this paragraph if either
/// moves.
///
/// #5338 re-keyed the cache from [`SocketAddr`] to [`PeerKey`], which makes
/// this bound the number of tracked PEERS rather than the number of tracked
/// ADDRESSES. A NATed peer that reconnects on a new source port used to
/// consume a fresh slot each time (and abandon its old one to age out), so the
/// occupancy was churn-driven; it is now one slot per peer for as long as that
/// peer keeps its key.
const SUMMARY_WINDOW_CURSOR_CACHE_SIZE: usize = 4096;

/// Bounds diagnostic correlation state influenced by remote (contract, peer)
/// pairs. Eviction only loses classification detail; it never changes routing.
///
/// Live production data (2026-08-01/02, v0.2.117 field telemetry, #5090/#5091)
/// showed the previous 4,096-entry cap saturated on busy nodes: the overflow
/// counter (`NetworkEfficiencyV1::corr_ovf[0]`) fired on ~31% of new-pair
/// registrations fleet-wide, and a single busy gateway (nova) hosts ~2,811
/// contracts across ~150 connections — a theoretical (contract, peer) space
/// (~421K) far above the old cap; real overlap is sparser than that upper
/// bound, but no density measurement pins it down precisely. Once an LRU of
/// this shape is saturated, eviction is continuous (every new never-seen pair
/// evicts the least-recent entry), so the overflow counter reflects steady-
/// state new-pair *arrival rate*, not a one-time capacity breach — it will
/// not reach exactly zero at any finite cap, only a lower rate. 65,536 (16x)
/// is a substantial headroom increase chosen to reduce that rate
/// significantly, not a precise working-set derivation; memory cost is a
/// worst-case ~14 MB fully populated (up from ~1 MB), paid on every node
/// including small ones since this is a single fleet-wide constant rather
/// than one scaled per-node from `max_connections` (a possible future
/// refinement, matching the code-style.md "derive thresholds from
/// configuration" convention, if a fleet-wide constant proves insufficient).
/// Re-measure `corr_ovf[0]` after deploying this to see how much the rate
/// actually drops before considering a further bump or an unbounded-but-swept
/// alternative.
const MISSING_SUMMARY_HISTORY_SIZE: usize = 65536;

/// Bounds in-flight missing-summary send correlation. At capacity sends still
/// proceed, and the visible overflow counter records the lost correlation.
///
/// Left UNCHANGED from its original value: the same production measurement
/// that justified bumping [`MISSING_SUMMARY_HISTORY_SIZE`] showed
/// `corr_ovf[1]` (active-tracking overflow) at exactly 0 even under the old
/// cap — no evidence this bound is a bottleneck, so it is not bumped
/// speculatively.
const MISSING_SUMMARY_ACTIVE_SIZE: usize = 256;

/// Telemetry field order for the first missing-summary send age histogram:
/// <1s, 1-9s, 10-59s, 60-299s, and >=300s.
pub(crate) const FIRST_MISSING_SUMMARY_SEND_AGE_LABELS: [&str; 5] =
    ["lt_1s", "1_9s", "10_59s", "60_299s", "gte_300s"];

/// Node-wide cap on concurrently-outstanding queue-full-resync retry tasks
/// (#4862 P1). The per-(contract, peer) throttle above is a bounded LRU; under
/// saturation plus key churn (a peer cycling through more than
/// [`RESYNC_THROTTLE_CACHE_SIZE`] contracts) the LRU can EVICT still-active
/// reservations, so a revisited key re-grants and spawns ANOTHER retry task —
/// unbounded overlapping tasks that also defeat the per-window send cap. This
/// node-wide cap bounds the aggregate retry-task count (and thus timer wakeups
/// and the full-state `ResyncResponse` fan-out those retries induce) regardless
/// of LRU churn. At cap the immediate `ResyncRequest` still sends; only the
/// best-effort retry is skipped. See
/// [`InterestManager::try_reserve_resync_retry_slot`].
pub(crate) const MAX_OUTSTANDING_QUEUE_FULL_RESYNC_RETRIES: usize = 256;

/// RAII reservation for one outstanding queue-full-resync retry task (#4862 P1).
///
/// Held by the spawned retry task; its `Drop` decrements the node's
/// outstanding-retry counter, so the slot is freed when the task completes,
/// is dropped, or panics. Obtain via
/// [`InterestManager::try_reserve_resync_retry_slot`].
pub(crate) struct ResyncRetrySlot(Arc<AtomicUsize>);

impl Drop for ResyncRetrySlot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Timeout for contract handler queries in the broadcast path (summary and
/// delta computation). Much shorter than the default 300s to prevent spawned
/// broadcast tasks from accumulating when the contract handler is slow.
pub(crate) const BROADCAST_CH_TIMEOUT: Duration = Duration::from_secs(10);

/// Identifies a peer for interest tracking purposes.
///
/// Uses the peer's public key rather than socket address, since addresses
/// can change (NAT, reconnection) but the key is stable.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PeerKey(pub TransportPublicKey);

impl From<TransportPublicKey> for PeerKey {
    fn from(key: TransportPublicKey) -> Self {
        Self(key)
    }
}

/// Why a tracked peer's cached summary is absent.
///
/// A tracked peer with no cached summary forces a FULL STATE broadcast
/// (`PayloadArm::FullNoTheirSummaryTracked`). On the aged 0.2.109 fleet that
/// arm was 26.9% of broadcast bytes at a 357 KB mean — the single largest
/// remaining bandwidth arm and the main cause of the 4-20s propagation
/// latency in #4961 — but the rollup could not say WHICH of the paths below
/// produced it, and the three have completely different fixes. This tag is
/// what makes that distinguishable; see #4961.
///
/// The tag is only meaningful while `summary` is `None`; read it through
/// [`PeerInterest::summary_missing_reason`], which enforces that.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SummaryMissingReason {
    /// The entry was created without a summary and has never had one written.
    ///
    /// The interest-registration chain (`register_local_hosting` → `Interests`
    /// → `register_peer_interest`) creates entries with `summary: None`; they
    /// stay that way until a delivery or a `Summaries` report seeds one. A
    /// large share here means the seeding chain isn't firing (or an
    /// `Interests` full-replace is wiping seeded entries every ~5 min).
    NeverPopulated,

    /// The peer itself reported `None` in an InterestSync `Summaries` message,
    /// so we dropped what we had cached.
    ///
    /// Suspect path: we may be discarding a summary we seeded from an actual
    /// delivery because the peer's own report raced ahead of its state write.
    ClearedByNoneReport,

    /// We received a `ResyncRequest` from the peer, which invalidates our
    /// cached view of what they hold.
    ClearedByResync,

    /// A delta we sent failed to apply on the peer, so our cached summary for
    /// them was provably wrong.
    ClearedByDeltaApplyFailure,

    /// We stopped holding the peer's summary for this contract to keep within a
    /// size bound: it would have taken the contract over
    /// [`summary_cap_for_len`], the peer held more summary bytes than its share
    /// (#5647, #5781), or the node-wide budget was full and the summary was
    /// cleared to make room for a peer that holds less. Appended last so
    /// existing telemetry positions do not move.
    ClearedOverSizeBound,
}

impl SummaryMissingReason {
    pub const COUNT: usize = 5;

    /// Every reason, in telemetry field order.
    pub const ALL: [SummaryMissingReason; Self::COUNT] = [
        SummaryMissingReason::NeverPopulated,
        SummaryMissingReason::ClearedByNoneReport,
        SummaryMissingReason::ClearedByResync,
        SummaryMissingReason::ClearedByDeltaApplyFailure,
        SummaryMissingReason::ClearedOverSizeBound,
    ];

    /// Dense index into a per-reason counter array.
    pub fn index(self) -> usize {
        match self {
            SummaryMissingReason::NeverPopulated => 0,
            SummaryMissingReason::ClearedByNoneReport => 1,
            SummaryMissingReason::ClearedByResync => 2,
            SummaryMissingReason::ClearedByDeltaApplyFailure => 3,
            SummaryMissingReason::ClearedOverSizeBound => 4,
        }
    }

    /// Stable label for telemetry field names.
    pub fn as_str(self) -> &'static str {
        match self {
            SummaryMissingReason::NeverPopulated => "never_populated",
            SummaryMissingReason::ClearedByNoneReport => "none_report",
            SummaryMissingReason::ClearedByResync => "resync",
            SummaryMissingReason::ClearedByDeltaApplyFailure => "delta_apply_failed",
            SummaryMissingReason::ClearedOverSizeBound => "over_size_bound",
        }
    }
}

/// Stable, fixed-cardinality origin of an interest registration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum InterestRegistrationSource {
    Interests,
    ChangeInterests,
    SubscribeOriginator,
    SubscribeDownstream,
    SubscribeRelay,
    Get,
    Unknown,
}

impl InterestRegistrationSource {
    pub(crate) const COUNT: usize = 7;
    pub(crate) const ALL: [Self; Self::COUNT] = [
        Self::Interests,
        Self::ChangeInterests,
        Self::SubscribeOriginator,
        Self::SubscribeDownstream,
        Self::SubscribeRelay,
        Self::Get,
        Self::Unknown,
    ];

    pub(crate) const fn index(self) -> usize {
        self as usize
    }

    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Interests => "interests",
            Self::ChangeInterests => "change_interests",
            Self::SubscribeOriginator => "subscribe_originator",
            Self::SubscribeDownstream => "subscribe_downstream",
            Self::SubscribeRelay => "subscribe_relay",
            Self::Get => "get",
            Self::Unknown => "unknown",
        }
    }
}

/// Stable reason an interest stopped being tracked.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum InterestRemovalCause {
    InterestsReplace,
    ChangeInterests,
    Unsubscribe,
    DisconnectGrace,
    TtlExpiry,
    Eviction,
    Unknown,
}

impl InterestRemovalCause {
    pub(crate) const COUNT: usize = 7;
    pub(crate) const ALL: [Self; Self::COUNT] = [
        Self::InterestsReplace,
        Self::ChangeInterests,
        Self::Unsubscribe,
        Self::DisconnectGrace,
        Self::TtlExpiry,
        Self::Eviction,
        Self::Unknown,
    ];

    pub(crate) const fn index(self) -> usize {
        self as usize
    }

    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::InterestsReplace => "interests_replace",
            Self::ChangeInterests => "change_interests",
            Self::Unsubscribe => "unsubscribe",
            Self::DisconnectGrace => "disconnect_grace",
            Self::TtlExpiry => "ttl_expiry",
            Self::Eviction => "eviction",
            Self::Unknown => "unknown",
        }
    }
}

/// Stable source of a peer-summary write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SummaryPopulationSource {
    Delivery,
    InterestSummary,
    DigestAgreement,
    InboundBroadcast,
    ResyncResponse,
    Unknown,
}

impl SummaryPopulationSource {
    pub(crate) const COUNT: usize = 6;
    pub(crate) const ALL: [Self; Self::COUNT] = [
        Self::Delivery,
        Self::InterestSummary,
        Self::DigestAgreement,
        Self::InboundBroadcast,
        Self::ResyncResponse,
        Self::Unknown,
    ];

    pub(crate) const fn index(self) -> usize {
        self as usize
    }

    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Delivery => "delivery",
            Self::InterestSummary => "interest_summary",
            Self::DigestAgreement => "digest_agreement",
            Self::InboundBroadcast => "inbound_broadcast",
            Self::ResyncResponse => "resync_response",
            Self::Unknown => "unknown",
        }
    }
}

/// Result of a summary population attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SummaryPopulationOutcome {
    FilledMissing,
    RefreshedKnown,
    CreatedUntracked,
    RejectedAtCap,
    /// The summary was larger than [`crate::wasm_runtime::MAX_STATE_SIZE`]. A
    /// summary describes a state and no legal state is larger, so it is not
    /// stored, and an existing record keeps its previous summary (#5647).
    /// Appended last so existing telemetry positions do not move.
    RejectedOversized,
}

impl SummaryPopulationOutcome {
    pub(crate) const COUNT: usize = 5;
    pub(crate) const ALL: [Self; Self::COUNT] = [
        Self::FilledMissing,
        Self::RefreshedKnown,
        Self::CreatedUntracked,
        Self::RejectedAtCap,
        Self::RejectedOversized,
    ];

    pub(crate) const fn index(self) -> usize {
        self as usize
    }

    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::FilledMissing => "filled_missing",
            Self::RefreshedKnown => "refreshed_known",
            Self::CreatedUntracked => "created_untracked",
            Self::RejectedAtCap => "rejected_at_cap",
            Self::RejectedOversized => "rejected_oversized",
        }
    }
}

/// Why a delivered broadcast had no usable peer summary.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MissingSummaryClass {
    TrackedFirstNew,
    TrackedFirstRecreated,
    TrackedFirstOverwriteKnown,
    TrackedFirstOverwriteMissing,
    TrackedRepeatInflight,
    TrackedRepeatSequential,
    UntrackedFirstObserved,
    UntrackedFirstRecreated,
    UntrackedRepeatInflight,
    UntrackedRepeatSequential,
}

impl MissingSummaryClass {
    pub(crate) const COUNT: usize = 10;
    pub(crate) const ALL: [Self; Self::COUNT] = [
        Self::TrackedFirstNew,
        Self::TrackedFirstRecreated,
        Self::TrackedFirstOverwriteKnown,
        Self::TrackedFirstOverwriteMissing,
        Self::TrackedRepeatInflight,
        Self::TrackedRepeatSequential,
        Self::UntrackedFirstObserved,
        Self::UntrackedFirstRecreated,
        Self::UntrackedRepeatInflight,
        Self::UntrackedRepeatSequential,
    ];

    pub(crate) const fn index(self) -> usize {
        self as usize
    }

    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::TrackedFirstNew => "tracked_first_new",
            Self::TrackedFirstRecreated => "tracked_first_recreated",
            Self::TrackedFirstOverwriteKnown => "tracked_first_overwrite_known",
            Self::TrackedFirstOverwriteMissing => "tracked_first_overwrite_missing",
            Self::TrackedRepeatInflight => "tracked_repeat_inflight",
            Self::TrackedRepeatSequential => "tracked_repeat_sequential",
            Self::UntrackedFirstObserved => "untracked_first_observed",
            Self::UntrackedFirstRecreated => "untracked_first_recreated",
            Self::UntrackedRepeatInflight => "untracked_repeat_inflight",
            Self::UntrackedRepeatSequential => "untracked_repeat_sequential",
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum NeverPopulatedOrigin {
    New { recreated: bool },
    OverwriteKnown,
    OverwriteMissing,
}

/// Size buckets for `delivered_size_hist`.
///
/// Log-4 scale with the tails merged: <4 KiB, <16 KiB, <64 KiB, <256 KiB,
/// <1 MiB, >=1 MiB. The measured mean full-state payload sits around 60-95
/// KiB, so resolution is kept on both sides of ~64 KiB while the extremes,
/// which a full-state broadcast rarely occupies, share a bucket. Six rather
/// than eight because eight put the busy-fleet `network_efficiency_v1` block
/// 31 bytes over its explicit 5120-byte budget, and the two merged tails cost
/// far less information than raising that budget would cost in trust.
pub(crate) const MISSING_SUMMARY_SIZE_BUCKETS: usize = 6;

/// Buckets for `untracked_prior_removal_age`.
pub(crate) const UNTRACKED_PRIOR_REMOVAL_BUCKETS: usize = 6;

// Both bucket functions below HARDCODE their match arms while these constants
// size the arrays those arms index. Nothing in the type system couples them, so
// trimming a constant to save telemetry bytes — exactly the edit this module's
// own budget pressure invites — would compile clean and then panic with
// index-out-of-bounds inside the broadcast task on the first oversized payload.
// `SIZE_HIST_ROWS` is immune because it derives from `.len()`; these only LOOK
// as safe.
const _: () = assert!(MISSING_SUMMARY_SIZE_BUCKETS == 6);
const _: () = assert!(UNTRACKED_PRIOR_REMOVAL_BUCKETS == 6);

/// Classes carrying a size histogram, in row order.
///
/// Deliberately NOT all ten classes. A 10x8 matrix pushed the busy-fleet
/// `network_efficiency_v1` block to 5499 bytes against its explicit 5120-byte
/// budget, and most of that spend was on classes that do not fire: both
/// `*_overwrite_*` classes are a measured ZERO fleet-wide, and all four
/// `*_repeat_*` classes round to zero. These four carry ~99% of observed
/// missing-summary bytes.
///
/// The trade-off, stated so it is not rediscovered: a repeat/overwrite class
/// that later becomes significant would have no SIZE distribution here. Its
/// COUNT and BYTES remain fully visible in `ms_s`/`ms_b`, which keep all ten
/// classes, so the growth itself could not hide — only its shape.
pub(crate) const SIZE_HIST_CLASSES: [MissingSummaryClass; 4] = [
    MissingSummaryClass::TrackedFirstNew,
    MissingSummaryClass::TrackedFirstRecreated,
    MissingSummaryClass::UntrackedFirstObserved,
    MissingSummaryClass::UntrackedFirstRecreated,
];

/// Rows in `delivered_size_hist`.
pub(crate) const SIZE_HIST_ROWS: usize = SIZE_HIST_CLASSES.len();

#[derive(Clone, Copy, Debug, Default)]
struct MissingPairHistory {
    send_starts: u32,
    last_observed: Option<Instant>,
    recent_removal: Option<(InterestRemovalCause, Instant)>,
}

/// Fixed-cardinality lifecycle counters copied into telemetry snapshots.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct InterestLifecycleSnapshot {
    pub(crate) delivered_sends: [u64; MissingSummaryClass::COUNT],
    pub(crate) delivered_bytes: [u64; MissingSummaryClass::COUNT],
    pub(crate) first_send_age: [u64; 5],
    pub(crate) delivered_size_hist: [[u64; MISSING_SUMMARY_SIZE_BUCKETS]; SIZE_HIST_ROWS],
    pub(crate) untracked_prior_removal_age: [u64; UNTRACKED_PRIOR_REMOVAL_BUCKETS],
    pub(crate) registration_overwrite_known: [u64; InterestRegistrationSource::COUNT],
    pub(crate) registration_overwrite_missing: [u64; InterestRegistrationSource::COUNT],
    pub(crate) registration_new_known: [u64; InterestRegistrationSource::COUNT],
    pub(crate) registration_new_missing: [u64; InterestRegistrationSource::COUNT],
    pub(crate) removals: [u64; InterestRemovalCause::COUNT],
    pub(crate) recreated_after_removal: [u64; InterestRemovalCause::COUNT],
    pub(crate) population: [[u64; SummaryPopulationOutcome::COUNT]; SummaryPopulationSource::COUNT],
    pub(crate) registration_cap_rejected: [u64; InterestRegistrationSource::COUNT],
    /// Current entries: known, then missing by `SummaryMissingReason::ALL`.
    pub(crate) current_summary_state: [u64; SummaryMissingReason::COUNT + 1],
    pub(crate) history_overflow: u64,
    pub(crate) active_overflow: u64,
}

struct InterestLifecycleMetrics {
    delivered_sends: [AtomicU64; MissingSummaryClass::COUNT],
    delivered_bytes: [AtomicU64; MissingSummaryClass::COUNT],
    first_send_age: [AtomicU64; 5],
    /// Per-class size histogram of delivered missing-summary payloads.
    delivered_size_hist: [[AtomicU64; MISSING_SUMMARY_SIZE_BUCKETS]; SIZE_HIST_ROWS],
    /// Untracked sends bucketed by how long ago the pair's entry was removed.
    untracked_prior_removal_age: [AtomicU64; UNTRACKED_PRIOR_REMOVAL_BUCKETS],
    registration_overwrite_known: [AtomicU64; InterestRegistrationSource::COUNT],
    registration_overwrite_missing: [AtomicU64; InterestRegistrationSource::COUNT],
    registration_new_known: [AtomicU64; InterestRegistrationSource::COUNT],
    registration_new_missing: [AtomicU64; InterestRegistrationSource::COUNT],
    removals: [AtomicU64; InterestRemovalCause::COUNT],
    recreated_after_removal: [AtomicU64; InterestRemovalCause::COUNT],
    population: [[AtomicU64; SummaryPopulationOutcome::COUNT]; SummaryPopulationSource::COUNT],
    registration_cap_rejected: [AtomicU64; InterestRegistrationSource::COUNT],
    history_overflow: AtomicU64,
    active_overflow: AtomicU64,
}

pub(crate) struct MissingSummaryAttempt {
    key: (ContractKey, PeerKey),
    class: MissingSummaryClass,
    first_age_bucket: Option<usize>,
    /// Set only on the UNTRACKED path: how long ago this pair's interest entry
    /// was removed, or bucket 5 when there is no record of one.
    untracked_prior_removal_bucket: Option<usize>,
    active_tracked: bool,
}

/// One atomic observation of the cached peer summary used by a broadcast.
pub(crate) enum PeerSummaryForBroadcast {
    Known(StateSummary<'static>),
    Missing {
        reason: Option<SummaryMissingReason>,
        attempt: Option<MissingSummaryAttempt>,
    },
}

impl InterestLifecycleMetrics {
    fn new() -> Self {
        Self {
            delivered_sends: std::array::from_fn(|_| AtomicU64::new(0)),
            delivered_bytes: std::array::from_fn(|_| AtomicU64::new(0)),
            first_send_age: std::array::from_fn(|_| AtomicU64::new(0)),
            delivered_size_hist: std::array::from_fn(|_| {
                std::array::from_fn(|_| AtomicU64::new(0))
            }),
            untracked_prior_removal_age: std::array::from_fn(|_| AtomicU64::new(0)),
            registration_overwrite_known: std::array::from_fn(|_| AtomicU64::new(0)),
            registration_overwrite_missing: std::array::from_fn(|_| AtomicU64::new(0)),
            registration_new_known: std::array::from_fn(|_| AtomicU64::new(0)),
            registration_new_missing: std::array::from_fn(|_| AtomicU64::new(0)),
            removals: std::array::from_fn(|_| AtomicU64::new(0)),
            recreated_after_removal: std::array::from_fn(|_| AtomicU64::new(0)),
            population: std::array::from_fn(|_| std::array::from_fn(|_| AtomicU64::new(0))),
            registration_cap_rejected: std::array::from_fn(|_| AtomicU64::new(0)),
            history_overflow: AtomicU64::new(0),
            active_overflow: AtomicU64::new(0),
        }
    }
}

/// Tracks local reasons for interest in a contract.
///
/// A peer can be interested for multiple reasons. We only deregister interest
/// when ALL reasons are removed.
#[derive(Clone, Debug, Default)]
pub struct LocalInterest {
    /// Whether we're hosting this contract (in our local cache).
    pub hosting: bool,

    /// Number of local subscribers: WebSocket clients and delegate
    /// subscriptions on this node (#5615, #4669).
    pub local_client_count: usize,

    /// Number of downstream peers subscribed through us.
    pub downstream_subscriber_count: usize,
}

impl LocalInterest {
    /// Check if we have any reason to be interested in this contract.
    pub fn is_interested(&self) -> bool {
        self.hosting || self.local_client_count > 0 || self.downstream_subscriber_count > 0
    }

    /// Increment the local client count and return whether this is the first client.
    pub fn add_client(&mut self) -> bool {
        let was_first = self.local_client_count == 0;
        self.local_client_count += 1;
        was_first && !self.hosting && self.downstream_subscriber_count == 0
    }

    /// Decrement the local client count and return whether interest was lost.
    pub fn remove_client(&mut self) -> bool {
        self.local_client_count = self.local_client_count.saturating_sub(1);
        !self.is_interested()
    }

    /// Increment the downstream subscriber count and return whether this is the first.
    pub fn add_downstream(&mut self) -> bool {
        let was_first =
            self.downstream_subscriber_count == 0 && self.local_client_count == 0 && !self.hosting;
        self.downstream_subscriber_count += 1;
        was_first
    }

    /// Decrement the downstream subscriber count and return whether interest was lost.
    pub fn remove_downstream(&mut self) -> bool {
        self.downstream_subscriber_count = self.downstream_subscriber_count.saturating_sub(1);
        !self.is_interested()
    }

    /// Set hosting status and return whether interest state changed.
    pub fn set_hosting(&mut self, hosting: bool) -> bool {
        let was_interested = self.is_interested();
        self.hosting = hosting;
        let is_interested = self.is_interested();
        was_interested != is_interested
    }
}

/// Key for delta cache using hashes to avoid allocation on every lookup.
///
/// Instead of storing full summary bytes, we hash them to u64. This makes
/// cache lookups O(1) without any heap allocation. Hash collisions are
/// extremely rare and only cause cache misses (not correctness issues).
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct DeltaCacheKey {
    contract: ContractKey,
    peer_summary_hash: u64,
    our_summary_hash: u64,
}

/// Payload size of a cached delta, for the delta cache's byte accounting.
///
/// Declared as a free `fn` (not a closure) because
/// [`ByteBoundedLruCache::new`] takes a `fn(&V) -> usize` and the signature
/// must match `V = StateDelta<'static>` exactly.
fn delta_payload_len(delta: &StateDelta<'static>) -> usize {
    delta.as_ref().len()
}

/// Hash bytes to u64 for cache key construction.
/// Uses DefaultHasher for good distribution.
fn hash_bytes(bytes: &[u8]) -> u64 {
    use std::hash::Hasher;
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    hasher.write(bytes);
    hasher.finish()
}

/// Compute a fast hash of a contract key for connection-time discovery.
///
/// Uses FNV-1a for speed. Collisions are acceptable - they just mean we'll
/// check contracts that aren't actually shared.
///
/// This is a standalone function to avoid requiring type parameters when called.
pub fn contract_hash(contract: &ContractKey) -> u32 {
    // FNV-1a parameters
    const FNV_OFFSET: u32 = 2166136261;
    const FNV_PRIME: u32 = 16777619;

    let id_bytes = contract.id().as_bytes();
    let mut hash = FNV_OFFSET;
    for byte in id_bytes {
        hash ^= *byte as u32;
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}

/// Length in bytes of a [`SummaryDigest`].
///
/// 16 bytes (128 bits). The digest replaces a full `StateSummary` on the wire
/// (~33 KB for a River room), so the cost of a wide digest is a rounding
/// error, while a narrow one would make accidental collisions — which read as
/// "the peer agrees with us" and therefore SUPPRESS a heal — thinkable. At 128
/// bits they are not.
pub const SUMMARY_DIGEST_LEN: usize = 16;

/// A digest of a contract's `StateSummary` **bytes**, used by the hash-first
/// `InterestSync` exchange (#4965) to say "my summary is X" without shipping
/// the summary itself.
pub type SummaryDigest = [u8; SUMMARY_DIGEST_LEN];

/// Digest of a contract's state-summary bytes: truncated BLAKE3.
///
/// # This is NOT [`contract_hash`]
///
/// The two hashes live next to each other on purpose, because conflating them
/// is the obvious mistake and they answer different questions:
///
/// | | [`contract_hash`] | [`summary_digest`] |
/// |---|---|---|
/// | input | contract INSTANCE ID | the contract's state SUMMARY bytes |
/// | answers | *which* contract | *what state* we hold of it |
/// | changes when | never, for a given contract | every state change |
/// | algorithm | FNV-1a, 32-bit | BLAKE3, truncated to 128-bit |
/// | collisions | fine (extra comparisons) | must not happen (suppresses a heal) |
///
/// `SummaryDigestEntry` carries BOTH: `hash` identifies the contract,
/// `summary_digest` describes our state of it.
///
/// # Why BLAKE3 and not a `Hasher`
///
/// The digest is a WIRE value compared across peers and across restarts, so it
/// must be identical for identical bytes on every node forever.
/// `DefaultHasher` is explicitly not stable across releases (and `RandomState`
/// is per-process random): a digest that varies per node would make every
/// comparison mismatch, which degrades to "always ship the bytes plus an extra
/// round trip" — worse than not doing this at all — and re-creates the #4857
/// storm shape where every heartbeat looks like divergence. BLAKE3 over the
/// raw bytes has no endianness or platform freedom: the input is a byte slice
/// and the output is a byte array, so no integer is ever serialized.
///
/// The truncation takes the FIRST [`SUMMARY_DIGEST_LEN`] bytes of the 32-byte
/// BLAKE3 output, which is the standard way to shorten it (BLAKE3's output is
/// uniformly distributed, so any fixed slice is a sound shorter digest).
pub fn summary_digest(summary_bytes: &[u8]) -> SummaryDigest {
    let full = blake3::hash(summary_bytes);
    let mut digest = [0u8; SUMMARY_DIGEST_LEN];
    digest.copy_from_slice(&full.as_bytes()[..SUMMARY_DIGEST_LEN]);
    digest
}

/// How much smaller full state must be before the post-compute gate
/// ([`InterestManager::gate_delta_size`]) abandons a computed delta for it.
///
/// Switching payload kinds is not free: a delta keeps the receiver's
/// peer-summary cache warm and keeps fan-out off the full-state path that
/// #4233 / #4956 are about. Below this margin the byte win is a rounding
/// error and not worth those costs — at 1 KiB, a small CRDT contract whose
/// delta marginally exceeds its state keeps sending deltas, while the
/// poisoned-summary population this gate targets (state-sized deltas at
/// 550-840 KB) still refuses by a wide margin.
/// How much smaller than the full state a delta must be to be worth sending.
///
/// `pub(crate)` so the conformance simulation can gate with the SAME margin the
/// production path uses. A simulation that mirrors the gate approximately decides a
/// different thing than the network does, and the consequence there is an accusation
/// against a contract that converges in production.
pub(crate) const MIN_FULL_STATE_SAVING_BYTES: usize = 1024;

/// Heuristic: would a delta *probably* be efficient compared to sending full
/// state, judging only by the peer's summary size?
///
/// Returns true if summary size is less than 50% of state size.
///
/// History (#4923): this used to be a PRE-compute gate inside
/// [`InterestManager::compute_delta`] — a refusal to even ask the contract for
/// a delta when the peer's summary was large. That inverted the trade-off:
/// the fallback to a refused delta is sending FULL STATE, which is never
/// smaller than the delta the gate declined to compute, and in production the
/// resulting full-state sends were 41% of ALL network wire bytes (87.4% for
/// the hottest contract). `compute_delta` now always computes and gates on
/// the ACTUAL delta size afterwards, so this summary-size proxy has no
/// production caller. It is deliberately kept (not deleted) as the documented
/// wire-efficiency heuristic with its unit tests — do not re-wire it as a
/// pre-compute refusal.
///
/// This is a standalone function to avoid requiring type parameters when called.
#[cfg_attr(not(test), allow(dead_code))]
pub fn is_delta_efficient(summary_size: usize, state_size: usize) -> bool {
    if state_size == 0 {
        return false;
    }
    summary_size * 2 < state_size
}

/// Why [`InterestManager::compute_delta`] could not hand back a delta.
///
/// Typed rather than a bare `String` so callers can tell the two cases apart:
/// they have different remedies, and the fan-out's payload-mix telemetry
/// ([`crate::node::network_bridge::broadcast_payload_mix`]) reports them as
/// separate arms. A fan-out leg falls back to sending FULL STATE, which is
/// never smaller than the delta that was declined (see #3335), except that it
/// sends nothing for a large state on [`Self::HandlerBusy`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeltaUnavailable {
    /// The delta WAS computed (or found cached) but is not smaller than our
    /// full state, so the caller's full-state fallback is the genuinely
    /// optimal payload (equal or smaller bytes, and no delta-apply on the
    /// receiver).
    ///
    /// History (#4923): this variant used to mean the [`is_delta_efficient`]
    /// summary-size proxy refused *before* any delta was computed ("no
    /// contract code ran"). That pre-compute refusal is gone — the gate now
    /// runs POST-compute on the actual delta size. The variant name and
    /// field shape are unchanged on purpose: the #4938 payload-mix telemetry
    /// keys off them.
    NotEfficient {
        summary_size: usize,
        state_size: usize,
    },
    /// A delta was attempted and the contract handler failed: a WASM error or
    /// an unexpected response.
    ComputeFailed(String),
    /// The contract handler did not get to the request: it refused it
    /// (`ExecutorError::is_handler_busy`), or did not answer within
    /// [`BROADCAST_CH_TIMEOUT`]. Says
    /// nothing about the contract, only that this node is overloaded.
    HandlerBusy(String),
}

/// Why [`InterestManager::try_get_contract_summary`] returned no summary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SummaryUnavailable {
    /// As [`DeltaUnavailable::HandlerBusy`].
    HandlerBusy,
    /// The contract handler answered, without a summary.
    Failed,
}

impl std::fmt::Display for DeltaUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            // Keep the historical prefix so existing log greps still match;
            // the sizes are additive.
            DeltaUnavailable::NotEfficient {
                summary_size,
                state_size,
            } => write!(
                f,
                "Delta not efficient for this contract (summary {summary_size} B, \
                 state {state_size} B)"
            ),
            DeltaUnavailable::ComputeFailed(msg) | DeltaUnavailable::HandlerBusy(msg) => {
                write!(f, "{msg}")
            }
        }
    }
}

/// Decide whether a peer that reported `their_summary` is stale relative to our
/// `our_summary` — i.e. whether the InterestSync heartbeat should heal it with
/// our state.
///
/// A raw byte comparison of the two summaries is WRONG on its own: a contract
/// whose `summarize_state` serializes a `HashMap`/`HashSet` (non-deterministic
/// iteration order, per-process `RandomState`) produces DIFFERENT summary bytes
/// for the SAME logical state on different peers. Byte-inequality then flags a
/// fully-converged peer stale and fires a full-state heal on every ~5-min
/// heartbeat — the 2.56M rate-limited `summarize_contract_state` storm observed
/// on the 0.2.102 gateway (freenet/freenet-core#4857 secondary finding). The
/// core cannot canonicalize the opaque summary bytes itself (it does not know
/// the contract's encoding), so it delegates the judgement to the contract via
/// its own `get_state_delta` — surfaced here as `delta_indicates_change`:
///
/// - `Some(true)`: our state holds data the peer's summary lacks (a non-empty
///   delta), so the peer is genuinely stale — heal it.
/// - `Some(false)`: the contract's delta is empty, so the peer is logically
///   converged despite differing summary bytes — NOT stale.
/// - `None`: no semantic verdict is available (the delta probe was unavailable
///   or timed out), so fall back to the raw byte comparison, i.e. the
///   conservative pre-fix behaviour, so a genuine divergence is never skipped.
///
/// Convergence safety: the returned "stale" set is a strict subset of the
/// pre-fix byte-compare set. The only peers this newly treats as NOT stale are
/// those whose summary bytes differ yet whose contract-computed delta is empty —
/// exactly the copies that already hold our state, for which the removed heal
/// would have transferred nothing. Any real divergence still yields a non-empty
/// delta (`Some(true)`) and heals, on this and every subsequent heartbeat.
pub(crate) fn summary_indicates_stale_peer(
    our_summary: &StateSummary<'static>,
    their_summary: &StateSummary<'static>,
    delta_indicates_change: Option<bool>,
) -> bool {
    // Byte-identical summaries are trivially converged. Equal bytes were never
    // stale under the pre-fix logic either, so short-circuit before consulting
    // any (potentially contract-buggy) delta verdict: identical bytes must
    // never heal.
    if our_summary.as_ref() == their_summary.as_ref() {
        return false;
    }
    // Bytes differ. Trust the contract's semantic verdict when present (robust
    // to non-deterministic summary serialization); otherwise preserve the
    // conservative pre-fix behaviour (differing bytes => stale) so a real
    // divergence is never silently missed.
    delta_indicates_change.unwrap_or(true)
}

/// What one [`InterestManager::reconcile_with_hosting`] pass changed (#5780).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct ReconcileOutcome {
    /// Contracts whose stale local-hosting flag this pass cleared. The caller
    /// retracts their co-host advertisement, as an eviction would have.
    pub hosting_flags_cleared: Vec<ContractKey>,
    /// The subset of `hosting_flags_cleared` whose local interest ended with
    /// the flag. The caller tells neighbours.
    pub interest_lost: Vec<ContractKey>,
    /// Contracts past the wait that are neither hosted nor in use and hold no
    /// lease of this node's own. The caller retracts any co-host advertisement
    /// still standing for them (a no-op if there is none). Reported every
    /// pass. A contract whose lease is live is skipped, records and all,
    /// until the lease lapses (it is renewed only for demand, so within one
    /// lease period). Advertised contracts are examined whether or not they
    /// have records, so the retraction does not depend on how the lease ended.
    pub advertisements_to_retract: Vec<ContractKey>,
    /// Contracts whose neighbour records were all dropped.
    pub contracts_dropped: usize,
    /// Neighbour records dropped across those contracts.
    pub records_dropped: usize,
}

/// Manages interest tracking and delta computation for all contracts.
///
/// This is the central data structure for the delta-based synchronization system.
/// It unifies what was previously split between the subscription tree and proximity cache.
///
/// Generic over `T: TimeSource` to support deterministic simulation testing.
///
/// **Dual-tracking with `HostingManager::downstream_subscribers`:** both must be
/// kept in sync during register/remove operations. This manager drives UPDATE
/// broadcast targeting and upstream peer lookup; `downstream_subscribers` drives
/// unsubscribe-upstream decisions. See the Unsubscribe handler in
/// `operations/subscribe.rs` for the sync point.
pub struct InterestManager<T: TimeSource> {
    /// Track interested peers and their summaries for each contract.
    /// Key: ContractKey, Value: the PeerKey -> PeerInterest records, with each
    /// distinct summary among them stored once (#5786, see [`ContractPeers`]).
    /// Every summary write goes through a `ContractPeers` method, under this
    /// map's shard guard, so the shared-summary table needs no lock of its own.
    interested_peers: DashMap<ContractKey, ContractPeers>,

    /// Reverse index: which contracts is each peer interested in?
    /// Enables O(1) cleanup when a peer disconnects instead of O(contracts) scan.
    peer_contracts: DashMap<PeerKey, crate::util::DecisionHashSet<ContractKey>>,

    /// Track our local interest reasons for each contract.
    local_interests: DashMap<ContractKey, LocalInterest>,

    /// Cache for memoizing delta computations.
    /// Avoids recomputing the same delta for multiple peers with identical summaries.
    ///
    /// Bounded by BOTH a count target ([`DELTA_CACHE_SIZE`]) and a hard byte
    /// budget ([`interest_delta_budget_for`]): the values are
    /// contract-produced `StateDelta`s, so the count alone bounds no amount of
    /// RAM (#4805). See the byte-backstop comment near [`DELTA_CACHE_SIZE`].
    delta_cache: Mutex<ByteBoundedLruCache<DeltaCacheKey, StateDelta<'static>>>,

    /// Fast hash index for connection-time discovery.
    /// Maps u32 hash of contract ID -> list of ContractKeys (handles collisions).
    contract_hash_index: DashMap<u32, Vec<ContractKey>>,

    /// Time source for testability (DST-compatible).
    time_source: T,

    // === Delta Sync Metrics ===
    /// Number of times we sent a delta instead of full state.
    delta_sends: AtomicU64,

    /// Number of times we sent full state (no peer summary available or delta failed).
    full_state_sends: AtomicU64,

    /// Total bytes saved by sending deltas instead of full state.
    /// Calculated as: sum of (state_size - delta_size) for each delta send.
    delta_bytes_saved: AtomicU64,

    /// Number of ResyncRequests received (indicates delta application failures at remote peer).
    /// This counter helps detect incorrect summary caching issues (see PR #2763).
    resync_requests_received: AtomicU64,

    /// Throttle timestamps for proactive summary notifications.
    /// After applying a broadcast update, we notify interested peers of our new summary
    /// so they can skip sending us data we already have. Bounded LRU so unhosted or
    /// churned contract keys cannot grow it without limit; expired entries (>=100ms)
    /// are also pruned during periodic interest sweeps.
    summary_notify_timestamps: Mutex<LruCache<ContractKey, Instant>>,

    /// Deferred interest removals for disconnected peers.
    ///
    /// Instead of immediately wiping a peer's interests on disconnect, we record a
    /// deadline (now + INTEREST_DISCONNECT_GRACE_PERIOD). The sweep task executes
    /// the removal after the deadline passes. If the peer reconnects before the
    /// deadline, the entry is removed from this map and interests are preserved.
    pending_removals: crate::util::DecisionDashMap<PeerKey, Instant>,

    /// Rate-limit gate for queue-full `ResyncRequest`s, keyed by
    /// (contract, target peer address). Bounded LRU so remote peers cannot grow
    /// it without bound. See [`InterestManager::begin_resync_request`] and
    /// issue #4857.
    resync_request_throttle: Mutex<LruCache<(ContractKey, SocketAddr), Instant>>,
    /// When this node last asked for a summary because a broadcast's digest
    /// did not match, per (contract, peer) and, under `None`, per contract.
    /// See [`Self::begin_digest_summary_request`].
    digest_summary_request_throttle: Mutex<LruCache<(ContractKey, Option<SocketAddr>), Instant>>,

    /// Records discarded by `record_summary_cursor`'s advance check: a stale,
    /// duplicate, or boundary-straddling window that would have mis-charged the
    /// cycle. Diagnostic only, and a non-zero value is expected under
    /// concurrency rather than a fault.
    summary_cursor_rejections: AtomicUsize,

    /// Rotation cursor for the bounded periodic summary reply (#5155, extended
    /// to the digest form by #5238), keyed by the peer's stable transport
    /// public key.
    ///
    /// KEYED BY [`PeerKey`], NOT BY [`SocketAddr`] (#5338). The address is not
    /// the peer's identity — a NATed peer that resumes on a new source port is
    /// the same peer with the same hosted set, and keying by address threw its
    /// cursor away on every reconnect. That is not a lost optimisation: with no
    /// cursor, [`Self::begin_summary_window`] re-draws a RANDOM offset, so
    /// coverage degrades from a contiguous `ceil(n / limit)` tiling to
    /// coupon-collector — about `(n / limit) * H_(n / limit)` rounds, ~90
    /// minutes rather than ~40 at n = 450 and the 5-minute heartbeat. The
    /// population it hit hardest was the frequently-reconnecting NATed peer
    /// #5238 was measured on, i.e. the convergence figure was least accurate
    /// exactly where it was validated.
    ///
    /// Holds the contract id of the LAST entry included in that peer's previous
    /// reply — a KEY, not an index. That distinction is what preserves
    /// the coverage BOUND when the shared set changes between rounds.
    ///
    /// A stored index names a position, and a removal below it shifts every
    /// later contract down by one, so the resume lands one past where it should
    /// and that contract goes unadvertised for the rest of the cycle. Wrapping
    /// means it is eventually revisited, so the failure is not permanent
    /// starvation — but "eventually" is not the property this change is sold
    /// on. The whole safety argument is a stated upper bound on how long a
    /// divergence can go unnoticed, and under ordinary contract churn an index
    /// cursor degrades that from `ceil(n / limit)` rounds to no bound at all.
    ///
    /// A key resumes after what was actually SENT, so consecutive rounds are
    /// contiguous in id space no matter what happened to the set in between:
    /// an id inserted above the cursor is in the very next window, an id
    /// inserted below it is picked up on the wrap, and a removed cursor id
    /// still orders correctly against the rest because the comparison is
    /// against the stored bytes rather than a lookup that could now fail.
    /// `rotation_does_not_lose_the_coverage_bound_when_contracts_are_removed`
    /// runs both designs over the same removal schedule and shows the index
    /// one missing contracts the key one covers.
    ///
    /// BOTH wire forms consult this. It served only the full-bytes fallback
    /// under #5155 — digest-capable peers received the complete set every round
    /// and never touched it — and #5238 ended that, because the cost the window
    /// really bounds is the per-entry summarize call, which the digest form
    /// pays in full.
    ///
    /// Carries a per-cycle entry COUNT alongside the id (#5181). Without it the
    /// resume index alone had to answer "is this a cycle boundary", and it
    /// cannot: see [`SummaryCursor`].
    summary_window_cursor: Mutex<LruCache<PeerKey, SummaryCursor>>,

    /// Count of concurrently-outstanding queue-full-resync retry tasks (#4862 P1).
    /// Bounds aggregate retry tasks node-wide, independent of the throttle LRU
    /// (which can evict active reservations under key churn). See
    /// [`InterestManager::try_reserve_resync_retry_slot`] and
    /// [`MAX_OUTSTANDING_QUEUE_FULL_RESYNC_RETRIES`]. `Arc` so a slot guard can
    /// outlive the borrow (it is moved into the spawned retry task and
    /// decrements the count on drop).
    resync_retry_slots: Arc<AtomicUsize>,

    /// Bounded diagnostic-only state used to distinguish first, recreated,
    /// in-flight duplicate, and sequential missing-summary sends.
    missing_summary_history: Mutex<LruCache<(ContractKey, PeerKey), MissingPairHistory>>,

    /// When [`Self::reconcile_with_hosting`] first saw each contract neither
    /// hosted nor in use (#5780). A contract is cleaned up only once it has
    /// stayed that way for [`RECONCILE_MIN_UNUSED_AGE`], measured on the time
    /// source, so a burst of sweep ticks cannot shorten the wait. An entry is
    /// removed when a pass sees the contract hosted or in use, when any local
    /// interest in it is added or removed (so a re-host and re-eviction
    /// between two passes restarts the wait), when its records are dropped,
    /// and when it is no longer tracked; so it never holds more keys than the
    /// tracked set.
    ///
    /// No guard on this map is held while calling out of it: every access is
    /// one statement, so the local-interest mutators can reset an entry
    /// without a lock-order cycle.
    reconcile_candidates: DashMap<ContractKey, Instant>,
    /// The last contract the previous reconcile pass examined, in contract-id
    /// order (#5780). The next pass resumes after it, so coverage does not
    /// depend on map iteration order or on how many keys came and went.
    reconcile_cursor: Mutex<Option<ContractKey>>,
    /// Contracts whose neighbour records reconciliation has dropped since
    /// startup (#5780).
    reconcile_contracts_dropped_total: AtomicU64,
    /// Per-key entries are updated through DashMap's shard-local `entry()`
    /// API, so same-key increment/decrement stays atomic. The total-size
    /// bound checked in `begin_active_attempt` is a soft diagnostic cap (not
    /// a security invariant): `.len()` is read before the per-key `entry()`
    /// lock is taken, so concurrent first-time inserts for distinct new keys
    /// can race past `MISSING_SUMMARY_ACTIVE_SIZE` (bounded by the number of
    /// concurrent racers, not fixed at one).
    missing_summary_active: DashMap<(ContractKey, PeerKey), u16>,
    interest_lifecycle_metrics: InterestLifecycleMetrics,
    /// Neighbour-summary bytes held across all contracts, excluding our own
    /// summaries' allocations: distinct bytes in total, and bytes per peer
    /// (#5781). Shared with every `ContractPeers`, which keeps its
    /// contribution exact.
    summary_ledger: Arc<peer_records::SummaryLedger>,
    /// Most distinct bytes `summary_ledger` may reach through a write
    /// (#5781): a quarter of the hosting resident budget, installed by
    /// `Ring`. `u64::MAX` until installed.
    neighbour_summary_budget: AtomicU64,
    /// Most bytes one peer may be charged in `summary_ledger` through a write:
    /// the hosting resident budget over [`PEER_SUMMARY_SHARE_DIVISOR`],
    /// installed by `Ring`. `u64::MAX` until installed.
    peer_summary_share: AtomicU64,
    /// Summaries dropped by [`Self::enforce_summary_bounds`] (#5781).
    summary_bound_trims: AtomicU64,
    /// Distinct bytes those drops freed.
    summary_bound_trimmed_bytes: AtomicU64,
    /// Refused summaries by [`SummaryRefusal`].
    summary_refusals: [AtomicU64; SummaryRefusal::COUNT],
    /// Summaries dropped by [`Self::clear_for_room`].
    summaries_cleared_for_room: AtomicU64,
    /// Token bucket per peer for searches by [`Self::make_room_for`]:
    /// `(tokens left, last refill)`.
    room_search_buckets: Mutex<LruCache<PeerKey, (u32, Instant)>>,
    /// Searches not made because the peer's bucket was empty.
    room_searches_skipped: AtomicU64,

    /// SHADOW MODE. Counts (contract, peer) edges whose repairs keep failing to
    /// converge — the observable signature of a contract whose merge is not
    /// commutative. Observes only: it never gates, throttles, or suppresses a
    /// heal. See [`crate::ring::futile_repair`].
    futile_repair: FutileRepairDetector,

    /// Incrementally maintained `(xor_digest, unique_hash_count)` over the
    /// keys of `contract_hash_index` (#5157), updated under the
    /// `contract_hash_index` shard guard in `index_contract_hash` /
    /// `unindex_contract_hash` so `interest_heartbeat` can read a live digest
    /// for each peer in O(1) without torn reads or stale cycle-start snapshots.
    local_interest_digest: Mutex<(u64, usize)>,

    /// Byte- and count-bounded per-peer cache of received `Interests` hash
    /// sets paired with their XOR digest so `InterestsDigest` heartbeats can
    /// skip shipping the full hash list when nothing changed (#5157).
    peer_interest_hashes: Mutex<ByteBoundedLruCache<PeerKey, Arc<PeerInterestHashView>>>,

    /// Per-peer rate limit for replying to `InterestsRequest` (#5157),
    /// bounding amplification from repeated full-set requests.
    interests_request_throttle: Mutex<LruCache<PeerKey, Instant>>,

    /// Per-peer rate limit for handling `InterestsDigest` (#5157), bounding
    /// CPU and summary-probe amplification from flooded 16-byte digest packets.
    interests_digest_throttle: Mutex<LruCache<PeerKey, Instant>>,

    /// Token bucket per source address for full `Interests` messages:
    /// `(tokens left, last refill)`. Keyed by address, not `PeerKey`, so it
    /// also covers a connection that has not joined the ring.
    interests_buckets: Mutex<LruCache<std::net::SocketAddr, (u32, Instant)>>,

    /// Token bucket per peer for summaries sent in reply to `ChangeInterests`,
    /// one token per summary: `(tokens left, last refill)`.
    change_summary_buckets: Mutex<LruCache<PeerKey, (u32, Instant)>>,
    /// Summaries left out of those replies.
    change_summaries_omitted: AtomicU64,

    /// Release-visible counters for #5157 digest-cache caps and rate limits.
    peer_interest_hashes_over_cap: AtomicU64,
    interests_request_throttled: AtomicU64,
    interests_digest_throttled: AtomicU64,
    /// `Interests` messages dropped by `interests_buckets`.
    interests_throttled: AtomicU64,
    /// Messages dropped for a list over [`MAX_INTEREST_HASHES_PER_MESSAGE`].
    interest_lists_over_limit: AtomicU64,
}

/// Delivery-gated lifecycle accounting. Dropping an unmarked guard records no
/// bytes, so failed or cancelled sends cannot masquerade as network impact.
pub(crate) struct MissingSummaryAttemptGuard<'a, T: TimeSource + Sync> {
    manager: &'a InterestManager<T>,
    attempt: Option<MissingSummaryAttempt>,
    delivered_bytes: Option<u64>,
}

impl<T: TimeSource + Sync> MissingSummaryAttemptGuard<'_, T> {
    pub(crate) fn mark_delivered(&mut self, bytes: usize) {
        self.delivered_bytes = Some(bytes as u64);
    }
}

impl<T: TimeSource + Sync> Drop for MissingSummaryAttemptGuard<'_, T> {
    fn drop(&mut self) {
        if let Some(attempt) = self.attempt.take() {
            self.manager
                .finish_missing_summary_attempt(attempt, self.delivered_bytes);
        }
    }
}

impl<T: TimeSource + Sync> InterestManager<T> {
    /// Create a new interest manager with the given time source.
    pub fn new(time_source: T) -> Self {
        let host_ram = crate::wasm_runtime::read_total_ram_bytes()
            .unwrap_or(INTEREST_DELTA_CACHE_FALLBACK_TOTAL_RAM_BYTES);
        Self::new_with_memory_limit(time_source, host_ram)
    }

    /// Create a new interest manager whose delta cache is sized against an
    /// explicit `memory_limit` in bytes (so desktop peers apply their
    /// [`crate::config::MemoryProfile`] cap).
    pub(crate) fn new_with_memory_limit(time_source: T, memory_limit: usize) -> Self {
        Self {
            interested_peers: crate::util::compact_dashmap_with_shards(
                crate::util::HOT_DASHMAP_SHARDS,
            ),
            peer_contracts: crate::util::compact_dashmap(),
            local_interests: crate::util::compact_dashmap(),
            delta_cache: Mutex::new(ByteBoundedLruCache::new(
                NonZeroUsize::new(DELTA_CACHE_SIZE).expect("DELTA_CACHE_SIZE must be > 0"),
                interest_delta_budget_for(memory_limit),
                delta_payload_len,
            )),
            contract_hash_index: crate::util::compact_dashmap(),
            time_source,
            delta_sends: AtomicU64::new(0),
            full_state_sends: AtomicU64::new(0),
            delta_bytes_saved: AtomicU64::new(0),
            resync_requests_received: AtomicU64::new(0),
            summary_notify_timestamps: Mutex::new(LruCache::sparse(
                NonZeroUsize::new(SUMMARY_NOTIFY_THROTTLE_CACHE_SIZE)
                    .expect("SUMMARY_NOTIFY_THROTTLE_CACHE_SIZE must be > 0"),
            )),
            pending_removals: crate::util::compact_decision_dashmap(),
            resync_retry_slots: Arc::new(AtomicUsize::new(0)),
            resync_request_throttle: Mutex::new(LruCache::sparse(
                NonZeroUsize::new(RESYNC_THROTTLE_CACHE_SIZE)
                    .expect("RESYNC_THROTTLE_CACHE_SIZE must be > 0"),
            )),
            digest_summary_request_throttle: Mutex::new(LruCache::sparse(
                NonZeroUsize::new(RESYNC_THROTTLE_CACHE_SIZE)
                    .expect("RESYNC_THROTTLE_CACHE_SIZE must be > 0"),
            )),
            summary_cursor_rejections: AtomicUsize::new(0),
            summary_window_cursor: Mutex::new(LruCache::sparse(
                NonZeroUsize::new(SUMMARY_WINDOW_CURSOR_CACHE_SIZE)
                    .expect("SUMMARY_WINDOW_CURSOR_CACHE_SIZE must be > 0"),
            )),
            reconcile_candidates: crate::util::compact_dashmap(),
            reconcile_cursor: Mutex::new(None),
            reconcile_contracts_dropped_total: AtomicU64::new(0),
            missing_summary_history: Mutex::new(LruCache::sparse(
                NonZeroUsize::new(MISSING_SUMMARY_HISTORY_SIZE)
                    .expect("MISSING_SUMMARY_HISTORY_SIZE must be > 0"),
            )),
            missing_summary_active: crate::util::compact_dashmap(),
            interest_lifecycle_metrics: InterestLifecycleMetrics::new(),
            summary_ledger: Arc::default(),
            neighbour_summary_budget: AtomicU64::new(u64::MAX),
            peer_summary_share: AtomicU64::new(u64::MAX),
            summary_bound_trims: AtomicU64::new(0),
            summary_bound_trimmed_bytes: AtomicU64::new(0),
            summary_refusals: std::array::from_fn(|_| AtomicU64::new(0)),
            summaries_cleared_for_room: AtomicU64::new(0),
            room_searches_skipped: AtomicU64::new(0),
            room_search_buckets: Mutex::new(LruCache::sparse(
                // infallible: RESYNC_THROTTLE_CACHE_SIZE is 4096 (> 0).
                NonZeroUsize::new(RESYNC_THROTTLE_CACHE_SIZE)
                    .expect("RESYNC_THROTTLE_CACHE_SIZE must be > 0"),
            )),
            futile_repair: FutileRepairDetector::new(),
            local_interest_digest: Mutex::new((0, 0)),
            peer_interest_hashes: Mutex::new(ByteBoundedLruCache::new(
                // infallible: PEER_INTEREST_HASH_CACHE_SIZE is 256 (> 0).
                NonZeroUsize::new(PEER_INTEREST_HASH_CACHE_SIZE)
                    .expect("PEER_INTEREST_HASH_CACHE_SIZE must be > 0"),
                PEER_INTEREST_HASH_CACHE_MAX_BYTES,
                peer_interest_hash_view_bytes,
            )),
            interests_request_throttle: Mutex::new(LruCache::sparse(
                // infallible: RESYNC_THROTTLE_CACHE_SIZE is 4096 (> 0).
                NonZeroUsize::new(RESYNC_THROTTLE_CACHE_SIZE)
                    .expect("RESYNC_THROTTLE_CACHE_SIZE must be > 0"),
            )),
            interests_digest_throttle: Mutex::new(LruCache::sparse(
                // infallible: RESYNC_THROTTLE_CACHE_SIZE is 4096 (> 0).
                NonZeroUsize::new(RESYNC_THROTTLE_CACHE_SIZE)
                    .expect("RESYNC_THROTTLE_CACHE_SIZE must be > 0"),
            )),
            peer_interest_hashes_over_cap: AtomicU64::new(0),
            interests_request_throttled: AtomicU64::new(0),
            interests_digest_throttled: AtomicU64::new(0),
            interests_buckets: Mutex::new(LruCache::sparse(
                // infallible: RESYNC_THROTTLE_CACHE_SIZE is 4096 (> 0).
                NonZeroUsize::new(RESYNC_THROTTLE_CACHE_SIZE)
                    .expect("RESYNC_THROTTLE_CACHE_SIZE must be > 0"),
            )),
            change_summary_buckets: Mutex::new(LruCache::sparse(
                // infallible: RESYNC_THROTTLE_CACHE_SIZE is 4096 (> 0).
                NonZeroUsize::new(RESYNC_THROTTLE_CACHE_SIZE)
                    .expect("RESYNC_THROTTLE_CACHE_SIZE must be > 0"),
            )),
            change_summaries_omitted: AtomicU64::new(0),
            interests_throttled: AtomicU64::new(0),
            interest_lists_over_limit: AtomicU64::new(0),
        }
    }

    /// Record that a delta was sent instead of full state.
    ///
    /// Call this when successfully sending a delta to a peer.
    /// `state_size` is the full state size, `delta_size` is the delta size.
    pub fn record_delta_send(&self, state_size: usize, delta_size: usize) {
        self.delta_sends.fetch_add(1, Ordering::Relaxed);
        let bytes_saved = state_size.saturating_sub(delta_size);
        self.delta_bytes_saved
            .fetch_add(bytes_saved as u64, Ordering::Relaxed);
    }

    /// Record that full state was sent (no delta available).
    ///
    /// Call this when sending full state because no peer summary was available
    /// or delta computation failed.
    pub fn record_full_state_send(&self) {
        self.full_state_sends.fetch_add(1, Ordering::Relaxed);
    }

    /// Record that a ResyncRequest was received from a peer.
    ///
    /// This indicates the peer couldn't apply a delta we sent, likely because
    /// we had incorrect cached summary for them (the bug PR #2763 fixed).
    pub fn record_resync_request_received(&self) {
        self.resync_requests_received
            .fetch_add(1, Ordering::Relaxed);
    }

    /// The manager's time source, for components that must expire entries on
    /// the same clock (the WASM engine's remembered refusals).
    pub fn time_source(&self) -> T
    where
        T: Clone,
    {
        self.time_source.clone()
    }

    /// Get the current time from the configured `TimeSource`.
    ///
    /// Use this to pass DST-compatible timestamps to components that need
    /// the current time (e.g., `BroadcastDedupCache`).
    pub fn now(&self) -> Instant {
        self.time_source.now()
    }

    /// Atomically reads the peer summary and, when it is NeverPopulated (or
    /// the peer is untracked), starts bounded lifecycle correlation for the
    /// broadcast that will use that observation.
    pub(crate) fn begin_peer_summary_broadcast(
        &self,
        contract: &ContractKey,
        peer: &PeerKey,
    ) -> PeerSummaryForBroadcast {
        let now = self.time_source.now();
        // The overwhelmingly common known-summary path is read-only. Keep it
        // on a shared shard guard; only NeverPopulated needs mutation for the
        // bounded attempt correlation below.
        if let Some(peers) = self.interested_peers.get(contract)
            && let Some(interest) = peers.get(peer)
        {
            if let Some(summary) = interest.summary().cloned() {
                return PeerSummaryForBroadcast::Known(summary);
            }
            let reason = interest.summary_missing_reason();
            if reason != Some(SummaryMissingReason::NeverPopulated) {
                return PeerSummaryForBroadcast::Missing {
                    reason,
                    attempt: None,
                };
            }
        }

        // Re-check after upgrading to an exclusive guard: a population or
        // removal may have raced the shared observation above.
        if let Some(mut peers) = self.interested_peers.get_mut(contract)
            && let Some(interest) = peers.get_mut(peer)
        {
            if let Some(summary) = interest.summary().cloned() {
                return PeerSummaryForBroadcast::Known(summary);
            }
            let reason = interest.summary_missing_reason();
            if reason != Some(SummaryMissingReason::NeverPopulated) {
                return PeerSummaryForBroadcast::Missing {
                    reason,
                    attempt: None,
                };
            }

            let key = (*contract, peer.clone());
            let (inflight, active_tracked) = self.begin_active_attempt(&key);
            let first = interest.never_populated_send_starts == 0;
            let class = if inflight {
                MissingSummaryClass::TrackedRepeatInflight
            } else if !first {
                MissingSummaryClass::TrackedRepeatSequential
            } else {
                match interest.never_populated_origin {
                    NeverPopulatedOrigin::New { recreated: false } => {
                        MissingSummaryClass::TrackedFirstNew
                    }
                    NeverPopulatedOrigin::New { recreated: true } => {
                        MissingSummaryClass::TrackedFirstRecreated
                    }
                    NeverPopulatedOrigin::OverwriteKnown => {
                        MissingSummaryClass::TrackedFirstOverwriteKnown
                    }
                    NeverPopulatedOrigin::OverwriteMissing => {
                        MissingSummaryClass::TrackedFirstOverwriteMissing
                    }
                }
            };
            interest.never_populated_send_starts =
                interest.never_populated_send_starts.saturating_add(1);
            let first_age_bucket = first.then(|| {
                Self::first_send_age_bucket(
                    now.saturating_duration_since(interest.never_populated_since),
                )
            });
            return PeerSummaryForBroadcast::Missing {
                reason,
                attempt: Some(MissingSummaryAttempt {
                    key,
                    class,
                    first_age_bucket,
                    untracked_prior_removal_bucket: None,
                    active_tracked,
                }),
            };
        }

        let key = (*contract, peer.clone());
        let mut history = self.missing_summary_history.lock();
        let was_present = history.peek(&key).is_some();
        let mut record = history.get(&key).copied().unwrap_or_default();
        if record
            .last_observed
            .is_some_and(|observed| now.saturating_duration_since(observed) > INTEREST_TTL)
        {
            // Reset the SEND counter only. `recent_removal` must NOT be wiped
            // here: `last_observed` is stamped exclusively on this untracked
            // path, so it says nothing about when the pair's interest entry was
            // removed. Its freshness is enforced independently, by the
            // `removed_at` filter in BOTH readers — the one immediately below,
            // and `register_peer_interest_from`'s, which drives
            // `NeverPopulatedOrigin::New { recreated }` and
            // `recreated_after_removal`. So the wipe was redundant with those
            // filters and could only ever suppress true positives.
            //
            // Wiping it conflated the two clocks and hid recreation: a pair
            // observed untracked at T0, tracked, removed at T1, then broadcast
            // to again at T2 > T0 + INTEREST_TTL lost its T1 removal and
            // reported `UntrackedFirstObserved` however recent T1 was.
            //
            // Scope of the correction, stated precisely because it is easy to
            // overclaim: this moves sends between `UntrackedFirstObserved` and
            // `UntrackedFirstRecreated` (and, via the second reader, between
            // `TrackedFirstNew` and `TrackedFirstRecreated`). It does NOT
            // change the First-vs-Repeat split, which is decided by
            // `send_starts` — still reset on the line below — and it does not
            // change the total number of missing-summary sends or bytes. The
            // affected population is only pairs that were broadcast to while
            // untracked more than INTEREST_TTL ago AND removed within the last
            // INTEREST_TTL AND whose history entry survived the LRU across
            // both; a pair with `last_observed == None` never tripped the wipe
            // and already classified correctly.
            record.send_starts = 0;
        }
        let first = record.send_starts == 0;
        let recreated = record
            .recent_removal
            .filter(|(_, removed_at)| now.saturating_duration_since(*removed_at) <= INTEREST_TTL)
            .is_some();
        // Deliberately NOT filtered by INTEREST_TTL, unlike `recreated` above:
        // the whole question this counter answers is how the age is
        // distributed, so clamping it to the TTL first would discard the tail
        // that distinguishes "recently lost its entry" from "no record at all".
        let prior_removal_age = record
            .recent_removal
            .map(|(_, removed_at)| now.saturating_duration_since(removed_at));
        let (inflight, active_tracked) = self.begin_active_attempt(&key);
        let class = if inflight {
            MissingSummaryClass::UntrackedRepeatInflight
        } else if !first {
            MissingSummaryClass::UntrackedRepeatSequential
        } else if recreated {
            MissingSummaryClass::UntrackedFirstRecreated
        } else {
            MissingSummaryClass::UntrackedFirstObserved
        };
        record.send_starts = record.send_starts.saturating_add(1);
        record.last_observed = Some(now);
        if !was_present && history.len() == MISSING_SUMMARY_HISTORY_SIZE {
            self.interest_lifecycle_metrics
                .history_overflow
                .fetch_add(1, Ordering::Relaxed);
        }
        history.put(key.clone(), record);
        PeerSummaryForBroadcast::Missing {
            reason: None,
            attempt: Some(MissingSummaryAttempt {
                key,
                class,
                first_age_bucket: None,
                untracked_prior_removal_bucket: Some(Self::untracked_prior_removal_bucket(
                    prior_removal_age,
                )),
                active_tracked,
            }),
        }
    }

    fn begin_active_attempt(&self, key: &(ContractKey, PeerKey)) -> (bool, bool) {
        // `.len()` is read BEFORE `.entry()` so no shard guard is held while
        // it runs (it read-locks every shard; doing that while holding a
        // write lock on one of them, from `entry()` below, would
        // self-deadlock — DashMap's shard RwLock is not reentrant). The one
        // `entry()` match that follows then holds a single shard's guard for
        // its whole arm, so the occupied-increment and vacant-insert are each
        // atomic per key: two callers racing on the same never-before-seen
        // key can no longer clobber each other (only the cross-key cap
        // check above stays a benign soft race, documented on the field).
        let over_cap = self.missing_summary_active.len() >= MISSING_SUMMARY_ACTIVE_SIZE;
        match self.missing_summary_active.entry(key.clone()) {
            dashmap::mapref::entry::Entry::Occupied(mut entry) => {
                let count = entry.get_mut();
                let inflight = *count > 0;
                *count = count.saturating_add(1);
                (inflight, true)
            }
            dashmap::mapref::entry::Entry::Vacant(entry) => {
                if over_cap {
                    self.interest_lifecycle_metrics
                        .active_overflow
                        .fetch_add(1, Ordering::Relaxed);
                    return (false, false);
                }
                entry.insert(1);
                (false, true)
            }
        }
    }

    fn first_send_age_bucket(age: Duration) -> usize {
        match age.as_secs() {
            0 => 0,
            1..=9 => 1,
            10..=59 => 2,
            60..=299 => 3,
            _ => 4,
        }
    }

    pub(crate) fn missing_summary_attempt_guard(
        &self,
        attempt: MissingSummaryAttempt,
    ) -> MissingSummaryAttemptGuard<'_, T> {
        MissingSummaryAttemptGuard {
            manager: self,
            attempt: Some(attempt),
            delivered_bytes: None,
        }
    }

    /// Row for `class` in `delivered_size_hist`, if it carries one.
    fn size_hist_row(class: MissingSummaryClass) -> Option<usize> {
        SIZE_HIST_CLASSES.iter().position(|c| *c == class)
    }

    /// Bucket a delivered missing-summary payload by size.
    ///
    /// Exists because the 0.2.120 investigation found that full-state BYTES
    /// rose ~63% while full-state SEND COUNT rose only ~12% (#5153). Every
    /// counter available at the time measured counts, so the axis that actually
    /// moved could not be observed at all. A mean would not have settled it
    /// either: a mean cannot distinguish "every payload grew" from "the mix
    /// shifted toward a few large contracts", and those want different fixes.
    fn delivered_size_bucket(bytes: u64) -> usize {
        match bytes {
            0..=4095 => 0,
            4096..=16383 => 1,
            16384..=65535 => 2,
            65536..=262_143 => 3,
            262_144..=1_048_575 => 4,
            _ => 5,
        }
    }

    /// Bucket an untracked send by how long ago the pair's entry was removed.
    ///
    /// `ms_age` cannot answer this: `first_age_bucket` is computed only on the
    /// tracked path and is hardcoded `None` on the untracked one, so the class
    /// that grew (`untracked_first_observed`, ~4x the population `ms_age`
    /// covers) had no age signal at all.
    ///
    /// An untracked pair has no interest entry, so it has no entry age to
    /// report. What it does have is the history record's `recent_removal`, and
    /// the distinction that matters is whether we are broadcasting to a peer
    /// that RECENTLY lost its entry (a churn/removal problem) or one we hold no
    /// removal record for. Bucket 5 is the latter.
    ///
    /// Bucket 5 is NOT "genuine first contact", for two reasons, and both bias
    /// it the same way — toward concluding that churn is not the cause:
    ///
    /// 1. It also counts REPEAT untracked sends (`UntrackedRepeat*`), which are
    ///    by definition not first contact.
    /// 2. It absorbs LRU evictions. `recent_removal` lives in
    ///    `missing_summary_history` (bounded, LRU), and `history.get` PROMOTES
    ///    on every untracked send — so the entries most likely to be evicted are
    ///    the oldest un-rebroadcast removals, which is precisely the bucket-4
    ///    tail. Bucket 4 is therefore systematically undercounted INTO bucket 5.
    ///    Cross-check against `corr_ovf[0]` before reading bucket 5 as evidence
    ///    of anything; `recreated` carries the same caveat for the same reason.
    fn untracked_prior_removal_bucket(age: Option<Duration>) -> usize {
        match age {
            Some(d) if d < Duration::from_secs(10) => 0,
            Some(d) if d < Duration::from_secs(60) => 1,
            Some(d) if d < Duration::from_secs(300) => 2,
            Some(d) if d < Duration::from_secs(1200) => 3,
            Some(_) => 4,
            None => 5,
        }
    }

    fn finish_missing_summary_attempt(
        &self,
        attempt: MissingSummaryAttempt,
        delivered_bytes: Option<u64>,
    ) {
        if attempt.active_tracked {
            // Single `entry()` match: decrement-or-remove stays atomic per
            // key, so a concurrent `begin_active_attempt` increment on this
            // exact key can never be silently dropped by this decrement.
            if let dashmap::mapref::entry::Entry::Occupied(mut entry) =
                self.missing_summary_active.entry(attempt.key.clone())
            {
                let count = entry.get_mut();
                if *count <= 1 {
                    entry.remove();
                } else {
                    *count -= 1;
                }
            }
        }
        if let Some(bytes) = delivered_bytes {
            let index = attempt.class.index();
            self.interest_lifecycle_metrics.delivered_sends[index].fetch_add(1, Ordering::Relaxed);
            self.interest_lifecycle_metrics.delivered_bytes[index]
                .fetch_add(bytes, Ordering::Relaxed);
            if let Some(bucket) = attempt.first_age_bucket {
                self.interest_lifecycle_metrics.first_send_age[bucket]
                    .fetch_add(1, Ordering::Relaxed);
            }
            if let Some(row) = Self::size_hist_row(attempt.class) {
                self.interest_lifecycle_metrics.delivered_size_hist[row]
                    [Self::delivered_size_bucket(bytes)]
                .fetch_add(1, Ordering::Relaxed);
            }
            if let Some(bucket) = attempt.untracked_prior_removal_bucket {
                self.interest_lifecycle_metrics.untracked_prior_removal_age[bucket]
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Record that a `SyncStateToPeer` heal was actually emitted for this
    /// `(contract, peer)` edge (test helper; production `emit_stale_peer_syncs`
    /// uses [`Self::try_record_repair_attempt`]).
    #[cfg(test)]
    pub(crate) fn record_repair_attempt(&self, contract: &ContractKey, peer: &PeerKey) {
        self.futile_repair
            .record_repair_attempt(contract, peer, self.now());
    }

    /// Atomically check futile-repair quarantine (unless `bypass_quarantine` is
    /// `true`, e.g. for `verify_soon` forced heals) and record a
    /// `SyncStateToPeer` repair attempt. Returns `false` when suppressed by an
    /// active cooldown or an already-in-flight re-probe on an at-threshold edge.
    pub(crate) fn try_record_repair_attempt(
        &self,
        contract: &ContractKey,
        peer: &PeerKey,
        bypass_quarantine: bool,
    ) -> bool {
        self.futile_repair
            .try_begin_repair_attempt(contract, peer, self.now(), bypass_quarantine)
    }

    /// Record that a broadcast leg carrying our state for `contract` was
    /// delivered to `peer` (a streamed leg that completed, or an inline leg the
    /// bridge accepted), so an outstanding repair attempt on that edge can now
    /// be judged (#6574). See `FutileRepairDetector::record_state_delivered`.
    /// The call sites are pinned by
    /// `futile_repair_delivery_hooks_sit_in_the_delivered_branches_pin`.
    pub(crate) fn record_state_delivered(&self, contract: &ContractKey, peer: &PeerKey) {
        self.futile_repair.record_state_delivered(contract, peer);
    }

    /// Record that a streamed leg carrying our state for `contract` was sent
    /// to `peer` and did not complete (#6574). See
    /// `FutileRepairDetector::record_state_delivery_failed`; the call site is
    /// pinned by `futile_repair_delivery_hooks_sit_in_the_delivered_branches_pin`.
    pub(crate) fn record_state_delivery_failed(&self, contract: &ContractKey, peer: &PeerKey) {
        self.futile_repair
            .record_state_delivery_failed(contract, peer);
    }

    /// Return `true` when anti-entropy `SyncStateToPeer` heals on this
    /// `(contract, peer)` edge are currently suppressed by futile-repair
    /// quarantine.
    pub(crate) fn should_suppress_futile_repair(
        &self,
        contract: &ContractKey,
        peer: &PeerKey,
    ) -> bool {
        self.futile_repair
            .should_suppress_repair(contract, peer, self.now())
    }

    /// Return all contracts currently holding an unsettled anti-entropy repair
    /// attempt for `peer`, so the `Summaries` handler can prioritize their
    /// staleness probes ahead of filler entries.
    pub(crate) fn pending_repair_contracts(&self, peer: &PeerKey) -> HashSet<ContractKey> {
        self.futile_repair.pending_repair_contracts(peer)
    }

    /// Record the verdict of a TWO-SIDED summary comparison for this
    /// `(contract, peer)` edge, settling any outstanding repair attempt and
    /// updating futile-repair quarantine state.
    ///
    /// `converged` is the anti-entropy staleness verdict inverted: pass
    /// `!is_stale` from the comparison that produced it. Only call this where
    /// BOTH sides reported a real summary: a one-sided comparison is not an
    /// outcome, because there was no divergence to repair.
    ///
    /// `evidence` says what that verdict rests on. Only
    /// [`OutcomeEvidence::Verdict`] advances streaks or activates quarantine.
    pub(crate) fn record_repair_outcome(
        &self,
        contract: &ContractKey,
        peer: &PeerKey,
        converged: bool,
        evidence: OutcomeEvidence,
    ) {
        self.futile_repair
            .record_repair_outcome(contract, peer, converged, evidence, self.now());
    }

    pub(crate) fn futile_repair_snapshot(&self) -> FutileRepairSnapshot {
        self.futile_repair.snapshot()
    }

    pub(crate) fn interest_lifecycle_snapshot(&self) -> InterestLifecycleSnapshot {
        let load = |value: &AtomicU64| value.load(Ordering::Relaxed);
        let mut current_summary_state = [0u64; SummaryMissingReason::COUNT + 1];
        for contract_entry in &self.interested_peers {
            for interest in contract_entry.value().values() {
                let index = interest
                    .summary_missing_reason()
                    .map_or(0, |reason| reason.index() + 1);
                current_summary_state[index] = current_summary_state[index].saturating_add(1);
            }
        }
        InterestLifecycleSnapshot {
            delivered_sends: std::array::from_fn(|i| {
                load(&self.interest_lifecycle_metrics.delivered_sends[i])
            }),
            delivered_bytes: std::array::from_fn(|i| {
                load(&self.interest_lifecycle_metrics.delivered_bytes[i])
            }),
            first_send_age: std::array::from_fn(|i| {
                load(&self.interest_lifecycle_metrics.first_send_age[i])
            }),
            delivered_size_hist: std::array::from_fn(|class| {
                std::array::from_fn(|bucket| {
                    load(&self.interest_lifecycle_metrics.delivered_size_hist[class][bucket])
                })
            }),
            untracked_prior_removal_age: std::array::from_fn(|i| {
                load(&self.interest_lifecycle_metrics.untracked_prior_removal_age[i])
            }),
            registration_overwrite_known: std::array::from_fn(|i| {
                load(&self.interest_lifecycle_metrics.registration_overwrite_known[i])
            }),
            registration_overwrite_missing: std::array::from_fn(|i| {
                load(
                    &self
                        .interest_lifecycle_metrics
                        .registration_overwrite_missing[i],
                )
            }),
            registration_new_known: std::array::from_fn(|i| {
                load(&self.interest_lifecycle_metrics.registration_new_known[i])
            }),
            registration_new_missing: std::array::from_fn(|i| {
                load(&self.interest_lifecycle_metrics.registration_new_missing[i])
            }),
            removals: std::array::from_fn(|i| load(&self.interest_lifecycle_metrics.removals[i])),
            recreated_after_removal: std::array::from_fn(|i| {
                load(&self.interest_lifecycle_metrics.recreated_after_removal[i])
            }),
            population: std::array::from_fn(|source| {
                std::array::from_fn(|outcome| {
                    load(&self.interest_lifecycle_metrics.population[source][outcome])
                })
            }),
            registration_cap_rejected: std::array::from_fn(|i| {
                load(&self.interest_lifecycle_metrics.registration_cap_rejected[i])
            }),
            current_summary_state,
            history_overflow: load(&self.interest_lifecycle_metrics.history_overflow),
            active_overflow: load(&self.interest_lifecycle_metrics.active_overflow),
        }
    }

    /// Register a peer's interest in a contract.
    ///
    /// Returns true if this is a new interest (peer wasn't previously tracked).
    pub fn register_peer_interest(
        &self,
        contract: &ContractKey,
        peer: PeerKey,
        summary: Option<StateSummary<'static>>,
        is_upstream: bool,
    ) -> bool {
        self.register_peer_interest_from(
            contract,
            peer,
            summary,
            is_upstream,
            InterestRegistrationSource::Unknown,
        )
    }

    pub(crate) fn register_peer_interest_from(
        &self,
        contract: &ContractKey,
        peer: PeerKey,
        summary: Option<StateSummary<'static>>,
        is_upstream: bool,
        source: InterestRegistrationSource,
    ) -> bool {
        if is_upstream {
            // A subscribe through this upstream is starting (#5782): restart
            // reconciliation's wait so the records it is about to use (the
            // upstream record among them) are not dropped while it fetches.
            self.reset_reconcile_wait(contract);
        }
        if let Some(summary) = &summary {
            self.make_room_for(contract, &peer, summary, None, false);
        }
        let now = self.time_source.now();
        // Hold the `interested_peers` shard guard across `peer_contracts`
        // insertion and `index_contract_hash` to keep the three writes
        // atomic against a concurrent `remove_peer_interest` (which would
        // otherwise observe a fully-removed peer and unindex a contract
        // we're about to re-index, leaving a zombie entry).
        // This intentionally undoes the PR #4129 `significant_drop_tightening`
        // change for these four sites — see PR notes.
        let mut entry = self
            .interested_peers
            .entry(*contract)
            .or_insert_with(|| ContractPeers::with_ledger(*contract, self.summary_ledger.clone()));
        let is_new = !entry.contains_key(&peer);
        // A summary over the contract's bound is dropped and counted; the
        // interest itself is still recorded, as if the peer had sent no
        // summary (#5647, #5781). A registration replaces the whole record,
        // so any summary it held is gone either way, as when an oversized
        // upsert clears it.
        let refused = summary
            .as_ref()
            .and_then(|s| summary_over_bound(&entry, &peer, s, self.summary_write_bounds()));
        let summary = if refused.is_some() { None } else { summary };

        // Cap distinct interested peers per contract to bound an adversarial
        // broadcast-amplification vector (#3798 Gap 2). Reject BEFORE the
        // reverse-index/hash writes below so a rejected peer leaves no zombie
        // `peer_contracts` / `contract_hash_index` entry. Only a NEW peer at
        // capacity is rejected — renewals of an already-tracked peer always
        // proceed so a legit at-capacity contract keeps serving its peers.
        // Returns `is_new = false` so a rejected adversary is not treated as a
        // new viable target and cannot trigger the #4359 pending-broadcast flush.
        if is_new && entry.len() >= MAX_INTERESTED_PEERS_PER_CONTRACT {
            self.interest_lifecycle_metrics.registration_cap_rejected[source.index()]
                .fetch_add(1, Ordering::Relaxed);
            drop(entry);
            tracing::warn!(
                contract = %contract,
                limit = MAX_INTERESTED_PEERS_PER_CONTRACT,
                "Interested-peer limit reached, rejecting peer"
            );
            return false;
        }
        if let Some(refusal) = refused {
            self.count_oversized(SummaryPopulationSource::Unknown, refusal);
        }

        if is_new {
            let counters = if summary.is_some() {
                &self.interest_lifecycle_metrics.registration_new_known
            } else {
                &self.interest_lifecycle_metrics.registration_new_missing
            };
            counters[source.index()].fetch_add(1, Ordering::Relaxed);
        }

        let mut never_populated_origin = None;
        if summary.is_none() {
            if let Some(previous) = entry.get(&peer) {
                if previous.summary().is_some() {
                    never_populated_origin = Some(NeverPopulatedOrigin::OverwriteKnown);
                    self.interest_lifecycle_metrics.registration_overwrite_known[source.index()]
                        .fetch_add(1, Ordering::Relaxed);
                } else {
                    never_populated_origin = Some(NeverPopulatedOrigin::OverwriteMissing);
                    self.interest_lifecycle_metrics
                        .registration_overwrite_missing[source.index()]
                    .fetch_add(1, Ordering::Relaxed);
                }
            } else {
                let recreated = self
                    .missing_summary_history
                    .lock()
                    .get(&(*contract, peer.clone()))
                    .and_then(|history| history.recent_removal)
                    .filter(|(_, removed_at)| {
                        now.saturating_duration_since(*removed_at) <= INTEREST_TTL
                    });
                never_populated_origin = Some(NeverPopulatedOrigin::New {
                    recreated: recreated.is_some(),
                });
                if let Some((cause, _)) = recreated {
                    self.interest_lifecycle_metrics.recreated_after_removal[cause.index()]
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        // Replaces any existing record and releases its shared summary.
        let interest = entry.insert(peer.clone(), summary, is_upstream, now);
        if let Some(origin) = never_populated_origin {
            interest.never_populated_origin = origin;
        }
        if refused.is_some() {
            // Tag why the record has no summary, so telemetry and lifecycle
            // correlation do not read it as never populated.
            entry.clear_summary(&peer, SummaryMissingReason::ClearedOverSizeBound, now);
        }

        // Maintain reverse index for O(1) peer disconnect cleanup
        self.peer_contracts
            .entry(peer)
            .or_default()
            .insert(*contract);

        // Also index by hash for fast lookup
        self.index_contract_hash(contract);

        drop(entry);
        is_new
    }

    /// Remove a peer's interest in a contract.
    ///
    /// Returns true if the peer was actually removed.
    pub fn remove_peer_interest(&self, contract: &ContractKey, peer: &PeerKey) -> bool {
        self.remove_peer_interest_for(contract, peer, InterestRemovalCause::Unknown)
    }

    pub(crate) fn remove_peer_interest_for(
        &self,
        contract: &ContractKey,
        peer: &PeerKey,
        cause: InterestRemovalCause,
    ) -> bool {
        self.remove_peer_interest_if(contract, peer, cause, || true)
            .unwrap_or(false)
    }

    /// [`Self::remove_peer_interest_for`], but `allowed` is evaluated while
    /// holding the contract's `interested_peers` shard guard, and nothing is
    /// removed when it returns false. Returns `None` when `allowed` refused,
    /// otherwise `Some(removed)` (`Some(false)` if the record or the contract
    /// was already gone). `allowed` may read `reconcile_candidates` but must
    /// not take any other `interested_peers` guard. Reconciliation passes a check
    /// that its wait has not restarted (#5782): `refresh_peer_interest_with_upstream`
    /// restarts the wait before it takes this guard, so either the check sees
    /// the restart, or the refresh finds the record gone and its caller
    /// registers a new one.
    fn remove_peer_interest_if(
        &self,
        contract: &ContractKey,
        peer: &PeerKey,
        cause: InterestRemovalCause,
        allowed: impl FnOnce() -> bool,
    ) -> Option<bool> {
        if let Some(mut entry) = self.interested_peers.get_mut(contract) {
            if !allowed() {
                return None;
            }
            let removed_interest = entry.remove(peer);
            let removed = removed_interest.is_some();

            if removed {
                self.interest_lifecycle_metrics.removals[cause.index()]
                    .fetch_add(1, Ordering::Relaxed);
                let now = self.time_source.now();
                let key = (*contract, peer.clone());
                let mut history = self.missing_summary_history.lock();
                let was_present = history.peek(&key).is_some();
                let mut record = history.get(&key).copied().unwrap_or_default();
                if let Some(interest) = removed_interest.as_ref()
                    && interest.summary_missing_reason()
                        == Some(SummaryMissingReason::NeverPopulated)
                {
                    record.send_starts =
                        record.send_starts.max(interest.never_populated_send_starts);
                }
                record.recent_removal = Some((cause, now));
                if !was_present && history.len() == MISSING_SUMMARY_HISTORY_SIZE {
                    self.interest_lifecycle_metrics
                        .history_overflow
                        .fetch_add(1, Ordering::Relaxed);
                }
                history.put(key, record);

                // Maintain reverse index
                if let Some(mut peer_entry) = self.peer_contracts.get_mut(peer) {
                    peer_entry.remove(contract);
                    if peer_entry.is_empty() {
                        drop(peer_entry);
                        self.peer_contracts.remove_if(peer, |_, v| v.is_empty());
                    }
                }
            }

            // Clean up empty entries using remove_if to avoid race condition
            // between dropping the entry guard and removing the contract.
            if entry.is_empty() {
                drop(entry);
                self.interested_peers
                    .remove_if(contract, |_, v| v.is_empty());
                // Clean up hash index if no interest remains
                self.cleanup_contract_if_no_interest(contract);
            }

            Some(removed)
        } else {
            Some(false)
        }
    }

    /// Update a peer's summary for a contract and refresh TTL.
    pub fn update_peer_summary(
        &self,
        contract: &ContractKey,
        peer: &PeerKey,
        summary: StateSummary<'static>,
    ) {
        if !self
            .interested_peers
            .get(contract)
            .is_some_and(|entry| entry.contains_key(peer))
        {
            return;
        }
        self.make_room_for(contract, peer, &summary, None, false);
        let now = self.time_source.now();
        if let Some(mut entry) = self.interested_peers.get_mut(contract) {
            if !entry.contains_key(peer) {
                return;
            }
            if let Some(refusal) =
                summary_over_bound(&entry, peer, &summary, self.summary_write_bounds())
            {
                // Not stored (#5647): the record stays and its TTL is
                // refreshed, but the peer's previous summary is dropped too,
                // since it no longer describes what the peer holds.
                entry.clear_summary(peer, SummaryMissingReason::ClearedOverSizeBound, now);
                self.count_oversized(SummaryPopulationSource::Unknown, refusal);
                return;
            }
            entry.set_summary(peer, summary, now);
        }
    }

    /// The node-wide limits in force for a summary write now.
    ///
    /// Writers for different contracts check and then store under different
    /// shard guards, so together they can overshoot by what is in flight; the
    /// next [`Self::enforce_summary_bounds`] trims that.
    fn summary_write_bounds(&self) -> SummaryWriteBounds {
        SummaryWriteBounds {
            node_budget: self.neighbour_summary_budget.load(Ordering::Relaxed),
            peer_share: self.peer_summary_share.load(Ordering::Relaxed),
        }
    }

    /// Before `peer`'s summary of `contract` becomes `summary`: if only the
    /// node-wide budget stands in the way, clear summaries of peers that hold
    /// more than `peer` would, those that could give most first, until it fits.
    /// The budget is then shared by what peers hold, not by the order in which
    /// they wrote.
    ///
    /// Nothing is cleared when the peers holding more could not free enough:
    /// dropping their summaries would then cost full-state sends and gain
    /// nothing. The search is limited per write ([`MAX_ROOM_CHECKS`]) and per peer
    /// ([`ROOM_SEARCHES_BURST`]), so a very long summary can be refused although
    /// clearing very many short ones would make room for it.
    ///
    /// The budget is shared out per peer, so one peer holding a lot gives way
    /// to many that hold less. Whole summaries are cleared, longest first, so a
    /// peer can lose more than the bytes needed.
    ///
    /// Bytes also start to count without a write, when our own summary moves on
    /// and its old version becomes an ordinary neighbour summary. Nothing is
    /// cleared at that moment, because sends still queued need the old version
    /// to be deltas. The next write that needs room makes up the difference if
    /// peers holding more than its peer can free that much; for hosted
    /// contracts, the next [`Self::enforce_summary_bounds`] does.
    ///
    /// The check runs again under the shard guard when the summary is stored,
    /// so a race here can only refuse a summary or clear one too many. Call it
    /// with no `interested_peers` guard held: it takes other contracts' guards,
    /// one at a time.
    ///
    /// `ours` is this node's own summary if the caller has it; `delivered`
    /// means this node sent `summary` to the peer.
    fn make_room_for(
        &self,
        contract: &ContractKey,
        peer: &PeerKey,
        summary: &StateSummary<'_>,
        ours: Option<&StateSummary<'_>>,
        delivered: bool,
    ) {
        if ours.is_some_and(|o| o.as_ref() == summary.as_ref()) {
            return;
        }
        // Before looking at the total or the contract's cap: both can change
        // when our own summary has moved on, as the write itself will see.
        if let Some(ours) = ours {
            self.note_own_summary(contract, ours);
        }
        let bounds = self.summary_write_bounds();
        let len = summary.as_ref().len();
        if self.summary_ledger.total().saturating_add(len as u64) <= bounds.node_budget {
            return;
        }
        let room = |peers: &ContractPeers| {
            if !peers.contains_key(peer) && peers.len() >= MAX_INTERESTED_PEERS_PER_CONTRACT {
                return None;
            }
            let refusal = if delivered {
                delivery_over_bound(peers, peer, summary, bounds)
            } else {
                summary_over_bound(peers, peer, summary, bounds)
            };
            (refusal == Some(SummaryRefusal::NodeBudget)).then(|| RoomRequest {
                writer: peer,
                contract: *contract,
                floor: peers.projected_peer_counted_bytes(peer, len),
                need: peers
                    .projected_node_neighbour_bytes(peer, summary.as_ref())
                    .saturating_sub(bounds.node_budget),
            })
        };
        let request = match self.interested_peers.get(contract) {
            Some(entry) => room(&entry),
            None => {
                let mut none = ContractPeers::with_ledger(*contract, self.summary_ledger.clone());
                if let Some(ours) = ours {
                    none.note_own_summary(ours.as_ref());
                }
                room(&none)
            }
        };
        // What this node delivers is limited by its own sending.
        if let Some(request) = request
            && (delivered || self.take_room_search_token(peer))
        {
            self.clear_for_room(request);
        }
    }

    /// Clear summaries until `room.need` bytes are free, or none if that much
    /// cannot be freed.
    fn clear_for_room(&self, room: RoomRequest<'_>) {
        let (records, available) = self.find_room(room);
        if available < room.need {
            return;
        }
        let now = self.time_source.now();
        let (mut cleared, mut freed) = (0u64, 0u64);
        for (peer, contract) in records {
            if freed >= room.need {
                break;
            }
            if let Some(mut entry) = self.interested_peers.get_mut(&contract) {
                let (records, bytes) = entry.clear_for_room(&peer, room, now);
                cleared += records;
                freed = freed.saturating_add(bytes);
            }
        }
        self.summaries_cleared_for_room
            .fetch_add(cleared, Ordering::Relaxed);
    }

    /// Choose what to clear for `room`, without clearing it: repeatedly the
    /// longest remaining summary of whichever peer could still give the most,
    /// while it has more than `room.floor` left. Returns one record for each
    /// summary, in the order to clear them, and the bytes that frees.
    ///
    /// A summary some holder must keep is passed over. Each holder is then ranked
    /// without it once the search meets its copy, so a peer whose summaries all
    /// have to stay gives way to the next one.
    ///
    /// The search can end before it reaches a summary that can go
    /// ([`MAX_ROOM_CHECKS`]), and the write is then refused. That takes about
    /// 1,000 summaries that have to stay if their contracts have few records,
    /// but only 32 in contracts with the most records allowed.
    ///
    /// The order is the same on every run (ties go to the smaller peer key).
    /// Takes the ledger's lock and one shard guard at a time, never the guard
    /// inside the lock.
    fn find_room(&self, room: RoomRequest<'_>) -> (Vec<(PeerKey, ContractKey)>, u64) {
        let over = self.summary_ledger.peers_over(room);
        let mut could_give: BinaryHeap<(u64, Reverse<usize>)> = over
            .iter()
            .enumerate()
            .map(|(at, (_, counted))| (*counted, Reverse(at)))
            .collect();
        let mut below = vec![None; over.len()];
        // Bytes each peer was found to have to keep.
        let mut stuck = vec![0u64; over.len()];
        let mut losing: HashMap<PeerKey, u64> = HashMap::new();
        // Summaries already judged, and whether they have to stay. That cannot
        // change during the search, because `losing` only grows.
        let mut judged: HashMap<(ContractKey, usize), bool> = HashMap::new();
        let mut records = Vec::new();
        let mut bytes = 0u64;
        let mut checked = 0;
        while bytes < room.need && checked < MAX_ROOM_CHECKS {
            let Some((expected, Reverse(at))) = could_give.pop() else {
                break;
            };
            let (peer, counted) = &over[at];
            let left = |losing: &HashMap<PeerKey, u64>| {
                counted.saturating_sub(losing.get(peer).copied().unwrap_or(0))
            };
            // A shared summary chosen from another peer may have lowered it; if
            // so, only put it back in its place. That happens at most once for
            // each holder of a chosen summary, so `checked` covers it.
            if left(&losing).saturating_sub(stuck[at]) == expected {
                let Some(rank) = self.summary_ledger.next_record(peer, below[at]) else {
                    continue;
                };
                below[at] = Some(rank);
                if let Some(entry) = self.interested_peers.get(&rank.contract)
                    && let Some(address) = entry.summary_address(peer)
                {
                    let must_stay = *judged.entry((rank.contract, address)).or_insert_with(|| {
                        checked += entry.len().max(MIN_ROOM_CHECKS);
                        let Some(found) = entry.room_in(peer, room, &losing) else {
                            return true;
                        };
                        records.push((peer.clone(), rank.contract));
                        bytes = bytes.saturating_add(found.len);
                        for holder in found.holders {
                            *losing.entry(holder).or_default() += found.len;
                        }
                        false
                    });
                    if must_stay {
                        stuck[at] += rank.len;
                    }
                }
            }
            let left = left(&losing);
            if left > room.floor {
                could_give.push((left.saturating_sub(stuck[at]), Reverse(at)));
            }
        }
        (records, bytes)
    }

    /// Whether `peer` may have the node search for room now
    /// ([`ROOM_SEARCHES_BURST`]).
    fn take_room_search_token(&self, peer: &PeerKey) -> bool {
        let now = self.time_source.now();
        let mut buckets = self.room_search_buckets.lock();
        let (allowed, bucket) = take_token(
            buckets.get(peer).copied(),
            now,
            ROOM_SEARCHES_BURST,
            ROOM_SEARCHES_REFILL_INTERVAL,
        );
        buckets.put(peer.clone(), bucket);
        drop(buckets);
        if !allowed {
            self.room_searches_skipped.fetch_add(1, Ordering::Relaxed);
        }
        allowed
    }

    /// Count one refused oversized summary under `source` (#5647) and by the
    /// bound that refused it.
    fn count_oversized(&self, source: SummaryPopulationSource, refusal: SummaryRefusal) {
        self.summary_refusals[refusal.index()].fetch_add(1, Ordering::Relaxed);
        self.interest_lifecycle_metrics.population[source.index()]
            [SummaryPopulationOutcome::RejectedOversized.index()]
        .fetch_add(1, Ordering::Relaxed);
    }

    /// Drop a peer's cached summary for a contract, recording why.
    ///
    /// Every clear MUST name its cause: a tracked peer with no cached summary
    /// is what forces a full-state broadcast, and #4961 could not tell the
    /// three clear paths apart in the rollup. The `reason` is surfaced on the
    /// `FullNoTheirSummaryTracked` arm of `broadcast_payload_mix`.
    ///
    /// Like [`Self::update_peer_summary`], this is a silent no-op for an
    /// untracked peer — clearing something we never cached is a no-op by
    /// definition, and creating an entry just to hold `None` would inflate the
    /// map from unauthenticated input.
    pub fn clear_peer_summary(
        &self,
        contract: &ContractKey,
        peer: &PeerKey,
        reason: SummaryMissingReason,
    ) {
        let now = self.time_source.now();
        if let Some(mut entry) = self.interested_peers.get_mut(contract) {
            entry.clear_summary(peer, reason, now);
        }
    }

    /// Cache a peer's known summary, creating the interest entry when absent.
    ///
    /// [`Self::update_peer_summary`] deliberately no-ops for an untracked peer
    /// (pinned by `update_peer_summary_is_a_silent_noop_for_an_untracked_peer`)
    /// so summary writes of unknown provenance cannot grow the map. This upsert
    /// exists for the callers that KNOW the peer holds the summarized state:
    /// the post-delivery cache in `broadcast_queue::record_delivery_to_interest`
    /// (we just delivered exactly that state to them) and the InterestSync
    /// `Summaries` handler (the peer itself reported the summary). Without it,
    /// an advertised co-host that is untracked at broadcast time is a
    /// full-state fixed point: every broadcast to it ships full state, the
    /// post-delivery summary write silently no-ops, and the next broadcast
    /// ships full state again (#4952 — 58% of fleet broadcast bytes).
    ///
    /// The insert respects [`MAX_INTERESTED_PEERS_PER_CONTRACT`] (returns
    /// `false` at cap with no side writes, same shape as
    /// [`Self::register_peer_interest`]), returns `false` without storing for a
    /// summary over `MAX_STATE_SIZE` (#5647), and creates the entry with
    /// `is_upstream = false`. It does NOT touch the demand counters
    /// (`downstream_subscriber_count` / `local_client_count`) that feed
    /// eviction's demand ranking — an upserted entry is summary bookkeeping
    /// plus fan-out of the small `Summaries` notifications, never a state
    /// broadcast target (Source-2 removal, `update.rs::get_broadcast_targets_update`).
    pub fn upsert_peer_summary(
        &self,
        contract: &ContractKey,
        peer: &PeerKey,
        summary: StateSummary<'static>,
    ) -> bool {
        !matches!(
            self.upsert_peer_summary_from(
                contract,
                peer,
                summary,
                SummaryPopulationSource::Unknown
            ),
            SummaryPopulationOutcome::RejectedAtCap | SummaryPopulationOutcome::RejectedOversized
        )
    }

    pub(crate) fn upsert_peer_summary_from(
        &self,
        contract: &ContractKey,
        peer: &PeerKey,
        summary: StateSummary<'static>,
        source: SummaryPopulationSource,
    ) -> SummaryPopulationOutcome {
        self.upsert_peer_summary_bounded(contract, peer, summary, source, None)
    }

    /// [`Self::upsert_peer_summary_from`] with this node's own summary of the
    /// same contract, when the caller has it (#5647, #5781). Its length is
    /// recorded so the contract's cap ([`summary_cap_for_len`]) is relative
    /// to it on every later path, and a peer reporting exactly our bytes is
    /// recorded as holding our summary.
    ///
    /// A summary that would take the contract's distinct summary bytes over
    /// its cap, the node over its budget (after [`Self::make_room_for`]), or the
    /// peer over its share ([`PEER_SUMMARY_SHARE_DIVISOR`]) is not stored and is
    /// counted as
    /// [`SummaryPopulationOutcome::RejectedOversized`]. An existing record
    /// stays, its TTL is refreshed and its previous summary is dropped
    /// ([`SummaryMissingReason::ClearedOverSizeBound`]), so the peer is not
    /// aged out and no stale summary is kept; no record is created for an
    /// untracked peer. Our own summary (a delivery, a digest match, or bytes
    /// equal to `ours`) is limited only by `MAX_STATE_SIZE`; any excess it
    /// causes is trimmed from other summaries by the next
    /// [`Self::enforce_summary_bounds`].
    pub(crate) fn upsert_peer_summary_bounded(
        &self,
        contract: &ContractKey,
        peer: &PeerKey,
        summary: StateSummary<'static>,
        source: SummaryPopulationSource,
        ours: Option<&StateSummary<'_>>,
    ) -> SummaryPopulationOutcome {
        if !matches!(source, SummaryPopulationSource::DigestAgreement) {
            self.make_room_for(
                contract,
                peer,
                &summary,
                ours,
                source_is_our_summary(source),
            );
        }
        let now = self.time_source.now();
        let is_ours =
            source_is_our_summary(source) || ours.is_some_and(|o| o.as_ref() == summary.as_ref());
        // Hold the `interested_peers` shard guard across the `peer_contracts`
        // and hash-index writes — same #4129/#4171 discipline as
        // `register_peer_interest`, preventing a concurrent remover from
        // leaving a zombie reverse-index entry.
        let mut entry = self
            .interested_peers
            .entry(*contract)
            .or_insert_with(|| ContractPeers::with_ledger(*contract, self.summary_ledger.clone()));
        if let Some(ours) = ours {
            entry.note_own_summary(ours.as_ref());
        }
        // Authoritative when the bytes were just shown to be ours (a digest
        // match, or equal to the summary we computed); a delivery may complete
        // after our summary has moved on.
        let authoritative = matches!(source, SummaryPopulationSource::DigestAgreement)
            || ours.is_some_and(|o| o.as_ref() == summary.as_ref());
        let bounds = self.summary_write_bounds();
        let refusal = if authoritative {
            (summary.as_ref().len() > crate::wasm_runtime::MAX_STATE_SIZE)
                .then_some(SummaryRefusal::TooLong)
        } else if is_ours {
            delivery_over_bound(&entry, peer, &summary, bounds)
        } else {
            summary_over_bound(&entry, peer, &summary, bounds)
        };
        if let Some(refusal) = refusal {
            entry.clear_summary(peer, SummaryMissingReason::ClearedOverSizeBound, now);
            if entry.is_empty() {
                // Created just now for an untracked peer; leave nothing behind.
                drop(entry);
                self.interested_peers
                    .remove_if(contract, |_, v| v.is_empty());
            }
            self.count_oversized(source, refusal);
            return SummaryPopulationOutcome::RejectedOversized;
        }
        if entry.contains_key(peer) {
            let had_summary = entry.set_summary(peer, summary, now) == Some(true);
            if is_ours {
                entry.note_own_summary_held_by(peer, authoritative);
            }
            let outcome = if had_summary {
                SummaryPopulationOutcome::RefreshedKnown
            } else {
                SummaryPopulationOutcome::FilledMissing
            };
            self.missing_summary_history
                .lock()
                .pop(&(*contract, peer.clone()));
            self.interest_lifecycle_metrics.population[source.index()][outcome.index()]
                .fetch_add(1, Ordering::Relaxed);
            return outcome;
        }
        if entry.len() >= MAX_INTERESTED_PEERS_PER_CONTRACT {
            // At cap the entry is non-empty, so no cleanup is needed; the
            // caller simply keeps sending full state to this peer (pre-upsert
            // behavior), bounded per contract. debug! (compiled out of
            // release) rather than register_peer_interest's warn!: this runs
            // per delivered broadcast, and the condition is near-unreachable
            // in practice (entries require connected peers, and
            // max_connections < the 512 cap), but a stuck-at-cap contract
            // should be diagnosable in a dev build.
            tracing::debug!(
                contract = %contract,
                limit = MAX_INTERESTED_PEERS_PER_CONTRACT,
                "upsert_peer_summary: at interested-peer cap, peer stays untracked (full-state sends continue)"
            );
            let outcome = SummaryPopulationOutcome::RejectedAtCap;
            self.interest_lifecycle_metrics.population[source.index()][outcome.index()]
                .fetch_add(1, Ordering::Relaxed);
            return outcome;
        }
        entry.insert(peer.clone(), Some(summary), false, now);
        if is_ours {
            entry.note_own_summary_held_by(peer, authoritative);
        }
        self.peer_contracts
            .entry(peer.clone())
            .or_default()
            .insert(*contract);
        self.index_contract_hash(contract);
        self.missing_summary_history
            .lock()
            .pop(&(*contract, peer.clone()));
        let outcome = SummaryPopulationOutcome::CreatedUntracked;
        self.interest_lifecycle_metrics.population[source.index()][outcome.index()]
            .fetch_add(1, Ordering::Relaxed);
        drop(entry);
        outcome
    }

    /// Refresh the TTL for a peer's interest, leaving `is_upstream` and any
    /// cached summary untouched.
    ///
    /// Returns `true` if an entry existed and was refreshed, `false` if there
    /// was nothing to refresh — so a caller can express refresh-if-present /
    /// register-if-absent in ONE map acquisition.
    ///
    /// The `get_peer_interest(..).is_some()` form this return value replaces was
    /// wrong twice over. [`Self::get_peer_interest`] returns an owned
    /// [`PeerInterest`], so testing presence deep-copied the cached
    /// `StateSummary` — up to ~840 KB of alloc+memcpy per call for exactly the
    /// state-sized-summary contracts that make this path expensive — and threw
    /// the clone away. And the two lookups are not atomic: a
    /// [`Self::remove_peer_interest`] landing between them makes the refresh a
    /// silent no-op *and* skips the register, so the caller's interest is never
    /// recorded at all.
    pub fn refresh_peer_interest(&self, contract: &ContractKey, peer: &PeerKey) -> bool {
        let now = self.time_source.now();
        if let Some(mut entry) = self.interested_peers.get_mut(contract) {
            if let Some(interest) = entry.get_mut(peer) {
                interest.refresh(now);
                return true;
            }
        }
        false
    }

    /// Refresh the TTL for a peer's interest **and** set its `is_upstream`
    /// flag, preserving any cached summary.
    ///
    /// Exists for the subscribe paths, which must assert upstream-ness on an
    /// entry that may already exist. Their only previous option was a bare
    /// [`Self::register_peer_interest`], which inserts a fresh
    /// [`PeerInterest::new`] over the existing one and therefore **wipes the
    /// cached delta-sync summary** — the entry then reports
    /// [`SummaryMissingReason::NeverPopulated`], which is both wrong (it WAS
    /// populated) and expensive (every subsequent broadcast to that peer falls
    /// back to full state until the summary is re-seeded).
    ///
    /// That matters at renewal cadence: `SUBSCRIPTION_RENEWAL_INTERVAL` is 120s
    /// against an 8-minute lease, and a renewal re-registers through the same
    /// outbound-SUBSCRIBE machinery as a client request, so an unguarded call
    /// site clobbers roughly 30 times per subscribed contract per hour.
    ///
    /// Deliberately SETS `is_upstream` rather than leaving it alone: the bare
    /// `register_peer_interest` this replaces also set it, and the flag is the
    /// `Unsubscribe` routing target. Only the summary-preservation behaviour
    /// changes. Do NOT "simplify" this into [`Self::refresh_peer_interest`] —
    /// that one intentionally leaves the flag untouched, and the two call-site
    /// families rely on the difference.
    ///
    /// Returns `true` if an entry existed and was updated, `false` if there was
    /// nothing to refresh (the caller should then register).
    ///
    /// When `is_upstream`, it restarts reconciliation's wait BEFORE taking the
    /// shard guard (#5782), so a pass removing this record either sees the
    /// restart or has already removed it, and then this returns `false`. A
    /// non-upstream refresh does not restart the wait.
    pub fn refresh_peer_interest_with_upstream(
        &self,
        contract: &ContractKey,
        peer: &PeerKey,
        is_upstream: bool,
    ) -> bool {
        if is_upstream {
            // As in `register_peer_interest_from` (#5782).
            self.reset_reconcile_wait(contract);
        }
        let now = self.time_source.now();
        if let Some(mut entry) = self.interested_peers.get_mut(contract) {
            if let Some(interest) = entry.get_mut(peer) {
                interest.refresh(now);
                interest.is_upstream = is_upstream;
                return true;
            }
        }
        false
    }

    /// Get all peers interested in a contract.
    pub fn get_interested_peers(&self, contract: &ContractKey) -> Vec<(PeerKey, PeerInterest)> {
        let mut peers: Vec<(PeerKey, PeerInterest)> = self
            .interested_peers
            .get(contract)
            .map(|entry| entry.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
            .unwrap_or_default();
        // Sort by PeerKey bytes for deterministic ordering (critical for simulation tests)
        peers.sort_by(|(a, _), (b, _)| a.0.as_bytes().cmp(b.0.as_bytes()));
        peers
    }

    /// Get a specific peer's interest info for a contract.
    pub fn get_peer_interest(
        &self,
        contract: &ContractKey,
        peer: &PeerKey,
    ) -> Option<PeerInterest> {
        self.interested_peers
            .get(contract)
            .and_then(|entry| entry.get(peer).cloned())
    }

    /// Get all contracts a peer has interest entries for.
    ///
    /// Uses the `peer_contracts` reverse index for O(1) lookup.
    /// Used by the heartbeat handler to implement full-replace semantics.
    pub fn get_contracts_for_peer(
        &self,
        peer: &PeerKey,
    ) -> crate::util::DecisionHashSet<ContractKey> {
        self.peer_contracts
            .get(peer)
            .map(|entry| entry.value().clone())
            .unwrap_or_default()
    }

    /// Whether the summary cached for `peer` has this digest.
    pub(crate) fn peer_summary_has_digest(
        &self,
        contract: &ContractKey,
        peer: &PeerKey,
        digest: &SummaryDigest,
    ) -> bool {
        // Hash outside the shard guard: a summary can be megabytes.
        self.get_peer_summary(contract, peer)
            .is_some_and(|summary| summary_digest(summary.as_ref()) == *digest)
    }

    /// Get the peer's cached summary for a contract.
    pub fn get_peer_summary(
        &self,
        contract: &ContractKey,
        peer: &PeerKey,
    ) -> Option<StateSummary<'static>> {
        self.interested_peers
            .get(contract)
            .and_then(|entry| entry.get(peer).and_then(|i| i.summary().cloned()))
    }

    /// Non-blocking check for whether `peer` is already known to be converged
    /// with `ours` for `contract`: either its cached summary equals `ours`
    /// byte-for-byte, or the shared delta cache already records an empty-delta
    /// verdict for `(contract, theirs, ours)`.
    ///
    /// Avoids cloning the summary on the hot byte-equal path and drops the
    /// `interested_peers` read guard before probing `delta_cache`.
    pub(crate) fn peer_known_converged_with_summary(
        &self,
        contract: &ContractKey,
        peer: &PeerKey,
        ours: &[u8],
    ) -> bool {
        let their_summary = {
            let Some(entry) = self.interested_peers.get(contract) else {
                return false;
            };
            let Some(summary) = entry.get(peer).and_then(|i| i.summary()) else {
                return false;
            };
            if summary.as_ref() == ours {
                return true;
            }
            summary.clone()
        };
        self.cached_staleness_verdict(contract, their_summary.as_ref(), ours) == Some(false)
    }

    /// Whether we hold a cached summary for `peer` on `contract`, WITHOUT
    /// cloning it.
    ///
    /// [`Self::get_peer_summary`] clones the summary; the broadcast queue only
    /// needs the yes/no answer to predict whether the wire payload will be a
    /// delta or the full state, and it asks once per fan-out TARGET on the
    /// event-loop path, so the clone is pure waste there. This is the same
    /// DashMap read without it.
    pub fn has_peer_summary(&self, contract: &ContractKey, peer: &PeerKey) -> bool {
        self.interested_peers
            .get(contract)
            .is_some_and(|entry| entry.get(peer).is_some_and(|i| i.summary().is_some()))
    }

    /// Bytes of neighbour summaries stored for `contract`, counting each
    /// distinct summary once, read under one shard guard (#5786).
    ///
    /// This is the figure a per-contract memory charge for neighbour summaries
    /// should use (#5779): identical summaries from many neighbours share one
    /// allocation, so summing each record's summary length would overcount.
    /// Excludes the fixed per-record overhead.
    pub(crate) fn distinct_summary_bytes_for(&self, contract: &ContractKey) -> u64 {
        self.interested_peers
            .get(contract)
            .map_or(0, |entry| entry.held_summary_bytes())
    }

    /// Apply the three bounds on neighbour summaries to the contracts this node
    /// hosts (#5647, #5781). Run by `Ring::sweep_expired_hosting` before each
    /// hosting sweep (every 60 s), so the hosting cache never charges bytes
    /// beyond them.
    ///
    /// 1. **Per contract:** a hosted contract has its largest summaries (not
    ///    our own) dropped until its distinct summary bytes are within
    ///    [`summary_cap_for_len`] for each one left. Upserts already refuse a
    ///    summary that would exceed it; this pass catches a cap that shrank
    ///    because our own summary or the node budget did, and over-long
    ///    summaries stored while the contract held little.
    /// 2. **Per peer:** each peer is charged, across hosted contracts, every
    ///    summary it holds that is not our own, split evenly among the peers
    ///    holding the same bytes (rounded up). A peer charged more than
    ///    `share_bytes` has its largest charges dropped. Peers sending the
    ///    same bytes together split the charge but do not escape it.
    /// 3. **Node-wide:** while the counted neighbour-summary bytes of the
    ///    hosted contracts exceed the budget (writes can overshoot it:
    ///    concurrent writers, an old own summary moving into the counted set,
    ///    a budget that shrank), the largest counted summaries of hosted
    ///    contracts are dropped, never our own, in a fixed order (size,
    ///    contract key, bytes). So what the hosting cache charges for
    ///    neighbour summaries is within the budget again after every sweep.
    ///    The write-time check is stricter: it counts every contract,
    ///    including non-hosted ones until #5782's reconciliation drops them.
    ///
    /// Records stay in every case; the cost to the peer is full-state sends
    /// for those contracts until it reports a summary that fits. Contracts
    /// this node does not host are left to #5782's reconciliation. The hosted
    /// keys are collected first and `is_hosted` is called with no shard guard
    /// held, so this never holds an `interested_peers` guard while taking a
    /// hosting lock (the hosting cache takes them in the other order).
    pub(crate) fn enforce_summary_bounds(
        &self,
        share_bytes: u64,
        is_hosted: impl Fn(&ContractKey) -> bool,
    ) -> SummaryBoundTrim {
        let now = self.time_source.now();
        let budget = self.neighbour_summary_budget.load(Ordering::Relaxed);
        let mut trim = SummaryBoundTrim::default();
        let mut keys: Vec<ContractKey> = self.interested_peers.iter().map(|e| *e.key()).collect();
        keys.retain(|key| is_hosted(key));
        // Deterministic order (simulation tests replay it).
        keys.sort_by(|a, b| a.id().as_bytes().cmp(b.id().as_bytes()));

        // 1. Per contract.
        for key in &keys {
            if let Some(mut entry) = self.interested_peers.get_mut(key) {
                let (cleared, bytes) = entry.trim_to_cap(budget, now);
                if cleared > 0 {
                    trim.contracts_over_cap += 1;
                    trim.summaries_cleared += cleared;
                    trim.bytes_cleared = trim.bytes_cleared.saturating_add(bytes);
                }
            }
        }

        // 2. Per peer. Clearing one holder of a shared summary moves its
        // charge onto the remaining holders, who may then be over their own
        // share, so the pass repeats with fresh charges until no peer is over
        // (or `MAX_SHARE_PASSES`, after which the next sweep continues).
        let mut peers_over: HashSet<PeerKey> = HashSet::new();
        for _ in 0..MAX_SHARE_PASSES {
            let mut by_peer: std::collections::HashMap<PeerKey, (u64, Vec<ChargedSummary>)> =
                std::collections::HashMap::new();
            for key in &keys {
                if let Some(entry) = self.interested_peers.get(key) {
                    for (peer, charge, identity) in entry.charged_summaries() {
                        let held = by_peer.entry(peer).or_default();
                        held.0 = held.0.saturating_add(charge);
                        held.1.push((charge, identity, *key));
                    }
                }
            }
            let mut over: Vec<_> = by_peer
                .into_iter()
                .filter(|(_, (total, _))| *total > share_bytes)
                .collect();
            if over.is_empty() {
                break;
            }
            over.sort_by(|a, b| a.0.0.as_bytes().cmp(b.0.0.as_bytes()));
            let mut cleared_this_pass = 0;
            for (peer, (total, held)) in over {
                peers_over.insert(peer.clone());
                let (cleared, bytes, total) =
                    trim_peer_to_share(total, held, share_bytes, |contract, identity| {
                        self.interested_peers
                            .get_mut(contract)
                            .is_some_and(|mut entry| {
                                // Only the exact summary that was counted (the
                                // same allocation); a newer one is judged on a
                                // later pass.
                                entry
                                    .get(&peer)
                                    .and_then(|r| r.summary())
                                    .is_some_and(|s| std::ptr::eq(s, identity.as_ptr()))
                                    && entry.clear_summary(
                                        &peer,
                                        SummaryMissingReason::ClearedOverSizeBound,
                                        now,
                                    )
                            })
                    });
                cleared_this_pass += cleared;
                trim.summaries_cleared += cleared;
                trim.bytes_cleared = trim.bytes_cleared.saturating_add(bytes);
                // debug!, not warn!: a peer that keeps resending would log
                // every sweep. The counters below carry the signal in release
                // builds.
                tracing::debug!(
                    peer = ?peer,
                    share_bytes,
                    held_after = total,
                    "a peer held more neighbour-summary bytes than its share; dropped \
                     its largest summaries (#5781)"
                );
            }
            if cleared_this_pass == 0 {
                break;
            }
        }
        trim.peers_over_share = peers_over.len();
        // 3. Node-wide, over hosted contracts: what the hosting cache charges.
        let mut hosted_counted: u64 = keys
            .iter()
            .filter_map(|key| self.interested_peers.get(key).map(|e| e.counted_bytes()))
            .sum();
        if hosted_counted > budget {
            let mut counted: Vec<(ContractKey, std::sync::Arc<StateSummary<'static>>)> = Vec::new();
            for key in &keys {
                if let Some(entry) = self.interested_peers.get(key) {
                    for summary in entry.counted_summaries() {
                        counted.push((*key, summary));
                    }
                }
            }
            counted.sort_by(|(ka, a), (kb, b)| {
                let (a, b): (&[u8], &[u8]) = (a.as_ref().as_ref(), b.as_ref().as_ref());
                b.len()
                    .cmp(&a.len())
                    .then_with(|| ka.id().as_bytes().cmp(kb.id().as_bytes()))
                    .then_with(|| a.cmp(b))
            });
            for (key, victim) in counted {
                if hosted_counted <= budget {
                    break;
                }
                if let Some(mut entry) = self.interested_peers.get_mut(&key) {
                    let before = entry.counted_bytes();
                    let cleared = entry.clear_allocation(&victim, now);
                    hosted_counted =
                        hosted_counted.saturating_sub(before.saturating_sub(entry.counted_bytes()));
                    if cleared > 0 {
                        trim.node_budget_drops += 1;
                        trim.summaries_cleared += cleared;
                        trim.bytes_cleared = trim
                            .bytes_cleared
                            .saturating_add(victim.as_ref().as_ref().len() as u64);
                    }
                }
            }
        }

        self.summary_bound_trims
            .fetch_add(trim.summaries_cleared, Ordering::Relaxed);
        self.summary_bound_trimmed_bytes
            .fetch_add(trim.bytes_cleared, Ordering::Relaxed);
        trim
    }

    /// Record this node's own summary of `contract` for an existing record set
    /// (#5781), so its summary cap is relative to it, when the caller computed
    /// ours but has no peer summary to store. Creates nothing.
    pub(crate) fn note_own_summary(&self, contract: &ContractKey, ours: &StateSummary<'_>) {
        if let Some(mut entry) = self.interested_peers.get_mut(contract) {
            entry.note_own_summary(ours.as_ref());
        }
    }

    /// Longest summary of `contract` a neighbour can usefully report: a longer
    /// one alone exceeds [`contract_summary_cap`], so it is not stored unless
    /// the contract already holds the same bytes.
    pub(crate) fn neighbour_summary_len_cap(&self, contract: &ContractKey) -> u64 {
        contract_summary_cap(
            self.interested_peers
                .get(contract)
                .and_then(|peers| peers.own_summary_len()),
        )
    }

    /// Install the node-wide neighbour-summary budget (#5781). `Ring` calls
    /// this with a quarter of the hosting resident budget when it attaches
    /// and on every hosting sweep.
    pub(crate) fn set_neighbour_summary_budget(&self, budget: u64) {
        self.neighbour_summary_budget
            .store(budget, Ordering::Relaxed);
    }

    /// The installed node-wide neighbour-summary budget (#5781).
    pub(crate) fn neighbour_summary_budget(&self) -> u64 {
        self.neighbour_summary_budget.load(Ordering::Relaxed)
    }

    /// Install the most summary bytes one peer may be charged for through
    /// writes. `Ring` calls this with the hosting resident budget over
    /// [`PEER_SUMMARY_SHARE_DIVISOR`], whenever it installs the node-wide
    /// budget.
    pub(crate) fn set_peer_summary_share(&self, share: u64) {
        self.peer_summary_share.store(share, Ordering::Relaxed);
    }

    /// The installed per-peer share.
    #[cfg(test)]
    pub(crate) fn peer_summary_share(&self) -> u64 {
        self.peer_summary_share.load(Ordering::Relaxed)
    }

    /// Distinct neighbour-summary bytes held across all contracts, excluding
    /// our own summaries (#5781).
    pub(crate) fn neighbour_summary_bytes(&self) -> u64 {
        self.summary_ledger.total()
    }

    /// Summaries and bytes dropped by [`Self::enforce_summary_bounds`] since
    /// startup, for telemetry (#5781).
    pub(crate) fn summary_bound_trim_totals(&self) -> (u64, u64) {
        (
            self.summary_bound_trims.load(Ordering::Relaxed),
            self.summary_bound_trimmed_bytes.load(Ordering::Relaxed),
        )
    }

    /// Why neighbour summaries were not stored, dropped early or not sent since
    /// startup, for telemetry.
    pub(crate) fn summary_limit_totals(&self) -> SummaryLimitTotals {
        let refused =
            |why: SummaryRefusal| self.summary_refusals[why.index()].load(Ordering::Relaxed);
        SummaryLimitTotals {
            refused_too_long: refused(SummaryRefusal::TooLong),
            refused_peer_share: refused(SummaryRefusal::PeerShare),
            refused_contract_cap: refused(SummaryRefusal::ContractCap),
            refused_node_budget: refused(SummaryRefusal::NodeBudget),
            cleared_for_room: self.summaries_cleared_for_room.load(Ordering::Relaxed),
            room_searches_skipped: self.room_searches_skipped.load(Ordering::Relaxed),
            change_replies_omitted: self.change_summaries_omitted.load(Ordering::Relaxed),
        }
    }

    /// Bytes this node holds to track neighbours' interest in `contract`: a
    /// fixed per-record charge ([`PEER_INTEREST_ENTRY_BYTES`]) for every
    /// neighbour record, plus each distinct cached summary once
    /// ([`Self::distinct_summary_bytes_for`]) (#5647). N neighbours that sent
    /// identical summaries cost one summary's bytes plus N record charges. A
    /// record whose summary counts toward the node budget is also charged its
    /// entry in the ledger's index ([`peer_records::LEDGER_RECORD_BYTES`]).
    ///
    /// This is the part of hosting a contract that varies with the contract and
    /// with how many neighbours follow it, so the hosting cache charges it to
    /// the contract instead of a uniform per-contract estimate. It reads the
    /// canonical `interested_peers` map, so it cannot drift from what is held.
    /// The hosting cache samples this once per 60s sweep.
    pub fn resident_bytes_for(&self, contract: &ContractKey) -> u64 {
        self.interested_peers
            .get(contract)
            .map_or(0, |peers| records_resident_bytes(&peers))
    }

    /// [`Self::resident_bytes_for`] summed over EVERY contract with neighbour
    /// records, hosted or not (#5647). Exported as telemetry beside the hosting
    /// cache's charged figure: the difference is what the node holds for
    /// contracts it does not host, which #5782's reconciliation keeps small.
    /// Walks every record, so it is read on the telemetry cadence only.
    pub fn total_resident_bytes(&self) -> u64 {
        self.interested_peers
            .iter()
            .map(|peers| records_resident_bytes(peers.value()))
            .fold(0u64, u64::saturating_add)
    }

    /// Check if enough time has elapsed to send a proactive summary notification
    /// for this contract. Returns `true` if at least 100ms has passed since the last
    /// notification (or if no notification was ever sent). Updates the timestamp on success.
    ///
    /// This prevents flooding peers with summary notifications when multiple broadcasts
    /// are applied in rapid succession.
    pub fn should_send_summary_notification(&self, contract: &ContractKey) -> bool {
        let mut timestamps = self.summary_notify_timestamps.lock();
        // Sample `now` under the lock and use `peek` (never `get`) so LRU tail
        // order stays monotonically non-decreasing with timestamp order for
        // `sweep_expired_interests`.
        let now = self.time_source.now();
        if let Some(&last) = timestamps.peek(contract) {
            if now.saturating_duration_since(last) < SUMMARY_NOTIFY_MIN_INTERVAL {
                return false;
            }
        }
        timestamps.put(*contract, now);
        true
    }

    /// RESERVE the per-(contract, target) queue-full `ResyncRequest` throttle
    /// window: atomically checks AND records the send under the throttle's own
    /// lock. Returns `Some(deadline)` — where `deadline` is the instant this
    /// reservation window closes (`now + RESYNC_REQUEST_MIN_INTERVAL`) on the
    /// manager's `TimeSource` — when at least [`RESYNC_REQUEST_MIN_INTERVAL`]
    /// has elapsed since the last such request (or none was ever sent), or
    /// `None` when still throttled.
    ///
    /// The `begin`/[`Self::cancel_resync_request`] reservation-commit pair
    /// restores atomicity under the double-gate (#4864 round-6 item 2): recording
    /// under the lock means two concurrent queue-full callbacks for the same
    /// (contract, target) cannot both pass, so they cannot both consume the global
    /// burst and emit duplicates inside the window. If a later gate (the global
    /// per-contract emit cap) then rejects, the caller `cancel`s the reservation
    /// so the window is released — preserving the round-5 improvement that a
    /// globally-suppressed emit does not burn the 30s window.
    ///
    /// The returned deadline lets a caller that performs a bounded retry burst
    /// (the UPDATE queue-full path, #4857/#4862 P2) anchor every retry to THIS
    /// reservation window on the SAME clock the throttle stamped it with, so a
    /// burst can never spill into or overlap the next reservation — keeping the
    /// #4251 steady-state cap rigorous even if the caller's first dispatch
    /// blocked for a large fraction of the window before retrying.
    ///
    /// Issue #4857: a `ContractQueueFull` broadcast drop is silent — the receiver
    /// never applied the delta, but the SENDER cached its own summary as ours on
    /// send-Ok, so it believes we are current and will never re-send the dropped
    /// change. A `ResyncRequest` makes the sender clear that cached summary and
    /// re-send full state. Issue #4251 suppressed the request entirely because
    /// one-per-dropped-delta amplifies into a full-state storm; this gate keeps
    /// the healing signal but bounds it to one per window.
    pub fn begin_resync_request(
        &self,
        contract: &ContractKey,
        target: SocketAddr,
    ) -> Option<Instant> {
        let now = self.time_source.now();
        let key = (*contract, target);
        let mut throttle = self.resync_request_throttle.lock();
        if let Some(&last) = throttle.get(&key) {
            if now.duration_since(last) < RESYNC_REQUEST_MIN_INTERVAL {
                return None;
            }
        }
        throttle.put(key, now);
        Some(now + RESYNC_REQUEST_MIN_INTERVAL)
    }

    /// Whether to ask `target` for its summary of `contract` after its
    /// broadcast named a digest that is not ours. Records the request when it
    /// returns `true`.
    ///
    /// The digest proves that the two sides differ but not how. Usually both
    /// are just mid-update, but the sender may have missed an update that we
    /// believe it holds, and then our next delta to it would leave that update
    /// out. Its summary settles which, through the usual `Summaries` handling.
    pub(crate) fn begin_digest_summary_request(
        &self,
        contract: &ContractKey,
        target: SocketAddr,
    ) -> bool {
        let now = self.time_source.now();
        let mut throttle = self.digest_summary_request_throttle.lock();
        let recent = |at: Option<&Instant>, interval| {
            at.is_some_and(|&last| now.saturating_duration_since(last) < interval)
        };
        if recent(
            throttle.peek(&(*contract, None)),
            DIGEST_SUMMARY_REQUEST_CONTRACT_INTERVAL,
        ) || recent(
            throttle.peek(&(*contract, Some(target))),
            DIGEST_SUMMARY_REQUEST_PEER_INTERVAL,
        ) {
            return false;
        }
        throttle.put((*contract, None), now);
        throttle.put((*contract, Some(target)), now);
        true
    }

    /// Try to reserve a slot for a queue-full-resync retry task (#4862 P1).
    ///
    /// Returns a [`ResyncRetrySlot`] guard (which frees the slot on drop) when
    /// fewer than [`MAX_OUTSTANDING_QUEUE_FULL_RESYNC_RETRIES`] retry tasks are
    /// currently outstanding, or `None` when at cap. This bounds the aggregate
    /// number of concurrent retry tasks node-wide even when the per-(contract,
    /// peer) throttle LRU evicts active reservations under key churn (which would
    /// otherwise let each revisited key spawn another task without bound). When
    /// `None`, the caller skips the retry only — the immediate `ResyncRequest`
    /// still sends. Hard cap (CAS loop): never exceeds the maximum.
    pub(crate) fn try_reserve_resync_retry_slot(&self) -> Option<ResyncRetrySlot> {
        let mut cur = self.resync_retry_slots.load(Ordering::Relaxed);
        loop {
            if cur >= MAX_OUTSTANDING_QUEUE_FULL_RESYNC_RETRIES {
                return None;
            }
            match self.resync_retry_slots.compare_exchange_weak(
                cur,
                cur + 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Some(ResyncRetrySlot(self.resync_retry_slots.clone())),
                Err(actual) => cur = actual,
            }
        }
    }

    /// Current number of outstanding queue-full-resync retry tasks (#4862 P1).
    #[cfg(test)]
    pub(crate) fn outstanding_resync_retries(&self) -> usize {
        self.resync_retry_slots.load(Ordering::Relaxed)
    }

    /// Cancel a reservation made by [`Self::begin_resync_request`]: removes the
    /// just-recorded throttle window for (contract, target) so the sender can
    /// retry as soon as the OTHER gate (the global emit cap) refills, rather than
    /// waiting out the full [`RESYNC_REQUEST_MIN_INTERVAL`] (#4864 round-6 item 2).
    /// Call only after a `begin` that returned `true` whose send was then rejected
    /// downstream.
    pub fn cancel_resync_request(&self, contract: &ContractKey, target: SocketAddr) {
        self.resync_request_throttle
            .lock()
            .pop(&(*contract, target));
    }

    /// Remove all interests for a peer (called on peer disconnect).
    ///
    /// Uses the reverse index for O(1) lookup instead of O(contracts) scan.
    /// Returns the number of contracts from which the peer was actually removed.
    ///
    /// # Concurrency
    ///
    /// This is a *secondary-origin* remover: it starts from the
    /// `peer_contracts` reverse index. It does NOT remove the
    /// `peer_contracts` entry up front and then mutate `interested_peers`
    /// directly — that older shape had a bidirectional-consistency race
    /// (issue #4174): a concurrent `register_peer_interest(C, peer, ..)`
    /// running between the up-front `peer_contracts.remove` and the
    /// per-contract `interested_peers` mutation could re-insert `peer`
    /// into both maps, after which this method would strip `peer` from
    /// `interested_peers[C]` while leaving the reverse entry in
    /// `peer_contracts[peer]` behind.
    ///
    /// Instead it merely *snapshots* the contract set and delegates each
    /// per-contract cleanup to `remove_peer_interest`, which holds the
    /// `interested_peers[contract]` shard guard across the matching
    /// `peer_contracts` update — so every per-contract removal is
    /// atomic and the invariant
    /// `peer ∈ peer_contracts[peer] ⇔ peer ∈ interested_peers[contract]`
    /// is preserved even under a concurrent re-registration.
    pub fn remove_all_peer_interests(&self, peer: &PeerKey) -> usize {
        self.remove_all_peer_interests_for(peer, InterestRemovalCause::Unknown)
    }

    fn remove_all_peer_interests_for(&self, peer: &PeerKey, cause: InterestRemovalCause) -> usize {
        // Snapshot the contracts this peer is interested in WITHOUT
        // removing the reverse-index entry — `remove_peer_interest`
        // owns the `peer_contracts` update for each contract so the
        // two maps stay consistent (issue #4174).
        let contracts: Vec<ContractKey> = self
            .peer_contracts
            .get(peer)
            .map(|entry| entry.value().iter().cloned().collect())
            .unwrap_or_default();

        // Delegate each per-contract cleanup to `remove_peer_interest`,
        // which atomically updates both `interested_peers` and
        // `peer_contracts` under the contract's shard guard and also
        // runs `cleanup_contract_if_no_interest`. Count only the
        // contracts from which the peer was actually removed (a
        // concurrent `remove_peer_interest` for the same pair may have
        // already cleared an entry between the snapshot and here).
        let removed_count = contracts
            .iter()
            .filter(|contract| self.remove_peer_interest_for(contract, peer, cause))
            .count();

        // Futile-repair detector (`crate::ring::futile_repair`). The edge's
        // state dies with the peer's interest state: drop the peer's entire
        // bucket so no attempts or quarantines outlive a departed peer or leak
        // orphaned entries for contracts removed earlier. Deliberately hooked
        // HERE and not in the per-contract `remove_peer_interest`, so ordinary
        // interest churn (`ChangeInterests`) does not discard active streaks or
        // quarantines.
        self.futile_repair.discard_peer(peer);
        self.evict_peer_interest_hash_cache(peer);

        if removed_count > 0 {
            tracing::debug!(removed_count, "Removed peer interests on disconnect");
        }

        removed_count
    }

    /// Schedule deferred removal of a peer's interests after a grace period.
    ///
    /// Instead of immediately wiping interests on disconnect, this records a deadline.
    /// The sweep task will execute the actual removal after the grace period expires.
    /// If the peer reconnects before the deadline (via `cancel_deferred_removal`),
    /// interests are preserved — avoiding permanent interest loss during connection blips.
    pub fn schedule_deferred_removal(&self, peer: &PeerKey) {
        let deadline = self.time_source.now() + INTEREST_DISCONNECT_GRACE_PERIOD;
        self.pending_removals.insert(peer.clone(), deadline);
        tracing::debug!(
            peer = %peer.0,
            grace_secs = INTEREST_DISCONNECT_GRACE_PERIOD.as_secs(),
            "Scheduled deferred interest removal"
        );
    }

    /// Cancel a pending deferred removal for a reconnecting peer.
    ///
    /// Returns true if a pending removal was cancelled (peer reconnected in time).
    pub fn cancel_deferred_removal(&self, peer: &PeerKey) -> bool {
        let cancelled = self.pending_removals.remove(peer).is_some();
        if cancelled {
            tracing::debug!(
                peer = %peer.0,
                "Cancelled deferred interest removal — peer reconnected"
            );
        }
        cancelled
    }

    /// Execute any deferred removals whose grace period has expired.
    ///
    /// Called by the sweep task alongside expired-interest cleanup.
    /// Returns the number of peers whose interests were removed.
    pub fn execute_pending_removals(&self) -> usize {
        let now = self.time_source.now();
        let expired_peers: Vec<PeerKey> = self
            .pending_removals
            .iter()
            .filter(|entry| now >= *entry.value())
            .map(|entry| entry.key().clone())
            .collect();

        let mut executed = 0;
        for peer in &expired_peers {
            // Atomically remove from pending_removals. If `cancel_deferred_removal`
            // already removed it (peer reconnected between collect and here), skip
            // the interest removal to avoid a TOCTOU race.
            if self.pending_removals.remove(peer).is_some() {
                let removed =
                    self.remove_all_peer_interests_for(peer, InterestRemovalCause::DisconnectGrace);
                tracing::info!(
                    peer = %peer.0,
                    removed_interests = removed,
                    "Executed deferred interest removal — peer did not reconnect"
                );
                executed += 1;
            }
        }
        executed
    }

    /// Register local interest in a contract (for tracking our reasons).
    ///
    /// Currently unused inside the workspace but kept `pub` for external
    /// consumers; same lock-across-index discipline as
    /// [`Self::register_local_hosting`] applies so the method is not a
    /// PR #4129–shaped race footgun.
    pub fn register_local_interest(&self, contract: &ContractKey) -> &Self {
        self.reset_reconcile_wait(contract);
        let entry = self.local_interests.entry(*contract).or_default();
        self.index_contract_hash(contract);
        drop(entry);
        self
    }

    /// Register that we're hosting a contract locally.
    /// Returns true if this caused us to become interested (wasn't interested before).
    pub fn register_local_hosting(&self, contract: &ContractKey) -> bool {
        self.reset_reconcile_wait(contract);
        // Hold the `local_interests` shard guard across `index_contract_hash`
        // so a concurrent `remove_local_client` / `unregister_local_hosting`
        // for the last reason cannot run its cleanup (unindex no-op) before
        // we index, leaving a zombie entry in `contract_hash_index`.
        let mut entry = self.local_interests.entry(*contract).or_default();
        let was_interested = entry.is_interested();
        entry.hosting = true;
        self.index_contract_hash(contract);
        drop(entry);
        !was_interested
    }

    /// Whether this node is registered as hosting `contract`
    /// ([`Self::register_local_hosting`]), whatever else it is interested for.
    pub(crate) fn is_registered_host(&self, contract: &ContractKey) -> bool {
        self.local_interests
            .get(contract)
            .is_some_and(|entry| entry.hosting)
    }

    /// Unregister that we're hosting a contract locally.
    /// Returns true if this caused us to lose interest (no other reasons remain).
    pub fn unregister_local_hosting(&self, contract: &ContractKey) -> bool {
        self.reset_reconcile_wait(contract);
        self.clear_local_hosting_flag(contract)
    }

    /// The body of [`Self::unregister_local_hosting`] without restarting
    /// reconciliation's wait, for reconciliation's own flag clear: restarting
    /// the wait there would read as a concurrent change and stop the pass
    /// dropping the records it just made eligible (#5782).
    fn clear_local_hosting_flag(&self, contract: &ContractKey) -> bool {
        if let Some(mut entry) = self.local_interests.get_mut(contract) {
            entry.hosting = false;
            let lost_interest = !entry.is_interested();
            if lost_interest {
                drop(entry);
                // Remove only if still uninterested: a concurrent add_* between
                // dropping the guard and here must not be deleted, and then
                // interest was not lost, so report false and the caller sends
                // no retraction (#5780).
                let removed = self
                    .local_interests
                    .remove_if(contract, |_, v| !v.is_interested())
                    .is_some();
                // Clean up hash index if no interest remains
                self.cleanup_contract_if_no_interest(contract);
                return removed;
            }
            lost_interest
        } else {
            false
        }
    }

    /// Add a local client subscription.
    /// Returns true if this caused us to become interested.
    pub fn add_local_client(&self, contract: &ContractKey) -> bool {
        self.reset_reconcile_wait(contract);
        // Same lock-across-index discipline as `register_local_hosting`:
        // hold the `local_interests` shard guard across
        // `index_contract_hash` to prevent a concurrent
        // `remove_local_client` from unindexing-before-we-index.
        let mut entry = self.local_interests.entry(*contract).or_default();
        let became_interested = entry.add_client();
        self.index_contract_hash(contract);
        drop(entry);
        became_interested
    }

    /// Remove a local client subscription.
    /// Returns true if this caused us to lose interest.
    pub fn remove_local_client(&self, contract: &ContractKey) -> bool {
        self.reset_reconcile_wait(contract);
        if let Some(mut entry) = self.local_interests.get_mut(contract) {
            let lost_interest = entry.remove_client();
            if lost_interest {
                drop(entry);
                // Remove only if still uninterested: a concurrent add_* between
                // dropping the guard and here must not be deleted, and then
                // interest was not lost, so report false and the caller sends
                // no retraction (#5780).
                let removed = self
                    .local_interests
                    .remove_if(contract, |_, v| !v.is_interested())
                    .is_some();
                // Clean up hash index if no interest remains
                self.cleanup_contract_if_no_interest(contract);
                return removed;
            }
            lost_interest
        } else {
            false
        }
    }

    /// Add a downstream subscriber.
    /// Returns true if this caused us to become interested.
    pub fn add_downstream_subscriber(&self, contract: &ContractKey) -> bool {
        self.reset_reconcile_wait(contract);
        // Same lock-across-index discipline as `register_local_hosting`.
        let mut entry = self.local_interests.entry(*contract).or_default();
        let became_interested = entry.add_downstream();
        self.index_contract_hash(contract);
        drop(entry);
        became_interested
    }

    /// Remove a downstream subscriber.
    /// Returns true if this caused us to lose interest.
    pub fn remove_downstream_subscriber(&self, contract: &ContractKey) -> bool {
        self.reset_reconcile_wait(contract);
        if let Some(mut entry) = self.local_interests.get_mut(contract) {
            let lost_interest = entry.remove_downstream();
            if lost_interest {
                drop(entry);
                // Remove only if still uninterested: a concurrent add_* between
                // dropping the guard and here must not be deleted, and then
                // interest was not lost, so report false and the caller sends
                // no retraction (#5780).
                let removed = self
                    .local_interests
                    .remove_if(contract, |_, v| !v.is_interested())
                    .is_some();
                // Clean up hash index if no interest remains
                self.cleanup_contract_if_no_interest(contract);
                return removed;
            }
            lost_interest
        } else {
            false
        }
    }

    /// Mirror a subscriber-primary eviction that tore down a still-in-use
    /// contract's hosting subscription state (#4642 invariant 3, PR #4734).
    ///
    /// The `InterestManager` lives on `OpManager`, NOT on `HostingManager`, so
    /// when `HostingManager::teardown_evicted_in_use_contract` clears the
    /// hosting maps (`downstream_subscribers` + `client_subscriptions`) the
    /// eviction CONSUMER must replay the identical removals here or ghost
    /// `interested_peers` / `peer_contracts` / `local_client_count` entries
    /// survive. Those ghosts are load-bearing — they drive UPDATE broadcast
    /// targeting (`get_interested_peers`) and upstream interest counts — and do
    /// NOT self-heal, because the reconcilers iterate the very hosting maps the
    /// teardown just emptied.
    ///
    /// Mirrors, exactly:
    /// - `handle_unsubscribe_inbound` per downstream peer: `remove_peer_interest`
    ///   (clears `interested_peers` / `peer_contracts`) + `remove_downstream_subscriber`
    ///   (decrements the local `downstream_subscriber_count`).
    /// - the client-disconnect path for the WebSocket clients' one interest
    ///   refcount: `remove_local_client` (decrements `local_client_count`).
    ///
    /// Idempotent and safe on an already-clean contract (each removal is a
    /// no-op when absent).
    pub fn remove_evicted_in_use(
        &self,
        contract: &ContractKey,
        downstream_peers: &[PeerKey],
        client_interest_count: usize,
    ) {
        for peer in downstream_peers {
            self.remove_peer_interest_for(contract, peer, InterestRemovalCause::Eviction);
            self.remove_downstream_subscriber(contract);
        }
        for _ in 0..client_interest_count {
            self.remove_local_client(contract);
        }
    }

    /// Get or create local interest entry, returning mutable reference.
    /// Every call, a read included, restarts reconciliation's wait (#5782),
    /// so polling it keeps the contract's records from being dropped; use
    /// [`Self::has_local_interest`] to read.
    pub fn with_local_interest<F, R>(&self, contract: &ContractKey, f: F) -> R
    where
        F: FnOnce(&mut LocalInterest) -> R,
    {
        self.reset_reconcile_wait(contract);
        let mut entry = self.local_interests.entry(*contract).or_default();
        f(entry.value_mut())
    }

    /// Check if we have any local interest in a contract.
    pub fn has_local_interest(&self, contract: &ContractKey) -> bool {
        self.local_interests
            .get(contract)
            .map(|entry| entry.is_interested())
            .unwrap_or(false)
    }

    /// Count contracts backed by *real demand*: a local client subscription or
    /// a downstream subscriber. This deliberately EXCLUDES the cache-only
    /// `hosting` reason, so it does not grow with the hosting cache.
    ///
    /// This is the denominator for the #3763 no-storm invariant: renewal /
    /// subscription volume must scale with active demand, not with cache size.
    /// `LocalInterest::is_interested()` (which folds in `hosting`) is the wrong
    /// signal for that check — see the sim assertions in
    /// `simulation_integration.rs` and the unit test
    /// `test_contracts_needing_renewal_bounded_by_active_interest`.
    ///
    /// Test/sim-only accessor (reached via `Ring::active_demand_count`).
    #[cfg(any(test, feature = "testing"))]
    pub fn active_demand_count(&self) -> usize {
        self.local_interests
            .iter()
            .filter(|entry| {
                let li = entry.value();
                li.local_client_count > 0 || li.downstream_subscriber_count > 0
            })
            .count()
    }

    /// Remove local interest entry if no longer interested.
    pub fn cleanup_local_interest(&self, contract: &ContractKey) {
        if let Some(entry) = self.local_interests.get(contract) {
            if !entry.is_interested() {
                drop(entry);
                // Conditional: a concurrent add_* after the guard drop must not
                // be deleted (#5780).
                self.local_interests
                    .remove_if(contract, |_, v| !v.is_interested());
            }
        }
    }

    /// Sweep expired peer interests.
    ///
    /// Returns list of (contract, peer) pairs that were removed.
    pub fn sweep_expired_interests(&self) -> Vec<(ContractKey, PeerKey)> {
        let now = self.time_source.now();
        let mut expired = Vec::new();

        // Collect and sort contracts for deterministic iteration order
        let mut contracts: Vec<(ContractKey, Vec<PeerKey>)> = self
            .interested_peers
            .iter()
            .map(|entry| {
                let expired_peers = entry
                    .value()
                    .iter()
                    .filter(|(_, interest)| interest.is_expired_at(now))
                    .map(|(peer, _)| peer.clone())
                    .collect();
                (*entry.key(), expired_peers)
            })
            .collect();
        contracts.sort_by(|(a, _), (b, _)| a.id().as_bytes().cmp(b.id().as_bytes()));

        for (contract, mut peers_to_remove) in contracts {
            // Sort peers for deterministic iteration order
            peers_to_remove.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));

            for peer in peers_to_remove {
                expired.push((contract, peer));
            }
        }

        // Remove expired entries
        for (contract, peer) in &expired {
            self.remove_peer_interest_for(contract, peer, InterestRemovalCause::TtlExpiry);
        }

        // Prune expired proactive summary-notification throttle entries from
        // the LRU tail. Safe because `should_send_summary_notification` samples
        // `now` while holding this mutex and uses `peek` (non-promoting) on
        // throttled hits, so LRU order matches insertion timestamp order.
        {
            let mut timestamps = self.summary_notify_timestamps.lock();
            while let Some((_, &ts)) = timestamps.peek_lru() {
                if now.saturating_duration_since(ts) >= SUMMARY_NOTIFY_MIN_INTERVAL {
                    timestamps.pop_lru();
                } else {
                    break;
                }
            }
        }

        if !expired.is_empty() {
            tracing::debug!(
                expired_count = expired.len(),
                "Interest sweep: removed expired entries"
            );
        }

        expired
    }

    /// Start the background sweep task for expired peer interests.
    ///
    /// This spawns a task that runs periodically to clean up expired entries.
    /// Should be called once after the interest manager is set up.
    ///
    /// Note: The sweep interval uses real time (tokio::time) for scheduling,
    /// but expiration checking uses the TimeSource. In tests, manually call
    /// `sweep_expired_interests()` after advancing mock time.
    pub fn start_sweep_task(manager: std::sync::Arc<Self>) -> tokio::task::JoinHandle<()>
    where
        T: Send + Sync + 'static,
    {
        GlobalExecutor::spawn(Self::sweep_task(manager))
    }

    /// Background task to sweep expired peer interests.
    async fn sweep_task(manager: std::sync::Arc<Self>)
    where
        T: Send + Sync + 'static,
    {
        // Add random initial delay to prevent synchronized sweeps across peers
        let initial_delay = Duration::from_secs(GlobalRng::random_range(10u64..=30u64));
        tokio::time::sleep(initial_delay).await;

        let mut interval = tokio::time::interval(INTEREST_SWEEP_INTERVAL);
        interval.tick().await; // Skip first immediate tick
        // The sweep keeps tokio's default `Burst` (reconciliation is written
        // around it, #5782), so passes can run back to back after a stall.
        // `subscription_health_snapshot` bypasses the telemetry rate limit
        // (#6001), so only its emission is bounded; every pass still sweeps.
        let mut health_event_guard =
            crate::tracing::telemetry::PeriodicEmissionGuard::half_of(INTEREST_SWEEP_INTERVAL);

        loop {
            interval.tick().await;

            // Execute any deferred removals whose grace period has expired
            manager.execute_pending_removals();

            // Capture stats before sweep for the health snapshot
            let stats = manager.stats();
            let expired = manager.sweep_expired_interests();

            if !expired.is_empty() {
                tracing::info!(
                    expired_count = expired.len(),
                    "Interest sweep: cleaned up expired peer interests"
                );

                // Emit per-entry expiration telemetry
                for (contract, peer) in &expired {
                    crate::tracing::telemetry::send_standalone_event(
                        "interest_expired",
                        serde_json::json!({
                            "contract": contract.to_string(),
                            "peer": peer.0.to_string(),
                        }),
                    );
                }
            }

            // Emit periodic health snapshot
            if health_event_guard.should_emit(tokio::time::Instant::now()) {
                crate::tracing::telemetry::send_standalone_event(
                    "subscription_health_snapshot",
                    serde_json::json!({
                        "contracts_with_interests": stats.total_contracts,
                        "total_interest_entries": stats.total_peer_interests,
                        "expired_this_sweep": expired.len(),
                    }),
                );
            }
        }
    }

    /// Index a contract by its hash for fast lookup, maintaining
    /// `local_interest_digest` atomically under the shard guard.
    fn index_contract_hash(&self, contract: &ContractKey) {
        let hash = contract_hash(contract);
        let h64 = interest_hash_digest64(hash);
        match self.contract_hash_index.entry(hash) {
            dashmap::mapref::entry::Entry::Occupied(mut occ) => {
                if !occ.get().contains(contract) {
                    occ.get_mut().push(*contract);
                }
            }
            dashmap::mapref::entry::Entry::Vacant(vac) => {
                // Lock order: hold the DashMap shard guard (`vac`) while
                // acquiring `local_interest_digest` BEFORE `vac.insert(...)`
                // drops it, preventing concurrent remove/insert count drift.
                let mut state = self.local_interest_digest.lock();
                let _guard = vac.insert(vec![*contract]);
                state.0 ^= h64;
                state.1 += 1;
            }
        }
    }

    /// Remove a contract from the hash index, maintaining
    /// `local_interest_digest` atomically under the shard guard.
    fn unindex_contract_hash(&self, contract: &ContractKey) {
        let hash = contract_hash(contract);
        let h64 = interest_hash_digest64(hash);
        if let dashmap::mapref::entry::Entry::Occupied(mut occ) =
            self.contract_hash_index.entry(hash)
        {
            occ.get_mut().retain(|c| c != contract);
            if occ.get().is_empty() {
                // Acquire `local_interest_digest` BEFORE `occ.remove()` drops
                // the DashMap shard guard so removal + digest/count update
                // stay atomic against concurrent insertions of the same hash.
                let mut state = self.local_interest_digest.lock();
                occ.remove();
                state.0 ^= h64;
                state.1 = state.1.saturating_sub(1);
            }
        }
    }

    /// Restart the reconciliation wait for `contract` (#5780): any change in
    /// local interest, or an upstream registration, means it was hosted or
    /// used after a pass last looked. Called before the caller takes any other
    /// guard. Lock order: a reconciliation pass reads `reconcile_candidates`
    /// while holding an `interested_peers` shard guard
    /// ([`Self::remove_peer_interest_if`]), so no code may hold a
    /// `reconcile_candidates` guard while taking an `interested_peers` one.
    fn reset_reconcile_wait(&self, contract: &ContractKey) {
        self.reconcile_candidates.remove(contract);
    }

    /// Contracts from which reconciliation has dropped neighbour records since
    /// startup (#5780), counting a contract once per pass that dropped any of
    /// its records, including a pass cut short by a re-host.
    pub(crate) fn reconcile_contracts_dropped_total(&self) -> u64 {
        self.reconcile_contracts_dropped_total
            .load(Ordering::Relaxed)
    }

    /// Drop neighbour interest records for contracts this node neither hosts
    /// nor uses (#5780). Run by the ring's 60s hosting sweep, which supplies
    /// the hosting facts as closures.
    ///
    /// Each pass examines up to [`MAX_RECONCILE_KEYS_PER_PASS`] tracked
    /// contracts, in contract-id order from where the previous pass stopped.
    /// It records when each was first seen neither hosted nor in use. Once
    /// that has lasted [`RECONCILE_MIN_UNUSED_AGE`] with no change in local
    /// interest, it clears a stale local-hosting flag (reported in
    /// [`ReconcileOutcome::hosting_flags_cleared`]), reports the contract for
    /// advertisement retraction on every such pass, and, if nothing else keeps
    /// a local interest in the contract (a local client or delegate, a
    /// downstream subscriber), drops every neighbour record. That also
    /// unindexes the contract, so the heartbeat stops advertising it. A
    /// contract this node holds its own lease toward (`holds_lease`) is left
    /// alone, flag, records and advertisement, until the lease lapses.
    ///
    /// The tracked set is the contracts with interest records or local
    /// interest plus `advertised` (this node's co-host advertisements), so an
    /// advertisement with nothing else left to keep its contract tracked is
    /// still retracted, however the lease or the records ended.
    ///
    /// Why level-triggered: neighbour records used to outlive eviction because
    /// the contract stayed in `contract_hash_index` while any record existed,
    /// so our heartbeat kept advertising it and neighbours kept refreshing the
    /// records. Several paths create records without a hosting check, so a
    /// cleanup run only when interest ends can be undone by a registration
    /// already in flight. Re-checking every pass, waiting out
    /// [`RECONCILE_MIN_UNUSED_AGE`], and re-checking hosted, in-use, local
    /// interest and this node's own lease before each record is dropped covers
    /// those paths; the record's removal also re-checks, under its shard
    /// guard, that the wait has not restarted. Hosting and use are read
    /// through closures, so they are not atomic with a concurrent re-host; a
    /// neighbour registration that lands after its record is dropped is
    /// restored by the next heartbeat (as non-upstream) or renewal.
    /// A re-host that lands while the stale flag is being cleared is caught by
    /// a check after the clear, which puts the flag back and reports nothing.
    pub(crate) fn reconcile_with_hosting(
        &self,
        advertised: &[ContractKey],
        is_hosted: impl Fn(&ContractKey) -> bool,
        in_use: impl Fn(&ContractKey) -> bool,
        holds_lease: impl Fn(&ContractKey) -> bool,
    ) -> ReconcileOutcome {
        let mut outcome = ReconcileOutcome::default();
        let now = self.time_source.now();
        let by_id = |a: &ContractKey, b: &ContractKey| a.id().as_bytes().cmp(b.id().as_bytes());

        let mut tracked: Vec<ContractKey> = self
            .interested_peers
            .iter()
            .map(|e| *e.key())
            .chain(self.local_interests.iter().map(|e| *e.key()))
            .chain(advertised.iter().copied())
            .collect();
        // Deduplicated by instance id, so which of two same-id keys survives
        // is unspecified: keys in the outcome identify a contract by id only
        // (retraction, interest change, unindex) and must not be used to load
        // code.
        tracked.sort_unstable_by(by_id);
        tracked.dedup_by(|a, b| a.id() == b.id());

        // Forget contracts that are no longer tracked at all.
        let untracked: Vec<ContractKey> = self
            .reconcile_candidates
            .iter()
            .map(|e| *e.key())
            .filter(|key| tracked.binary_search_by(|t| by_id(t, key)).is_err())
            .collect();
        for key in &untracked {
            self.reconcile_candidates.remove(key);
        }

        // Resume after the last contract the previous pass examined, wrapping.
        let start = match *self.reconcile_cursor.lock() {
            Some(last) => tracked.partition_point(|t| by_id(t, &last).is_le()),
            None => 0,
        };
        let window: Vec<ContractKey> = tracked[start..]
            .iter()
            .chain(tracked[..start].iter())
            .take(MAX_RECONCILE_KEYS_PER_PASS)
            .copied()
            .collect();
        *self.reconcile_cursor.lock() = window.last().copied();

        for key in window {
            if is_hosted(&key) || in_use(&key) {
                self.reconcile_candidates.remove(&key);
                continue;
            }
            let first_seen = *self.reconcile_candidates.entry(key).or_insert(now);
            if now.saturating_duration_since(first_seen) < RECONCILE_MIN_UNUSED_AGE {
                continue;
            }
            if holds_lease(&key) {
                // This node's own lease is live (#5782): a subscribe may still
                // be fetching the body, it needs the upstream record and the
                // interest it announced, and the retraction would refuse. The
                // lease is not demand and is renewed only for demand, so it
                // lapses within one lease period; the contract is handled on
                // the first pass after that.
                continue;
            }
            if self.is_registered_host(&key) && !is_hosted(&key) {
                let lost = self.clear_local_hosting_flag(&key);
                if is_hosted(&key) {
                    // Re-hosted between the check and the clear: put the flag
                    // back and report nothing (#5782).
                    self.register_local_hosting(&key);
                } else {
                    outcome.hosting_flags_cleared.push(key);
                    if lost {
                        outcome.interest_lost.push(key);
                    }
                }
            }
            // No hosting re-check here: the retraction re-checks hosting, use
            // and lease itself, after removing the advertisement entry.
            outcome.advertisements_to_retract.push(key);
            let peers: Vec<PeerKey> = match self.interested_peers.get(&key) {
                Some(entry) => entry.keys().cloned().collect(),
                None => {
                    self.reconcile_candidates.remove(&key);
                    continue;
                }
            };
            let mut dropped = 0;
            for peer in peers {
                // Checked per record, so local interest (a client, delegate or
                // downstream subscriber), a re-host, a lease, or anything that
                // restarted the wait (an upstream registration by a subscribe
                // starting) that lands mid-loop stops the drop.
                // `has_local_interest` backstops a local-interest writer that
                // does not restart the wait; every current one does.
                if self.has_local_interest(&key)
                    || is_hosted(&key)
                    || in_use(&key)
                    || holds_lease(&key)
                {
                    break;
                }
                // The wait check runs under the record's shard guard, so a
                // subscribe refreshing this very record cannot slip between
                // the check and the removal.
                let wait_unchanged =
                    || self.reconcile_candidates.get(&key).map(|seen| *seen) == Some(first_seen);
                match self.remove_peer_interest_if(
                    &key,
                    &peer,
                    InterestRemovalCause::Eviction,
                    wait_unchanged,
                ) {
                    None => break,
                    Some(true) => dropped += 1,
                    Some(false) => {}
                }
            }
            if dropped > 0 {
                outcome.contracts_dropped += 1;
                outcome.records_dropped += dropped;
                self.reconcile_contracts_dropped_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            if !self.interested_peers.contains_key(&key) {
                self.reconcile_candidates.remove(&key);
            }
        }
        outcome
    }

    /// Clean up hash index for a contract if there's no remaining interest.
    /// Called after removing peer or local interest.
    fn cleanup_contract_if_no_interest(&self, contract: &ContractKey) {
        let has_peer_interest = self.interested_peers.contains_key(contract);
        let has_local_interest = self.has_local_interest(contract);

        if !has_peer_interest && !has_local_interest {
            self.unindex_contract_hash(contract);
            // Clean up summary notification timestamp when no interest remains
            self.summary_notify_timestamps.lock().pop(contract);
        }
    }

    /// Look up contracts by hash. Returns all contracts that hash to this value
    /// (handles collisions by returning multiple candidates).
    pub fn lookup_by_hash(&self, hash: u32) -> Vec<ContractKey> {
        self.contract_hash_index
            .get(&hash)
            .as_deref()
            .cloned()
            .unwrap_or_default()
    }

    /// Get all contract hashes we're interested in.
    ///
    /// Uses the existing hash index for O(1) access - no rehashing needed.
    pub fn get_all_interest_hashes(&self) -> Vec<u32> {
        let mut hashes: Vec<u32> = self.contract_hash_index.iter().map(|e| *e.key()).collect();
        // Sort for deterministic ordering (critical for simulation tests)
        hashes.sort_unstable();
        hashes
    }

    /// Live `(xor_digest, unique_hash_count)` over our current interest hash
    /// index in O(1) (#5157). Used per-peer inside `interest_heartbeat` so
    /// interest churn during the 5-minute spread loop never sends a stale
    /// cycle-start digest.
    pub(crate) fn current_interest_hashes_digest(&self) -> (u64, u32) {
        let state = self.local_interest_digest.lock();
        (state.0, u32::try_from(state.1).unwrap_or(u32::MAX))
    }

    /// Immediately evict `peer`'s cached interest-hash digest view and
    /// per-peer digest/request rate-limit entries (#5157). Called both on
    /// immediate disconnect (`on_ring_connection_lost`) and on deferred
    /// interest removal (`remove_all_peer_interests_for`).
    pub(crate) fn evict_peer_interest_hash_cache(&self, peer: &PeerKey) {
        self.peer_interest_hashes.lock().pop(peer);
        self.interests_request_throttle.lock().pop(peer);
        self.interests_digest_throttle.lock().pop(peer);
    }

    fn note_peer_interest_hashes_over_cap(&self, peer: &PeerKey, offered: usize) {
        let count = self
            .peer_interest_hashes_over_cap
            .fetch_add(1, Ordering::Relaxed)
            + 1;
        if count.is_power_of_two() {
            tracing::info!(
                peer = %peer.0,
                offered,
                cap = MAX_CACHED_INTEREST_HASHES_PER_PEER,
                over_cap_events = count,
                "InterestSync: peer interest hash set exceeded digest cache cap; falling back to full Interests (logged at power-of-two counts)"
            );
        }
    }

    /// Record the full interest hash set received from `peer` in an
    /// `InterestMessage::Interests` message so subsequent `InterestsDigest`
    /// heartbeats can verify agreement in O(1) (#5157).
    ///
    /// Rejects raw slices exceeding `MAX_CACHED_INTEREST_HASHES_PER_PEER` in
    /// O(1) before allocating or iterating so a large duplicate-padded message
    /// cannot burn CPU or RAM. Over-cap peers have any stale view popped so
    /// future digest checks fail safe by requesting full `Interests`.
    pub(crate) fn record_peer_interest_hashes(&self, peer: &PeerKey, hashes: &[u32]) {
        if hashes.len() > MAX_CACHED_INTEREST_HASHES_PER_PEER {
            self.peer_interest_hashes.lock().pop(peer);
            self.note_peer_interest_hashes_over_cap(peer, hashes.len());
            return;
        }
        let mut sorted = hashes.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        let view = Arc::new(PeerInterestHashView::from_sorted_unique(sorted));
        let mut cache = self.peer_interest_hashes.lock();
        if !cache.would_admit(&view) {
            cache.pop(peer);
            drop(cache);
            self.note_peer_interest_hashes_over_cap(peer, view.hashes.len());
            return;
        }
        cache.put(peer.clone(), view);
    }

    /// Incrementally apply a `ChangeInterests` delta to our cached hash view
    /// for `peer`, if one is already cached (#5157).
    ///
    /// Does not create a partial entry for an uncached peer: until a full
    /// `Interests` snapshot seeds the cache, `InterestsDigest` must miss and
    /// request one. Removals are applied BEFORE additions (added-wins on a
    /// hash listed in both, matching `node.rs`'s `ChangeInterests` handler),
    /// and raw slice lengths are capped in O(1) before locking or allocating.
    pub(crate) fn apply_peer_interest_changes(
        &self,
        peer: &PeerKey,
        added: &[u32],
        removed: &[u32],
    ) {
        if added.len() > MAX_CACHED_INTEREST_HASHES_PER_PEER
            || removed.len() > MAX_CACHED_INTEREST_HASHES_PER_PEER
        {
            self.peer_interest_hashes.lock().pop(peer);
            self.note_peer_interest_hashes_over_cap(peer, added.len().max(removed.len()));
            return;
        }
        let mut removed_sorted = removed.to_vec();
        removed_sorted.sort_unstable();
        removed_sorted.dedup();
        let mut added_sorted = added.to_vec();
        added_sorted.sort_unstable();
        added_sorted.dedup();

        let mut cache = self.peer_interest_hashes.lock();
        let Some(existing) = cache.get(peer).cloned() else {
            return;
        };

        // Apply removals first, then union additions (sorted merge -> exact
        // added-wins semantics matching `node.rs` and capacity-neutral swaps).
        let mut after_remove = Vec::with_capacity(existing.hashes.len());
        let (mut i, mut r) = (0usize, 0usize);
        let old = existing.hashes();
        while i < old.len() {
            while r < removed_sorted.len() && removed_sorted[r] < old[i] {
                r += 1;
            }
            if r < removed_sorted.len() && removed_sorted[r] == old[i] {
                r += 1;
            } else {
                after_remove.push(old[i]);
            }
            i += 1;
        }

        let mut merged = Vec::with_capacity(
            after_remove
                .len()
                .saturating_add(added_sorted.len())
                .min(MAX_CACHED_INTEREST_HASHES_PER_PEER),
        );
        let (mut a, mut b) = (0usize, 0usize);
        while a < after_remove.len() && b < added_sorted.len() {
            if merged.len() >= MAX_CACHED_INTEREST_HASHES_PER_PEER {
                cache.pop(peer);
                drop(cache);
                self.note_peer_interest_hashes_over_cap(
                    peer,
                    after_remove.len().saturating_add(added_sorted.len()),
                );
                return;
            }
            match after_remove[a].cmp(&added_sorted[b]) {
                std::cmp::Ordering::Less => {
                    merged.push(after_remove[a]);
                    a += 1;
                }
                std::cmp::Ordering::Greater => {
                    merged.push(added_sorted[b]);
                    b += 1;
                }
                std::cmp::Ordering::Equal => {
                    merged.push(after_remove[a]);
                    a += 1;
                    b += 1;
                }
            }
        }
        let tail_len = (after_remove.len() - a) + (added_sorted.len() - b);
        if merged.len().saturating_add(tail_len) > MAX_CACHED_INTEREST_HASHES_PER_PEER {
            cache.pop(peer);
            drop(cache);
            self.note_peer_interest_hashes_over_cap(peer, merged.len().saturating_add(tail_len));
            return;
        }
        merged.extend_from_slice(&after_remove[a..]);
        merged.extend_from_slice(&added_sorted[b..]);

        let new_view = Arc::new(PeerInterestHashView::from_sorted_unique(merged));
        if !cache.would_admit(&new_view) {
            cache.pop(peer);
            drop(cache);
            self.note_peer_interest_hashes_over_cap(peer, new_view.hashes.len());
            return;
        }
        cache.put(peer.clone(), new_view);
    }

    /// If our cached interest hash view for `peer` matches `(digest, count)`,
    /// return an `Arc` to it in O(1) so the caller can run the exact same TTL
    /// refresh and rotating summary reply as a full `Interests` message (#5157).
    pub(crate) fn matching_peer_interest_hashes(
        &self,
        peer: &PeerKey,
        digest: u64,
        count: u32,
    ) -> Option<Arc<PeerInterestHashView>> {
        let mut cache = self.peer_interest_hashes.lock();
        let view = cache.get(peer)?;
        if view.digest == digest && u32::try_from(view.hashes.len()).ok() == Some(count) {
            Some(Arc::clone(view))
        } else {
            None
        }
    }

    /// Rate-limit replies to `InterestMessage::InterestsRequest` per peer
    /// (#5157). Returns `true` if enough time (`INTERESTS_REQUEST_MIN_INTERVAL`)
    /// has elapsed since our last reply to `peer`.
    pub(crate) fn try_allow_interests_request_reply(&self, peer: &PeerKey) -> bool {
        let now = self.time_source.now();
        let mut cache = self.interests_request_throttle.lock();
        if let Some(&last) = cache.get(peer) {
            if now.duration_since(last) < INTERESTS_REQUEST_MIN_INTERVAL {
                drop(cache);
                let count = self
                    .interests_request_throttled
                    .fetch_add(1, Ordering::Relaxed)
                    + 1;
                if count.is_power_of_two() {
                    tracing::info!(
                        peer = %peer.0,
                        throttled_total = count,
                        min_interval_secs = INTERESTS_REQUEST_MIN_INTERVAL.as_secs(),
                        "InterestSync: throttled repeat InterestsRequest reply (logged at power-of-two counts)"
                    );
                }
                return false;
            }
        }
        cache.put(peer.clone(), now);
        true
    }

    /// Rate-limit handling of `InterestMessage::InterestsDigest` per peer
    /// (#5157). Prevents 16-byte digest packets from amplifying into repeated
    /// summary-probe bursts faster than `INTERESTS_DIGEST_MIN_INTERVAL`.
    pub(crate) fn try_allow_interests_digest_reply(&self, peer: &PeerKey) -> bool {
        let now = self.time_source.now();
        let mut cache = self.interests_digest_throttle.lock();
        if let Some(&last) = cache.get(peer) {
            if now.duration_since(last) < INTERESTS_DIGEST_MIN_INTERVAL {
                drop(cache);
                let count = self
                    .interests_digest_throttled
                    .fetch_add(1, Ordering::Relaxed)
                    + 1;
                if count.is_power_of_two() {
                    tracing::info!(
                        peer = %peer.0,
                        throttled_total = count,
                        min_interval_secs = INTERESTS_DIGEST_MIN_INTERVAL.as_secs(),
                        "InterestSync: throttled repeat InterestsDigest message (logged at power-of-two counts)"
                    );
                }
                return false;
            }
        }
        cache.put(peer.clone(), now);
        true
    }

    /// Whether to handle `message` from `source` at all, decided before
    /// anything is copied or looked up: its hash lists must be within
    /// [`MAX_INTEREST_HASHES_PER_MESSAGE`], and `Interests` within the
    /// address's token bucket ([`INTERESTS_BURST`]).
    ///
    /// A dropped message changes no state. If a real peer's is dropped, its
    /// next digest does not match our view, so we ask for the full list again.
    pub(crate) fn admit_interest_message(
        &self,
        source: std::net::SocketAddr,
        message: &crate::message::InterestMessage,
    ) -> bool {
        let Some(longest) = message.longest_hash_list() else {
            return true;
        };
        if longest > MAX_INTEREST_HASHES_PER_MESSAGE {
            let count = self
                .interest_lists_over_limit
                .fetch_add(1, Ordering::Relaxed)
                + 1;
            if count.is_power_of_two() {
                tracing::warn!(
                    from = %source,
                    hashes = longest,
                    limit = MAX_INTEREST_HASHES_PER_MESSAGE,
                    dropped_total = count,
                    "InterestSync: dropped a message with too many interest hashes (logged at power-of-two counts)"
                );
            }
            return false;
        }
        !matches!(message, crate::message::InterestMessage::Interests { .. })
            || self.take_interests_token(source)
    }

    /// Take one token from `source`'s `Interests` bucket, if it has one.
    fn take_interests_token(&self, source: std::net::SocketAddr) -> bool {
        let now = self.time_source.now();
        let mut buckets = self.interests_buckets.lock();
        let (allowed, bucket) = take_token(
            buckets.get(&source).copied(),
            now,
            INTERESTS_BURST,
            INTERESTS_REFILL_INTERVAL,
        );
        buckets.put(source, bucket);
        drop(buckets);
        if !allowed {
            let count = self.interests_throttled.fetch_add(1, Ordering::Relaxed) + 1;
            if count.is_power_of_two() {
                tracing::info!(
                    from = %source,
                    throttled_total = count,
                    "InterestSync: throttled repeat Interests message (logged at power-of-two counts)"
                );
            }
        }
        allowed
    }

    /// Whether `peer` may be sent one more summary in reply to
    /// `ChangeInterests` now ([`CHANGE_SUMMARIES_BURST`]). Ask before computing
    /// the summary, since computing it is most of the cost.
    pub(crate) fn take_change_summary_token(&self, peer: &PeerKey) -> bool {
        let now = self.time_source.now();
        let mut buckets = self.change_summary_buckets.lock();
        let (allowed, bucket) = take_token(
            buckets.get(peer).copied(),
            now,
            CHANGE_SUMMARIES_BURST,
            CHANGE_SUMMARIES_REFILL_INTERVAL,
        );
        buckets.put(peer.clone(), bucket);
        drop(buckets);
        if !allowed {
            let count = self
                .change_summaries_omitted
                .fetch_add(1, Ordering::Relaxed)
                + 1;
            if count.is_power_of_two() {
                tracing::info!(
                    peer = %peer.0,
                    omitted_total = count,
                    "InterestSync: left a summary out of a ChangeInterests reply (logged at power-of-two counts)"
                );
            }
        }
        allowed
    }

    /// Contracts that have at least one neighbour record, sorted (#5780 sim
    /// assertions).
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn contracts_with_peer_records(&self) -> Vec<ContractKey> {
        let mut keys: Vec<ContractKey> = self.interested_peers.iter().map(|e| *e.key()).collect();
        keys.sort_unstable_by(|a, b| a.id().as_bytes().cmp(b.id().as_bytes()));
        keys
    }

    /// Get contracts we're interested in that match the given hashes.
    pub fn get_matching_contracts(&self, hashes: &[u32]) -> Vec<ContractKey> {
        let hash_set: std::collections::HashSet<u32> = hashes.iter().copied().collect();

        let mut contracts: Vec<ContractKey> = self
            .contract_hash_index
            .iter()
            .filter(|entry| hash_set.contains(entry.key()))
            .flat_map(|entry| entry.value().clone())
            .collect();
        // Sort by contract ID bytes for deterministic ordering (critical for simulation tests)
        contracts.sort_by(|a, b| a.id().as_bytes().cmp(b.id().as_bytes()));
        contracts
    }

    /// Same as [`Self::get_matching_contracts`] for an already-sorted slice of
    /// hashes, using binary search to avoid allocating a temporary `HashSet`
    /// on the `InterestsDigest` hot path (#5157).
    pub(crate) fn get_matching_contracts_sorted(&self, sorted_hashes: &[u32]) -> Vec<ContractKey> {
        let mut contracts: Vec<ContractKey> = self
            .contract_hash_index
            .iter()
            .filter(|entry| sorted_hashes.binary_search(entry.key()).is_ok())
            .flat_map(|entry| entry.value().clone())
            .collect();
        contracts.sort_by(|a, b| a.id().as_bytes().cmp(b.id().as_bytes()));
        contracts
    }

    /// Index at which `peer`'s next periodic summary window starts, given the
    /// shared-contract set in [`Self::get_matching_contracts`] order
    /// (ascending by contract id).
    ///
    /// Serves BOTH wire forms. #5155 introduced it for the full-bytes fallback
    /// only, hence the `fallback` names it used to carry; #5238 windows the
    /// hash-first digest path too, because what the window really bounds is the
    /// number of `summary_if_hosted_or_in_use` calls a reply makes, and that
    /// cost is identical in either form. One cursor per peer is correct: a
    /// peer's form is a property of its version and does not alternate, and
    /// even if it did, the cursor names a position in id space rather than
    /// anything form-specific.
    ///
    /// Mid-cycle this resumes immediately after the last contract SENT to that
    /// peer, which is what makes successive windows contiguous in id space
    /// (see [`first_index_after`]). At a cycle BOUNDARY — no cursor yet, the
    /// cursor evicted or lost, or the cycle genuinely COMPLETED — the next
    /// cycle starts at a RANDOM offset rather than at 0.
    ///
    /// A window ending on the highest id is NOT a boundary. It has wrapped,
    /// and the next window continues at index 0. Reading it as a boundary was
    /// #5181; an earlier version of this very paragraph asserted the opposite.
    ///
    /// A fixed restart at 0 is the failure this codebase has already rejected
    /// twice, for the same reason each time: see the rotations in
    /// `emit_stale_peer_syncs` and in the `SummaryDigests` arm, both of which
    /// note that a fixed prefix "would starve the tail on every cycle
    /// forever". The two ways to land back at a boundary repeatedly are both
    /// reachable here, and neither needs an attacker:
    ///
    /// - The cursor is in-memory, so it is lost on our own restart and on LRU
    ///   eviction. A peer whose cursor is dropped more often than one cycle
    ///   completes would, with a fixed restart, only ever be told about the
    ///   head of the set. (Reconnection from a new source port used to be a
    ///   third way in — the cache was keyed by address — and is not one since
    ///   #5338; see [`Self::summary_window_cursor`].)
    /// - `sorted` is the INTERSECTION with the hash list the peer advertised,
    ///   so the peer influences where the cursor lands. Advertising a single
    ///   high-id contract parks the cursor at the end, and with a FIXED
    ///   restart the following full round would begin at 0 — repeat, and
    ///   everything past the first window is never advertised. (That
    ///   alternation no longer ends our cycle at all: completion is measured
    ///   against [`SummaryCursor::cycle_len`], a length the peer cannot move.)
    ///
    /// Randomising the boundary costs nothing in the ordinary case: a cycle
    /// beginning at any offset still advances contiguously and still covers
    /// the whole set in `ceil(len / limit)` rounds, because the window wraps.
    /// It only removes the guarantee that the SAME contracts are the ones
    /// covered first every time.
    ///
    /// `GlobalRng` keeps this deterministic under simulation and test.
    ///
    /// # Whether a cycle has ENDED is the count's job, not the index's
    ///
    /// A window ending exactly on the highest id has WRAPPED, not finished, and
    /// must be followed by index 0 to stay contiguous. Deciding that from the
    /// resume index alone cannot distinguish the two, which was #5181; the
    /// cursor carries a per-cycle count for it. See [`SummaryCursor`].
    ///
    /// # Drawing a boundary PUBLISHES it, under the same lock hold
    ///
    /// Replies are separate tasks and each awaits a storage hit per contract,
    /// so two `Interests` from one peer straddling a boundary is routine. If
    /// the origin were drawn without being published, both would see no cursor,
    /// draw DIFFERENT origins, and have both entry counts charged to one cycle
    /// for two non-contiguous windows — the count running ahead of the ground
    /// covered, which is #5181's own failure class. Drawing and publishing
    /// together makes the second racer resume from the same origin.
    ///
    /// `GlobalRng` is thread-local (`THREAD_RNG` / `THREAD_SEED` are
    /// `thread_local!`), so drawing under the lock cannot deadlock.
    ///
    /// # Anti-steering
    ///
    /// Before the fix, every round whose resume ran off the end re-randomised.
    /// That defeated steering — but only as a side effect of the bug, since it
    /// also re-randomised mid-cycle, and restoring the coverage bound removes
    /// it. The replacement must therefore not hand the peer a NEW lever, and
    /// the obvious version of this fix did: comparing the cycle count against
    /// the current `sorted.len()` lets a peer end our cycle whenever it likes,
    /// since it chooses `sorted`. That would be a deterministic, permanent
    /// starvation replacing a random, self-correcting one — worse than #5181.
    /// Completion is measured against [`SummaryCursor::cycle_len`], the length
    /// captured when the cycle began, so a peer cannot end our cycle on demand
    /// by shrinking what it advertises;
    /// `a_peer_that_shrinks_the_shared_set_cannot_pin_the_window` asserts it.
    ///
    /// ## The redraw at completion is load-bearing, not decoration
    ///
    /// The frame guard in [`Self::record_summary_cursor`] cannot be the whole
    /// defence, and no record-level check can be. A record is validated by its
    /// circular advance within `sorted` — and `sorted` is the PEER's set, so a
    /// well-formed advance of `k` positions inside a set the peer composed is
    /// an arbitrary jump across the ground the cycle is sweeping. The record is
    /// not even dishonest: the peer really did receive those entries. The
    /// steering happens HERE, when an id is resolved against a set the peer
    /// chose, not there.
    ///
    /// What bounds it is that a completed cycle draws a fresh random origin,
    /// which periodically destroys any position the peer has arranged. Removing
    /// that in favour of a contiguous boundary — to deliver a tighter revisit
    /// bound — reopens the steering: a peer alternating two sets of the SAME
    /// size (so no frame-based guard can fire at all) pinned every round of one
    /// set to the same window, starving a genuinely shared contract, with zero
    /// rejections logged.
    /// `probe_same_size_recomposition_pins_the_window` is that attack.
    ///
    /// Measured over the four candidate boundary rules, coverage of the
    /// attacked set under that probe was: contiguous 15/16, contiguous with a
    /// reset to the cycle origin 15/16, a position cursor advanced by each
    /// round's fair share of id space 9/16 (which also loses coverage against
    /// an HONEST peer, because `cycle_len` says how many entries there are and
    /// not how they are spread, and the peer picks the spread), and the random
    /// redraw 16/16. Contiguity and anti-steering are in direct tension and the
    /// redraw is what currently pays for the second.
    ///
    /// The cost is the revisit bound. Because each cycle starts somewhere new,
    /// a contract covered early in one cycle and late in the next waits up to
    /// `2 * ceil(len / limit) - 1` rounds, not `ceil(len / limit)`; measured at
    /// `len = 200`, `limit = 64` (so `ceil` is 4), six 12-cycle runs gave
    /// worst-case gaps of 6, 7, 7, 7, 6 and 7.
    /// `the_revisit_gap_spans_at_most_two_cycles` pins the honest figure. Do
    /// not quote the single-cycle `ceil(len / limit)` as a revisit bound: that
    /// is the WITHIN-cycle coverage bound, and the two are different claims.
    ///
    /// Delivering `ceil(len / limit)` needs a cursor whose position is not
    /// resolved through the peer's set at all — a positional (geometric) notion
    /// of completion, which would additionally make a staleness bound stateable
    /// under churn: #5313. That is the right fix and it is a design change, not
    /// a guard.
    pub(crate) fn begin_summary_window(&self, peer: &PeerKey, sorted: &[ContractKey]) -> usize {
        if sorted.is_empty() {
            return 0;
        }
        let mut cursors = self.summary_window_cursor.lock();
        let resume = cursors.peek(peer).and_then(|cursor| {
            // A run of rejected records means the cursor is not being driven by
            // well-formed rounds, so resuming from it would re-send the same
            // window forever. Fall back to a boundary instead of wedging.
            if cursor.cycle_complete()
                || cursor.consecutive_rejections >= MAX_CONSECUTIVE_CURSOR_REJECTIONS
            {
                None
            } else {
                // Resume immediately after the last entry sent, WRAPPING past
                // the end of the set rather than reading the end as a boundary.
                // The `% len` is what #5181 was missing.
                Some(first_index_after(sorted, &cursor.last_sent) % sorted.len())
            }
        });
        match resume {
            Some(start) => start,
            // Cycle boundary: no cursor (first reply, restart, LRU eviction),
            // the cycle completed, or the escape above. Draw AND publish
            // together.
            None => {
                let origin = crate::config::GlobalRng::random_range(0..sorted.len());
                cursors.put(peer.clone(), SummaryCursor::starting_at(sorted, origin));
                origin
            }
        }
    }

    /// Record the contiguous window positions covered by `peer`'s periodic
    /// summary reply, so the next reply resumes after them and the cycle count
    /// tracks the ground covered.
    ///
    /// Takes what was COVERED (including positions omitted on `ShedOrFailed`,
    /// #5212, so a shed contract advances the rotation rather than parking it),
    /// not the full selected window: the byte or summarize budget can cut a
    /// window short, and advancing past unvisited positions would skip them
    /// until the rotation wrapped all the way round.
    ///
    /// `sorted` must be the SAME snapshot the window was built from. That is
    /// what makes the check below exact under churn: the window is chosen by
    /// index in that snapshot starting at the resume position, so an insertion
    /// since the previous round shifts both positions together.
    ///
    /// # A record must advance the cycle by exactly what it sent
    ///
    /// A slow reply carrying an earlier window could otherwise record last,
    /// both double-charging the cycle AND rewinding `last_sent` so the rotation
    /// re-sent covered ground. A record is accepted only when it moves by
    /// exactly the number of entries it sent, measured CIRCULARLY from the
    /// previous position.
    ///
    /// No well-formed round is ever rejected, and that is an identity rather
    /// than a case list: a round resuming at `prev_pos` and sending `k`
    /// contiguous entries ends at `(prev_pos + k - 1) % len`, so the recorded
    /// position is `(prev_pos + k) % len` and the circular advance is `k % len`
    /// — which is `k` when `k < len` and `0` when `k == len`, both equal to
    /// `entries_sent % len`.
    ///
    /// Three traps, each of which a coverage assertion passes under, so each is
    /// pinned by its own test:
    ///
    /// - **Circular, not linear.** A legitimate window wraps past the highest
    ///   id, so its last entry can sort BELOW the previous one; a linear test
    ///   calls that a rewind.
    /// - **Relative to the previous position, not the origin.** A window that
    ///   crosses the origin lands a SHORT distance after it, so measuring from
    ///   the origin makes the crossing round look like the largest rewind of
    ///   the cycle. Rejecting it parks the cursor and the rotation WEDGES
    ///   permanently — strictly worse than the staleness this stops.
    /// - **Bounded above by one window is not enough on its own.** Forward
    ///   distance alone cannot separate a short hop from a long rewind, since
    ///   every rewind is forward the long way round. Requiring the exact
    ///   distance is what separates them.
    ///
    /// There is deliberately no first-record exemption. It is unnecessary
    /// because [`SummaryCursor::starting_at`] publishes the origin's
    /// PREDECESSOR, so `first_index_after` resolves it back to the origin and
    /// the first round's advance is exactly `k`. It would also be actively
    /// wrong: a reply that read the OLD cycle and landed after another reply
    /// took the boundary would meet it on the freshly published cursor and
    /// overwrite the just-drawn origin with a stale id.
    pub(crate) fn record_summary_cursor(
        &self,
        peer: &PeerKey,
        last_sent: ContractInstanceId,
        entries_sent: usize,
        sorted: &[ContractKey],
    ) {
        let len = sorted.len();
        if len == 0 || entries_sent == 0 {
            return;
        }
        debug_assert!(
            entries_sent <= len,
            "a round cannot send more entries than the set holds: \
             rotation_window_indices caps the window at limit.min(len)"
        );
        let new_pos = first_index_after(sorted, &last_sent) % len;
        let mut cursors = self.summary_window_cursor.lock();
        let updated = match cursors.peek(peer) {
            Some(prev)
                if len < prev.cycle_len
                    && (entries_sent >= len || len.saturating_mul(2) < prev.cycle_len) =>
            {
                // A round built against a SMALLER set than the cycle's own
                // frame. Its last id is not a position in this cycle's ground,
                // and applying it would drag `last_sent` to wherever the
                // smaller set happens to end.
                //
                // That is the peer's lever: `sorted` is the intersection with
                // the hashes IT advertised, so alternating a one-hash
                // `Interests` with a full one would otherwise pull the cursor
                // to that one hash every other round and stall the full
                // rotation short of the set. Charging the rejection means the
                // escape below still fires, so a set that has genuinely shrunk
                // redraws within a bounded number of rounds instead of wedging.
                //
                // # Why not `len < cycle_len` alone
                //
                // Both sides of the intersection churn — interest entries
                // expire on a 20-minute TTL and are swept every minute — so a
                // set one or two elements below the frame is ORDINARY, not
                // adversarial, and rejecting it costs real bandwidth for no
                // coverage. A rejected round parks the cursor, so the NEXT
                // round re-sends a byte-identical window: measured on a
                // 200-contract set losing one element on alternate rounds, the
                // bare form took 6 rounds and 3 rejections to cover the set
                // where this one takes 4 and none. Anti-entropy bandwidth is
                // the scarce resource here (#5153), so a 50% surcharge on
                // ordinary churn is not a cheap safety margin.
                // `an_ordinary_shrink_is_not_rejected` pins the churn case.
                //
                // The two clauses are the cases the ADVANCE check below cannot
                // police, and neither implies the other:
                //
                // - `entries_sent >= len` — the round covered the WHOLE set, so
                //   it wrapped to where it started: its circular advance is `0`
                //   and `entries_sent % len` is `0` too, and ANY last id the
                //   peer arranges passes. That is the vacuous case, and it is
                //   reachable at any size (a 150-of-200 set sent whole).
                // - `len * 2 < prev.cycle_len` — a MATERIAL shrink. Below that
                //   the advance check is not vacuous, but it is still measured
                //   in the peer's own index space, and a well-formed advance of
                //   `k` positions inside a set the peer composed is an
                //   arbitrary jump across the ground the cycle is sweeping. The
                //   check proves the round is internally consistent; it says
                //   nothing about where the cursor LANDS.
                //   `probe_peer_pins_window_with_a_set_larger_than_the_limit`
                //   and `probe_budget_cut_round_bypasses_the_frame_guard` are
                //   that attack at two different sizes.
                //
                // Neither clause is a general defence against a peer-composed
                // set — nothing checked here can be, because `sorted` is the
                // coordinate system the record is expressed in. What bounds the
                // residue is the RANDOM REDRAW at cycle completion in
                // [`Self::begin_summary_window`], which periodically destroys
                // any position the peer has arranged. See its rustdoc.
                self.summary_cursor_rejections
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let rejections = prev.consecutive_rejections.saturating_add(1);
                tracing::debug!(
                    ?peer,
                    set_len = len,
                    entries_sent,
                    cycle_len = prev.cycle_len,
                    consecutive = rejections,
                    "ignored a summary-rotation record from a smaller set than the cycle frame"
                );
                let mut framed = *prev;
                framed.consecutive_rejections = rejections;
                cursors.put(peer.clone(), framed);
                return;
            }
            Some(prev) => {
                let prev_pos = first_index_after(sorted, &prev.last_sent) % len;
                let advance = (new_pos + len - prev_pos) % len;
                if advance != entries_sent % len {
                    // Not well-formed against the current cycle: a stale or
                    // duplicate window, or one that straddled a boundary
                    // another reply already took. Discard it — the published
                    // origin survives, and the ground this reply sent is simply
                    // re-sent later, having never been charged.
                    self.summary_cursor_rejections
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let rejections = prev.consecutive_rejections.saturating_add(1);
                    // Visible in the field, not only to tests: a RUN of these
                    // means the cursor is not being driven by well-formed
                    // rounds, and the only other symptom is that this peer
                    // quietly stops converging on most contracts.
                    tracing::debug!(
                        ?peer,
                        advance,
                        entries_sent,
                        set_len = len,
                        consecutive = rejections,
                        "discarded a summary-rotation record that did not advance the cycle"
                    );
                    let mut wedged = *prev;
                    wedged.consecutive_rejections = rejections;
                    cursors.put(peer.clone(), wedged);
                    return;
                }
                SummaryCursor {
                    last_sent,
                    advertised_in_cycle: prev.advertised_in_cycle.saturating_add(entries_sent),
                    cycle_len: prev.cycle_len,
                    consecutive_rejections: 0,
                }
            }
            // Evicted between drawing the window and recording it. Nothing to
            // check against, so start a fresh cycle rather than discarding a
            // round's progress.
            None => SummaryCursor {
                last_sent,
                advertised_in_cycle: entries_sent,
                cycle_len: len,
                consecutive_rejections: 0,
            },
        };
        cursors.put(peer.clone(), updated);
    }

    /// Records discarded by [`Self::record_summary_cursor`]'s advance check.
    /// Diagnostic only; a non-zero value is expected under concurrency.
    #[cfg(test)]
    pub(crate) fn summary_cursor_rejections(&self) -> usize {
        self.summary_cursor_rejections
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Test accessor for the id the cursor resumes after.
    #[cfg(test)]
    pub(crate) fn peek_summary_cursor(&self, peer: &PeerKey) -> Option<ContractInstanceId> {
        self.summary_window_cursor
            .lock()
            .peek(peer)
            .map(|c| c.last_sent)
    }

    /// Test accessor for the whole cursor, including the cycle count.
    #[cfg(test)]
    pub(crate) fn peek_summary_cursor_state(&self, peer: &PeerKey) -> Option<SummaryCursor> {
        self.summary_window_cursor.lock().peek(peer).copied()
    }

    /// Seed a cursor as the BOUNDARY would: a cycle beginning at `origin` with
    /// nothing yet sent.
    ///
    /// Goes through the same [`SummaryCursor::starting_at`] the boundary uses,
    /// so a test cannot pin the code to a state production never produces.
    #[cfg(test)]
    pub(crate) fn seed_summary_cursor_at_origin(
        &self,
        peer: &PeerKey,
        sorted: &[ContractKey],
        origin: usize,
    ) {
        self.summary_window_cursor
            .lock()
            .put(peer.clone(), SummaryCursor::starting_at(sorted, origin));
    }

    /// Seed a mid-cycle cursor directly: the last entry sent was `last_sent`,
    /// with `advertised` entries covered so far this cycle.
    ///
    /// Prefer [`Self::seed_summary_cursor_at_origin`] where the test means "a
    /// cycle just began". This one exists for tests that need a specific resume
    /// POSITION, and its `advertised` must be a count a contiguous cycle could
    /// actually have reached, or the test is pinning an unreachable state.
    #[cfg(test)]
    pub(crate) fn seed_summary_cursor(
        &self,
        peer: &PeerKey,
        last_sent: ContractInstanceId,
        advertised: usize,
        cycle_len: usize,
    ) {
        self.summary_window_cursor.lock().put(
            peer.clone(),
            SummaryCursor {
                last_sent,
                advertised_in_cycle: advertised,
                cycle_len,
                consecutive_rejections: 0,
            },
        );
    }
}

/// First index in `sorted` (ascending by contract id, as
/// [`InterestManager::get_matching_contracts`] returns it) whose id is strictly
/// greater than `after`. Returns `sorted.len()` when `after` is at or past the
/// end.
///
/// That return is AMBIGUOUS and must not be read as "the cycle ended": it
/// means either a cursor genuinely past the end or one sitting on the highest
/// id, which is a mid-cycle wrap. [`InterestManager::begin_summary_window`]
/// takes it modulo the set size and asks
/// [`SummaryCursor::cycle_complete`] about the cycle instead. Conflating the
/// two was #5181.
///
/// This is the churn-safe half of the rotation. Because it is a binary search
/// over ids rather than a stored offset, it behaves correctly when the set
/// changed since the cursor was recorded:
///
/// - The cursor's own contract removed: nothing else moves relative to the
///   remaining ids, so the search still lands on the same successor.
/// - A contract inserted BELOW the cursor: it sorts before the resume point and
///   is picked up when the rotation wraps, not skipped.
/// - A contract inserted ABOVE the cursor: it is inside the very next window.
///
/// An index-based cursor gets the removal case wrong: the position it named
/// now holds a different contract, so the round steps over one. Wrapping means
/// that contract is seen again eventually, so this is not permanent
/// starvation — it is the loss of the `ceil(n / limit)` bound, which is the
/// only thing that makes bounding the reply defensible in the first place.
pub(crate) fn first_index_after(sorted: &[ContractKey], after: &ContractInstanceId) -> usize {
    sorted.partition_point(|c| c.id().as_bytes() <= after.as_bytes())
}

/// One peer's position in the rotation, plus how much of the CURRENT cycle it
/// has already been told about.
///
/// The count exists because the resume index cannot answer "is this a cycle
/// boundary" on its own, and #5181 was what happened when it was asked to.
/// [`first_index_after`] returns `sorted.len()` for two different situations:
///
/// - the cursor is genuinely past the end of the set — a real boundary;
/// - the cursor sits ON the highest id in the set — a mid-cycle WRAP, and
///   precisely the wrap [`rotation_window_indices`]'s coverage argument needs,
///   since a window ending at index `len - 1` must be followed by index 0.
///
/// Reading the second as the first drew a fresh random origin partway through a
/// cycle, breaking the contiguity `ceil(len / limit)` depends on. It fires on
/// about `1 / limit` of cycles independently of set size, so the bound #5155
/// justifies bounding the reply with was overstated in shipped code.
///
/// # The count is not approximate in the safe direction
///
/// It can UNDER-run a cycle, ending it early and leaving an arc unadvertised
/// for an extra cycle. Three ways, none of them defects to be fixed here:
///
/// - two concurrent replies cut at different lengths by the byte budget carry
///   different last ids, so the shorter is not recognised as ground the longer
///   already covered;
/// - contract CHURN — an id inserted into already-swept ground is
///   indistinguishable from one that was advertised;
/// - the peer chooses `sorted` (it is the intersection with the hashes IT
///   advertised), so it chooses the length the count is compared against. See
///   [`InterestManager::begin_summary_window`] for the anti-steering limit that
///   leaves open.
///
/// The `ceil(len / limit)` bound therefore holds for a set STABLE across the
/// cycle. Under churn there is no round bound, and asserting one anyway is what
/// #5181 was.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SummaryCursor {
    /// Contract id of the last entry actually SENT to this peer.
    last_sent: ContractInstanceId,
    /// Entries sent so far in the current cycle.
    advertised_in_cycle: usize,
    /// Size of the shared set when this cycle BEGAN, and the target
    /// `advertised_in_cycle` is measured against.
    ///
    /// Deliberately not the CURRENT `sorted.len()`. The peer chooses `sorted`
    /// — it is the intersection with the hashes it advertised — so comparing
    /// against the current length lets it end our cycle whenever it likes by
    /// advertising a single hash, which re-seeds the rotation from an id it
    /// picked. Measured against the length the cycle started with, a
    /// one-element round contributes one entry towards a target it cannot
    /// move, and the cycle still completes on our terms.
    ///
    /// Under genuine churn this is approximate in both directions: a set that
    /// grew completes the cycle early (an arc waits an extra cycle), one that
    /// shrank completes it late. Both are bounded by one cycle, unlike the
    /// unbounded starvation the peer-controlled version allows.
    cycle_len: usize,
    /// Consecutive records rejected by the advance check.
    ///
    /// Bounds a rejection wedge. A record that never advances leaves the
    /// cursor untouched, so if some caller-side defect made every record
    /// ill-formed the same window would be re-sent forever and every other
    /// contract starved for the process lifetime — strictly worse than the
    /// staleness the check exists to stop, and exactly the unbounded-exemption
    /// shape `.claude/rules/ring.md` warns about. After
    /// [`MAX_CONSECUTIVE_CURSOR_REJECTIONS`] the next window is treated as a
    /// boundary, degrading to a fresh random origin rather than to silence.
    consecutive_rejections: u8,
}

/// Rejected records tolerated before [`InterestManager::begin_summary_window`]
/// gives up on the current cycle and redraws.
///
/// Small on purpose: legitimate rejections are racy (a duplicate or a
/// boundary-straddling reply) and self-correcting, so a run of three says the
/// cursor is not being driven by well-formed rounds at all.
const MAX_CONSECUTIVE_CURSOR_REJECTIONS: u8 = 3;

impl SummaryCursor {
    /// A cursor that resumes the next window AT `origin`, beginning a cycle
    /// measured against the current set size.
    ///
    /// Stores the origin's PREDECESSOR, because the stored id names the last
    /// entry sent and [`first_index_after`] resolves it to the next one. That
    /// is what makes a freshly-drawn boundary readable by a second concurrent
    /// reply as "resume at `origin`" rather than as "no cursor, draw your own".
    fn starting_at(sorted: &[ContractKey], origin: usize) -> Self {
        debug_assert!(!sorted.is_empty(), "an empty set has no origin");
        let predecessor = sorted[(origin + sorted.len() - 1) % sorted.len()];
        Self {
            last_sent: *predecessor.id(),
            advertised_in_cycle: 0,
            cycle_len: sorted.len(),
            consecutive_rejections: 0,
        }
    }

    /// Whether this cycle has covered the ground it set out to cover.
    fn cycle_complete(&self) -> bool {
        self.advertised_in_cycle >= self.cycle_len
    }
}

/// Indices of the next rotation window: up to `limit` entries beginning at
/// `start`, wrapping past the end of the set.
///
/// Wrapping is what makes the coverage argument hold. A window that stopped at
/// the end of the set would give the tail a shorter turn than the head on every
/// cycle; wrapping makes each round advance by a full `limit` entries.
///
/// That gives `ceil(len / limit)` rounds to cover a stable set — but ONLY when
/// every selected entry is actually sent. The caller may send fewer than the
/// window it asked for (the byte budget in `node.rs` cuts a reply once it has
/// spent its allowance) and then records the cursor against what it SENT, so
/// the real cycle length is set by bytes rather than by entry count whenever
/// summaries are large. See `MAX_FALLBACK_SUMMARY_BYTES_PER_REPLY` for the
/// honest bound; do not quote `ceil(len / limit)` as the cycle time without
/// checking which of the limits binds.
///
/// Since #5338 `limit` is the per-message ENTRY CEILING rather than the
/// summarize budget, and the caller stops early on the budget — so this is now
/// the widest span a round may walk, not the span it will use. The cycle time
/// for the contracts that cost a summarize is `ceil(hosted / budget)`; the
/// cycle time for the whole shared set is what this function's `limit` bounds.
pub(crate) fn rotation_window_indices(len: usize, start: usize, limit: usize) -> Vec<usize> {
    if len == 0 || limit == 0 {
        return Vec::new();
    }
    let start = if start >= len { 0 } else { start };
    (0..limit.min(len)).map(|i| (start + i) % len).collect()
}

impl<T: TimeSource + Sync> InterestManager<T> {
    /// Cache a computed delta for reuse.
    pub fn cache_delta(
        &self,
        contract: &ContractKey,
        peer_summary: &[u8],
        our_summary: &[u8],
        delta: StateDelta<'static>,
    ) {
        let key = DeltaCacheKey {
            contract: *contract,
            peer_summary_hash: hash_bytes(peer_summary),
            our_summary_hash: hash_bytes(our_summary),
        };
        self.delta_cache.lock().put(key, delta);
    }

    /// Look up a cached delta.
    pub fn get_cached_delta(
        &self,
        contract: &ContractKey,
        peer_summary: &[u8],
        our_summary: &[u8],
    ) -> Option<StateDelta<'static>> {
        let key = DeltaCacheKey {
            contract: *contract,
            peer_summary_hash: hash_bytes(peer_summary),
            our_summary_hash: hash_bytes(our_summary),
        };
        self.delta_cache.lock().get(&key).cloned()
    }

    /// Get the current state summary for a contract.
    ///
    /// [`Self::try_get_contract_summary`] for callers that treat every failure
    /// alike.
    pub async fn get_contract_summary(
        &self,
        op_manager: &crate::node::OpManager,
        key: &ContractKey,
    ) -> Option<StateSummary<'static>> {
        self.try_get_contract_summary(op_manager, key).await.ok()
    }

    /// Get the current state summary for a contract, and say why not on failure.
    ///
    /// Served from the executor's shared summary cache when it holds the summary
    /// of the stored state, which a commit that fans out puts there. Otherwise
    /// the contract handler computes it with the contract's `summarize_state`.
    pub(crate) async fn try_get_contract_summary(
        &self,
        op_manager: &crate::node::OpManager,
        key: &ContractKey,
    ) -> Result<StateSummary<'static>, SummaryUnavailable> {
        use crate::contract::ContractHandlerEvent;

        if let Some((_, summary)) = op_manager.cached_stored_summary(key) {
            return Ok(summary);
        }
        match op_manager
            .notify_contract_handler_with_timeout(
                ContractHandlerEvent::GetSummaryQuery { key: *key },
                BROADCAST_CH_TIMEOUT,
            )
            .await
        {
            Ok(ContractHandlerEvent::GetSummaryResponse { summary: Ok(s), .. }) => Ok(s),
            Ok(ContractHandlerEvent::GetSummaryResponse {
                summary: Err(e), ..
            }) => {
                tracing::debug!(
                    contract = %key,
                    error = %e,
                    "Failed to get contract summary"
                );
                Err(if e.is_handler_busy() {
                    SummaryUnavailable::HandlerBusy
                } else {
                    SummaryUnavailable::Failed
                })
            }
            Ok(other) => {
                tracing::warn!(
                    contract = %key,
                    response = %other,
                    "Unexpected response to GetSummaryQuery"
                );
                Err(SummaryUnavailable::Failed)
            }
            Err(e) => {
                tracing::debug!(
                    contract = %key,
                    error = %e,
                    "Error getting contract summary"
                );
                Err(SummaryUnavailable::HandlerBusy)
            }
        }
    }

    /// Get the size (in bytes) of the locally-stored state for a contract.
    ///
    /// Mirrors [`get_contract_summary`](Self::get_contract_summary): a bounded
    /// (`BROADCAST_CH_TIMEOUT`) `GetQuery` against the contract handler,
    /// returning the stored state's `size()` or `None` if it can't be read.
    /// Used by the summary-first PUT reverse leg to feed
    /// [`compute_delta`](Self::compute_delta)'s post-compute efficiency check
    /// with the holder's own state size (the holder-side mirror of the
    /// originator's `merged_value.size()`).
    pub async fn get_contract_state_size(
        &self,
        op_manager: &crate::node::OpManager,
        key: &ContractKey,
    ) -> Option<usize> {
        use crate::contract::ContractHandlerEvent;

        match op_manager
            .notify_contract_handler_with_timeout(
                ContractHandlerEvent::GetQuery {
                    instance_id: *key.id(),
                    return_contract_code: false,
                },
                BROADCAST_CH_TIMEOUT,
            )
            .await
        {
            Ok(ContractHandlerEvent::GetResponse {
                response: Ok(store_response),
                ..
            }) => store_response.state.map(|state| state.size()),
            Ok(ContractHandlerEvent::GetResponse {
                response: Err(e), ..
            }) => {
                tracing::debug!(
                    contract = %key,
                    error = %e,
                    "Failed to get contract state size"
                );
                None
            }
            Ok(other) => {
                tracing::warn!(
                    contract = %key,
                    response = %other,
                    "Unexpected response to GetQuery (state size)"
                );
                None
            }
            Err(e) => {
                tracing::debug!(
                    contract = %key,
                    error = %e,
                    "Error getting contract state size"
                );
                None
            }
        }
    }

    /// Compute a state delta for a peer given their cached summary.
    ///
    /// Uses the contract handler to compute the delta via the contract's
    /// `get_state_delta` method (bounded by `BROADCAST_CH_TIMEOUT`). Results
    /// are cached (keyed by contract + both summaries) to avoid recomputation
    /// for peers with the same summary.
    ///
    /// Returns `Ok(None)` when the contract returns an empty delta (zero bytes),
    /// meaning the peer's state is logically equivalent to ours despite differing
    /// summary bytes (e.g., due to non-deterministic serialization order).
    ///
    /// Returns [`DeltaUnavailable::NotEfficient`] when the COMPUTED delta is
    /// not smaller than our full state (`delta.len() >= our_state_size`), so
    /// the caller's full-state fallback is genuinely optimal. Until #4923 this
    /// refusal fired BEFORE computing anything, off the [`is_delta_efficient`]
    /// summary-size proxy (`summary * 2 >= state`) — but the fallback to a
    /// refused delta is sending FULL STATE, which is never smaller than the
    /// delta that was declined, so the pre-compute gate could only ever trade
    /// one bounded WASM call for strictly more wire bytes. In production that
    /// arm was 41% of ALL network wire bytes. The gate now runs post-compute,
    /// on the real delta size, on both the cache-hit and fresh-compute paths.
    ///
    /// # Arguments
    /// * `our_summary` - Our current state summary (used for cache key)
    /// * `our_state_size` - Size of our current state (for the post-compute
    ///   efficiency check)
    pub async fn compute_delta(
        &self,
        op_manager: &crate::node::OpManager,
        key: &ContractKey,
        their_summary: &StateSummary<'static>,
        our_summary: &StateSummary<'static>,
        our_state_size: usize,
    ) -> Result<Option<StateDelta<'static>>, DeltaUnavailable> {
        use crate::contract::ContractHandlerEvent;

        // Use slices directly - cache methods hash internally, no allocation needed
        let their_summary_bytes = their_summary.as_ref();
        let our_summary_bytes = our_summary.as_ref();

        // Check cache first (keyed by hash of contract + summaries)
        if let Some(cached) = self.get_cached_delta(key, their_summary_bytes, our_summary_bytes) {
            if cached.as_ref().is_empty() {
                tracing::trace!(contract = %key, "Cached empty delta (no change)");
                return Ok(None);
            }
            tracing::trace!(contract = %key, "Using cached delta");
            // The post-compute wire gate applies to cached deltas too: an
            // oversized delta cached here (or by the staleness probe, which
            // shares this cache and never gates) must produce the same
            // NotEfficient refusal a fresh computation would — otherwise a
            // cache hit would hand the caller a payload larger than the full
            // state it exists to avoid.
            return Self::gate_delta_size(cached, their_summary_bytes.len(), our_state_size);
        }

        // Compute delta via contract handler (short timeout for broadcast
        // path). No pre-compute size gate here — see the method docs (#4923):
        // refusing to compute forces a full-state send that is never smaller
        // than the delta being declined, so the only correct place to judge
        // efficiency is on the ACTUAL computed delta, below.
        match op_manager
            .notify_contract_handler_with_timeout(
                ContractHandlerEvent::GetDeltaQuery {
                    key: *key,
                    their_summary: their_summary.clone(),
                },
                BROADCAST_CH_TIMEOUT,
            )
            .await
        {
            Ok(ContractHandlerEvent::GetDeltaResponse { delta: Ok(d), .. }) => {
                if d.as_ref().is_empty() {
                    // Empty delta means no change needed — cache it so we don't
                    // re-invoke the contract on subsequent broadcast cycles
                    self.cache_delta(key, their_summary_bytes, our_summary_bytes, d);
                    tracing::trace!(
                        contract = %key,
                        "Contract returned empty delta (no change)"
                    );
                    Ok(None)
                } else {
                    // Cache the result (includes contract key to prevent
                    // cross-contract pollution) BEFORE the size gate, even when
                    // the delta is oversized — deliberately:
                    // 1. `cached_staleness_verdict` maps any NON-EMPTY cached
                    //    delta to "peer is stale", which is correct here: an
                    //    oversized delta is still a genuine divergence, so the
                    //    fan-out must still send (it will just send full state).
                    //    Not caching would instead force the staleness path
                    //    back through a WASM probe.
                    // 2. Memoization: the next compute_delta for the same
                    //    (contract, summaries) pair hits the cache above and
                    //    re-applies the same gate — a consistent NotEfficient
                    //    verdict with zero further WASM work, instead of
                    //    re-running the contract on every fan-out target.
                    //
                    // Offering it costs a full copy, so skip that when the cache
                    // would refuse the delta as larger than an entry may be: a
                    // delta of a multi-megabyte state would otherwise be held
                    // twice for nothing.
                    if self.delta_cache.lock().would_admit(&d) {
                        self.cache_delta(key, their_summary_bytes, our_summary_bytes, d.clone());
                    }
                    Self::gate_delta_size(d, their_summary_bytes.len(), our_state_size)
                }
            }
            Ok(ContractHandlerEvent::GetDeltaResponse { delta: Err(e), .. }) => {
                Err(if e.is_handler_busy() {
                    DeltaUnavailable::HandlerBusy(format!("Delta computation refused: {e}"))
                } else {
                    DeltaUnavailable::ComputeFailed(format!("Delta computation failed: {e}"))
                })
            }
            Ok(other) => Err(DeltaUnavailable::ComputeFailed(format!(
                "Unexpected response to GetDeltaQuery: {other}"
            ))),
            Err(e) => Err(DeltaUnavailable::HandlerBusy(format!(
                "Error computing delta: {}",
                e
            ))),
        }
    }

    /// Post-compute wire-efficiency gate (#4923): hand back the computed
    /// (non-empty) delta unless full state would be smaller by at least
    /// [`MIN_FULL_STATE_SAVING_BYTES`], in which case refuse with
    /// [`DeltaUnavailable::NotEfficient`] so the caller's full-state fallback
    /// is taken as the genuinely cheaper payload.
    ///
    /// The margin is load-bearing, not slop. A bare `delta.len() >=
    /// state_size` comparison is byte-optimal but behaviorally wrong at small
    /// sizes: a 144-byte delta against a 136-byte state would flip the payload
    /// to full state to save EIGHT bytes, and doing that for every small
    /// contract re-creates the full-state fan-out shape that #4233 exists to
    /// prevent (`test_sustained_update_fanout_no_full_state_storm` pins
    /// `delta_sends > full_state_sends` and catches exactly this). Deltas are
    /// also what keeps a receiver's peer-summary cache warm, so trading them
    /// away for a rounding error is a bad deal even ignoring the pin.
    ///
    /// So the rule is: prefer the delta by default, and switch to full state
    /// only when that genuinely saves bandwidth worth the switch. The
    /// pathological case this gate exists for — a contract whose summary (and
    /// therefore delta) is state-sized, the #4956 poisoned-summary population
    /// running at 550-840 KB — clears a 1 KiB margin by orders of magnitude.
    ///
    /// Note for callers whose fallback is NOT full state: a refusal here means
    /// the summary-first PUT reverse leg
    /// (`put::op_ctx_task::reverse_delta_from_compute_result`) ships NOTHING,
    /// not full state, and the originator heals later via GET/anti-entropy.
    /// That asymmetry predates this change (the old pre-compute gate refused
    /// the same way) but the margin makes it much rarer.
    fn gate_delta_size(
        delta: StateDelta<'static>,
        summary_size: usize,
        our_state_size: usize,
    ) -> Result<Option<StateDelta<'static>>, DeltaUnavailable> {
        if delta.as_ref().len() >= our_state_size.saturating_add(MIN_FULL_STATE_SAVING_BYTES) {
            tracing::trace!(
                delta_size = delta.as_ref().len(),
                state_size = our_state_size,
                margin = MIN_FULL_STATE_SAVING_BYTES,
                "Computed delta exceeds full state by more than the switch \
                 margin — caller should send full state"
            );
            Err(DeltaUnavailable::NotEfficient {
                summary_size,
                state_size: our_state_size,
            })
        } else {
            Ok(Some(delta))
        }
    }

    /// In-memory-only staleness verdict derived from the shared delta cache.
    ///
    /// Returns `Some(true)` if a cached delta for the `(their_summary,
    /// our_summary)` pair is non-empty (the peer is missing state we hold),
    /// `Some(false)` if it is empty (logically converged despite differing
    /// summary bytes), or `None` if no delta is cached (the caller must fall
    /// back to a contract round-trip via [`peer_summary_has_pending_state`]).
    ///
    /// This touches only the in-process LRU cache — never the contract handler
    /// loop — so it is safe to call on the hot heartbeat path.
    pub fn cached_staleness_verdict(
        &self,
        key: &ContractKey,
        their_summary: &[u8],
        our_summary: &[u8],
    ) -> Option<bool> {
        self.get_cached_delta(key, their_summary, our_summary)
            .map(|delta| !delta.as_ref().is_empty())
    }

    /// Ask the contract whether our state holds anything the peer's summary
    /// lacks — the semantic form of "is this peer stale?" used by the
    /// InterestSync heartbeat in place of a raw summary byte comparison.
    ///
    /// Returns `Ok(true)` when the contract's `get_state_delta` yields a
    /// non-empty delta (genuine divergence), `Ok(false)` when it is empty
    /// (converged despite differing summary bytes — the non-deterministic
    /// serialization case that drove the #4857 summarize storm), or an error
    /// when the delta could not be computed (the heartbeat then falls back to
    /// the byte comparison via [`summary_indicates_stale_peer`]).
    ///
    /// Unlike [`compute_delta`](Self::compute_delta) this deliberately does NOT
    /// apply the post-compute wire-efficiency gate: staleness detection wants
    /// the semantic answer (empty vs non-empty) regardless of the delta's
    /// SIZE, because the alternative it replaces is a spurious FULL-STATE heal
    /// on every heartbeat — strictly more expensive than one delta
    /// computation. (Since #4923 `compute_delta` also always runs the
    /// contract; the remaining difference is only that it refuses to RETURN a
    /// delta that is not smaller than full state, while this probe has no
    /// notion of size at all.)
    ///
    /// Steady-state cost: the result rides the SAME delta cache as
    /// `compute_delta` (keyed by contract + both summary hashes). Note that
    /// outer cache is BYTE-keyed, so under non-deterministic summary
    /// serialization it *can* miss even for an unchanged pair. The real reason
    /// the per-heartbeat load stays flat is upstream of this cache: (a) contract
    /// summaries are memoized OUTSIDE the WASM boundary keyed on a
    /// state-change-detector hash (`bridged_summarize_contract_state`), so a
    /// peer's `our_summary`/`their_summary` bytes are STABLE while state is
    /// unchanged — which keeps this cache's byte key stable across heartbeats —
    /// and (b) the executor-level delta cache is keyed on `state_hash`
    /// (`bridged_get_contract_state_delta`), so even a byte-key miss here elides
    /// the WASM call when the state has not changed. The per-message probe
    /// budget (`MAX_STALENESS_PROBES_PER_SUMMARIES`) bounds the residual
    /// cold-cache worst case. Net: a converged pair costs at most one WASM
    /// `get_state_delta` per state change, not one per heartbeat.
    ///
    /// Convergence caveat: the `Ok(false)` "converged" verdict is only as
    /// correct as the contract's `get_state_delta` being a correct semilattice
    /// diff (empty delta iff our state adds nothing over their summary). A
    /// contract with a buggy diff could under-report divergence here exactly as
    /// it already would on the broadcast delta-optimization path; this reuses
    /// that same, pre-existing trust assumption rather than adding a new one.
    pub async fn peer_summary_has_pending_state(
        &self,
        op_manager: &crate::node::OpManager,
        key: &ContractKey,
        their_summary: &StateSummary<'static>,
        our_summary: &StateSummary<'static>,
    ) -> Result<bool, DeltaUnavailable> {
        use crate::contract::ContractHandlerEvent;

        let their_bytes = their_summary.as_ref();
        let our_bytes = our_summary.as_ref();

        // Fast path: shared in-memory delta cache, no contract round-trip.
        if let Some(verdict) = self.cached_staleness_verdict(key, their_bytes, our_bytes) {
            return Ok(verdict);
        }

        // Slow path: ask the contract for the delta of our state against their
        // summary. `GetDeltaQuery` is the same event `compute_delta` uses, and
        // we cache the result under the same key so both paths share it.
        //
        // Priority: this runs at the DEFAULT (NetworkRelay) priority that
        // `notify_contract_handler_with_timeout` uses — deliberately NOT
        // `Priority::Background`. A Background probe would be SHED first under
        // contract-handler saturation, returning `None` → the caller falls back
        // to the byte-compare, which flags the (converged-but-byte-differing)
        // peer stale and fires a FULL-STATE heal — re-enabling the very storm
        // this probe suppresses, exactly when the node is most loaded. The probe
        // is strictly cheaper than the heal it prevents, so it must run even
        // under load; the per-message `MAX_STALENESS_PROBES_PER_SUMMARIES` cap
        // (not de-prioritization) is what bounds its cost.
        match op_manager
            .notify_contract_handler_with_timeout(
                ContractHandlerEvent::GetDeltaQuery {
                    key: *key,
                    their_summary: their_summary.clone(),
                },
                BROADCAST_CH_TIMEOUT,
            )
            .await
        {
            Ok(ContractHandlerEvent::GetDeltaResponse { delta: Ok(d), .. }) => {
                let has_change = !d.as_ref().is_empty();
                self.cache_delta(key, their_bytes, our_bytes, d);
                Ok(has_change)
            }
            Ok(ContractHandlerEvent::GetDeltaResponse { delta: Err(e), .. }) => {
                tracing::debug!(
                    contract = %key,
                    error = %e,
                    "Staleness delta probe failed"
                );
                Err(if e.is_handler_busy() {
                    DeltaUnavailable::HandlerBusy(e.to_string())
                } else {
                    DeltaUnavailable::ComputeFailed(e.to_string())
                })
            }
            Ok(other) => {
                tracing::warn!(
                    contract = %key,
                    response = %other,
                    "Unexpected response to GetDeltaQuery (staleness probe)"
                );
                Err(DeltaUnavailable::ComputeFailed(other.to_string()))
            }
            Err(e) => {
                tracing::debug!(
                    contract = %key,
                    error = %e,
                    "Error computing staleness delta probe"
                );
                Err(DeltaUnavailable::HandlerBusy(e.to_string()))
            }
        }
    }

    /// Get statistics about the interest manager state.
    pub fn stats(&self) -> InterestManagerStats {
        let total_contracts = self.interested_peers.len();
        let total_peer_interests: usize = self
            .interested_peers
            .iter()
            .map(|entry| entry.value().len())
            .sum();
        let local_interests = self.local_interests.len();
        let hash_index_size = self.contract_hash_index.len();

        InterestManagerStats {
            total_contracts,
            total_peer_interests,
            local_interests,
            hash_index_size,
            delta_sends: self.delta_sends.load(Ordering::Relaxed),
            full_state_sends: self.full_state_sends.load(Ordering::Relaxed),
            delta_bytes_saved: self.delta_bytes_saved.load(Ordering::Relaxed),
            resync_requests_received: self.resync_requests_received.load(Ordering::Relaxed),
        }
    }
}

/// Statistics about the interest manager state.
#[derive(Debug, Clone)]
pub struct InterestManagerStats {
    /// Number of contracts with at least one interested peer.
    pub total_contracts: usize,
    /// Total number of peer interest entries across all contracts.
    pub total_peer_interests: usize,
    /// Number of contracts with local interest.
    pub local_interests: usize,
    /// Size of the contract hash index.
    pub hash_index_size: usize,
    /// Number of times a delta was sent instead of full state.
    pub delta_sends: u64,
    /// Number of times full state was sent.
    pub full_state_sends: u64,
    /// Total bytes saved by sending deltas.
    pub delta_bytes_saved: u64,
    /// Number of ResyncRequests received (indicates delta failures at remote peers).
    /// With correct summary caching (PR #2763), this should be zero in normal operation.
    pub resync_requests_received: u64,
}

#[cfg(test)]
mod tests {
    use super::peer_records::LEDGER_RECORD_BYTES;
    use super::*;
    use crate::util::time_source::SharedMockTimeSource;
    use freenet_stdlib::prelude::{CodeHash, ContractInstanceId};

    /// Type alias for tests using mock time
    type TestInterestManager = InterestManager<SharedMockTimeSource>;

    fn make_contract_key(seed: u8) -> ContractKey {
        ContractKey::from_id_and_code(
            ContractInstanceId::new([seed; 32]),
            CodeHash::new([seed.wrapping_add(1); 32]),
        )
    }

    /// Like `make_contract_key` but with a `u32` seed for tests that need
    /// many distinct contracts.
    fn make_unique_contract_key(seed: u32) -> ContractKey {
        let s = seed.to_le_bytes();
        let mut id = [0u8; 32];
        id[0..4].copy_from_slice(&s);
        let mut code = [0u8; 32];
        code[0..4].copy_from_slice(&s);
        code[4] = 0xAB;
        ContractKey::from_id_and_code(ContractInstanceId::new(id), CodeHash::new(code))
    }

    /// Build a deterministic peer key from a seed.
    ///
    /// Deterministic-and-distinct so tests never rely on RNG distinctness:
    /// distinct seeds always yield distinct keys, and the same seed always
    /// yields the same key (mirrors the sibling `hosting.rs` test helper).
    fn make_peer_key(seed: u8) -> PeerKey {
        make_unique_peer_key(seed as u32)
    }

    /// Like `make_peer_key` but with a `u32` seed for tests that need more
    /// than 256 pairwise-distinct peers (mirrors `make_unique_contract_key`).
    fn make_unique_peer_key(seed: u32) -> PeerKey {
        let mut bytes = [0u8; 32];
        bytes[0..4].copy_from_slice(&seed.to_le_bytes());
        PeerKey(crate::transport::TransportPublicKey::from_bytes(bytes))
    }

    fn make_manager() -> (TestInterestManager, SharedMockTimeSource) {
        let time_source = SharedMockTimeSource::new();
        let manager = InterestManager::new(time_source.clone());
        (manager, time_source)
    }

    // ---- #5786: identical neighbour summaries are stored once ----

    const SHARED_BYTES: [u8; 64] = [1; 64];
    const UNIQUE_BYTES: [u8; 64] = [2; 64];

    /// Distinct summaries stored for `contract` (0 when it has no records).
    fn distinct_summaries(manager: &TestInterestManager, contract: &ContractKey) -> usize {
        manager
            .interested_peers
            .get(contract)
            .map_or(0, |entry| entry.distinct_summaries())
    }

    /// Every contract's shared-summary table matches its records exactly.
    fn assert_summary_tables_consistent(manager: &TestInterestManager) {
        let mut neighbour_bytes = 0;
        for entry in &manager.interested_peers {
            entry.value().assert_consistent();
            neighbour_bytes += entry.value().neighbour_bytes();
        }
        // #5781: the node-wide counter is exact after every change.
        assert_eq!(
            manager.neighbour_summary_bytes(),
            neighbour_bytes,
            "node-wide neighbour-summary counter drifted"
        );
        // And so is what each peer is charged across all contracts.
        let mut charged = std::collections::HashMap::new();
        for entry in &manager.interested_peers {
            for (peer, bytes) in entry.value().charges().filter(|(_, b)| *b > 0) {
                *charged.entry(peer.clone()).or_insert(0) += bytes;
            }
        }
        assert_eq!(
            manager.summary_ledger.by_peer(),
            charged,
            "per-peer neighbour-summary totals drifted"
        );
        // The size index lists exactly the summaries that count.
        let mut counted = HashSet::new();
        for entry in &manager.interested_peers {
            for (peer, len) in entry.value().counted_records() {
                counted.insert((peer, *entry.key(), len));
            }
        }
        assert_eq!(
            manager.summary_ledger.indexed_records(),
            counted,
            "the ledger's size index drifted"
        );
    }

    /// A contract where witness `w` holds SHARED_BYTES and two other peers
    /// hold SHARED_BYTES (`shared`) and UNIQUE_BYTES (`unique`). Removing or
    /// clearing `shared` and `unique` while `w` stays must leave exactly one
    /// stored summary; a path that forgets to release leaves two.
    fn summary_sharing_fixture(
        manager: &TestInterestManager,
    ) -> (ContractKey, PeerKey, PeerKey, PeerKey) {
        let contract = make_contract_key(1);
        let (w, shared, unique) = (make_peer_key(1), make_peer_key(2), make_peer_key(3));
        for peer in [&w, &shared] {
            assert!(manager.upsert_peer_summary(
                &contract,
                peer,
                StateSummary::from(SHARED_BYTES.to_vec())
            ));
        }
        assert!(manager.upsert_peer_summary(
            &contract,
            &unique,
            StateSummary::from(UNIQUE_BYTES.to_vec())
        ));
        assert_eq!(distinct_summaries(manager, &contract), 2);
        assert_summary_tables_consistent(manager);
        (contract, w, shared, unique)
    }

    /// After a path removed or cleared `shared` and `unique`, only the
    /// witness's summary is stored, once.
    fn assert_only_witness_summary_left(
        manager: &TestInterestManager,
        contract: &ContractKey,
        w: &PeerKey,
    ) {
        assert_summary_tables_consistent(manager);
        assert_eq!(
            distinct_summaries(manager, contract),
            1,
            "a released summary is still stored"
        );
        assert_eq!(
            manager.get_peer_summary(contract, w).map(|s| s.to_vec()),
            Some(SHARED_BYTES.to_vec()),
            "the witness must keep its summary"
        );
    }

    #[test]
    fn identical_neighbour_summaries_are_stored_once() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let other = make_contract_key(2);
        let peers: Vec<PeerKey> = (0..10).map(make_peer_key).collect();
        for peer in &peers {
            manager.register_peer_interest(
                &contract,
                peer.clone(),
                Some(StateSummary::from(vec![7u8; 1000])),
                false,
            );
        }
        // The same bytes under another contract are stored for that contract.
        assert!(manager.upsert_peer_summary(
            &other,
            &peers[0],
            StateSummary::from(vec![7u8; 1000])
        ));

        assert_eq!(distinct_summaries(&manager, &contract), 1);
        assert_eq!(
            manager.distinct_summary_bytes_for(&contract),
            1000,
            "ten identical summaries must cost one copy"
        );
        assert_eq!(manager.distinct_summary_bytes_for(&make_contract_key(9)), 0);
        let entry = manager
            .interested_peers
            .get(&contract)
            .expect("records exist");
        let first = entry[&peers[0]].summary().expect("summary held");
        for peer in &peers[1..] {
            assert!(
                std::ptr::eq(first, entry[peer].summary().expect("summary held")),
                "identical summaries must share one allocation"
            );
        }
        drop(entry);
        assert_eq!(distinct_summaries(&manager, &other), 1);

        // Different bytes are stored separately.
        manager.update_peer_summary(&contract, &peers[1], StateSummary::from(vec![8u8; 10]));
        manager.update_peer_summary(&contract, &peers[2], StateSummary::from(vec![9u8; 10]));
        assert_eq!(distinct_summaries(&manager, &contract), 3);
        assert_eq!(
            manager
                .get_peer_summary(&contract, &peers[1])
                .map(|s| s.to_vec()),
            Some(vec![8u8; 10])
        );
        assert_summary_tables_consistent(&manager);
    }

    #[test]
    fn replacing_summaries_keeps_shared_storage_exact() {
        let (manager, _time) = make_manager();
        let (contract, w, shared, unique) = summary_sharing_fixture(&manager);

        // Replace with the same bytes, through each write path.
        manager.update_peer_summary(
            &contract,
            &shared,
            StateSummary::from(SHARED_BYTES.to_vec()),
        );
        assert!(manager.upsert_peer_summary(
            &contract,
            &unique,
            StateSummary::from(UNIQUE_BYTES.to_vec())
        ));
        assert_eq!(distinct_summaries(&manager, &contract), 2);
        assert_summary_tables_consistent(&manager);

        // Replace with different bytes: `unique` moves onto the shared bytes,
        // so UNIQUE_BYTES has no holder left.
        manager.update_peer_summary(
            &contract,
            &unique,
            StateSummary::from(SHARED_BYTES.to_vec()),
        );
        assert_only_witness_summary_left(&manager, &contract, &w);

        // And off them again via upsert.
        assert!(manager.upsert_peer_summary(
            &contract,
            &shared,
            StateSummary::from(UNIQUE_BYTES.to_vec())
        ));
        assert_eq!(distinct_summaries(&manager, &contract), 2);
        assert_summary_tables_consistent(&manager);
    }

    /// A second upsert on a populated record is reported and counted as
    /// `RefreshedKnown`, with the same bytes and with different bytes.
    #[test]
    fn upsert_on_a_populated_record_reports_refreshed_known() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_peer_key(1);
        let source = SummaryPopulationSource::Unknown;
        let count = |outcome: SummaryPopulationOutcome| {
            manager.interest_lifecycle_metrics.population[source.index()][outcome.index()]
                .load(Ordering::Relaxed)
        };
        let upsert = |bytes: &[u8]| {
            manager.upsert_peer_summary_from(
                &contract,
                &peer,
                StateSummary::from(bytes.to_vec()),
                source,
            )
        };

        assert_eq!(upsert(&[1; 8]), SummaryPopulationOutcome::CreatedUntracked);
        assert_eq!(upsert(&[1; 8]), SummaryPopulationOutcome::RefreshedKnown);
        assert_eq!(count(SummaryPopulationOutcome::RefreshedKnown), 1);
        assert_eq!(upsert(&[2; 8]), SummaryPopulationOutcome::RefreshedKnown);
        assert_eq!(count(SummaryPopulationOutcome::RefreshedKnown), 2);
        assert_eq!(count(SummaryPopulationOutcome::FilledMissing), 0);
        assert_eq!(
            manager
                .get_peer_summary(&contract, &peer)
                .map(|s| s.to_vec()),
            Some(vec![2; 8])
        );
        assert_summary_tables_consistent(&manager);
    }

    #[test]
    fn clearing_or_reregistering_releases_the_summary() {
        let (manager, _time) = make_manager();
        let (contract, w, shared, unique) = summary_sharing_fixture(&manager);
        manager.clear_peer_summary(&contract, &shared, SummaryMissingReason::ClearedByResync);
        manager.clear_peer_summary(
            &contract,
            &unique,
            SummaryMissingReason::ClearedByDeltaApplyFailure,
        );
        assert_only_witness_summary_left(&manager, &contract, &w);

        // A re-registration without a summary overwrites the record and must
        // release what it held.
        let (manager, _time) = make_manager();
        let (contract, w, shared, unique) = summary_sharing_fixture(&manager);
        manager.register_peer_interest(&contract, shared, None, false);
        manager.register_peer_interest(&contract, unique, None, true);
        assert_only_witness_summary_left(&manager, &contract, &w);
    }

    #[test]
    fn every_removal_path_releases_stored_summaries() {
        // Single removal.
        let (manager, _time) = make_manager();
        let (contract, w, shared, unique) = summary_sharing_fixture(&manager);
        assert!(manager.remove_peer_interest(&contract, &shared));
        assert!(manager.remove_peer_interest(&contract, &unique));
        assert_only_witness_summary_left(&manager, &contract, &w);
        assert!(manager.remove_peer_interest(&contract, &w));
        assert!(manager.interested_peers.is_empty());
        assert_eq!(manager.neighbour_summary_bytes(), 0);

        // Peer disconnect, immediate and deferred.
        let (manager, time) = make_manager();
        let (contract, w, shared, unique) = summary_sharing_fixture(&manager);
        assert_eq!(manager.remove_all_peer_interests(&shared), 1);
        manager.schedule_deferred_removal(&unique);
        time.advance_time(INTEREST_DISCONNECT_GRACE_PERIOD + Duration::from_secs(1));
        assert_eq!(manager.execute_pending_removals(), 1);
        assert_only_witness_summary_left(&manager, &contract, &w);

        // TTL expiry: only the witness was refreshed.
        let (manager, time) = make_manager();
        let (contract, w, _shared, _unique) = summary_sharing_fixture(&manager);
        time.advance_time(INTEREST_TTL);
        assert!(manager.refresh_peer_interest(&contract, &w));
        time.advance_time(Duration::from_secs(1));
        assert_eq!(manager.sweep_expired_interests().len(), 2);
        assert_only_witness_summary_left(&manager, &contract, &w);

        // Eviction of an in-use contract's downstream subscribers.
        let (manager, _time) = make_manager();
        let (contract, w, shared, unique) = summary_sharing_fixture(&manager);
        manager.remove_evicted_in_use(&contract, &[shared, unique], 0);
        assert_only_witness_summary_left(&manager, &contract, &w);
    }

    /// #5782's reconcile drop removes records one at a time and can stop part
    /// way; the records it leaves must still match the stored summaries, and
    /// a full drop leaves nothing.
    #[test]
    fn reconcile_drop_releases_stored_summaries() {
        let (manager, time) = make_manager();
        let (contract, _w, _shared, _unique) = summary_sharing_fixture(&manager);
        let no = |_: &ContractKey| false;
        manager.reconcile_with_hosting(&[], no, no, no);
        time.advance_time(RECONCILE_MIN_UNUSED_AGE);
        // Report the contract as in use from the second record on, so the
        // pass drops exactly one record and stops.
        let checks = std::cell::Cell::new(0u32);
        let in_use_after_first = |_: &ContractKey| {
            checks.set(checks.get() + 1);
            // Call 1 is the window check, call 2 the first record's check.
            checks.get() > 2
        };
        let partial = manager.reconcile_with_hosting(&[], no, in_use_after_first, no);
        assert_eq!(partial.records_dropped, 1);
        assert_eq!(manager.get_interested_peers(&contract).len(), 2);
        assert_summary_tables_consistent(&manager);

        // A full drop on the next pass leaves no records and no summaries.
        time.advance_time(RECONCILE_MIN_UNUSED_AGE);
        let done = manager.reconcile_with_hosting(&[], no, no, no);
        assert_eq!(done.records_dropped, 2);
        assert_eq!(distinct_summaries(&manager, &contract), 0);
        assert!(manager.interested_peers.is_empty());
        assert_eq!(manager.neighbour_summary_bytes(), 0);
    }

    /// A local-client refcount taken with a FULL `ContractKey` is released by an
    /// instance-only key, and the hash index is cleaned up with it.
    ///
    /// This is the property `contract.rs`'s delegate-subscribe interest hold
    /// relies on (#5542): a subscribe whose body fetch timed out has no code
    /// blob, so the code hash is unavailable at release time and the release
    /// runs against `ContractKey::from_id_and_code(id, CodeHash::new([0; 32]))`.
    /// It holds because `ContractKey`'s `Hash`/`Eq` are instance-only
    /// (freenet-stdlib `contract_interface/key.rs`) and `contract_hash` reads
    /// `id().as_bytes()`.
    ///
    /// Pinned HERE rather than trusted, because it is a property of a
    /// DEPENDENCY. If freenet-stdlib ever folds the code hash into
    /// `ContractKey`'s equality, that release silently stops matching and the
    /// leak returns with no other signal.
    #[test]
    fn an_instance_only_key_releases_interest_taken_with_the_full_key() {
        let (manager, _time) = make_manager();
        let full = ContractKey::from_id_and_code(
            ContractInstanceId::new([7u8; 32]),
            CodeHash::new([9u8; 32]),
        );
        let instance_only = ContractKey::from_id_and_code(*full.id(), CodeHash::new([0u8; 32]));

        assert!(manager.add_local_client(&full));
        assert!(manager.has_local_interest(&full));
        assert!(
            manager.lookup_by_hash(contract_hash(&full)).contains(&full),
            "the acquisition must have indexed the contract"
        );

        assert!(
            manager.remove_local_client(&instance_only),
            "releasing with an instance-only key must drop the last interest"
        );
        assert!(!manager.has_local_interest(&full));
        assert!(
            manager.lookup_by_hash(contract_hash(&full)).is_empty(),
            "cleanup_contract_if_no_interest must have unindexed it too"
        );
    }

    /// Wiring pin for the SHADOW-MODE futile-repair detector's attempt
    /// lifetime.
    ///
    /// Pairing an attempt with its outcome is deliberately not wall-clock
    /// gated: on links still taking the byte-budgeted full-bytes summary
    /// fallback a contract is re-compared on the order of ten hours, and the
    /// 30-minute expiry this replaces would have expired every attempt on
    /// exactly the heavy-summary links the detector exists to find. What bounds
    /// the attempt instead is the edge's own lifetime — so peer-interest
    /// teardown MUST discard it, or a comparison made after some later
    /// reconnect settles a long-dead heal as though it had just failed.
    ///
    /// The detector's own unit tests cover `discard_peer_attempts`; what they
    /// cannot see is whether disconnect teardown actually calls it.
    #[test]
    fn disconnect_teardown_discards_outstanding_repair_attempts() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let departing = make_peer_key(1);
        let staying = make_peer_key(2);

        for peer in [&departing, &staying] {
            manager.register_peer_interest(&contract, peer.clone(), None, false);
            manager.record_repair_attempt(&contract, peer);
        }
        assert_eq!(manager.futile_repair_snapshot().tracked_edges, 2);

        manager.remove_all_peer_interests(&departing);

        let snap = manager.futile_repair_snapshot();
        assert_eq!(
            snap.attempts_discarded, 1,
            "the departing peer's outstanding heal must be discarded when its \
             interest state is torn down — nothing will ever settle it"
        );
        assert_eq!(
            snap.tracked_edges, 1,
            "only the departing peer's edge is dropped"
        );

        // The departed peer's attempt is gone, so a comparison after a
        // reconnect is unpaired rather than futile...
        manager.record_repair_outcome(
            &contract,
            &departing,
            false,
            crate::ring::futile_repair::OutcomeEvidence::Verdict,
        );
        // ...while the peer that stayed still has its attempt to settle.
        manager.record_repair_outcome(
            &contract,
            &staying,
            false,
            crate::ring::futile_repair::OutcomeEvidence::Verdict,
        );

        let snap = manager.futile_repair_snapshot();
        assert_eq!(snap.observations_unpaired, 1);
        assert_eq!(
            snap.futile, 1,
            "teardown must be scoped to the departing peer, not to the contract"
        );
    }

    /// #5780: all three local-interest loss paths remove the entry only if it
    /// is still uninterested, and report whether they removed it, so a
    /// concurrent add is neither deleted nor followed by a false retraction.
    #[test]
    fn local_interest_loss_paths_remove_conditionally_and_report_it() {
        const FULL: &str = include_str!("interest.rs");
        let prod = &FULL[..FULL.find("\nmod tests {").expect("test module")];
        // The body of one method, comment lines and whitespace removed, so a
        // reflow cannot break the pin and a commented-out line cannot satisfy
        // it.
        let body = |sig: &str| -> String {
            let at = prod
                .find(sig)
                .unwrap_or_else(|| panic!("`{sig}` not found"));
            let end = at + prod[at..].find("\n    }\n").expect("method end");
            prod[at..end]
                .lines()
                .filter(|line| !line.trim_start().starts_with("//"))
                .flat_map(|line| line.chars())
                .filter(|c| !c.is_whitespace())
                .collect()
        };
        let conditional = concat!(
            "self.local_interests.remove_if(contract,",
            "|_,v|!v.is_interested())"
        );
        for sig in [
            "    fn clear_local_hosting_flag(",
            "    pub fn remove_local_client(",
            "    pub fn remove_downstream_subscriber(",
        ] {
            let code = body(sig);
            assert!(
                code.contains(concat!(
                    "letremoved=",
                    "self.local_interests.remove_if(contract,"
                )) && code.contains(conditional)
                    && code.contains(concat!(
                        ".is_some();",
                        "self.cleanup_contract_if_no_interest(contract);returnremoved;"
                    )),
                "{sig} must remove conditionally and report whether it removed"
            );
            assert!(
                !code.contains(concat!("self.local_interests.remove(", "contract)")),
                "{sig} removes unconditionally"
            );
        }
        let unregister = body("    pub fn unregister_local_hosting(");
        assert!(
            unregister.contains(concat!(
                "self.reset_reconcile_wait(contract);",
                "self.clear_local_hosting_flag(contract)"
            )),
            "unregister_local_hosting must restart the wait, then clear the flag"
        );
        let cleanup = body("    pub fn cleanup_local_interest(");
        assert!(
            cleanup.contains(conditional),
            "cleanup_local_interest must remove conditionally"
        );
        assert!(!cleanup.contains(concat!("self.local_interests.remove(", "contract)")));
    }

    /// #5780 regression: a contract this node no longer hosts or uses keeps
    /// neighbour records indefinitely, because the records keep it indexed and
    /// advertised. Reconciliation drops them once the contract has stayed
    /// unhosted and unused for `RECONCILE_MIN_UNUSED_AGE`, and unindexes it.
    #[test]
    fn reconcile_drops_records_of_an_unhosted_unused_contract_after_the_wait() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        let a = make_peer_key(1);
        let b = make_peer_key(2);
        // The shape eviction leaves: records exist, no local interest.
        manager.register_local_hosting(&contract);
        manager.register_peer_interest(&contract, a.clone(), None, false);
        assert!(manager.upsert_peer_summary(&contract, &b, StateSummary::from(vec![1u8; 64])));
        assert!(
            manager.unregister_local_hosting(&contract),
            "local interest ends"
        );
        assert!(
            manager
                .get_all_interest_hashes()
                .contains(&contract_hash(&contract))
        );

        let no = |_: &ContractKey| false;
        let first = manager.reconcile_with_hosting(&[], no, no, |_: &ContractKey| false);
        assert_eq!(
            first,
            ReconcileOutcome::default(),
            "first sighting must not act"
        );
        time.advance_time(RECONCILE_MIN_UNUSED_AGE - Duration::from_secs(1));
        assert_eq!(
            manager.reconcile_with_hosting(&[], no, no, |_: &ContractKey| false),
            ReconcileOutcome::default()
        );
        assert!(manager.get_peer_interest(&contract, &a).is_some());

        time.advance_time(Duration::from_secs(1));
        let done = manager.reconcile_with_hosting(&[], no, no, |_: &ContractKey| false);
        assert_eq!(done.contracts_dropped, 1);
        assert_eq!(done.records_dropped, 2);
        assert!(manager.get_peer_interest(&contract, &a).is_none());
        assert!(manager.get_peer_interest(&contract, &b).is_none());
        assert!(!manager.get_contracts_for_peer(&a).contains(&contract));
        assert!(
            !manager
                .get_all_interest_hashes()
                .contains(&contract_hash(&contract)),
            "a dropped contract must stop being advertised"
        );
    }

    /// Review finding (#5782): the hosting sweep's interval fires missed ticks
    /// back to back after a stall, so the wait must be elapsed time, not a
    /// count of passes. Many passes with no time passing drop nothing.
    #[test]
    fn reconcile_burst_of_passes_without_elapsed_time_drops_nothing() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let upstream = make_peer_key(1);
        manager.register_peer_interest(&contract, upstream.clone(), None, true);
        let no = |_: &ContractKey| false;
        for _ in 0..10 {
            assert_eq!(
                manager.reconcile_with_hosting(&[], no, no, |_: &ContractKey| false),
                ReconcileOutcome::default()
            );
        }
        assert!(manager.get_peer_interest(&contract, &upstream).is_some());
    }

    /// Review finding: with fewer tracked contracts than the per-pass cap, the
    /// window must wrap to the front. Without the wrap, a pass that starts at
    /// offset k never examines the first k contracts, so they are cleaned up
    /// only on passes that start at 0.
    #[test]
    fn reconcile_window_examines_every_contract_when_they_fit() {
        let (manager, time) = make_manager();
        let a = make_peer_key(1);
        let contracts: Vec<_> = (1..=5).map(make_contract_key).collect();
        for c in &contracts {
            manager.register_peer_interest(c, a.clone(), None, false);
        }
        let no = |_: &ContractKey| false;
        // Start mid-way through the key order, so the pass has to wrap.
        *manager.reconcile_cursor.lock() = Some(contracts[2]);
        manager.reconcile_with_hosting(&[], no, no, |_: &ContractKey| false);
        time.advance_time(RECONCILE_MIN_UNUSED_AGE);
        let outcome = manager.reconcile_with_hosting(&[], no, no, |_: &ContractKey| false);
        assert_eq!(outcome.contracts_dropped, contracts.len());
        for c in &contracts {
            assert!(manager.get_peer_interest(c, &a).is_none());
        }
    }

    /// Seeing the contract hosted (or in use) resets the wait: a contract that
    /// goes unhosted again must wait the full age again.
    #[test]
    fn reconcile_rehost_resets_the_wait() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        let a = make_peer_key(1);
        manager.register_peer_interest(&contract, a.clone(), None, false);
        let no = |_: &ContractKey| false;
        manager.reconcile_with_hosting(&[], no, no, |_: &ContractKey| false);
        time.advance_time(RECONCILE_MIN_UNUSED_AGE / 2);
        let hosted = |k: &ContractKey| *k == contract;
        manager.reconcile_with_hosting(&[], hosted, no, |_: &ContractKey| false);
        time.advance_time(RECONCILE_MIN_UNUSED_AGE / 2 + Duration::from_secs(1));
        manager.reconcile_with_hosting(&[], no, no, |_: &ContractKey| false);
        assert!(
            manager.get_peer_interest(&contract, &a).is_some(),
            "unhosted again for less than the full age: kept"
        );
        time.advance_time(RECONCILE_MIN_UNUSED_AGE);
        manager.reconcile_with_hosting(&[], no, no, |_: &ContractKey| false);
        assert!(manager.get_peer_interest(&contract, &a).is_none());
    }

    /// Records of a contract that is in use (local client or downstream
    /// subscriber) or held by other local interest (a delegate) are kept
    /// however long it stays unhosted.
    #[test]
    fn reconcile_keeps_records_while_in_use_or_locally_interested() {
        let (manager, time) = make_manager();
        let in_use_key = make_contract_key(1);
        let delegate_key = make_contract_key(2);
        let a = make_peer_key(1);
        manager.register_peer_interest(&in_use_key, a.clone(), None, true);
        manager.register_peer_interest(&delegate_key, a.clone(), None, false);
        manager.add_local_client(&delegate_key);
        let in_use = |k: &ContractKey| *k == in_use_key;
        let no = |_: &ContractKey| false;
        for _ in 0..3 {
            manager.reconcile_with_hosting(&[], no, in_use, |_: &ContractKey| false);
            time.advance_time(RECONCILE_MIN_UNUSED_AGE);
        }
        let upstream = manager.get_peer_interest(&in_use_key, &a).expect("kept");
        assert!(
            upstream.is_upstream,
            "the upstream record survives for unsubscribe"
        );
        assert!(manager.get_peer_interest(&delegate_key, &a).is_some());
    }

    /// The upstream record of a contract that is neither hosted nor in use is
    /// dropped after the wait too: `send_unsubscribe_upstream` runs as soon as
    /// the last subscriber goes, so two minutes later the record has no use.
    #[test]
    fn reconcile_drops_a_stale_upstream_record_after_the_wait() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        let upstream = make_peer_key(1);
        manager.register_peer_interest(&contract, upstream.clone(), None, true);
        let no = |_: &ContractKey| false;
        manager.reconcile_with_hosting(&[], no, no, |_: &ContractKey| false);
        time.advance_time(RECONCILE_MIN_UNUSED_AGE);
        let outcome = manager.reconcile_with_hosting(&[], no, no, |_: &ContractKey| false);
        assert_eq!(outcome.records_dropped, 1);
        assert!(manager.get_peer_interest(&contract, &upstream).is_none());
    }

    /// A contract flagged as locally hosted that the hosting cache no longer
    /// holds loses the flag after the wait, and then its records.
    #[test]
    fn reconcile_unregisters_a_stale_hosting_flag_then_drops_records() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        let a = make_peer_key(1);
        manager.register_local_hosting(&contract);
        manager.register_peer_interest(&contract, a.clone(), None, false);
        let no = |_: &ContractKey| false;
        manager.reconcile_with_hosting(&[], no, no, |_: &ContractKey| false);
        time.advance_time(RECONCILE_MIN_UNUSED_AGE);
        let outcome = manager.reconcile_with_hosting(&[], no, no, |_: &ContractKey| false);
        assert_eq!(outcome.hosting_flags_cleared, vec![contract]);
        assert_eq!(outcome.interest_lost, vec![contract]);
        assert_eq!(outcome.records_dropped, 1);
        assert!(!manager.has_local_interest(&contract));
        assert!(manager.get_peer_interest(&contract, &a).is_none());
    }

    /// The candidate map forgets contracts that are no longer tracked, so it
    /// cannot outgrow the tracked set.
    #[test]
    fn reconcile_candidates_forget_untracked_contracts() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let a = make_peer_key(1);
        manager.register_peer_interest(&contract, a.clone(), None, false);
        let no = |_: &ContractKey| false;
        manager.reconcile_with_hosting(&[], no, no, |_: &ContractKey| false);
        assert_eq!(manager.reconcile_candidates.len(), 1);
        assert!(manager.remove_peer_interest(&contract, &a));
        manager.reconcile_with_hosting(&[], no, no, |_: &ContractKey| false);
        assert!(manager.reconcile_candidates.is_empty());
    }

    /// A re-host and re-eviction between two
    /// passes is invisible to the passes themselves, so the wait must restart
    /// on any change in local interest. Otherwise records are dropped seconds
    /// after the latest eviction.
    #[test]
    fn reconcile_wait_restarts_when_local_interest_changes_between_passes() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        let a = make_peer_key(1);
        manager.register_peer_interest(&contract, a.clone(), None, false);
        let no = |_: &ContractKey| false;
        manager.reconcile_with_hosting(&[], no, no, |_: &ContractKey| false);
        time.advance_time(RECONCILE_MIN_UNUSED_AGE - Duration::from_secs(10));
        // Hosted and evicted again between passes; no pass sees it hosted.
        manager.register_local_hosting(&contract);
        manager.unregister_local_hosting(&contract);
        time.advance_time(Duration::from_secs(10));
        manager.reconcile_with_hosting(&[], no, no, |_: &ContractKey| false);
        assert!(
            manager.get_peer_interest(&contract, &a).is_some(),
            "10s after the latest eviction: kept"
        );
        time.advance_time(RECONCILE_MIN_UNUSED_AGE);
        manager.reconcile_with_hosting(&[], no, no, |_: &ContractKey| false);
        assert!(manager.get_peer_interest(&contract, &a).is_none());
    }

    /// A stale hosting flag is cleared even when a local client (or delegate)
    /// keeps the contract interesting. It is reported for retraction of the
    /// co-host advertisement, but not as lost interest, and the records stay.
    #[test]
    fn reconcile_clears_a_stale_flag_but_keeps_records_for_a_local_client() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        let a = make_peer_key(1);
        manager.register_local_hosting(&contract);
        manager.add_local_client(&contract);
        manager.register_peer_interest(&contract, a.clone(), None, false);
        let no = |_: &ContractKey| false;
        manager.reconcile_with_hosting(&[], no, no, |_: &ContractKey| false);
        time.advance_time(RECONCILE_MIN_UNUSED_AGE);
        let outcome = manager.reconcile_with_hosting(&[], no, no, |_: &ContractKey| false);
        assert_eq!(outcome.hosting_flags_cleared, vec![contract]);
        assert!(outcome.interest_lost.is_empty());
        assert_eq!(outcome.records_dropped, 0);
        assert!(
            !manager
                .local_interests
                .get(&contract)
                .expect("kept")
                .hosting
        );
        assert!(manager.has_local_interest(&contract));
        assert!(manager.get_peer_interest(&contract, &a).is_some());
    }

    /// A re-host that lands while a pass is dropping a contract's records
    /// stops the drop at the next record.
    #[test]
    fn reconcile_stops_dropping_when_the_contract_is_rehosted_mid_loop() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        for i in 1..=4 {
            manager.register_peer_interest(&contract, make_peer_key(i), None, false);
        }
        let no = |_: &ContractKey| false;
        manager.reconcile_with_hosting(&[], no, no, |_: &ContractKey| false);
        time.advance_time(RECONCILE_MIN_UNUSED_AGE);
        // Calls: the window check, then one per record. Hosted from the
        // third call on, so exactly one record is dropped.
        let calls = std::cell::Cell::new(0);
        let rehosted = |_: &ContractKey| {
            calls.set(calls.get() + 1);
            calls.get() >= 3
        };
        let outcome = manager.reconcile_with_hosting(&[], rehosted, no, |_: &ContractKey| false);
        assert_eq!(outcome.records_dropped, 1);
        assert_eq!(manager.get_interested_peers(&contract).len(), 3);
    }

    /// A local client that appears while a pass is dropping a contract's
    /// records stops the drop at the next record.
    #[test]
    fn reconcile_stops_dropping_when_local_interest_appears_mid_loop() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        for i in 1..=4 {
            manager.register_peer_interest(&contract, make_peer_key(i), None, false);
        }
        let no = |_: &ContractKey| false;
        manager.reconcile_with_hosting(&[], no, no, |_: &ContractKey| false);
        time.advance_time(RECONCILE_MIN_UNUSED_AGE);
        // `in_use` is called once in the window check and then once per record.
        // A client subscribes during the first record's check; adding it
        // restarts the wait, which that record's next check sees, so nothing
        // is dropped.
        let calls = std::cell::Cell::new(0);
        let client_arrives = |k: &ContractKey| {
            calls.set(calls.get() + 1);
            if calls.get() == 2 {
                manager.add_local_client(k);
            }
            false
        };
        let outcome =
            manager.reconcile_with_hosting(&[], no, client_arrives, |_: &ContractKey| false);
        assert_eq!(outcome.records_dropped, 0);
        assert_eq!(manager.get_interested_peers(&contract).len(), 4);
    }

    /// A re-host between the window check and the flag clear keeps the flag:
    /// the flag is cleared only if the contract is still unhosted right then.
    #[test]
    fn reconcile_keeps_the_flag_of_a_contract_rehosted_before_the_clear() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        manager.register_local_hosting(&contract);
        let no = |_: &ContractKey| false;
        manager.reconcile_with_hosting(&[], no, no, |_: &ContractKey| false);
        time.advance_time(RECONCILE_MIN_UNUSED_AGE);
        // Unhosted at the window check, hosted from the next check on.
        let calls = std::cell::Cell::new(0);
        let rehosted = |_: &ContractKey| {
            calls.set(calls.get() + 1);
            calls.get() >= 2
        };
        let outcome = manager.reconcile_with_hosting(&[], rehosted, no, |_: &ContractKey| false);
        assert!(outcome.hosting_flags_cleared.is_empty());
        assert!(
            manager
                .local_interests
                .get(&contract)
                .expect("kept")
                .hosting
        );
    }

    /// A re-host that lands between the
    /// "still unhosted" check and the flag clear must not leave a hosted
    /// contract without its flag. The flag is put back and nothing is
    /// reported as cleared or lost (the advertisement retraction this pass
    /// still reports re-checks hosting and leaves it alone).
    #[test]
    fn reconcile_restores_a_flag_cleared_under_a_concurrent_rehost() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        manager.register_local_hosting(&contract);
        let no = |_: &ContractKey| false;
        manager.reconcile_with_hosting(&[], no, no, |_: &ContractKey| false);
        time.advance_time(RECONCILE_MIN_UNUSED_AGE);
        // Calls: the window check, the check before the clear, the check
        // after it. Hosted only by the third.
        let calls = std::cell::Cell::new(0);
        let rehosted_during_clear = |_: &ContractKey| {
            calls.set(calls.get() + 1);
            calls.get() >= 3
        };
        let outcome =
            manager.reconcile_with_hosting(&[], rehosted_during_clear, no, |_: &ContractKey| false);
        assert!(outcome.hosting_flags_cleared.is_empty());
        assert!(outcome.interest_lost.is_empty());
        assert!(
            manager
                .local_interests
                .get(&contract)
                .expect("restored")
                .hosting
        );
    }
    /// The same restore when a local client keeps the entry, so clearing the
    /// flag did not end local interest.
    #[test]
    fn reconcile_restores_a_flag_cleared_under_a_rehost_with_a_local_client() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        manager.register_local_hosting(&contract);
        manager.add_local_client(&contract);
        let no = |_: &ContractKey| false;
        manager.reconcile_with_hosting(&[], no, no, |_: &ContractKey| false);
        time.advance_time(RECONCILE_MIN_UNUSED_AGE);
        let calls = std::cell::Cell::new(0);
        let rehosted_during_clear = |_: &ContractKey| {
            calls.set(calls.get() + 1);
            calls.get() >= 3
        };
        let outcome =
            manager.reconcile_with_hosting(&[], rehosted_during_clear, no, |_: &ContractKey| false);
        assert_eq!(
            calls.get(),
            3,
            "window check, check before the clear, check after"
        );
        assert!(outcome.hosting_flags_cleared.is_empty());
        assert!(
            manager
                .local_interests
                .get(&contract)
                .expect("kept")
                .hosting
        );
        assert!(manager.has_local_interest(&contract));
    }

    /// Every pass reports each contract past the wait that is neither hosted
    /// nor in use for advertisement retraction (#5782), including one whose
    /// records a local client keeps. The caller's retraction refuses while
    /// this node's own lease is live, so reporting every pass is what retracts
    /// an advertisement once that lease lapses.
    #[test]
    fn reconcile_reports_advertisements_to_retract_every_pass() {
        let (manager, time) = make_manager();
        let unhosted = make_contract_key(1);
        let hosted = make_contract_key(2);
        let watched = make_contract_key(3);
        for c in [&unhosted, &hosted, &watched] {
            manager.register_peer_interest(c, make_peer_key(1), None, true);
        }
        manager.add_local_client(&watched);
        let is_hosted = |k: &ContractKey| *k == hosted;
        let no = |_: &ContractKey| false;
        let first = manager.reconcile_with_hosting(&[], is_hosted, no, |_: &ContractKey| false);
        assert!(
            first.advertisements_to_retract.is_empty(),
            "not past the wait"
        );
        time.advance_time(RECONCILE_MIN_UNUSED_AGE);
        let mut expected = vec![watched];
        let second = manager.reconcile_with_hosting(&[], is_hosted, no, |_: &ContractKey| false);
        // `unhosted` was dropped this pass; `watched` stays tracked.
        assert!(second.advertisements_to_retract.contains(&unhosted));
        assert!(second.advertisements_to_retract.contains(&watched));
        assert!(!second.advertisements_to_retract.contains(&hosted));
        let third = manager.reconcile_with_hosting(&[], is_hosted, no, |_: &ContractKey| false);
        expected.sort_unstable_by(|a, b| a.id().as_bytes().cmp(b.id().as_bytes()));
        assert_eq!(third.advertisements_to_retract, expected, "reported again");
    }

    /// While this node's own lease is live a contract keeps its records (a
    /// subscribe still fetching the body needs the upstream one) and is not
    /// reported for retraction; once the lease lapses the next pass reports
    /// it and drops the records (#5782).
    #[test]
    fn reconcile_keeps_records_while_an_own_lease_is_live() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        manager.register_peer_interest(&contract, make_peer_key(1), None, true);
        manager.register_peer_interest(&contract, make_peer_key(2), None, false);
        let no = |_: &ContractKey| false;
        let lease = std::cell::Cell::new(true);
        let holds_lease = |_: &ContractKey| lease.get();
        manager.reconcile_with_hosting(&[], no, no, holds_lease);
        time.advance_time(RECONCILE_MIN_UNUSED_AGE);
        let live = manager.reconcile_with_hosting(&[], no, no, holds_lease);
        assert!(live.advertisements_to_retract.is_empty(), "lease live");
        assert_eq!(live.records_dropped, 0, "lease live");
        assert_eq!(manager.get_interested_peers(&contract).len(), 2);
        lease.set(false);
        let lapsed = manager.reconcile_with_hosting(&[], no, no, holds_lease);
        assert_eq!(lapsed.advertisements_to_retract, vec![contract]);
        assert_eq!(lapsed.records_dropped, 2);
    }

    /// A subscribe refreshing a record already in the pass's snapshot as its
    /// upstream restarts the wait, and the drop stops, so the refreshed
    /// upstream record survives (#5782). The removal's wait check is the only
    /// one in the loop, so this fails without it; that it runs under the
    /// shard guard is pinned by `remove_checks_the_wait_under_the_shard_guard`
    /// (a single-threaded test cannot interleave inside the guard).
    #[test]
    fn reconcile_stops_dropping_when_the_wait_restarts_mid_loop() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        for i in 1..=4 {
            manager.register_peer_interest(&contract, make_peer_key(i), None, false);
        }
        let no = |_: &ContractKey| false;
        manager.reconcile_with_hosting(&[], no, no, no);
        time.advance_time(RECONCILE_MIN_UNUSED_AGE);
        // `in_use` calls: the window check, then one per record. The first
        // record is refreshed as upstream during its own check.
        let calls = std::cell::Cell::new(0);
        let refreshed = std::cell::Cell::new(false);
        let upstream_refreshes = |k: &ContractKey| {
            calls.set(calls.get() + 1);
            if calls.get() == 2 {
                let peers = manager.get_interested_peers(k);
                refreshed.set(manager.refresh_peer_interest_with_upstream(k, &peers[0].0, true));
            }
            false
        };
        let outcome = manager.reconcile_with_hosting(&[], no, upstream_refreshes, no);
        assert!(refreshed.get(), "the refresh found the record");
        assert_eq!(outcome.records_dropped, 0);
        let peers = manager.get_interested_peers(&contract);
        assert_eq!(peers.len(), 4);
        assert!(peers.iter().any(|(_, interest)| interest.is_upstream));
    }

    /// `remove_peer_interest_if` leaves the record and every index untouched
    /// when `allowed` refuses, and reports an absent record as `Some(false)`.
    #[test]
    fn remove_peer_interest_if_refused_leaves_the_record() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_peer_key(1);
        manager.register_peer_interest(&contract, peer.clone(), None, true);
        let refused = manager.remove_peer_interest_if(
            &contract,
            &peer,
            InterestRemovalCause::Eviction,
            || false,
        );
        assert_eq!(refused, None);
        assert!(manager.get_peer_interest(&contract, &peer).is_some());
        assert_eq!(manager.get_interested_peers(&contract).len(), 1);
        let absent = manager.remove_peer_interest_if(
            &contract,
            &make_peer_key(2),
            InterestRemovalCause::Eviction,
            || true,
        );
        assert_eq!(absent, Some(false));
    }

    /// The race argument behind reconciliation's removal (#5782) is an
    /// ordering: the removal evaluates `allowed` after taking the contract's
    /// shard guard and before removing, the upstream refresh restarts the
    /// wait before taking that guard, and the pass passes its wait check as
    /// `allowed`. Code lines only.
    #[test]
    fn remove_checks_the_wait_under_the_shard_guard() {
        const FULL: &str = include_str!("interest.rs");
        let prod = &FULL[..FULL.find("\nmod tests {").expect("test module")];
        let body = |sig: &str| -> String {
            let at = prod
                .find(sig)
                .unwrap_or_else(|| panic!("`{sig}` not found"));
            let end = at + prod[at..].find("\n    }\n").expect("method end");
            prod[at..end]
                .lines()
                .filter(|line| !line.trim_start().starts_with("//"))
                .flat_map(|line| line.chars())
                .filter(|c| !c.is_whitespace())
                .collect()
        };
        let remove = body("    fn remove_peer_interest_if(");
        assert!(remove.contains(concat!(
            "ifletSome(mutentry)=self.interested_peers.get_mut(contract){",
            "if!allowed(){returnNone;}letremoved_interest=entry.remove(peer);"
        )));
        let refresh = body("    pub fn refresh_peer_interest_with_upstream(");
        let reset = refresh
            .find("self.reset_reconcile_wait(contract);")
            .expect("reset");
        let guard = refresh
            .find("self.interested_peers.get_mut(contract)")
            .expect("guard");
        assert!(
            reset < guard,
            "the refresh must restart the wait before the guard"
        );
        let pass = body("    pub(crate) fn reconcile_with_hosting(");
        assert!(pass.contains(concat!(
            "matchself.remove_peer_interest_if(&key,&peer,",
            "InterestRemovalCause::Eviction,wait_unchanged,){None=>break,"
        )));
        assert!(pass.contains(concat!(
            "letwait_unchanged=||self.reconcile_candidates.get(&key)",
            ".map(|seen|*seen)==Some(first_seen);"
        )));
    }

    /// `unregister_local_hosting` restarts the wait (every caller other than
    /// reconciliation itself, e.g. the eviction loops, goes through it).
    #[test]
    fn unregister_local_hosting_restarts_the_wait() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        manager.register_local_hosting(&contract);
        manager.register_peer_interest(&contract, make_peer_key(1), None, false);
        let no = |_: &ContractKey| false;
        manager.reconcile_with_hosting(&[], no, no, no);
        time.advance_time(RECONCILE_MIN_UNUSED_AGE - Duration::from_secs(10));
        manager.unregister_local_hosting(&contract);
        time.advance_time(Duration::from_secs(10));
        let outcome = manager.reconcile_with_hosting(&[], no, no, no);
        assert_eq!(outcome.records_dropped, 0, "the wait restarted");
    }

    /// Local interest added without restarting the wait (no current writer
    /// does that, so the test writes the entry directly) still stops a drop
    /// at the next record.
    #[test]
    fn reconcile_stops_dropping_for_local_interest_that_skips_the_wait_reset() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        for i in 1..=4 {
            manager.register_peer_interest(&contract, make_peer_key(i), None, false);
        }
        let no = |_: &ContractKey| false;
        manager.reconcile_with_hosting(&[], no, no, no);
        time.advance_time(RECONCILE_MIN_UNUSED_AGE);
        // `in_use` calls: the window check, then one per record, after that
        // record's local-interest check. Interest appears during the first
        // record's check, so that record is dropped and the second stops.
        let calls = std::cell::Cell::new(0);
        let interest_appears = |k: &ContractKey| {
            calls.set(calls.get() + 1);
            if calls.get() == 2 {
                manager
                    .local_interests
                    .entry(*k)
                    .or_default()
                    .local_client_count = 1;
            }
            false
        };
        let outcome = manager.reconcile_with_hosting(&[], no, interest_appears, no);
        assert_eq!(outcome.records_dropped, 1);
        assert_eq!(manager.get_interested_peers(&contract).len(), 3);
    }

    /// A lease that appears while a pass is dropping a contract's records
    /// (a subscribe finalizing) stops the drop at the next record.
    #[test]
    fn reconcile_stops_dropping_when_a_lease_appears_mid_loop() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        for i in 1..=4 {
            manager.register_peer_interest(&contract, make_peer_key(i), None, false);
        }
        let no = |_: &ContractKey| false;
        manager.reconcile_with_hosting(&[], no, no, no);
        time.advance_time(RECONCILE_MIN_UNUSED_AGE);
        // `holds_lease` calls: the check before the flag clear, then one per
        // record. Held from the third call on, so exactly one record is
        // dropped.
        let calls = std::cell::Cell::new(0);
        let lease_arrives = |_: &ContractKey| {
            calls.set(calls.get() + 1);
            calls.get() >= 3
        };
        let outcome = manager.reconcile_with_hosting(&[], no, no, lease_arrives);
        assert_eq!(outcome.records_dropped, 1);
        assert_eq!(manager.get_interested_peers(&contract).len(), 3);
    }

    /// An advertised contract with no interest record and no local interest is
    /// still examined (#5782): once it is past the wait, unhosted, unused and
    /// unleased it is reported for retraction. Before, such a contract was
    /// untracked, so an advertisement left after its records went (for
    /// example by an upstream unsubscribe) stood until restart.
    #[test]
    fn reconcile_reports_an_advertised_contract_with_no_records() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        let advertised = [contract];
        let no = |_: &ContractKey| false;
        let lease = std::cell::Cell::new(true);
        let holds_lease = |_: &ContractKey| lease.get();
        let first = manager.reconcile_with_hosting(&advertised, no, no, holds_lease);
        assert!(
            first.advertisements_to_retract.is_empty(),
            "not past the wait"
        );
        time.advance_time(RECONCILE_MIN_UNUSED_AGE);
        let leased = manager.reconcile_with_hosting(&advertised, no, no, holds_lease);
        assert!(leased.advertisements_to_retract.is_empty(), "lease live");
        lease.set(false);
        let lapsed = manager.reconcile_with_hosting(&advertised, no, no, holds_lease);
        assert_eq!(lapsed.advertisements_to_retract, vec![contract]);
        let hosted = manager.reconcile_with_hosting(&advertised, |_: &ContractKey| true, no, no);
        assert!(hosted.advertisements_to_retract.is_empty(), "hosted");
    }

    /// A leased contract keeps its stale hosting flag too: clearing it would
    /// tell neighbours interest ended while a subscribe is still forming.
    #[test]
    fn reconcile_keeps_the_flag_of_a_leased_contract() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        manager.register_local_hosting(&contract);
        let no = |_: &ContractKey| false;
        let yes = |_: &ContractKey| true;
        manager.reconcile_with_hosting(&[], no, no, yes);
        time.advance_time(RECONCILE_MIN_UNUSED_AGE);
        let outcome = manager.reconcile_with_hosting(&[], no, no, yes);
        assert!(outcome.hosting_flags_cleared.is_empty());
        assert!(outcome.interest_lost.is_empty());
        assert!(
            manager
                .local_interests
                .get(&contract)
                .expect("kept")
                .hosting
        );
    }

    /// Only an upstream registration restarts the wait: a neighbour's
    /// non-upstream record arriving after the wait does not keep the
    /// contract's records.
    #[test]
    fn reconcile_wait_does_not_restart_for_a_non_upstream_registration() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        manager.register_peer_interest(&contract, make_peer_key(1), None, false);
        let no = |_: &ContractKey| false;
        manager.reconcile_with_hosting(&[], no, no, no);
        time.advance_time(RECONCILE_MIN_UNUSED_AGE);
        manager.register_peer_interest(&contract, make_peer_key(2), None, false);
        let outcome = manager.reconcile_with_hosting(&[], no, no, no);
        assert_eq!(outcome.records_dropped, 2, "the wait did not restart");
    }

    /// A subscribe registering its upstream restarts the wait, so the records
    /// it is about to use are not dropped while it fetches the body.
    #[test]
    fn reconcile_wait_restarts_when_an_upstream_is_registered() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        manager.register_peer_interest(&contract, make_peer_key(1), None, false);
        let no = |_: &ContractKey| false;
        manager.reconcile_with_hosting(&[], no, no, |_: &ContractKey| false);
        time.advance_time(RECONCILE_MIN_UNUSED_AGE);
        manager.register_peer_interest(&contract, make_peer_key(2), None, true);
        let outcome = manager.reconcile_with_hosting(&[], no, no, |_: &ContractKey| false);
        assert_eq!(outcome.records_dropped, 0, "the wait restarted");
        assert!(
            manager
                .get_peer_interest(&contract, &make_peer_key(2))
                .is_some()
        );
    }

    /// With more tracked contracts than one
    /// pass examines, coverage must not depend on map iteration order or on
    /// keys coming and going. The cursor is a contract id, so every contract
    /// is reached within ceil(n / MAX) passes even while others are added.
    #[test]
    fn reconcile_reaches_every_contract_beyond_one_window_despite_churn() {
        let (manager, time) = make_manager();
        let a = make_peer_key(1);
        let n = MAX_RECONCILE_KEYS_PER_PASS * 2 + 7;
        let contracts: Vec<_> = (0..n as u32).map(make_unique_contract_key).collect();
        for c in &contracts {
            manager.register_peer_interest(c, a.clone(), None, false);
        }
        let no = |_: &ContractKey| false;
        let passes = n.div_ceil(MAX_RECONCILE_KEYS_PER_PASS);
        // First sighting of every contract, with new contracts arriving.
        for i in 0..passes {
            manager.register_peer_interest(
                &make_unique_contract_key(1_000_000 + i as u32),
                a.clone(),
                None,
                false,
            );
            manager.reconcile_with_hosting(&[], no, no, |_: &ContractKey| false);
        }
        time.advance_time(RECONCILE_MIN_UNUSED_AGE);
        // The original contracts plus the newcomers fit in one more round.
        for _ in 0..=passes {
            manager.reconcile_with_hosting(&[], no, no, |_: &ContractKey| false);
        }
        for c in &contracts {
            assert!(
                manager.get_peer_interest(c, &a).is_none(),
                "{c} never reached"
            );
        }
    }

    /// The charge for a record whose summary is not our own.
    const COUNTED_RECORD_BYTES: u64 = PEER_INTEREST_ENTRY_BYTES + LEDGER_RECORD_BYTES;

    /// #5647: the hosting cache charges each contract what the interest manager
    /// actually holds for it, so the figure must follow summary bytes exactly as
    /// they are stored, replaced and removed, and must not leak across contracts.
    #[test]
    fn resident_bytes_for_tracks_stored_summary_bytes() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let other = make_contract_key(2);
        let a = make_unique_peer_key(1);
        let b = make_unique_peer_key(2);

        assert_eq!(manager.resident_bytes_for(&contract), 0);

        assert!(manager.upsert_peer_summary(&contract, &a, StateSummary::from(vec![0u8; 1000])));
        assert_eq!(
            manager.resident_bytes_for(&contract),
            COUNTED_RECORD_BYTES + 1000
        );

        assert!(manager.upsert_peer_summary(&contract, &b, StateSummary::from(vec![0u8; 300])));
        assert_eq!(
            manager.resident_bytes_for(&contract),
            2 * COUNTED_RECORD_BYTES + 1300
        );

        // Replacing a summary charges the new size, not the sum of both.
        assert!(manager.upsert_peer_summary(&contract, &a, StateSummary::from(vec![0u8; 10])));
        assert_eq!(
            manager.resident_bytes_for(&contract),
            2 * COUNTED_RECORD_BYTES + 310
        );

        // Another contract's records are not charged here.
        assert!(manager.upsert_peer_summary(&other, &a, StateSummary::from(vec![0u8; 5000])));
        assert_eq!(
            manager.resident_bytes_for(&contract),
            2 * COUNTED_RECORD_BYTES + 310
        );

        assert!(manager.remove_peer_interest(&contract, &b));
        assert_eq!(
            manager.resident_bytes_for(&contract),
            COUNTED_RECORD_BYTES + 10
        );
    }

    /// #5647 with #5786: N neighbours that sent identical summaries are charged
    /// one summary's bytes plus N record charges, and the shared summary stops
    /// being charged only when its last holder changes or leaves.
    #[test]
    fn resident_bytes_for_charges_identical_summaries_once() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let peers: Vec<PeerKey> = (1..=20).map(make_unique_peer_key).collect();
        let summary = vec![9u8; 33_000];

        for peer in &peers {
            assert!(manager.upsert_peer_summary(
                &contract,
                peer,
                StateSummary::from(summary.clone())
            ));
        }
        assert_eq!(manager.distinct_summary_bytes_for(&contract), 33_000);
        assert_eq!(
            manager.resident_bytes_for(&contract),
            33_000 + 20 * COUNTED_RECORD_BYTES,
            "20 identical summaries are one summary's bytes plus 20 record charges"
        );

        // One neighbour moves to a different version: two distinct summaries.
        assert!(manager.upsert_peer_summary(
            &contract,
            &peers[0],
            StateSummary::from(vec![1u8; 500])
        ));
        assert_eq!(
            manager.resident_bytes_for(&contract),
            33_000 + 500 + 20 * COUNTED_RECORD_BYTES
        );

        // The shared summary is charged until its last holder leaves.
        for peer in &peers[1..19] {
            assert!(manager.remove_peer_interest(&contract, peer));
        }
        assert_eq!(
            manager.resident_bytes_for(&contract),
            33_000 + 500 + 2 * COUNTED_RECORD_BYTES
        );
        assert!(manager.remove_peer_interest(&contract, &peers[19]));
        assert_eq!(
            manager.resident_bytes_for(&contract),
            500 + COUNTED_RECORD_BYTES
        );
        assert_eq!(
            manager.total_resident_bytes(),
            manager.resident_bytes_for(&contract)
        );
    }

    fn oversized_count(manager: &TestInterestManager, source: SummaryPopulationSource) -> u64 {
        manager.interest_lifecycle_metrics.population[source.index()]
            [SummaryPopulationOutcome::RejectedOversized.index()]
        .load(Ordering::Relaxed)
    }

    fn all_hosted(_: &ContractKey) -> bool {
        true
    }

    /// #5647, #5781: a contract's distinct neighbour-summary bytes are capped
    /// at four times our own summary plus 64 KiB when ours is known, and at
    /// 128 KiB when it is not; never above the legal maximum.
    #[test]
    fn contract_summary_cap_follows_our_summary() {
        use crate::wasm_runtime::MAX_STATE_SIZE;
        assert_eq!(contract_summary_cap(None), FALLBACK_CONTRACT_SUMMARY_CAP);
        assert_eq!(contract_summary_cap(None), 128 * 1024);
        // A River room: ~33 KB of our own allows ~196 KB of distinct summaries.
        assert_eq!(contract_summary_cap(Some(33_000)), 4 * 33_000 + 64 * 1024);
        assert_eq!(contract_summary_cap(Some(0)), 64 * 1024);
        assert_eq!(
            contract_summary_cap(Some(MAX_STATE_SIZE)),
            MAX_STATE_SIZE as u64
        );
    }

    /// A contract may hold one summary per neighbour on top of the fixed cap,
    /// up to an eighth of the node-wide budget and never less than the fixed
    /// cap. A summary over a quarter longer than ours gets the fixed cap only.
    #[test]
    fn summary_cap_grows_with_neighbours_within_the_node_budget() {
        const MIB: u64 = 1024 * 1024;
        let own = Some(43_000);
        let base = contract_summary_cap(own);
        let cap = |records, budget| summary_cap_for_len(own, 43_000, records, budget);
        assert_eq!(cap(0, 16 * MIB), base);
        assert_eq!(cap(30, 16 * MIB), base + 30 * 53_750);
        assert_eq!(cap(512, 16 * MIB), 2 * MIB);
        assert_eq!(cap(512, 0), base);
        assert_eq!(
            summary_cap_for_len(own, 53_750, 30, 16 * MIB),
            cap(30, 16 * MIB)
        );
        assert_eq!(summary_cap_for_len(own, 53_751, 30, 16 * MIB), base);
        assert_eq!(
            summary_cap_for_len(None, 0, 512, u64::MAX),
            FALLBACK_CONTRACT_SUMMARY_CAP
        );
        assert_eq!(
            summary_cap_for_len(Some(1_000_000), 1_000_000, 512, u64::MAX),
            crate::wasm_runtime::MAX_STATE_SIZE as u64
        );
    }

    const ROOM_SUMMARY: usize = 43_000;
    const ROOM_PEERS: u32 = 40;

    /// A room summary that only `peer` holds, at the room's `version`.
    fn room_summary(version: u32, peer: u32) -> StateSummary<'static> {
        let mut bytes = vec![0u8; ROOM_SUMMARY];
        bytes[..4].copy_from_slice(&version.to_le_bytes());
        bytes[4..8].copy_from_slice(&peer.to_le_bytes());
        StateSummary::from(bytes)
    }

    /// 40 neighbours, each on a version of its own, keep their summaries both
    /// when they are written and across a sweep, at the smallest node budget.
    /// Every one that is dropped costs a full-state send.
    #[test]
    fn a_busy_room_keeps_every_neighbours_summary() {
        let (manager, _time) = make_manager();
        manager.set_neighbour_summary_budget(16 * 1024 * 1024);
        let room = make_contract_key(1);
        let ours = room_summary(1, u32::MAX);
        for i in 0..ROOM_PEERS {
            manager.upsert_peer_summary_bounded(
                &room,
                &make_unique_peer_key(i),
                room_summary(1, i),
                SummaryPopulationSource::InterestSummary,
                Some(&ours),
            );
        }
        let known = || {
            (0..ROOM_PEERS)
                .filter(|i| manager.has_peer_summary(&room, &make_unique_peer_key(*i)))
                .count()
        };
        assert_eq!(known(), ROOM_PEERS as usize);
        manager.enforce_summary_bounds(1024 * 1024, all_hosted);
        assert_eq!(known(), ROOM_PEERS as usize);
    }

    /// Neighbours cannot push each other's summaries out of a busy room. One
    /// fills the whole fixed cap while the room holds little; the others still
    /// all fit, even at the longest usual length. The next sweep drops the
    /// over-long summary and no other.
    #[test]
    fn neighbours_cannot_crowd_each_other_out_of_a_busy_room() {
        let (manager, _time) = make_manager();
        manager.set_neighbour_summary_budget(64 * 1024 * 1024);
        let room = make_contract_key(1);
        let ours = room_summary(1, u32::MAX);
        let accepted = |i: u32, len: usize| {
            let outcome = manager.upsert_peer_summary_bounded(
                &room,
                &make_unique_peer_key(i),
                StateSummary::from(vec![i as u8; len]),
                SummaryPopulationSource::InterestSummary,
                Some(&ours),
            );
            outcome != SummaryPopulationOutcome::RejectedOversized
        };
        let base = contract_summary_cap(Some(ROOM_SUMMARY)) as usize;
        let longest_usual = ROOM_SUMMARY + ROOM_SUMMARY / 4;
        assert!(!accepted(0, base + 1));
        assert!(accepted(0, base));
        for i in 1..ROOM_PEERS {
            assert!(accepted(i, longest_usual), "neighbour {i}");
        }
        // The total has room for one more byte, but the fixed cap is used up.
        let held = manager.distinct_summary_bytes_for(&room);
        let cap = summary_cap_for_len(
            Some(ROOM_SUMMARY),
            longest_usual,
            ROOM_PEERS as usize,
            64 * 1024 * 1024,
        );
        assert!(held > base as u64 && held < cap, "held {held}, cap {cap}");
        assert!(!accepted(1, longest_usual + 1));
        assert!(accepted(1, longest_usual));

        let trim = manager.enforce_summary_bounds(1024 * 1024, all_hosted);
        assert_eq!(
            (trim.summaries_cleared, trim.bytes_cleared),
            (1, base as u64)
        );
        assert!(!manager.has_peer_summary(&room, &make_unique_peer_key(0)));
    }

    /// However many neighbours act together, one contract gets at most an
    /// eighth of the node-wide budget this way, on both write paths, and
    /// another contract can still store summaries.
    #[test]
    fn many_neighbours_get_at_most_an_eighth_of_the_node_budget() {
        const NODE_BUDGET: u64 = 8 * 1024 * 1024;
        let ceiling = NODE_BUDGET / CONTRACT_SUMMARY_BUDGET_DIVISOR;
        for by_registration in [false, true] {
            let (manager, _time) = make_manager();
            manager.set_neighbour_summary_budget(NODE_BUDGET);
            let room = make_contract_key(1);
            let ours = room_summary(1, u32::MAX);
            manager.upsert_peer_summary_from(
                &room,
                &make_unique_peer_key(1_000),
                ours,
                SummaryPopulationSource::DigestAgreement,
            );
            for i in 0..60 {
                let (peer, summary) = (make_unique_peer_key(i), room_summary(1, i));
                if by_registration {
                    manager.register_peer_interest(&room, peer, Some(summary), false);
                } else {
                    manager.upsert_peer_summary(&room, &peer, summary);
                }
                assert!(manager.distinct_summary_bytes_for(&room) <= ceiling);
            }
            let held = manager.distinct_summary_bytes_for(&room);
            assert!(
                held + ROOM_SUMMARY as u64 > ceiling,
                "filled up to the ceiling: {held}"
            );
            assert!(manager.upsert_peer_summary(
                &make_contract_key(2),
                &make_unique_peer_key(0),
                room_summary(2, 0)
            ));
        }
    }

    /// The next sweep trims a busy room to a cap that shrank, whether the node
    /// budget or our own summary did.
    #[test]
    fn sweep_trims_a_busy_room_to_a_shrunken_cap() {
        const MIB: u64 = 1024 * 1024;
        let (manager, _time) = make_manager();
        manager.set_neighbour_summary_budget(16 * MIB);
        let room = make_contract_key(1);
        let report = |i: u32, ours: &StateSummary<'static>| {
            manager.upsert_peer_summary_bounded(
                &room,
                &make_unique_peer_key(i),
                room_summary(1, i),
                SummaryPopulationSource::InterestSummary,
                Some(ours),
            )
        };
        let ours = room_summary(1, u32::MAX);
        for i in 0..ROOM_PEERS {
            report(i, &ours);
        }
        let sweep = || manager.enforce_summary_bounds(4 * MIB, all_hosted);
        assert_eq!(sweep().summaries_cleared, 0);

        // An eighth of 8 MiB holds 24 summaries of 43,000 bytes.
        manager.set_neighbour_summary_budget(8 * MIB);
        let trim = sweep();
        assert_eq!((trim.contracts_over_cap, trim.summaries_cleared), (1, 16));
        assert_eq!(manager.distinct_summary_bytes_for(&room), 24 * 43_000);

        // Next to a 10,000-byte summary of ours they are all over-long, and
        // the fixed cap of 105,536 bytes holds two.
        report(0, &StateSummary::from(vec![7u8; 10_000]));
        let trim = sweep();
        assert_eq!(trim.contracts_over_cap, 1);
        assert_eq!(manager.distinct_summary_bytes_for(&room), 2 * 43_000);
    }

    /// The per-record charge used in `resident_bytes_for`, pinned so that a
    /// change to what every neighbour record costs in memory is deliberate.
    #[test]
    fn peer_interest_entry_bytes_is_176() {
        assert_eq!(PEER_INTEREST_ENTRY_BYTES, 176);
        assert_eq!(LEDGER_RECORD_BYTES, 72);
    }

    /// #5647, #5781: an oversized summary is not stored and is counted. An
    /// untracked peer gets no record (and no empty contract entry is left
    /// behind); a tracked peer keeps its record, has its TTL refreshed, and
    /// loses its previous summary, tagged `ClearedOverSizeBound`.
    #[test]
    fn oversized_summary_is_refused_and_the_record_keeps_its_ttl() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_peer_key(1);
        let cap = FALLBACK_CONTRACT_SUMMARY_CAP as usize;
        let over = || StateSummary::from(vec![0u8; cap + 1]);

        assert_eq!(
            manager.upsert_peer_summary_from(
                &contract,
                &peer,
                over(),
                SummaryPopulationSource::InboundBroadcast
            ),
            SummaryPopulationOutcome::RejectedOversized
        );
        assert!(manager.get_peer_interest(&contract, &peer).is_none());
        assert_eq!(manager.resident_bytes_for(&contract), 0);
        assert!(
            manager.contracts_with_peer_records().is_empty(),
            "a refused upsert for an untracked peer leaves no contract entry"
        );
        assert_eq!(
            oversized_count(&manager, SummaryPopulationSource::InboundBroadcast),
            1
        );

        assert!(manager.upsert_peer_summary(&contract, &peer, StateSummary::from(vec![7u8; 10])));
        time.advance_time(Duration::from_secs(600));
        let now = time.now();
        assert!(!manager.upsert_peer_summary(&contract, &peer, over()));
        let record = manager
            .get_peer_interest(&contract, &peer)
            .expect("the record stays");
        assert!(record.summary().is_none(), "no bytes retained");
        assert_eq!(
            record.summary_missing_reason(),
            Some(SummaryMissingReason::ClearedOverSizeBound)
        );
        assert_eq!(record.last_refreshed, now, "the TTL is refreshed");
        assert_eq!(
            oversized_count(&manager, SummaryPopulationSource::Unknown),
            1
        );
        assert_eq!(
            manager.resident_bytes_for(&contract),
            PEER_INTEREST_ENTRY_BYTES
        );

        // A summary exactly at the cap is stored.
        assert!(manager.upsert_peer_summary(&contract, &peer, StateSummary::from(vec![0u8; cap])));
    }

    /// #5647: `update_peer_summary` and `register_peer_interest` treat a
    /// summary over the contract's cap the same way: not stored, counted,
    /// record kept (or, for a registration, created without a summary) with
    /// a fresh TTL.
    #[test]
    fn oversized_summary_is_handled_the_same_by_update_and_register() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        let a = make_unique_peer_key(1);
        let b = make_unique_peer_key(2);
        let over = || StateSummary::from(vec![0u8; FALLBACK_CONTRACT_SUMMARY_CAP as usize + 1]);

        assert!(manager.upsert_peer_summary(&contract, &a, StateSummary::from(vec![7u8; 10])));
        time.advance_time(Duration::from_secs(600));
        let now = time.now();
        manager.update_peer_summary(&contract, &a, over());
        let record = manager
            .get_peer_interest(&contract, &a)
            .expect("record stays");
        assert!(record.summary().is_none());
        assert_eq!(
            record.summary_missing_reason(),
            Some(SummaryMissingReason::ClearedOverSizeBound)
        );
        assert_eq!(record.last_refreshed, now);
        assert_eq!(
            oversized_count(&manager, SummaryPopulationSource::Unknown),
            1
        );

        manager.update_peer_summary(&contract, &a, StateSummary::from(vec![8u8; 12]));
        assert_eq!(
            manager
                .get_peer_summary(&contract, &a)
                .map(|s| s.as_ref().len()),
            Some(12),
            "a legal update is still stored"
        );

        assert!(manager.register_peer_interest(&contract, b.clone(), Some(over()), false));
        let record = manager
            .get_peer_interest(&contract, &b)
            .expect("registered");
        assert!(record.summary().is_none());
        assert_eq!(
            record.summary_missing_reason(),
            Some(SummaryMissingReason::ClearedOverSizeBound),
            "a refused registration is tagged, not read as never populated"
        );
        assert_eq!(record.last_refreshed, now);
        assert_eq!(
            oversized_count(&manager, SummaryPopulationSource::Unknown),
            2
        );
        assert_eq!(
            manager.resident_bytes_for(&contract),
            2 * PEER_INTEREST_ENTRY_BYTES + LEDGER_RECORD_BYTES + 12
        );
    }

    /// #5781: once our own summary's length is known (here from the
    /// `Summaries` exchange), the contract's cap is relative to it on EVERY
    /// path, including an inbound broadcast's sender summary, which has no
    /// summary of ours at hand. Our own bytes are limited only by the legal
    /// maximum.
    #[test]
    fn contract_cap_is_relative_to_our_summary_on_every_path() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let a = make_unique_peer_key(1);
        let b = make_unique_peer_key(2);
        let c = make_unique_peer_key(3);
        let ours = StateSummary::from(vec![5u8; 1_000]);
        let cap = contract_summary_cap(Some(1_000)) as usize; // 69,536

        // The Summaries exchange: our 1,000 bytes, the peer's 30,000.
        assert_eq!(
            manager.upsert_peer_summary_bounded(
                &contract,
                &a,
                StateSummary::from(vec![1u8; 30_000]),
                SummaryPopulationSource::InterestSummary,
                Some(&ours),
            ),
            SummaryPopulationOutcome::CreatedUntracked
        );
        // An inbound broadcast's 50,000 bytes would fit the 128 KiB fallback
        // but take the contract to 80,000 > 69,536: refused.
        assert!(30_000 + 50_000 > cap && 50_000 < FALLBACK_CONTRACT_SUMMARY_CAP as usize);
        assert_eq!(
            manager.upsert_peer_summary_from(
                &contract,
                &b,
                StateSummary::from(vec![2u8; 50_000]),
                SummaryPopulationSource::InboundBroadcast,
            ),
            SummaryPopulationOutcome::RejectedOversized
        );
        // Bytes another neighbour already sent add nothing, so they fit.
        assert!(
            manager.upsert_peer_summary_from(
                &contract,
                &b,
                StateSummary::from(vec![1u8; 30_000]),
                SummaryPopulationSource::ResyncResponse,
            ) != SummaryPopulationOutcome::RejectedOversized
        );
        assert_eq!(manager.distinct_summary_bytes_for(&contract), 30_000);

        // Our own 2 MiB summary, recorded as delivered to a peer.
        assert_eq!(
            manager.upsert_peer_summary_from(
                &contract,
                &c,
                StateSummary::from(vec![3u8; 2 * 1024 * 1024]),
                SummaryPopulationSource::Delivery,
            ),
            SummaryPopulationOutcome::CreatedUntracked
        );
    }

    /// #5781 per-contract cap while our own summary is unknown: identities
    /// acting together cannot get past it, however many records they add.
    /// Five identities sending the same 128 KiB summary hold it once; any
    /// further distinct summary is refused, whoever sends it.
    #[test]
    fn colluding_identities_cannot_exceed_the_contract_cap() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let cap = FALLBACK_CONTRACT_SUMMARY_CAP as usize;
        for i in 1..=5 {
            assert!(manager.upsert_peer_summary(
                &contract,
                &make_unique_peer_key(i),
                StateSummary::from(vec![9u8; cap])
            ));
        }
        for i in 6..=10 {
            assert!(!manager.upsert_peer_summary(
                &contract,
                &make_unique_peer_key(i),
                StateSummary::from(vec![i as u8; 1_000])
            ));
        }
        assert_eq!(manager.distinct_summary_bytes_for(&contract), cap as u64);
        assert!(
            manager.resident_bytes_for(&contract) <= cap as u64 + 10 * PEER_INTEREST_ENTRY_BYTES
        );
    }

    /// #5781: the sweep trims a hosted contract back to its cap when the cap
    /// shrinks (our own summary got smaller), dropping the largest summaries
    /// that are not ours, and the per-peer share never charges a peer for
    /// holding our own bytes.
    #[test]
    fn sweep_trims_to_a_shrunken_cap_and_never_charges_our_own_summary() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let a = make_unique_peer_key(1);
        let b = make_unique_peer_key(2);
        let d = make_unique_peer_key(4);

        // Our 5,000-byte summary delivered to A: cap 85,536.
        assert!(
            manager.upsert_peer_summary_from(
                &contract,
                &a,
                StateSummary::from(vec![5u8; 5_000]),
                SummaryPopulationSource::Delivery,
            ) == SummaryPopulationOutcome::CreatedUntracked
        );
        assert!(manager.upsert_peer_summary(&contract, &b, StateSummary::from(vec![6u8; 64_000])));
        // Our summary shrinks to 1,000 bytes, and D reports exactly those:
        // cap 69,536, held 5,000 + 64,000 + 1,000 = 70,000.
        let ours = StateSummary::from(vec![7u8; 1_000]);
        assert_eq!(
            manager.upsert_peer_summary_bounded(
                &contract,
                &d,
                ours.clone(),
                SummaryPopulationSource::InterestSummary,
                Some(&ours),
            ),
            SummaryPopulationOutcome::CreatedUntracked
        );
        assert_eq!(manager.distinct_summary_bytes_for(&contract), 70_000);

        // Not hosted: left alone (reconciliation handles those).
        assert_eq!(
            manager.enforce_summary_bounds(u64::MAX, |_| false),
            SummaryBoundTrim::default()
        );

        // Share 500: A holds 5,000 bytes nobody else sent (our OLD summary,
        // now just a neighbour's), D holds only our current 1,000 bytes,
        // which must not be charged to it.
        let trim = manager.enforce_summary_bounds(500, all_hosted);
        assert_eq!(trim.contracts_over_cap, 1);
        assert_eq!(trim.peers_over_share, 1);
        assert_eq!(trim.summaries_cleared, 2);
        assert_eq!(trim.bytes_cleared, 64_000 + 5_000);
        assert!(
            manager.get_peer_summary(&contract, &b).is_none(),
            "largest dropped by the cap"
        );
        assert!(
            manager.get_peer_summary(&contract, &a).is_none(),
            "A over its share"
        );
        assert_eq!(
            manager
                .get_peer_summary(&contract, &d)
                .map(|s| s.as_ref().len()),
            Some(1_000),
            "our own bytes are neither capped nor charged to D"
        );
        assert_eq!(manager.summary_bound_trim_totals(), (2, 69_000));
        for peer in [&a, &b, &d] {
            assert!(
                manager.get_peer_interest(&contract, peer).is_some(),
                "records stay"
            );
        }
    }

    /// #5781 (Codex P2): a summary that vanished or changed between the
    /// share pass's collection and its clear is skipped, and its bytes leave
    /// the running total anyway, so the peer is not trimmed below its share.
    #[test]
    fn share_trim_skips_a_changed_summary_without_over_trimming() {
        let c = |seed| make_contract_key(seed);
        let held = vec![(100, 1, c(1)), (50, 2, c(2)), (40, 3, c(3))];
        let mut attempted = Vec::new();
        // The 100-byte summary on contract 1 changed before the clear.
        let (cleared, bytes, total) = trim_peer_to_share(190, held, 100, |contract, ptr| {
            attempted.push(ptr);
            *contract != c(1)
        });
        assert_eq!(
            attempted,
            vec![1],
            "190 - 100 = 90 is within the share: stop"
        );
        assert_eq!((cleared, bytes, total), (0, 0, 90));
    }

    /// #5781: when the cap shrinks and our own summary is the largest held,
    /// the trim drops the largest summaries that are NOT ours.
    #[test]
    fn cap_trim_never_drops_our_own_summary() {
        let (manager, _time) = make_manager();
        // An eighth of this is below the fixed cap, so only that one applies.
        manager.set_neighbour_summary_budget(4_000_000);
        let contract = make_contract_key(1);
        let peer = make_unique_peer_key;
        // Our 120,000-byte summary delivered to peer 1: cap 545,536.
        manager.upsert_peer_summary_from(
            &contract,
            &peer(1),
            StateSummary::from(vec![1u8; 120_000]),
            SummaryPopulationSource::Delivery,
        );
        for i in 2..=5u32 {
            assert!(manager.upsert_peer_summary(
                &contract,
                &peer(i),
                StateSummary::from(vec![i as u8; 90_000])
            ));
        }
        // Our summary becomes 130,000 bytes and peer 6 reports exactly them:
        // cap 585,536, held 120,000 + 360,000 + 130,000 = 610,000.
        let ours = StateSummary::from(vec![6u8; 130_000]);
        manager.upsert_peer_summary_bounded(
            &contract,
            &peer(6),
            ours.clone(),
            SummaryPopulationSource::InterestSummary,
            Some(&ours),
        );
        let trim = manager.enforce_summary_bounds(u64::MAX, all_hosted);
        assert_eq!(trim.contracts_over_cap, 1);
        assert_eq!(
            trim.bytes_cleared, 120_000,
            "our old bytes, now a neighbour's, go"
        );
        assert_eq!(
            manager
                .get_peer_summary(&contract, &peer(6))
                .map(|s| s.as_ref().len()),
            Some(130_000),
            "our current summary is kept although it is the largest"
        );
    }

    /// #5781 node-wide budget: distinct neighbour-summary bytes across all
    /// contracts never exceed it, whoever sends them; bytes already held and
    /// our own summary are never refused, and our own bytes are not counted.
    #[test]
    fn node_wide_neighbour_summary_budget_is_enforced_at_write_time() {
        let (manager, _time) = make_manager();
        manager.set_neighbour_summary_budget(100_000);
        let mut admitted = 0;
        for i in 0..20u32 {
            let contract = make_contract_key(i as u8);
            for n in 0..3u32 {
                let peer = make_unique_peer_key(i * 10 + n);
                // Distinct per peer and contract, 10,000 bytes each.
                let bytes = vec![(i * 3 + n) as u8; 10_000];
                if manager.upsert_peer_summary(&contract, &peer, StateSummary::from(bytes)) {
                    admitted += 1;
                }
                assert!(manager.neighbour_summary_bytes() <= 100_000);
            }
        }
        assert_eq!(admitted, 10, "exactly the budget's worth was admitted");
        assert_eq!(manager.neighbour_summary_bytes(), 100_000);
        assert_summary_tables_consistent(&manager);

        // Bytes a contract already holds add nothing and are accepted.
        let full = make_contract_key(0);
        let held = manager
            .get_peer_summary(&full, &make_unique_peer_key(0))
            .expect("first summary was admitted");
        assert!(manager.upsert_peer_summary(&full, &make_unique_peer_key(99), held));
        // Our own summary is never refused and not counted.
        assert_eq!(
            manager.upsert_peer_summary_from(
                &make_contract_key(50),
                &make_unique_peer_key(98),
                StateSummary::from(vec![7u8; 50_000]),
                SummaryPopulationSource::DigestAgreement,
            ),
            SummaryPopulationOutcome::CreatedUntracked
        );
        assert_eq!(manager.neighbour_summary_bytes(), 100_000);
        assert_summary_tables_consistent(&manager);
    }

    /// A peer is refused once it holds its share, on whichever contract it
    /// writes next. Other peers keep what they stored and can store more.
    #[test]
    fn a_peer_over_its_share_is_refused_at_write_time_and_others_are_not() {
        let (manager, _time) = make_manager();
        manager.set_neighbour_summary_budget(150_000);
        manager.set_peer_summary_share(100_000);
        let (a, b) = (make_unique_peer_key(1), make_unique_peer_key(2));
        let of = |fill: u8, len: usize| StateSummary::from(vec![fill; len]);

        let early = make_contract_key(0);
        assert!(manager.upsert_peer_summary(&early, &b, of(0xB0, 10_000)));
        for i in 1..=10 {
            assert!(manager.upsert_peer_summary(&make_contract_key(i), &a, of(i, 10_000)));
        }
        assert_eq!(manager.summary_ledger.peer_bytes(&a), 100_000);

        // Every write path refuses one more byte.
        let next = make_contract_key(11);
        assert!(!manager.upsert_peer_summary(&next, &a, of(1, 1)));
        assert!(manager.get_peer_interest(&next, &a).is_none());
        manager.register_peer_interest(&next, a.clone(), Some(of(1, 1)), false);
        assert!(
            !manager.has_peer_summary(&next, &a),
            "registered without it"
        );
        manager.update_peer_summary(&next, &a, of(1, 1));
        assert!(!manager.has_peer_summary(&next, &a));
        assert_eq!(
            manager
                .get_peer_interest(&next, &a)
                .and_then(|r| r.summary_missing_reason()),
            Some(SummaryMissingReason::ClearedOverSizeBound)
        );

        // Resending or shrinking what it holds is still accepted, and what a
        // shrink frees can be used elsewhere.
        assert!(manager.upsert_peer_summary(&make_contract_key(1), &a, of(1, 10_000)));
        assert!(manager.upsert_peer_summary(&make_contract_key(1), &a, of(1, 9_000)));
        assert!(manager.upsert_peer_summary(&next, &a, of(1, 1_000)));
        assert!(!manager.upsert_peer_summary(&next, &a, of(1, 1_001)));

        // The other peer kept its summary and has room for more.
        assert!(manager.has_peer_summary(&early, &b));
        for i in 1..=4 {
            assert!(manager.upsert_peer_summary(&make_contract_key(i), &b, of(0xB0 + i, 10_000)));
        }
        assert!(manager.has_peer_summary(&early, &b));
        assert_summary_tables_consistent(&manager);

        manager.remove_all_peer_interests(&a);
        assert_eq!(manager.summary_ledger.peer_bytes(&a), 0);
        assert_eq!(manager.summary_ledger.peer_bytes(&b), 50_000);
        manager.remove_all_peer_interests(&b);
        assert_eq!(manager.neighbour_summary_bytes(), 0);
        assert!(manager.summary_ledger.by_peer().is_empty());
    }

    /// Replacing a summary frees what it was charged, so only the new length
    /// counts. A peer over its share because the share shrank can still make a
    /// summary smaller, but not larger.
    #[test]
    fn replacing_a_summary_counts_only_the_difference() {
        let (manager, _time) = make_manager();
        manager.set_peer_summary_share(10_000);
        let peer = make_unique_peer_key(1);
        let contract = make_contract_key(1);
        let write = |fill: u8, len: usize| {
            manager.upsert_peer_summary(&contract, &peer, StateSummary::from(vec![fill; len]))
        };
        assert!(write(1, 6_000));
        assert!(write(2, 10_000));
        manager.set_peer_summary_share(1_000);
        assert!(write(3, 9_000));
        assert_eq!(manager.summary_ledger.peer_bytes(&peer), 9_000);
        assert!(!write(4, 9_001));
        assert_eq!(manager.summary_ledger.peer_bytes(&peer), 0);
        assert_summary_tables_consistent(&manager);
    }

    /// Bytes a peer sent before we had them (a broadcast we then applied) stop
    /// counting once they are our summary, for every peer holding them, and
    /// stay free after ours moves on. So do our bytes from a write that does
    /// not say they are ours.
    #[test]
    fn summaries_we_catch_up_with_stop_counting_toward_the_share() {
        let (manager, _time) = make_manager();
        manager.set_peer_summary_share(10_000);
        let contract = make_contract_key(1);
        let (a, b, c) = (
            make_unique_peer_key(1),
            make_unique_peer_key(2),
            make_unique_peer_key(3),
        );
        let ahead = StateSummary::from(vec![1u8; 10_000]);
        for peer in [&a, &b] {
            assert!(manager.upsert_peer_summary(&contract, peer, ahead.clone()));
            assert_eq!(manager.summary_ledger.peer_bytes(peer), 10_000);
        }
        manager.note_own_summary(&contract, &ahead);
        // Over C's share, but these are our bytes.
        manager.set_peer_summary_share(9_000);
        manager.register_peer_interest(&contract, c.clone(), Some(ahead.clone()), false);
        assert!(manager.has_peer_summary(&contract, &c));
        assert_eq!(manager.neighbour_summary_bytes(), 0);
        assert!(manager.summary_ledger.by_peer().is_empty());
        assert_summary_tables_consistent(&manager);

        manager.note_own_summary(&contract, &StateSummary::from(vec![2u8; 10_000]));
        assert_eq!(manager.neighbour_summary_bytes(), 10_000);
        assert!(manager.summary_ledger.by_peer().is_empty());
        assert_summary_tables_consistent(&manager);
    }

    /// Bytes another peer already sent count in full toward a peer's share, so
    /// two peers copying each other cannot hold more than two shares.
    #[test]
    fn copying_another_peers_summaries_uses_up_the_share() {
        let (manager, _time) = make_manager();
        manager.set_peer_summary_share(30_000);
        let (a, b) = (make_unique_peer_key(1), make_unique_peer_key(2));
        let of = |i: u8| StateSummary::from(vec![i; 10_000]);
        for i in 1..=3 {
            assert!(manager.upsert_peer_summary(&make_contract_key(i), &a, of(i)));
            assert!(manager.upsert_peer_summary(&make_contract_key(i), &b, of(i)));
        }
        // A moves on to other contracts; B cannot follow.
        for i in 1..=3 {
            manager.remove_peer_interest(&make_contract_key(i), &a);
            assert!(manager.upsert_peer_summary(&make_contract_key(i + 3), &a, of(i + 3)));
            assert!(!manager.upsert_peer_summary(&make_contract_key(i + 3), &b, of(i + 3)));
        }
        assert_eq!(manager.neighbour_summary_bytes(), 60_000);
        assert_summary_tables_consistent(&manager);
    }

    /// Summaries that were ours when stored, whether we delivered them or the
    /// peer reported being in sync, never use up the peer's share, also after
    /// ours moves on. Otherwise a peer in sync with us on many busy contracts
    /// would be refused. What it reports beyond them is charged as usual.
    #[test]
    fn summaries_that_were_ours_do_not_use_up_a_peers_share() {
        let (manager, _time) = make_manager();
        manager.set_peer_summary_share(10_000);
        let peer = make_unique_peer_key(1);
        let of = |fill: u8, len: usize| StateSummary::from(vec![fill; len]);
        let (old, new) = (of(1, 8_000), of(2, 8_000));
        let report = |c: &ContractKey, s: &StateSummary<'static>, ours: &StateSummary<'static>| {
            manager.upsert_peer_summary_bounded(
                c,
                &peer,
                s.clone(),
                SummaryPopulationSource::InterestSummary,
                Some(ours),
            )
        };
        let charged = || manager.summary_ledger.peer_bytes(&peer);
        let contracts: Vec<ContractKey> = (1..=6).map(make_contract_key).collect();
        let (in_sync, delivered) = contracts.split_at(3);

        for c in in_sync {
            report(c, &old, &old);
            manager.note_own_summary(c, &new);
        }
        for c in delivered {
            // Ours is already known, so the delivery is not marked as ours.
            report(c, &of(9, 1), &new);
            assert_ne!(
                manager.upsert_peer_summary_from(
                    c,
                    &peer,
                    old.clone(),
                    SummaryPopulationSource::Delivery,
                ),
                SummaryPopulationOutcome::RejectedOversized
            );
        }
        assert_eq!(manager.neighbour_summary_bytes(), 6 * 8_000);
        assert_eq!(charged(), 0);
        assert_summary_tables_consistent(&manager);

        // The peer uses its whole share elsewhere, and can still repeat the
        // old bytes, by a report or a registration, without being charged.
        let elsewhere = make_contract_key(7);
        assert_eq!(
            report(&elsewhere, &of(3, 10_000), &new),
            SummaryPopulationOutcome::CreatedUntracked
        );
        assert_eq!(
            report(&contracts[0], &old, &new),
            SummaryPopulationOutcome::RefreshedKnown
        );
        manager.register_peer_interest(&contracts[3], peer.clone(), Some(old.clone()), false);
        assert!(manager.has_peer_summary(&contracts[3], &peer));
        assert_eq!(charged(), 10_000);

        // With the share used up, a delivery of ours is still recorded and
        // costs the peer nothing.
        assert_eq!(
            manager.upsert_peer_summary_from(
                &contracts[4],
                &peer,
                of(5, 9_000),
                SummaryPopulationSource::Delivery,
            ),
            SummaryPopulationOutcome::RefreshedKnown
        );
        assert_eq!(charged(), 10_000);

        // Other bytes on those contracts are the peer's own.
        assert_eq!(
            report(&contracts[0], &of(4, 1), &new),
            SummaryPopulationOutcome::RejectedOversized
        );
        manager.remove_peer_interest(&elsewhere, &peer);
        assert_eq!(
            report(&contracts[1], &of(4, 8_000), &new),
            SummaryPopulationOutcome::RefreshedKnown
        );
        assert_eq!(charged(), 8_000);
        // Reporting our current summary is free again.
        report(&contracts[1], &new, &new);
        assert_eq!(charged(), 0);
        assert_summary_tables_consistent(&manager);
    }

    /// #5781: reporting our summary again with a neighbour's different bytes
    /// keeps the record of which allocation is ours, so the in-sync
    /// neighbour holding it stays uncharged and its bytes survive the bounds.
    #[test]
    fn our_marked_summary_survives_a_different_neighbour_report() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let a = make_unique_peer_key(1);
        let d = make_unique_peer_key(4);
        let ours = StateSummary::from(vec![7u8; 30_000]);
        // D reports exactly our bytes: marked as ours.
        manager.upsert_peer_summary_bounded(
            &contract,
            &d,
            ours.clone(),
            SummaryPopulationSource::InterestSummary,
            Some(&ours),
        );
        // A reports something else in the next exchange, with the same ours.
        manager.upsert_peer_summary_bounded(
            &contract,
            &a,
            StateSummary::from(vec![1u8; 20_000]),
            SummaryPopulationSource::InterestSummary,
            Some(&ours),
        );
        assert_eq!(
            manager.neighbour_summary_bytes(),
            20_000,
            "our bytes are not counted"
        );
        // A share of 1 byte: anything charged would be dropped.
        let trim = manager.enforce_summary_bounds(1, all_hosted);
        assert_eq!(trim.summaries_cleared, 1, "only A's summary");
        assert_eq!(
            manager
                .get_peer_summary(&contract, &d)
                .map(|s| s.as_ref().len()),
            Some(30_000)
        );
        assert_summary_tables_consistent(&manager);
    }

    /// #5781: when a contract is over its cap (it shrank), bytes it already
    /// holds are still accepted from another peer: they add nothing.
    #[test]
    fn bytes_already_held_are_accepted_when_over_the_cap() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_unique_peer_key;
        assert!(manager.upsert_peer_summary(
            &contract,
            &peer(1),
            StateSummary::from(vec![1u8; 100_000])
        ));
        // Our 1,000-byte summary shrinks the cap to 69,536 < 101,000 held.
        let ours = StateSummary::from(vec![2u8; 1_000]);
        manager.upsert_peer_summary_bounded(
            &contract,
            &peer(2),
            ours.clone(),
            SummaryPopulationSource::InterestSummary,
            Some(&ours),
        );
        assert!(manager.upsert_peer_summary(
            &contract,
            &peer(3),
            StateSummary::from(vec![1u8; 100_000])
        ));
        assert!(!manager.upsert_peer_summary(
            &contract,
            &peer(4),
            StateSummary::from(vec![3u8; 10])
        ));
    }

    /// #5781: a delivery that completes after our summary has moved on (a
    /// different length from the one recorded) does not rewind our recorded
    /// summary, so the cap stays sized from the current one.
    #[test]
    fn late_delivery_does_not_rewind_our_summary() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_unique_peer_key;
        let ours = StateSummary::from(vec![1u8; 1_000]);
        manager.upsert_peer_summary_bounded(
            &contract,
            &peer(1),
            ours.clone(),
            SummaryPopulationSource::InterestSummary,
            Some(&ours),
        );
        // An older, 2,000-byte summary of ours finishes delivering.
        manager.upsert_peer_summary_from(
            &contract,
            &peer(2),
            StateSummary::from(vec![2u8; 2_000]),
            SummaryPopulationSource::Delivery,
        );
        // Cap from our 1,000 bytes: 69,536. Held 3,000; a 68,000-byte summary
        // would make 71,000. Rewound to 2,000 bytes the cap would be 73,536.
        assert!(!manager.upsert_peer_summary(
            &contract,
            &peer(3),
            StateSummary::from(vec![3u8; 68_000])
        ));
        assert_summary_tables_consistent(&manager);
    }

    /// #5781: the cap trim chooses among equal-size summaries by their bytes,
    /// so every node and run drops the same one.
    #[test]
    fn cap_trim_breaks_size_ties_by_bytes() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_unique_peer_key;
        assert!(manager.upsert_peer_summary(
            &contract,
            &peer(1),
            StateSummary::from(vec![9u8; 40_000])
        ));
        assert!(manager.upsert_peer_summary(
            &contract,
            &peer(2),
            StateSummary::from(vec![3u8; 40_000])
        ));
        // Cap shrinks to 4 * 1,000 + 65,536 = 69,536 < 81,000 held.
        let ours = StateSummary::from(vec![5u8; 1_000]);
        manager.upsert_peer_summary_bounded(
            &contract,
            &peer(3),
            ours.clone(),
            SummaryPopulationSource::InterestSummary,
            Some(&ours),
        );
        let trim = manager.enforce_summary_bounds(u64::MAX, all_hosted);
        assert_eq!(trim.bytes_cleared, 40_000);
        assert!(
            manager.get_peer_summary(&contract, &peer(2)).is_none(),
            "the lexicographically smaller of two equal-size summaries goes"
        );
        assert!(manager.get_peer_summary(&contract, &peer(1)).is_some());
        assert_summary_tables_consistent(&manager);
    }

    /// #5781: peers sending identical bytes split each summary's charge, so
    /// together they still use up their shares rather than escaping them.
    #[test]
    fn colluders_sending_identical_bytes_split_but_use_their_shares() {
        let (manager, _time) = make_manager();
        let a = make_unique_peer_key(1);
        let b = make_unique_peer_key(2);
        for i in 1..=10u8 {
            let c = make_contract_key(i);
            let bytes = vec![i; 50_000];
            assert!(manager.upsert_peer_summary(&c, &a, StateSummary::from(bytes.clone())));
            assert!(manager.upsert_peer_summary(&c, &b, StateSummary::from(bytes)));
        }
        // Each is charged 25,000 per contract, 250,000 in all, against 100,000.
        let trim = manager.enforce_summary_bounds(100_000, all_hosted);
        assert_eq!(trim.peers_over_share, 2);
        // Each drops its six largest charges (all 25,000; contract-key order)
        // and keeps four: 100,000. Charged in full (50,000) it would keep two;
        // charged only for bytes nobody else sent, all ten.
        for peer in [&a, &b] {
            let kept = (1..=10u8)
                .filter(|i| {
                    manager
                        .get_peer_summary(&make_contract_key(*i), peer)
                        .is_some()
                })
                .count();
            assert_eq!(kept, 4);
        }
        assert_summary_tables_consistent(&manager);
    }

    /// #5781 node-wide trim: when the counter is over the budget (here the
    /// budget shrank), the sweep drops the largest counted summaries until it
    /// fits, never our own, and an honest summary gets in again afterwards.
    #[test]
    fn node_wide_trim_restores_the_budget_and_readmits_honest_summaries() {
        let (manager, _time) = make_manager();
        manager.set_neighbour_summary_budget(100_000);
        let peer = make_unique_peer_key;
        let c = make_contract_key;
        // Our own 30,000-byte summary, held by peer 1 on contract 1.
        let ours = StateSummary::from(vec![9u8; 30_000]);
        manager.upsert_peer_summary_bounded(
            &c(1),
            &peer(1),
            ours.clone(),
            SummaryPopulationSource::InterestSummary,
            Some(&ours),
        );
        for (i, len) in [(2u8, 60_000usize), (3, 40_000)] {
            assert!(manager.upsert_peer_summary(
                &c(i),
                &peer(i as u32),
                StateSummary::from(vec![i; len])
            ));
        }
        assert_eq!(manager.neighbour_summary_bytes(), 100_000);
        // A newcomer holding as much as the largest holder gets no room.
        assert!(!manager.upsert_peer_summary(
            &c(4),
            &peer(4),
            StateSummary::from(vec![4u8; 60_000])
        ));
        assert_eq!(manager.neighbour_summary_bytes(), 100_000);

        manager.set_neighbour_summary_budget(50_000);
        let trim = manager.enforce_summary_bounds(u64::MAX, all_hosted);
        assert_eq!(
            trim.node_budget_drops, 1,
            "the 60,000-byte summary goes first"
        );
        assert_eq!(manager.neighbour_summary_bytes(), 40_000);
        assert!(manager.get_peer_summary(&c(2), &peer(2)).is_none());
        assert_eq!(
            manager
                .get_peer_summary(&c(1), &peer(1))
                .map(|s| s.as_ref().len()),
            Some(30_000),
            "our own summary is never trimmed"
        );
        // Room again for the honest newcomer.
        assert!(manager.upsert_peer_summary(
            &c(4),
            &peer(4),
            StateSummary::from(vec![4u8; 10_000])
        ));
        assert_summary_tables_consistent(&manager);

        // A budget of 0 clears every counted summary; ours stays.
        manager.set_neighbour_summary_budget(0);
        manager.enforce_summary_bounds(u64::MAX, all_hosted);
        assert_eq!(manager.neighbour_summary_bytes(), 0);
        assert!(manager.get_peer_summary(&c(1), &peer(1)).is_some());
        assert_summary_tables_consistent(&manager);
    }

    /// #5781: the node-wide trim covers hosted contracts only, matching what
    /// the hosting cache charges: a non-hosted contract's summaries are left
    /// to #5782's reconciliation, and do not make the trim drop hosted ones.
    #[test]
    fn node_wide_trim_walks_hosted_contracts_only() {
        let (manager, _time) = make_manager();
        let hosted = make_contract_key(1);
        let not_hosted = make_contract_key(2);
        let peer = make_unique_peer_key;
        assert!(manager.upsert_peer_summary(
            &hosted,
            &peer(1),
            StateSummary::from(vec![1u8; 30_000])
        ));
        assert!(manager.upsert_peer_summary(
            &not_hosted,
            &peer(2),
            StateSummary::from(vec![2u8; 60_000])
        ));
        manager.set_neighbour_summary_budget(40_000);
        let trim = manager.enforce_summary_bounds(u64::MAX, |k| *k == hosted);
        assert_eq!(trim, SummaryBoundTrim::default());
        assert!(manager.get_peer_summary(&hosted, &peer(1)).is_some());
        assert!(manager.get_peer_summary(&not_hosted, &peer(2)).is_some());
    }

    /// #5781 (Codex P2): dropping one holder of a shared summary moves its
    /// whole charge onto the other holder; the share pass repeats so that
    /// holder is not left over its share.
    #[test]
    fn share_pass_repeats_when_a_drop_shifts_a_charge() {
        let (manager, _time) = make_manager();
        let a = make_unique_peer_key(1);
        let b = make_unique_peer_key(2);
        let c1 = make_contract_key(1);
        let c2 = make_contract_key(2);
        let shared = vec![1u8; 120_000];
        assert!(manager.upsert_peer_summary(&c1, &a, StateSummary::from(shared.clone())));
        assert!(manager.upsert_peer_summary(&c1, &b, StateSummary::from(shared)));
        assert!(manager.upsert_peer_summary(&c2, &a, StateSummary::from(vec![2u8; 10_000])));
        // A is charged 60,000 + 10,000, B 60,000, against a 65,000 share. A
        // drops its share of the 120,000-byte summary; B then holds it alone.
        let trim = manager.enforce_summary_bounds(65_000, all_hosted);
        assert_eq!(trim.peers_over_share, 2);
        assert!(manager.get_peer_summary(&c1, &a).is_none());
        assert!(
            manager.get_peer_summary(&c1, &b).is_none(),
            "B, now charged 120,000, must be trimmed in the same sweep"
        );
        assert!(manager.get_peer_summary(&c2, &a).is_some());
        assert_summary_tables_consistent(&manager);
    }

    /// #5781 (Codex P2): our own summary recorded without a peer summary to
    /// store (a `Summaries` entry with none) still sizes the contract's cap.
    #[test]
    fn our_summary_recorded_without_a_peer_summary_sizes_the_cap() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_unique_peer_key(1);
        assert!(manager.upsert_peer_summary(
            &contract,
            &peer,
            StateSummary::from(vec![1u8; 100_000])
        ));
        // Ours is 1,000 bytes: cap 69,536.
        manager.note_own_summary(&contract, &StateSummary::from(vec![2u8; 1_000]));
        let trim = manager.enforce_summary_bounds(u64::MAX, all_hosted);
        assert_eq!(trim.contracts_over_cap, 1);
        assert!(manager.get_peer_summary(&contract, &peer).is_none());
        // Nothing is created for a contract without records.
        manager.note_own_summary(&make_contract_key(9), &StateSummary::from(vec![0u8; 10]));
        assert_eq!(manager.contracts_with_peer_records().len(), 1);
    }

    /// #5781: when our summary changes, the bytes that were ours become a
    /// neighbour's and are counted without passing the write-time check; the
    /// node-wide trim brings the counter back under the budget.
    #[test]
    fn node_wide_trim_covers_our_old_summary_becoming_counted() {
        let (manager, _time) = make_manager();
        manager.set_neighbour_summary_budget(60_000);
        let contract = make_contract_key(1);
        let peer = make_unique_peer_key;
        let old_ours = StateSummary::from(vec![1u8; 30_000]);
        manager.upsert_peer_summary_bounded(
            &contract,
            &peer(1),
            old_ours.clone(),
            SummaryPopulationSource::InterestSummary,
            Some(&old_ours),
        );
        assert!(manager.upsert_peer_summary(
            &contract,
            &peer(2),
            StateSummary::from(vec![2u8; 50_000])
        ));
        assert_eq!(manager.neighbour_summary_bytes(), 50_000);
        // Our summary moves on; peer 3 reports the new bytes.
        let new_ours = StateSummary::from(vec![3u8; 20_000]);
        manager.upsert_peer_summary_bounded(
            &contract,
            &peer(3),
            new_ours.clone(),
            SummaryPopulationSource::InterestSummary,
            Some(&new_ours),
        );
        assert_eq!(
            manager.neighbour_summary_bytes(),
            80_000,
            "the old bytes now count"
        );
        manager.enforce_summary_bounds(u64::MAX, all_hosted);
        assert!(manager.neighbour_summary_bytes() <= 60_000);
        assert!(
            manager.get_peer_summary(&contract, &peer(2)).is_none(),
            "largest goes"
        );
        assert!(
            manager.get_peer_summary(&contract, &peer(3)).is_some(),
            "ours stays"
        );
        assert_summary_tables_consistent(&manager);
    }

    /// #5781: a delivery that will not be recorded as our own summary (ours
    /// has moved on) is counted, so it must fit the node-wide budget.
    #[test]
    fn late_delivery_must_fit_the_node_budget() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_unique_peer_key;
        let ours = StateSummary::from(vec![1u8; 1_000]);
        manager.upsert_peer_summary_bounded(
            &contract,
            &peer(1),
            ours.clone(),
            SummaryPopulationSource::InterestSummary,
            Some(&ours),
        );
        manager.set_neighbour_summary_budget(5_000);
        assert_eq!(
            manager.upsert_peer_summary_from(
                &contract,
                &peer(2),
                StateSummary::from(vec![2u8; 6_000]),
                SummaryPopulationSource::Delivery,
            ),
            SummaryPopulationOutcome::RejectedOversized
        );
        assert_eq!(manager.neighbour_summary_bytes(), 0);
    }

    /// #5781: a registration whose summary would take the node over its
    /// budget records the interest without the summary, tagged and counted.
    #[test]
    fn register_over_the_node_budget_is_refused() {
        let (manager, _time) = make_manager();
        manager.set_neighbour_summary_budget(10_000);
        let contract = make_contract_key(1);
        let peer = make_unique_peer_key(1);
        assert!(manager.register_peer_interest(
            &contract,
            peer.clone(),
            Some(StateSummary::from(vec![1u8; 20_000])),
            false
        ));
        let record = manager
            .get_peer_interest(&contract, &peer)
            .expect("registered");
        assert!(record.summary().is_none());
        assert_eq!(
            record.summary_missing_reason(),
            Some(SummaryMissingReason::ClearedOverSizeBound)
        );
        assert_eq!(
            oversized_count(&manager, SummaryPopulationSource::Unknown),
            1
        );
        assert_eq!(manager.neighbour_summary_bytes(), 0);
    }

    /// #5781: the node-wide projection frees a replaced summary only when the
    /// replacing peer was its sole holder and it is not our own.
    #[test]
    fn node_budget_projection_frees_only_a_sole_held_neighbour_summary() {
        let peer = make_unique_peer_key;
        // Sole holder replacing near the budget: admitted.
        let (manager, _time) = make_manager();
        manager.set_neighbour_summary_budget(100_000);
        let c = make_contract_key(1);
        assert!(manager.upsert_peer_summary(&c, &peer(1), StateSummary::from(vec![1u8; 60_000])));
        assert!(manager.upsert_peer_summary(&c, &peer(2), StateSummary::from(vec![2u8; 40_000])));
        assert!(manager.upsert_peer_summary(&c, &peer(1), StateSummary::from(vec![3u8; 60_000])));
        assert_eq!(manager.neighbour_summary_bytes(), 100_000);

        // Shared holder: the old bytes stay held by the other peer, so
        // nothing is freed and the replacement does not fit.
        let (manager, _time) = make_manager();
        manager.set_neighbour_summary_budget(100_000);
        assert!(manager.upsert_peer_summary(&c, &peer(1), StateSummary::from(vec![1u8; 60_000])));
        assert!(manager.upsert_peer_summary(&c, &peer(2), StateSummary::from(vec![1u8; 60_000])));
        assert!(manager.upsert_peer_summary(&c, &peer(3), StateSummary::from(vec![2u8; 40_000])));
        assert!(!manager.upsert_peer_summary(&c, &peer(1), StateSummary::from(vec![3u8; 60_000])));

        // Own summary: it was never counted, so replacing it frees nothing.
        let (manager, _time) = make_manager();
        manager.set_neighbour_summary_budget(89_000);
        let ours = StateSummary::from(vec![9u8; 30_000]);
        manager.upsert_peer_summary_bounded(
            &c,
            &peer(1),
            ours.clone(),
            SummaryPopulationSource::InterestSummary,
            Some(&ours),
        );
        assert!(manager.upsert_peer_summary(&c, &peer(2), StateSummary::from(vec![2u8; 30_000])));
        let other = make_contract_key(2);
        assert!(manager.upsert_peer_summary(
            &other,
            &peer(3),
            StateSummary::from(vec![4u8; 30_000])
        ));
        assert_eq!(manager.neighbour_summary_bytes(), 60_000);
        assert!(!manager.upsert_peer_summary(&c, &peer(1), StateSummary::from(vec![5u8; 30_000])));
    }

    /// Fill a 100,000-byte node budget: `peer(1)` holds ten 9,000-byte
    /// summaries on contracts 1 to 10 and `peer(2)` one of 10,000 on contract
    /// 11.
    fn full_node_budget() -> TestInterestManager {
        let (manager, _time) = make_manager();
        manager.set_neighbour_summary_budget(100_000);
        for i in 1..=10u8 {
            assert!(manager.upsert_peer_summary(
                &make_contract_key(i),
                &make_unique_peer_key(1),
                StateSummary::from(vec![i; 9_000])
            ));
        }
        assert!(manager.upsert_peer_summary(
            &make_contract_key(11),
            &make_unique_peer_key(2),
            StateSummary::from(vec![11u8; 10_000])
        ));
        assert_eq!(manager.neighbour_summary_bytes(), 100_000);
        manager
    }

    /// A full node budget is shared by what peers hold: a peer that would hold
    /// less gets room at once, from the peer holding the most, on every path that
    /// stores a summary.
    #[test]
    fn a_full_node_budget_makes_room_for_a_peer_holding_less() {
        type Write = fn(&TestInterestManager, &ContractKey, &PeerKey, StateSummary<'static>);
        let upsert: Write = |m, c, p, s| assert!(m.upsert_peer_summary(c, p, s));
        let register: Write =
            |m, c, p, s| assert!(m.register_peer_interest(c, p.clone(), Some(s), false));
        let update: Write = |m, c, p, s| {
            m.register_peer_interest(c, p.clone(), None, false);
            m.update_peer_summary(c, p, s);
        };
        // Delivered after our own summary of the contract moved on.
        let delivery: Write = |m, c, p, s| {
            m.register_peer_interest(c, p.clone(), None, false);
            m.note_own_summary(c, &StateSummary::from(vec![0u8; 1_000]));
            m.upsert_peer_summary_from(c, p, s, SummaryPopulationSource::Delivery);
        };
        for write in [upsert, register, update, delivery] {
            let manager = full_node_budget();
            let contract = make_contract_key(20);
            let newcomer = make_unique_peer_key(3);
            write(
                &manager,
                &contract,
                &newcomer,
                StateSummary::from(vec![20u8; 12_000]),
            );
            assert!(manager.get_peer_summary(&contract, &newcomer).is_some());
            // Two 9,000-byte summaries went. The single longest summary stays:
            // its peer holds little.
            assert_eq!(manager.neighbour_summary_bytes(), 94_000);
            assert!(
                manager
                    .get_peer_summary(&make_contract_key(11), &make_unique_peer_key(2))
                    .is_some()
            );
            let totals = manager.summary_limit_totals();
            assert_eq!(totals.cleared_for_room, 2);
            assert_eq!(totals.refused_node_budget, 0);
            // The records stay; only their summaries went.
            for i in 1..=10u8 {
                assert!(
                    manager
                        .get_peer_interest(&make_contract_key(i), &make_unique_peer_key(1))
                        .is_some()
                );
            }
            assert_summary_tables_consistent(&manager);
        }
    }

    /// The peer holding the most cannot push others out, and the one displaced
    /// cannot push its way back, so peers do not keep displacing each other.
    #[test]
    fn a_peer_cannot_displace_one_holding_no_more_than_itself() {
        let manager = full_node_budget();
        let big = make_unique_peer_key(1);
        assert!(!manager.upsert_peer_summary(
            &make_contract_key(20),
            &big,
            StateSummary::from(vec![20u8; 1_000])
        ));
        assert_eq!(manager.neighbour_summary_bytes(), 100_000);
        assert_eq!(manager.summary_limit_totals().refused_node_budget, 1);

        assert!(manager.upsert_peer_summary(
            &make_contract_key(20),
            &make_unique_peer_key(3),
            StateSummary::from(vec![21u8; 9_000])
        ));
        let displaced = (1..=10u8)
            .find(|i| {
                manager
                    .get_peer_summary(&make_contract_key(*i), &big)
                    .is_none()
            })
            .expect("one made way");
        assert!(!manager.upsert_peer_summary(
            &make_contract_key(displaced),
            &big,
            StateSummary::from(vec![displaced; 9_000])
        ));
        assert!(
            manager
                .get_peer_summary(&make_contract_key(20), &make_unique_peer_key(3))
                .is_some()
        );
        assert_summary_tables_consistent(&manager);
    }

    /// If the peers holding more could not free enough before they hold less
    /// than the writer would, nothing is cleared.
    #[test]
    fn no_summary_is_cleared_for_one_that_would_still_not_fit() {
        let manager = full_node_budget();
        // Peer 1 holds 90,000 bytes. Four of its summaries (36,000 bytes) take
        // it below the 60,000 the newcomer would hold; the newcomer needs
        // 60,000.
        assert!(!manager.upsert_peer_summary(
            &make_contract_key(20),
            &make_unique_peer_key(3),
            StateSummary::from(vec![20u8; 60_000])
        ));
        assert_eq!(manager.neighbour_summary_bytes(), 100_000);
        let totals = manager.summary_limit_totals();
        assert_eq!(
            (totals.refused_node_budget, totals.cleared_for_room),
            (1, 0)
        );
    }

    /// Copies of the same bytes go together or not at all: peers that all hold
    /// a lot do not protect a summary by sharing it, and a copy held by a peer
    /// with little is left alone.
    #[test]
    fn shared_summaries_make_room_only_when_every_holder_holds_more() {
        let peer = make_unique_peer_key;
        let c = make_contract_key;
        for small_holder in [false, true] {
            let (manager, _time) = make_manager();
            manager.set_neighbour_summary_budget(100_000);
            // Peers 1 and 2 report the same two 50,000-byte summaries. In the
            // second case peers 3 and 4 each hold a copy of one, and no more.
            for i in [1u8, 2] {
                for holder in [1, 2] {
                    assert!(manager.upsert_peer_summary(
                        &c(i),
                        &peer(holder),
                        StateSummary::from(vec![i; 50_000])
                    ));
                }
            }
            if small_holder {
                for i in [1u8, 2] {
                    assert!(manager.upsert_peer_summary(
                        &c(i),
                        &peer(2 + i as u32),
                        StateSummary::from(vec![i; 50_000])
                    ));
                }
            }
            let stored =
                manager.upsert_peer_summary(&c(9), &peer(9), StateSummary::from(vec![9u8; 50_000]));
            assert_eq!(stored, !small_holder);
            assert_eq!(manager.neighbour_summary_bytes(), 100_000);
            assert_eq!(
                manager.summary_limit_totals().cleared_for_room,
                if small_holder { 0 } else { 2 }
            );
            assert_summary_tables_consistent(&manager);
        }
    }

    /// A writer that holds a copy of another peer's summary: the copy its write
    /// replaces frees the bytes, a copy on another contract does not, so that
    /// summary is passed over for one that helps.
    #[test]
    fn a_writers_own_copy_only_makes_room_where_it_is_replaced() {
        let c = make_contract_key;
        let (a, w) = (make_unique_peer_key(1), make_unique_peer_key(2));
        for target in [1u8, 20] {
            let (manager, _time) = make_manager();
            manager.set_neighbour_summary_budget(100_000);
            for peer in [&a, &w] {
                assert!(manager.upsert_peer_summary(
                    &c(1),
                    peer,
                    StateSummary::from(vec![1u8; 40_000])
                ));
            }
            for i in 2..=7u8 {
                assert!(manager.upsert_peer_summary(
                    &c(i),
                    &a,
                    StateSummary::from(vec![i; 10_000])
                ));
            }
            assert!(manager.upsert_peer_summary(
                &c(target),
                &w,
                StateSummary::from(vec![20u8; 10_000])
            ));
            assert_eq!(manager.summary_limit_totals().cleared_for_room, 1);
            let shared_kept = manager.get_peer_summary(&c(1), &a).is_some();
            assert_eq!(shared_kept, target != 1);
            assert_eq!(
                manager.neighbour_summary_bytes(),
                if shared_kept { 100_000 } else { 70_000 }
            );
            assert_summary_tables_consistent(&manager);
        }
    }

    /// Making room never takes the writer's own summaries, even when its write
    /// is shorter than what it replaces, so that it holds more now than after.
    #[test]
    fn a_writer_keeps_its_own_summaries_when_it_shrinks_one() {
        let c = make_contract_key;
        let peer = make_unique_peer_key;
        let (manager, _time) = make_manager();
        manager.set_neighbour_summary_budget(110_000);
        // (contract, holders, length): peer 1 writes, peer 2 holds the most.
        for (i, holders, len) in [
            (1u8, &[1u32, 3][..], 40_000usize),
            (2, &[1, 2], 30_000),
            (3, &[2], 10_000),
            (4, &[2], 10_000),
            (5, &[2], 10_000),
            (6, &[2], 10_000),
        ] {
            for holder in holders {
                assert!(manager.upsert_peer_summary(
                    &c(i),
                    &peer(*holder),
                    StateSummary::from(vec![i; len])
                ));
            }
        }
        assert_eq!(manager.neighbour_summary_bytes(), 110_000);
        assert!(manager.upsert_peer_summary(
            &c(1),
            &peer(1),
            StateSummary::from(vec![9u8; 20_000])
        ));
        assert!(manager.get_peer_summary(&c(2), &peer(1)).is_some());
        assert!(manager.get_peer_summary(&c(2), &peer(2)).is_some());
        assert_eq!(manager.summary_limit_totals().cleared_for_room, 2);
    }

    /// A peer that loses a shared summary is judged by what it has left, so the
    /// next one to give something up is whoever then has the most.
    #[test]
    fn losing_a_shared_summary_counts_for_every_holder() {
        let c = make_contract_key;
        let peer = make_unique_peer_key;
        let (manager, _time) = make_manager();
        manager.set_neighbour_summary_budget(153_000);
        let store = |i: u8, holder: u32, len: usize| {
            assert!(manager.upsert_peer_summary(
                &c(i),
                &peer(holder),
                StateSummary::from(vec![i; len])
            ));
        };
        // Peers 1 and 2 share 20,000 bytes and hold 60,000 and 58,000 in all;
        // peer 3 holds 55,000.
        store(1, 1, 20_000);
        store(1, 2, 20_000);
        (2..=5).for_each(|i| store(i, 1, 10_000));
        store(6, 2, 21_000);
        store(7, 2, 17_000);
        (8..=12).for_each(|i| store(i, 3, 11_000));
        assert_eq!(manager.neighbour_summary_bytes(), 153_000);

        store(20, 4, 25_000);
        assert_eq!(manager.neighbour_summary_bytes(), 153_000 - 31_000 + 25_000);
        let kept = |range: std::ops::RangeInclusive<u8>, holder: u32| {
            range
                .filter(|i| manager.get_peer_summary(&c(*i), &peer(holder)).is_some())
                .count()
        };
        assert_eq!((kept(1..=5, 1), kept(1..=7, 2), kept(8..=12, 3)), (4, 2, 4));
    }

    /// A summary that has to stay, because a peer holding little has a copy, is
    /// not counted as room: the big peer's other summaries go instead, or none
    /// do.
    #[test]
    fn a_summary_that_must_stay_is_not_counted_as_room() {
        let c = make_contract_key;
        let peer = make_unique_peer_key;
        for (len, stored) in [(45_000usize, true), (55_000, false)] {
            let (manager, _time) = make_manager();
            manager.set_neighbour_summary_budget(100_000);
            for holder in [1, 2] {
                assert!(manager.upsert_peer_summary(
                    &c(1),
                    &peer(holder),
                    StateSummary::from(vec![1u8; 40_000])
                ));
            }
            for i in 2..=7u8 {
                assert!(manager.upsert_peer_summary(
                    &c(i),
                    &peer(1),
                    StateSummary::from(vec![i; 10_000])
                ));
            }
            // Peer 1 holds 100,000 bytes. For 45,000 it can give up five of
            // its own 10,000s; for 55,000 those five are not enough.
            assert_eq!(
                manager.upsert_peer_summary(&c(20), &peer(3), StateSummary::from(vec![20u8; len])),
                stored
            );
            assert_eq!(
                manager.summary_limit_totals().cleared_for_room,
                if stored { 5 } else { 0 }
            );
            assert!(manager.get_peer_summary(&c(1), &peer(1)).is_some());
            assert!(manager.get_peer_summary(&c(1), &peer(2)).is_some());
            assert_summary_tables_consistent(&manager);
        }
    }

    /// One write looks at a bounded number of summaries. One that would need
    /// more is refused and clears nothing.
    #[test]
    fn the_search_for_room_is_bounded_per_write() {
        let (manager, _time) = make_manager();
        manager.set_neighbour_summary_budget(300_000);
        let holder = make_unique_peer_key(1);
        for i in 0..3_000u32 {
            let mut id = [0xEE; 32];
            id[..4].copy_from_slice(&i.to_le_bytes());
            let contract = ContractKey::from_id_and_code(
                ContractInstanceId::new(id),
                freenet_stdlib::prelude::CodeHash::new([1; 32]),
            );
            assert!(manager.upsert_peer_summary(
                &contract,
                &holder,
                StateSummary::from(vec![1u8; 100])
            ));
        }
        let contract = make_contract_key(1);
        let newcomer = make_unique_peer_key(2);
        assert!(!manager.upsert_peer_summary(
            &contract,
            &newcomer,
            StateSummary::from(vec![2u8; MAX_ROOM_CHECKS / MIN_ROOM_CHECKS * 100 + 100])
        ));
        assert_eq!(manager.summary_limit_totals().cleared_for_room, 0);
        assert!(manager.upsert_peer_summary(
            &contract,
            &newcomer,
            StateSummary::from(vec![2u8; MAX_ROOM_CHECKS / MIN_ROOM_CHECKS * 100])
        ));
        assert_eq!(
            manager.summary_limit_totals().cleared_for_room,
            (MAX_ROOM_CHECKS / MIN_ROOM_CHECKS) as u64
        );
    }

    /// Store `len` bytes of `byte` as `holder`'s summary of contract `i`.
    fn store(manager: &TestInterestManager, i: u32, holder: u32, byte: u8, len: usize) -> bool {
        manager.upsert_peer_summary(
            &make_unique_contract_key(i),
            &make_unique_peer_key(holder),
            StateSummary::from(vec![byte; len]),
        )
    }

    /// A peer whose summaries all have to stay does not use up the search: the
    /// peers after it get their turn.
    #[test]
    fn the_search_for_room_goes_on_past_a_peer_that_can_give_nothing() {
        let (manager, _time) = make_manager();
        // Peer 1 holds 1,200 summaries of 100 bytes, each also held by a peer
        // with little. Peer 2 holds 11 of 10,000.
        manager.set_neighbour_summary_budget(230_000);
        for i in 0..1_200 {
            assert!(store(&manager, i, 1, 1, 100));
            assert!(store(&manager, i, 100 + i / 100, 1, 100));
        }
        for i in 0..11 {
            assert!(store(&manager, 2_000 + i, 2, 2, 10_000));
        }
        assert_eq!(manager.neighbour_summary_bytes(), 230_000);
        assert!(store(&manager, 3_000, 3, 3, 12_000));
        assert_eq!(manager.summary_limit_totals().cleared_for_room, 2);
        assert_eq!(manager.neighbour_summary_bytes(), 230_000 - 20_000 + 12_000);
        assert_summary_tables_consistent(&manager);
    }

    /// A peer that sinks below the others because of what it has to keep can
    /// still give the rest, even when that is less than the writer would hold.
    #[test]
    fn the_search_for_room_returns_to_a_peer_that_has_to_keep_most() {
        let (manager, _time) = make_manager();
        // Peer 1's 500 longest summaries have to stay; its other 60 can go.
        // Peer 2 can free 1,000 bytes before it holds no more than the writer.
        manager.set_neighbour_summary_budget(63_440);
        for i in 0..560 {
            assert!(store(&manager, i, 1, 1, if i < 500 { 101 } else { 99 }));
            if i < 500 {
                assert!(store(&manager, i, 100 + i / 50, 1, 101));
            }
        }
        for i in 0..7 {
            assert!(store(&manager, 2_000 + i, 2, 2, 1_000));
        }
        assert_eq!(manager.neighbour_summary_bytes(), 63_440);
        assert!(store(&manager, 3_000, 3, 3, 6_000));
        // One from peer 2 and 51 from peer 1.
        assert_eq!(manager.summary_limit_totals().cleared_for_room, 1 + 51);
        assert_summary_tables_consistent(&manager);
    }

    /// Neighbours in sync with each other hold the same summaries. When those
    /// have to stay, they use up the search once, not again for every neighbour.
    #[test]
    fn the_search_for_room_judges_a_shared_summary_once() {
        let (manager, _time) = make_manager();
        // Each of 100 peers holds the same 120 summaries of 1,000 bytes, which
        // have to stay because a small peer holds each too, and one of its own.
        let (shared, peers) = (120, 100);
        let checks = (shared * (peers + 1)) as usize;
        assert!(checks < MAX_ROOM_CHECKS && checks * 2 > MAX_ROOM_CHECKS);
        manager.set_neighbour_summary_budget(u64::from(shared * 1_000 + peers * 900));
        for i in 0..shared {
            assert!(store(&manager, i, 1_000 + i, 1, 1_000));
            for peer in 0..peers {
                assert!(store(&manager, i, peer, 1, 1_000));
            }
        }
        for peer in 0..peers {
            assert!(store(&manager, 200 + peer, peer, 2, 900));
        }
        assert!(store(&manager, 3_000, 3_000, 3, 1_000));
        assert_eq!(manager.summary_limit_totals().cleared_for_room, 2);
    }

    /// How many summaries each peer is chosen to give for `need` bytes, when
    /// only peers holding more than `floor` may give any.
    fn chosen_from(
        manager: &TestInterestManager,
        floor: u64,
        need: u64,
    ) -> std::collections::BTreeMap<u32, usize> {
        let (records, bytes) = manager.find_room(RoomRequest {
            writer: &make_unique_peer_key(3_000),
            contract: make_unique_contract_key(3_000),
            floor,
            need,
        });
        assert!(bytes >= need, "{bytes} < {need}");
        let mut from = std::collections::BTreeMap::new();
        for (peer, _) in records {
            let seed = (0..3_000).find(|seed| make_unique_peer_key(*seed) == peer);
            *from.entry(seed.unwrap()).or_default() += 1;
        }
        from
    }

    /// Some summaries that have to stay do not protect a peer that holds far
    /// more than the others: it is still the one to give.
    #[test]
    fn a_large_holder_gives_first_despite_summaries_that_must_stay() {
        let (manager, _time) = make_manager();
        manager.set_neighbour_summary_budget(10_000_000);
        for i in 0..200 {
            assert!(store(&manager, i, 1, 1, 1_001));
            assert!(store(&manager, i, 100 + i / 5, 1, 1_001));
        }
        for i in 1_000..2_000 {
            assert!(store(&manager, i, 1, 1, 1_000));
        }
        for i in 2_000..2_010 {
            assert!(store(&manager, i, 2, 2, 1_000));
        }
        let from = chosen_from(&manager, 5_005, 50_000);
        assert_eq!(Vec::from_iter(from), [(1, 50)]);
    }

    /// A summary that has to stay counts against every holder, also those that
    /// the search reaches after it was judged.
    #[test]
    fn a_shared_summary_that_must_stay_counts_against_each_holder() {
        let (manager, _time) = make_manager();
        manager.set_neighbour_summary_budget(10_000_000);
        for i in 0..20 {
            for holder in [1, 2, 100 + i / 5] {
                assert!(store(&manager, i, holder, 1, 1_000));
            }
        }
        // Peer 2 can give 7,200 bytes and peer 3 can give 8,000.
        for i in 100..108 {
            assert!(store(&manager, i, 2, 2, 900));
        }
        for i in 200..210 {
            assert!(store(&manager, i, 3, 3, 800));
        }
        let from = chosen_from(&manager, 5_000, 800);
        assert_eq!(Vec::from_iter(from), [(3, 1)]);
    }

    /// A shared summary that is already chosen does not count against its other
    /// holders as one that has to stay would.
    #[test]
    fn a_shared_summary_already_chosen_does_not_count_against_its_holders() {
        let (manager, _time) = make_manager();
        manager.set_neighbour_summary_budget(10_000_000);
        for i in 0..20 {
            assert!(store(&manager, i, 1, 1, 500));
            assert!(store(&manager, i, 2, 1, 500));
        }
        for (holder, count) in [(1, 100), (2, 90), (3, 50)] {
            for i in 0..count {
                assert!(store(&manager, 100 * holder + i, holder, 2, 400));
            }
        }
        // The 20 shared ones, then peers 1 and 2 come down together to 23,000
        // each. Peer 3 holds 20,000.
        let from = chosen_from(&manager, 1_000, 40_000);
        assert_eq!(from.keys().copied().collect::<Vec<_>>(), [1, 2]);
        assert_eq!(from.values().sum::<usize>(), 20 + 75);
    }

    /// The limit on one search covers the holders it has to check, not only the
    /// summaries: with a contract's full number of holders, far fewer summaries
    /// are looked at.
    #[test]
    fn the_search_for_room_counts_the_holders_it_checks() {
        let (manager, _time) = make_manager();
        manager.set_neighbour_summary_budget(15_000);
        let holders = MAX_INTERESTED_PEERS_PER_CONTRACT as u32;
        for i in 0..150 {
            for holder in 0..holders {
                assert!(store(&manager, i, holder, 1, 100));
            }
        }
        assert_eq!(manager.neighbour_summary_bytes(), 15_000);
        let fit = MAX_ROOM_CHECKS / MAX_INTERESTED_PEERS_PER_CONTRACT;
        assert!(!store(&manager, 3_000, 3_000, 3, fit * 100 + 1));
        assert_eq!(manager.summary_limit_totals().cleared_for_room, 0);
        assert!(store(&manager, 3_000, 3_000, 3, fit * 100));
        assert_eq!(
            manager.summary_limit_totals().cleared_for_room,
            fit as u64 * u64::from(holders)
        );
    }

    /// A shared summary frees its bytes once, whichever holder the search
    /// reaches it through.
    #[test]
    fn a_shared_summary_is_counted_as_room_once() {
        let (manager, _time) = make_manager();
        manager.set_neighbour_summary_budget(239_000);
        // Peers 1 and 2 share 40,000 bytes. Once that is chosen, peer 2 has the
        // most left after one more of peer 1's, and it is still peer 2's
        // longest.
        assert!(store(&manager, 0, 1, 0, 40_000));
        assert!(store(&manager, 0, 2, 0, 40_000));
        for i in 1..=10 {
            assert!(store(&manager, i, 1, 1, 10_000));
        }
        for i in 11..=19 {
            assert!(store(&manager, i, 2, 2, 11_000));
        }
        assert_eq!(manager.neighbour_summary_bytes(), 239_000);
        assert!(store(&manager, 100, 3, 3, 60_000));
        // Both copies of the shared one, 10,000 of peer 1's, 11,000 of peer 2's.
        assert_eq!(manager.summary_limit_totals().cleared_for_room, 4);
        assert_eq!(manager.neighbour_summary_bytes(), 239_000 - 61_000 + 60_000);
    }

    /// What the search already chose counts for every holder when it judges the
    /// next shared summary: a holder that has come down to what the writer would
    /// hold keeps its copy, so that summary is no room.
    #[test]
    fn a_holder_already_giving_something_up_is_judged_by_what_is_left() {
        let (manager, _time) = make_manager();
        manager.set_neighbour_summary_budget(125_000);
        for holder in [1, 2] {
            assert!(store(&manager, 0, holder, 0, 40_000));
            assert!(store(&manager, 1, holder, 1, 30_000));
        }
        for i in 2..=6 {
            assert!(store(&manager, i, 1, 2, 10_000));
        }
        assert!(store(&manager, 7, 2, 3, 5_000));
        assert_eq!(manager.neighbour_summary_bytes(), 125_000);
        // Without the 40,000 peer 2 holds 35,000, so the 30,000 has to stay and
        // 70,000 cannot be freed.
        assert!(!store(&manager, 100, 3, 4, 70_000));
        let totals = manager.summary_limit_totals();
        assert_eq!(
            (totals.refused_node_budget, totals.cleared_for_room),
            (1, 0)
        );
    }

    /// A peer can only have so many searches made for it at once, and earns
    /// more with time.
    #[test]
    fn searches_for_room_are_limited_per_peer() {
        let (manager, time) = make_manager();
        manager.set_neighbour_summary_budget(100_000);
        for i in 1..=10u8 {
            assert!(manager.upsert_peer_summary(
                &make_contract_key(i),
                &make_unique_peer_key(1),
                StateSummary::from(vec![i; 10_000])
            ));
        }
        let (a, b) = (make_unique_peer_key(2), make_unique_peer_key(3));
        let send = |peer: &PeerKey, len: usize| {
            manager.upsert_peer_summary(
                &make_contract_key(20),
                peer,
                StateSummary::from(vec![20u8; len]),
            )
        };
        for _ in 0..ROOM_SEARCHES_BURST {
            assert!(!send(&a, 60_000));
        }
        assert_eq!(manager.summary_limit_totals().room_searches_skipped, 0);
        assert!(!send(&a, 5_000), "no search left");
        assert_eq!(manager.summary_limit_totals().room_searches_skipped, 1);
        assert!(send(&b, 4_000), "another peer has its own");
        time.advance_time(ROOM_SEARCHES_REFILL_INTERVAL);
        manager.set_neighbour_summary_budget(94_000);
        assert!(send(&a, 5_000));

        // What we deliver to the peer does not need one of its searches.
        assert_eq!(manager.neighbour_summary_bytes(), 89_000);
        manager.set_neighbour_summary_budget(89_000);
        let contract = make_contract_key(21);
        manager.register_peer_interest(&contract, a.clone(), None, false);
        manager.note_own_summary(&contract, &StateSummary::from(vec![0u8; 1_000]));
        manager.upsert_peer_summary_from(
            &contract,
            &a,
            StateSummary::from(vec![21u8; 5_000]),
            SummaryPopulationSource::Delivery,
        );
        assert!(manager.get_peer_summary(&contract, &a).is_some());
        assert_eq!(manager.summary_limit_totals().room_searches_skipped, 1);
    }

    /// Writes that cannot use room do not have any made: our own summary, a
    /// matching digest, and a peer the contract has no place for.
    #[test]
    fn no_room_is_made_for_a_write_that_cannot_use_it() {
        let manager = full_node_budget();
        let newcomer = make_unique_peer_key(3);
        let ours = StateSummary::from(vec![20u8; 5_000]);
        manager.upsert_peer_summary_bounded(
            &make_contract_key(20),
            &newcomer,
            ours.clone(),
            SummaryPopulationSource::InterestSummary,
            Some(&ours),
        );
        manager.upsert_peer_summary_from(
            &make_contract_key(21),
            &newcomer,
            StateSummary::from(vec![21u8; 5_000]),
            SummaryPopulationSource::DigestAgreement,
        );
        // Also when we last knew our own summary as something else.
        let moved = make_contract_key(23);
        manager.register_peer_interest(&moved, newcomer.clone(), None, false);
        manager.note_own_summary(&moved, &StateSummary::from(vec![0u8; 10]));
        manager.upsert_peer_summary_from(
            &moved,
            &newcomer,
            StateSummary::from(vec![23u8; 5_000]),
            SummaryPopulationSource::DigestAgreement,
        );
        let crowded = make_contract_key(22);
        for i in 0..MAX_INTERESTED_PEERS_PER_CONTRACT as u32 {
            manager.register_peer_interest(&crowded, make_unique_peer_key(100 + i), None, false);
        }
        assert!(!manager.upsert_peer_summary(
            &crowded,
            &newcomer,
            StateSummary::from(vec![22u8; 5_000])
        ));
        assert_eq!(manager.summary_limit_totals().cleared_for_room, 0);
        assert_eq!(manager.neighbour_summary_bytes(), 100_000);
    }

    /// When our own summary moves on, its old version starts to count. Nothing is
    /// cleared at that moment (queued sends still use it), and the write that
    /// brought our new summary makes room for the difference.
    #[test]
    fn our_summary_moving_on_is_made_room_for_by_the_write_that_shows_it() {
        let manager = full_node_budget();
        manager.set_neighbour_summary_budget(100_100);
        let contract = make_contract_key(20);
        let old = StateSummary::from(vec![20u8; 8_000]);
        manager.upsert_peer_summary_bounded(
            &contract,
            &make_unique_peer_key(3),
            old.clone(),
            SummaryPopulationSource::InterestSummary,
            Some(&old),
        );
        assert_eq!(manager.neighbour_summary_bytes(), 100_000);

        // 50 bytes would fit if the old version still did not count.
        let small = make_unique_peer_key(4);
        let outcome = manager.upsert_peer_summary_bounded(
            &contract,
            &small,
            StateSummary::from(vec![4u8; 50]),
            SummaryPopulationSource::InterestSummary,
            Some(&StateSummary::from(vec![21u8; 8_000])),
        );
        assert_eq!(outcome, SummaryPopulationOutcome::CreatedUntracked);
        assert_eq!(manager.neighbour_summary_bytes(), 99_050);

        manager.note_own_summary(&make_contract_key(11), &StateSummary::from(vec![0u8; 9]));
        manager.note_own_summary(&contract, &StateSummary::from(vec![22u8; 8_000]));
        assert_eq!(manager.summary_limit_totals().cleared_for_room, 1);
        assert_summary_tables_consistent(&manager);
    }

    /// Only the node budget is worth making room for. A summary refused for
    /// another reason clears nothing, and neither does one for a peer that is
    /// not tracked on a path that does not add it.
    #[test]
    fn a_summary_refused_for_another_reason_clears_nothing() {
        let manager = full_node_budget();
        let contract = make_contract_key(20);
        let newcomer = make_unique_peer_key(3);
        manager.update_peer_summary(&contract, &newcomer, StateSummary::from(vec![1u8; 5_000]));
        assert_eq!(manager.summary_limit_totals().cleared_for_room, 0);

        manager.set_peer_summary_share(5_000);
        let long = StateSummary::from(vec![20u8; 12_000]);
        assert!(!manager.upsert_peer_summary(&contract, &newcomer, long.clone()));
        let totals = manager.summary_limit_totals();
        assert_eq!((totals.refused_peer_share, totals.cleared_for_room), (1, 0));
        assert_eq!(manager.neighbour_summary_bytes(), 100_000);

        // The share does not limit what we deliver, so that gets room.
        manager.register_peer_interest(&contract, newcomer.clone(), None, false);
        manager.note_own_summary(&contract, &StateSummary::from(vec![0u8; 1_000]));
        manager.upsert_peer_summary_from(
            &contract,
            &newcomer,
            long,
            SummaryPopulationSource::Delivery,
        );
        assert!(manager.get_peer_summary(&contract, &newcomer).is_some());
        assert_eq!(manager.summary_limit_totals().cleared_for_room, 2);
    }

    /// Many holders of the same summaries do not use up the search: each
    /// summary chosen lowers all of them, which costs no look. Of peers holding
    /// the same amount, the one with the smaller key goes first.
    #[test]
    fn the_search_for_room_copes_with_many_holders() {
        let (manager, _time) = make_manager();
        manager.set_neighbour_summary_budget(100_000);
        for i in 1..=100u8 {
            for holder in 1..=100 {
                assert!(manager.upsert_peer_summary(
                    &make_contract_key(i),
                    &make_unique_peer_key(holder),
                    StateSummary::from(vec![i; 1_000])
                ));
            }
        }
        assert!(manager.upsert_peer_summary(
            &make_contract_key(200),
            &make_unique_peer_key(200),
            StateSummary::from(vec![200u8; 30_000])
        ));
        assert_eq!(manager.summary_limit_totals().cleared_for_room, 30 * 100);
        assert_eq!(manager.neighbour_summary_bytes(), 100_000);

        let (manager, _time) = make_manager();
        manager.set_neighbour_summary_budget(100_000);
        for holder in [2u32, 1] {
            assert!(manager.upsert_peer_summary(
                &make_contract_key(holder as u8),
                &make_unique_peer_key(holder),
                StateSummary::from(vec![1u8; 50_000])
            ));
        }
        assert!(manager.upsert_peer_summary(
            &make_contract_key(3),
            &make_unique_peer_key(3),
            StateSummary::from(vec![3u8; 1_000])
        ));
        assert!(
            manager
                .get_peer_summary(&make_contract_key(1), &make_unique_peer_key(1))
                .is_none()
        );
    }

    /// Bytes that were ours are not charged to the peers holding them, but they
    /// do fill the node budget, so they make room like any others.
    #[test]
    fn old_versions_of_ours_make_room_too() {
        let (manager, _time) = make_manager();
        manager.set_neighbour_summary_budget(100_000);
        let holder = make_unique_peer_key(1);
        for i in 1..=10u8 {
            let contract = make_contract_key(i);
            let old = StateSummary::from(vec![i; 10_000]);
            manager.upsert_peer_summary_bounded(
                &contract,
                &holder,
                old.clone(),
                SummaryPopulationSource::InterestSummary,
                Some(&old),
            );
            manager.note_own_summary(&contract, &StateSummary::from(vec![100 + i; 10_000]));
        }
        assert_eq!(manager.neighbour_summary_bytes(), 100_000);
        assert_eq!(manager.summary_ledger.peer_bytes(&holder), 0);

        let newcomer = make_unique_peer_key(2);
        assert!(manager.upsert_peer_summary(
            &make_contract_key(20),
            &newcomer,
            StateSummary::from(vec![20u8; 5_000])
        ));
        assert_eq!(manager.neighbour_summary_bytes(), 95_000);
        assert_summary_tables_consistent(&manager);
    }

    /// Each refusal is counted under the bound that caused it.
    #[test]
    fn refused_summaries_are_counted_by_cause() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_unique_peer_key(1);
        let send = |len: usize| {
            assert!(!manager.upsert_peer_summary(
                &contract,
                &peer,
                StateSummary::from(vec![1u8; len])
            ));
        };
        send(crate::wasm_runtime::MAX_STATE_SIZE + 1);
        send(contract_summary_cap(None) as usize + 1);
        manager.set_neighbour_summary_budget(1_000);
        send(1_001);
        manager.set_peer_summary_share(500);
        send(501);
        assert_eq!(
            manager.summary_limit_totals(),
            SummaryLimitTotals {
                refused_too_long: 1,
                refused_peer_share: 1,
                refused_contract_cap: 1,
                refused_node_budget: 1,
                cleared_for_room: 0,
                room_searches_skipped: 0,
                change_replies_omitted: 0,
            }
        );
    }

    /// One peer's `ChangeInterests` replies are limited in summaries, earn
    /// more with time, and do not use up another peer's.
    #[test]
    fn change_interests_summaries_have_a_budget_per_peer() {
        let (manager, time) = make_manager();
        let (a, b) = (make_unique_peer_key(1), make_unique_peer_key(2));
        let take = |peer: &PeerKey, tries: u32| {
            (0..tries)
                .filter(|_| manager.take_change_summary_token(peer))
                .count() as u32
        };
        assert_eq!(
            take(&a, CHANGE_SUMMARIES_BURST + 10),
            CHANGE_SUMMARIES_BURST
        );
        assert_eq!(manager.summary_limit_totals().change_replies_omitted, 10);
        assert_eq!(take(&b, 1), 1);
        time.advance_time(CHANGE_SUMMARIES_REFILL_INTERVAL * 3);
        assert_eq!(take(&a, 10), 3);
        time.advance_time(CHANGE_SUMMARIES_REFILL_INTERVAL * 10 * CHANGE_SUMMARIES_BURST);
        assert_eq!(
            take(&a, CHANGE_SUMMARIES_BURST + 10),
            CHANGE_SUMMARIES_BURST
        );
    }

    /// #5781: one peer may hold at most its share of summary bytes that no
    /// other neighbour also sent. Over it, its largest such summaries are
    /// dropped until it fits; summaries shared with another neighbour, and
    /// other peers' summaries, are untouched.
    #[test]
    fn peer_over_its_summary_share_loses_its_largest_unshared_summaries() {
        let (manager, _time) = make_manager();
        let flooder = make_unique_peer_key(1);
        let honest = make_unique_peer_key(2);
        let contracts: Vec<ContractKey> = (1..=10).map(make_contract_key).collect();

        // The flooder sends distinct summaries of 10..=100 KB; the honest peer
        // sends a 5 KB summary on each contract.
        for (i, c) in contracts.iter().enumerate() {
            let len = (i + 1) * 10_000;
            assert!(manager.upsert_peer_summary(
                c,
                &flooder,
                StateSummary::from(vec![i as u8 + 1; len])
            ));
            assert!(manager.upsert_peer_summary(
                c,
                &honest,
                StateSummary::from(vec![200u8; 5_000])
            ));
        }
        // On contract 0 the flooder's summary becomes the honest peer's bytes,
        // so it is shared and counted against neither.
        assert!(manager.upsert_peer_summary(
            &contracts[0],
            &flooder,
            StateSummary::from(vec![200u8; 5_000])
        ));

        // The 5 KB summary on contract 0 is held by both peers, so each is
        // charged half: 2.5 KB. 93 KB sits between 92.5 KB and 95 KB, so the
        // result depends on the shared summary being split rather than
        // charged in full: in full it would leave 95 KB and drop a seventh.
        let share = 93_000;
        let trim = manager.enforce_summary_bounds(share, all_hosted);
        // Unshared flooder bytes: 20 KB + ... + 100 KB = 540 KB. Dropping the
        // 100, 90, ..., 50 KB summaries leaves 20 + 30 + 40 = 90 KB.
        assert_eq!(trim.contracts_over_cap, 0);
        assert_eq!(trim.peers_over_share, 1);
        assert_eq!(trim.summaries_cleared, 6);
        assert_eq!(trim.bytes_cleared, 450_000);
        for (i, c) in contracts.iter().enumerate() {
            let kept = manager
                .get_peer_summary(c, &flooder)
                .map(|s| s.as_ref().len());
            let expected = match i {
                0 => Some(5_000),
                1..=3 => Some((i + 1) * 10_000),
                _ => None,
            };
            assert_eq!(kept, expected, "flooder summary on contract {i}");
            assert!(
                manager.get_peer_interest(c, &flooder).is_some(),
                "records stay"
            );
            assert_eq!(
                manager
                    .get_peer_summary(c, &honest)
                    .map(|s| s.as_ref().len()),
                Some(5_000),
                "the honest peer is untouched"
            );
        }
        assert_eq!(manager.summary_bound_trim_totals(), (6, 450_000));

        // Within its share now: a second pass changes nothing.
        assert_eq!(
            manager.enforce_summary_bounds(share, all_hosted),
            SummaryBoundTrim::default()
        );
    }

    /// #5647: the node-wide total counts every contract's records, hosted or
    /// not, with the same per-record formula as `resident_bytes_for`, so the
    /// two can be compared in telemetry.
    #[test]
    fn total_resident_bytes_sums_every_contract() {
        let (manager, _time) = make_manager();
        let one = make_contract_key(1);
        let two = make_contract_key(2);
        let a = make_unique_peer_key(1);
        let b = make_unique_peer_key(2);
        assert_eq!(manager.total_resident_bytes(), 0);

        assert!(manager.upsert_peer_summary(&one, &a, StateSummary::from(vec![0u8; 100])));
        assert!(manager.upsert_peer_summary(&one, &b, StateSummary::from(vec![0u8; 20])));
        assert!(manager.register_peer_interest(&two, a.clone(), None, false));
        assert_eq!(
            manager.total_resident_bytes(),
            manager.resident_bytes_for(&one) + manager.resident_bytes_for(&two)
        );
        assert_eq!(
            manager.total_resident_bytes(),
            3 * PEER_INTEREST_ENTRY_BYTES + 2 * LEDGER_RECORD_BYTES + 120
        );

        assert!(manager.remove_peer_interest(&one, &a));
        assert_eq!(
            manager.total_resident_bytes(),
            2 * PEER_INTEREST_ENTRY_BYTES + LEDGER_RECORD_BYTES + 20
        );
    }

    /// [`summary_digest`] must be a FIXED function of the bytes — identical on
    /// every node, every platform, and every release (#4965).
    ///
    /// Pinned against a hard-coded vector, not merely "two calls agree". Two
    /// calls agree for `DefaultHasher` too *within one process*, and it is
    /// exactly the cross-process disagreement that would be catastrophic here:
    /// a per-node digest makes every comparison mismatch, which degrades to
    /// "ship the bytes AND an extra round trip" — worse than not doing this at
    /// all — and re-creates the #4857 shape where every heartbeat looks like
    /// divergence. Only a pinned vector catches a swap to a non-stable hasher.
    ///
    /// If BLAKE3 itself is ever intentionally replaced, this vector changes AND
    /// `HASH_FIRST_SUMMARIES_MIN_VERSION` must be re-floored, because peers on
    /// either side of the change would disagree about identical state.
    #[test]
    fn summary_digest_is_pinned_to_truncated_blake3() {
        let got = summary_digest(b"freenet summary digest test vector");

        // The TRUNCATION rule: first SUMMARY_DIGEST_LEN bytes, not last, not
        // folded. This half is computed with blake3, so it moves with the
        // implementation — the hard pin is the literal below.
        let truncated = {
            let full = blake3::hash(b"freenet summary digest test vector");
            let mut d = [0u8; SUMMARY_DIGEST_LEN];
            d.copy_from_slice(&full.as_bytes()[..SUMMARY_DIGEST_LEN]);
            d
        };
        assert_eq!(
            got, truncated,
            "summary_digest must be the FIRST {SUMMARY_DIGEST_LEN} bytes of \
             BLAKE3 over the raw summary bytes"
        );

        // The ALGORITHM, pinned to a literal. Verified independently of this
        // codebase with the `b3sum` CLI:
        //   printf 'freenet summary digest test vector' | b3sum
        // Swapping BLAKE3 for anything else fails here even though the
        // truncation assertion above would happily follow the swap.
        assert_eq!(
            hex::encode(got),
            "c6d93b99cde492c9edc177db79b27e2b",
            "summary_digest changed value for a fixed input — this is a WIRE \
             change: peers on either side of it disagree about identical \
             state. If deliberate, re-floor HASH_FIRST_SUMMARIES_MIN_VERSION."
        );
    }

    /// Two independently constructed but byte-identical summaries must digest
    /// identically, and any difference must change the digest.
    ///
    /// The first half is the property the exchange relies on for its 98.1%
    /// win; the second is what keeps a digest match from hiding real
    /// divergence.
    #[test]
    fn summary_digest_agrees_on_equal_bytes_and_differs_otherwise() {
        // Built by different routes so no shared allocation can mask a bug.
        let a: Vec<u8> = (0u8..64).collect();
        let mut b = Vec::with_capacity(64);
        for i in 0u8..64 {
            b.push(i);
        }
        assert_eq!(a, b, "precondition: the two summaries are byte-identical");
        assert_eq!(
            summary_digest(&a),
            summary_digest(&b),
            "identical summary bytes MUST digest identically — two peers that \
             agree must see a digest match"
        );

        let mut c = a.clone();
        c[63] ^= 0x01;
        assert_ne!(
            summary_digest(&a),
            summary_digest(&c),
            "a one-bit difference must change the digest, or divergence goes \
             undetected and the heal never fires"
        );

        assert_ne!(
            summary_digest(b""),
            summary_digest(&a),
            "an empty summary must not digest like a populated one"
        );
    }

    /// [`summary_digest`] and [`contract_hash`] answer different questions and
    /// must not be confused: the digest tracks STATE (so it changes when state
    /// changes) while `contract_hash` identifies a CONTRACT (so it never does).
    ///
    /// `SummaryDigestEntry` carries both, and overloading either one for the
    /// other's job is the obvious way to get this wrong.
    #[test]
    fn summary_digest_and_contract_hash_are_different_functions() {
        let contract = make_contract_key(1);
        let h = contract_hash(&contract);

        // Same contract, two different states → same contract hash, different
        // digests.
        let d1 = summary_digest(b"state one");
        let d2 = summary_digest(b"state two");
        assert_eq!(
            h,
            contract_hash(&contract),
            "contract_hash must not depend on state"
        );
        assert_ne!(
            d1, d2,
            "summary_digest MUST depend on state — a digest that tracked the \
             contract id instead would report 'agree' for every peer holding \
             the contract, silently disabling every heal"
        );

        // And the digest must not be a widened contract hash.
        assert_ne!(
            &summary_digest(contract.id().as_bytes())[..4],
            &h.to_le_bytes()[..],
            "summary_digest must not reduce to contract_hash"
        );
    }

    #[test]
    fn test_register_and_remove_peer_interest() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_peer_key(1);

        // Register interest
        assert!(manager.register_peer_interest(&contract, peer.clone(), None, false));

        // Duplicate registration returns false
        assert!(!manager.register_peer_interest(&contract, peer.clone(), None, false));

        // Verify interest exists
        assert!(manager.get_peer_interest(&contract, &peer).is_some());

        // Remove interest
        assert!(manager.remove_peer_interest(&contract, &peer));

        // Verify removed
        assert!(manager.get_peer_interest(&contract, &peer).is_none());

        // Remove again returns false
        assert!(!manager.remove_peer_interest(&contract, &peer));
    }

    /// The SIZE histogram must bucket by the delivered payload, per class.
    ///
    /// The 0.2.120 investigation could not tell "every payload grew" from "the
    /// mix shifted toward large contracts", because every counter measured
    /// COUNTS. A histogram answers both; a mean would answer neither.
    #[test]
    fn delivered_size_histogram_buckets_by_payload_and_class() {
        let (manager, _time) = make_manager();

        // Two DIFFERENT untracked pairs, so both sends are first-observed, with
        // payloads that must land in different buckets of the same row.
        for (seed, bytes) in [(41u8, 512usize), (45u8, 200_000usize)] {
            let contract = make_contract_key(seed);
            let peer = make_peer_key(seed);
            let PeerSummaryForBroadcast::Missing {
                attempt: Some(attempt),
                ..
            } = manager.begin_peer_summary_broadcast(&contract, &peer)
            else {
                panic!("an untracked pair must start lifecycle accounting");
            };
            assert_eq!(attempt.class, MissingSummaryClass::UntrackedFirstObserved);
            let mut guard = manager.missing_summary_attempt_guard(attempt);
            guard.mark_delivered(bytes);
            drop(guard);
        }

        let snap = manager.interest_lifecycle_snapshot();
        // Literal, NOT `size_hist_row(..)`. Deriving the expected row from the
        // function under test makes the assertion self-referential: permuting
        // SIZE_HIST_CLASSES would keep this green while silently mislabelling
        // every ms_size row against the order router.rs promises the dashboard.
        let row = 2;
        assert_eq!(
            SIZE_HIST_CLASSES,
            [
                MissingSummaryClass::TrackedFirstNew,
                MissingSummaryClass::TrackedFirstRecreated,
                MissingSummaryClass::UntrackedFirstObserved,
                MissingSummaryClass::UntrackedFirstRecreated,
            ],
            "ms_size row order is a WIRE contract with the dashboard \
             (router.rs documents it); reordering silently reattributes every \
             row to the wrong class"
        );
        // 512 B -> bucket 0; 200 KB -> bucket 3 (65536..=262_143).
        assert_eq!(
            snap.delivered_size_hist[row][0], 1,
            "the 512-byte send must be counted in bucket 0 (<4 KiB)"
        );
        assert_eq!(
            snap.delivered_size_hist[row][3], 1,
            "the 200KiB send must land in bucket 3 — separating these two is \
             the whole point, since a mean cannot tell 'everything grew' from \
             'the mix shifted toward large contracts'"
        );

        // The narrowing is deliberate: a REPEAT send carries no size row.
        assert!(
            TestInterestManager::size_hist_row(MissingSummaryClass::UntrackedRepeatSequential)
                .is_none(),
            "repeat classes are a measured zero fleet-wide and are excluded to \
             stay inside the network_efficiency_v1 byte budget"
        );
    }

    /// Every bucket boundary of both classifiers, including the exact edges.
    ///
    /// The arms are hardcoded literals, so an off-by-one at an edge is invisible
    /// to any test that only samples interior values — which is all the others
    /// did.
    #[test]
    fn bucket_classifiers_are_exact_at_every_boundary() {
        type M = TestInterestManager;

        // Size: contiguous, no gap, no overlap, exhaustive over u64.
        for (bytes, want) in [
            (0u64, 0usize),
            (4095, 0),
            (4096, 1),
            (16_383, 1),
            (16_384, 2),
            (65_535, 2),
            (65_536, 3),
            (262_143, 3),
            (262_144, 4),
            (1_048_575, 4),
            (1_048_576, 5),
            (u64::MAX, 5),
        ] {
            assert_eq!(
                M::delivered_size_bucket(bytes),
                want,
                "size bucket for {bytes} bytes"
            );
        }

        // Age: strict `<`, so each stated edge belongs to the NEXT bucket up.
        // The 1200s edge is INTEREST_TTL, which is what makes bucket 4 mean
        // "older than the adjacent `recreated` filter would have kept".
        for (secs, want) in [
            (0u64, 0usize),
            (9, 0),
            (10, 1),
            (59, 1),
            (60, 2),
            (299, 2),
            (300, 3),
            (1199, 3),
            (1200, 4),
            (86_400, 4),
        ] {
            assert_eq!(
                M::untracked_prior_removal_bucket(Some(Duration::from_secs(secs))),
                want,
                "age bucket for {secs}s"
            );
        }
        assert_eq!(
            M::untracked_prior_removal_bucket(None),
            5,
            "no removal record is its own bucket, never folded into the tail"
        );
        assert_eq!(
            Duration::from_secs(1200),
            INTEREST_TTL,
            "the 1200s edge is INTEREST_TTL by intent, not coincidence; if the \
             TTL moves, bucket 4 stops meaning 'beyond what `recreated` keeps'"
        );
    }

    /// The age read must NOT be clamped by `INTEREST_TTL`.
    ///
    /// This is the one novel decision in the change: `recreated` (three lines
    /// above the read) filters by `INTEREST_TTL`, and this deliberately does
    /// not, because the whole question is how the age is DISTRIBUTED and
    /// clamping would discard the tail that separates "recently lost its entry"
    /// from "no record at all".
    ///
    /// Without this test the decision is unpinned: adding the filter back moves
    /// bucket 4's contents into bucket 5 and every other test stays green.
    #[test]
    fn untracked_age_keeps_the_tail_beyond_interest_ttl() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(46);
        let peer = make_peer_key(46);

        manager.register_peer_interest(&contract, peer.clone(), None, false);
        assert!(manager.remove_peer_interest_for(
            &contract,
            &peer,
            InterestRemovalCause::DisconnectGrace
        ));

        // Well past INTEREST_TTL, so a TTL-filtered read would report None.
        time.advance_time(INTEREST_TTL + Duration::from_secs(600));

        let PeerSummaryForBroadcast::Missing {
            attempt: Some(attempt),
            ..
        } = manager.begin_peer_summary_broadcast(&contract, &peer)
        else {
            panic!("untracked pair");
        };
        let mut guard = manager.missing_summary_attempt_guard(attempt);
        guard.mark_delivered(1024);
        drop(guard);

        let snap = manager.interest_lifecycle_snapshot();
        assert_eq!(
            snap.untracked_prior_removal_age[4], 1,
            "a removal older than INTEREST_TTL must stay in the older-than-20m \
             bucket. If this lands in bucket 5 the read has been clamped by the \
             TTL and the counter can no longer tell a churned pair from one it \
             has no record of"
        );
        assert_eq!(
            snap.untracked_prior_removal_age[5], 0,
            "and must NOT be folded into the no-record bucket"
        );
    }

    /// A send that is never delivered must not be counted in the histogram.
    ///
    /// `delivered_bytes` gates the existing counters, and the new histogram has
    /// to sit inside the same gate or it would over-count exactly the sends the
    /// byte counters deliberately exclude.
    #[test]
    fn undelivered_send_is_absent_from_the_size_histogram() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(42);
        let peer = make_peer_key(42);

        let PeerSummaryForBroadcast::Missing {
            attempt: Some(attempt),
            ..
        } = manager.begin_peer_summary_broadcast(&contract, &peer)
        else {
            panic!("an untracked pair must start lifecycle accounting");
        };
        // Dropped WITHOUT mark_delivered.
        drop(manager.missing_summary_attempt_guard(attempt));

        let snap = manager.interest_lifecycle_snapshot();
        assert_eq!(
            snap.delivered_size_hist.iter().flatten().sum::<u64>(),
            0,
            "an undelivered send must not appear in the size histogram"
        );
        assert_eq!(
            snap.untracked_prior_removal_age.iter().sum::<u64>(),
            0,
            "nor in the untracked-age histogram"
        );
    }

    /// The untracked-age histogram must separate "recently lost its entry" from
    /// "no record of one at all".
    ///
    /// This is the population `ms_age` structurally cannot see: `first_age_bucket`
    /// is computed only on the tracked path, so `untracked_first_observed` — the
    /// class that grew under 0.2.120, and ~4x the population `ms_age` covers —
    /// had no age signal whatsoever.
    #[test]
    fn untracked_age_histogram_separates_recent_removal_from_no_record() {
        let (manager, time) = make_manager();

        // Pair A: never seen before -> the "no record" bucket (5).
        let contract_a = make_contract_key(43);
        let peer_a = make_peer_key(43);
        let PeerSummaryForBroadcast::Missing {
            attempt: Some(attempt),
            ..
        } = manager.begin_peer_summary_broadcast(&contract_a, &peer_a)
        else {
            panic!("untracked pair");
        };
        let mut guard = manager.missing_summary_attempt_guard(attempt);
        guard.mark_delivered(1024);
        drop(guard);

        // Pair B: tracked, removed, then broadcast to 30s later -> bucket 1
        // (<1m), NOT the no-record bucket.
        let contract_b = make_contract_key(44);
        let peer_b = make_peer_key(44);
        manager.register_peer_interest(&contract_b, peer_b.clone(), None, false);
        assert!(manager.remove_peer_interest_for(
            &contract_b,
            &peer_b,
            InterestRemovalCause::DisconnectGrace
        ));
        time.advance_time(Duration::from_secs(30));
        let PeerSummaryForBroadcast::Missing {
            attempt: Some(attempt),
            ..
        } = manager.begin_peer_summary_broadcast(&contract_b, &peer_b)
        else {
            panic!("untracked pair");
        };
        let mut guard = manager.missing_summary_attempt_guard(attempt);
        guard.mark_delivered(1024);
        drop(guard);

        let snap = manager.interest_lifecycle_snapshot();
        assert_eq!(
            snap.untracked_prior_removal_age[5], 1,
            "a pair with no removal record must land in the no-record bucket"
        );
        assert_eq!(
            snap.untracked_prior_removal_age[1], 1,
            "a pair whose entry was removed 30s ago must land in the <1m \
             bucket, which is the whole distinction this counter exists to draw"
        );
    }

    /// The untracked-path staleness reset must not wipe `recent_removal`.
    ///
    /// `last_observed` is stamped only when a pair is broadcast to while
    /// UNTRACKED, so it measures a different clock from the removal. Wiping the
    /// removal alongside the send counter made a pair whose removal was recent,
    /// but whose last untracked observation was stale, report
    /// `UntrackedFirstObserved` ("never seen before") rather than
    /// `UntrackedFirstRecreated`. Without the fix, step T2 below observes
    /// `UntrackedFirstObserved`.
    ///
    /// Three things are pinned, because each guards a different way this can
    /// regress:
    /// - T2: a recent removal survives a stale-`last_observed` reset.
    /// - T3: a removal older than `INTEREST_TTL` is still refused — the
    ///   `removed_at` filter is the remaining guard, so the fix cannot drift
    ///   into honouring an arbitrarily old removal.
    /// - T4: the SECOND reader (`register_peer_interest_from`) sees it too.
    ///   That reader drives `recreated_after_removal` and the tracked-arm
    ///   `TrackedFirstNew`/`TrackedFirstRecreated` split, so it steps on this
    ///   change as well and would otherwise be unpinned.
    #[test]
    fn untracked_staleness_reset_preserves_a_recent_removal() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(15);
        let peer = make_peer_key(15);

        // T0: broadcast to an untracked pair — stamps `last_observed`.
        let PeerSummaryForBroadcast::Missing {
            attempt: Some(attempt),
            ..
        } = manager.begin_peer_summary_broadcast(&contract, &peer)
        else {
            panic!("an untracked pair must start lifecycle accounting");
        };
        assert_eq!(attempt.class, MissingSummaryClass::UntrackedFirstObserved);
        drop(manager.missing_summary_attempt_guard(attempt));

        // T1 = T0 + 21m: the pair becomes tracked and is then torn down. This is
        // PAST `INTEREST_TTL` from T0, so the next untracked observation trips
        // the staleness reset.
        time.advance_time(INTEREST_TTL + Duration::from_secs(60));
        manager.register_peer_interest(&contract, peer.clone(), None, false);
        assert!(manager.remove_peer_interest_for(
            &contract,
            &peer,
            InterestRemovalCause::DisconnectGrace
        ));

        // T2 = T1 + 1m: the removal is RECENT, even though the last untracked
        // observation is not.
        time.advance_time(Duration::from_secs(60));
        let PeerSummaryForBroadcast::Missing {
            attempt: Some(attempt),
            ..
        } = manager.begin_peer_summary_broadcast(&contract, &peer)
        else {
            panic!("the pair is untracked again");
        };
        assert_eq!(
            attempt.class,
            MissingSummaryClass::UntrackedFirstRecreated,
            "a removal one minute ago must classify as a recreation regardless of \
             how long ago the pair was last observed untracked"
        );
        drop(manager.missing_summary_attempt_guard(attempt));

        // T3 = T2 + 21m: the removal is now STALE. The surviving `removed_at`
        // filter must still refuse to call this a recreation.
        time.advance_time(INTEREST_TTL + Duration::from_secs(60));
        let PeerSummaryForBroadcast::Missing {
            attempt: Some(attempt),
            ..
        } = manager.begin_peer_summary_broadcast(&contract, &peer)
        else {
            panic!("the pair is still untracked");
        };
        assert_eq!(
            attempt.class,
            MissingSummaryClass::UntrackedFirstObserved,
            "a removal older than INTEREST_TTL must not be honoured just because \
             the wipe is gone — the removed_at filter is the remaining guard"
        );
        drop(manager.missing_summary_attempt_guard(attempt));

        // T4: the SECOND reader. `register_peer_interest_from` reads the same
        // field to set `NeverPopulatedOrigin::New { recreated }` and to bump
        // `recreated_after_removal`, so it steps on this change too. Re-run the
        // T0→T2 shape and assert on the counter rather than the class.
        let contract = make_contract_key(16);
        let peer = make_peer_key(16);
        let PeerSummaryForBroadcast::Missing {
            attempt: Some(attempt),
            ..
        } = manager.begin_peer_summary_broadcast(&contract, &peer)
        else {
            panic!("an untracked pair must start lifecycle accounting");
        };
        drop(manager.missing_summary_attempt_guard(attempt));

        time.advance_time(INTEREST_TTL + Duration::from_secs(60));
        manager.register_peer_interest(&contract, peer.clone(), None, false);
        assert!(manager.remove_peer_interest_for(
            &contract,
            &peer,
            InterestRemovalCause::DisconnectGrace
        ));

        time.advance_time(Duration::from_secs(60));
        // Trip the staleness reset on the untracked path first, exactly as
        // production would before the peer re-registers.
        let PeerSummaryForBroadcast::Missing {
            attempt: Some(attempt),
            ..
        } = manager.begin_peer_summary_broadcast(&contract, &peer)
        else {
            panic!("the pair is untracked again");
        };
        drop(manager.missing_summary_attempt_guard(attempt));

        let before = manager
            .interest_lifecycle_snapshot()
            .recreated_after_removal[InterestRemovalCause::DisconnectGrace.index()];
        manager.register_peer_interest(&contract, peer.clone(), None, false);
        let after = manager
            .interest_lifecycle_snapshot()
            .recreated_after_removal[InterestRemovalCause::DisconnectGrace.index()];
        assert_eq!(
            after - before,
            1,
            "the registration reader must also see the preserved removal — \
             without the fix this counter does not move"
        );
    }

    #[test]
    fn missing_summary_lifecycle_is_delivery_gated_and_classifies_repeats() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(71);
        let peer = make_peer_key(71);
        manager.register_peer_interest_from(
            &contract,
            peer.clone(),
            None,
            false,
            InterestRegistrationSource::Interests,
        );

        let PeerSummaryForBroadcast::Missing {
            attempt: Some(attempt),
            ..
        } = manager.begin_peer_summary_broadcast(&contract, &peer)
        else {
            panic!("new summaryless interest must start lifecycle accounting");
        };
        assert_eq!(attempt.class, MissingSummaryClass::TrackedFirstNew);
        // A failed/cancelled send must release the in-flight slot but record no
        // delivered bytes.
        drop(manager.missing_summary_attempt_guard(attempt));
        assert_eq!(
            manager.interest_lifecycle_snapshot().delivered_sends,
            [0; MissingSummaryClass::COUNT]
        );

        let PeerSummaryForBroadcast::Missing {
            attempt: Some(attempt),
            ..
        } = manager.begin_peer_summary_broadcast(&contract, &peer)
        else {
            panic!("summary is still missing");
        };
        assert_eq!(attempt.class, MissingSummaryClass::TrackedRepeatSequential);
        let mut guard = manager.missing_summary_attempt_guard(attempt);
        guard.mark_delivered(3 * 1024 * 1024);
        drop(guard);
        let snapshot = manager.interest_lifecycle_snapshot();
        assert_eq!(
            snapshot.delivered_sends[MissingSummaryClass::TrackedRepeatSequential.index()],
            1
        );
        assert_eq!(
            snapshot.delivered_bytes[MissingSummaryClass::TrackedRepeatSequential.index()],
            3 * 1024 * 1024
        );
    }

    #[test]
    fn lifecycle_records_overwrite_recreation_and_population_sources() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(72);
        let peer = make_peer_key(72);
        let summary = StateSummary::from(vec![1, 2, 3]);
        manager.register_peer_interest_from(
            &contract,
            peer.clone(),
            Some(summary.clone()),
            false,
            InterestRegistrationSource::Interests,
        );
        assert!(!manager.register_peer_interest_from(
            &contract,
            peer.clone(),
            None,
            false,
            InterestRegistrationSource::ChangeInterests,
        ));
        let snapshot = manager.interest_lifecycle_snapshot();
        assert_eq!(
            snapshot.registration_overwrite_known
                [InterestRegistrationSource::ChangeInterests.index()],
            1
        );

        assert!(manager.remove_peer_interest_for(
            &contract,
            &peer,
            InterestRemovalCause::InterestsReplace,
        ));
        assert!(manager.register_peer_interest_from(
            &contract,
            peer.clone(),
            None,
            false,
            InterestRegistrationSource::Interests,
        ));
        let PeerSummaryForBroadcast::Missing {
            attempt: Some(attempt),
            ..
        } = manager.begin_peer_summary_broadcast(&contract, &peer)
        else {
            panic!("recreated entry must be summaryless");
        };
        assert_eq!(attempt.class, MissingSummaryClass::TrackedFirstRecreated);
        drop(manager.missing_summary_attempt_guard(attempt));

        assert_eq!(
            manager.upsert_peer_summary_from(
                &contract,
                &peer,
                summary,
                SummaryPopulationSource::InterestSummary,
            ),
            SummaryPopulationOutcome::FilledMissing
        );
        let snapshot = manager.interest_lifecycle_snapshot();
        assert_eq!(
            snapshot.recreated_after_removal[InterestRemovalCause::InterestsReplace.index()],
            1
        );
        assert_eq!(
            snapshot.population[SummaryPopulationSource::InterestSummary.index()]
                [SummaryPopulationOutcome::FilledMissing.index()],
            1
        );
    }

    #[test]
    fn lifecycle_snapshot_has_registration_removal_current_and_inflight_denominators() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(73);
        let known_peer = make_peer_key(73);
        let missing_peer = make_peer_key(74);
        assert!(manager.register_peer_interest_from(
            &contract,
            known_peer.clone(),
            Some(StateSummary::from(vec![1])),
            false,
            InterestRegistrationSource::Get,
        ));
        assert!(manager.register_peer_interest_from(
            &contract,
            missing_peer.clone(),
            None,
            false,
            InterestRegistrationSource::SubscribeRelay,
        ));

        let PeerSummaryForBroadcast::Missing {
            attempt: Some(first),
            ..
        } = manager.begin_peer_summary_broadcast(&contract, &missing_peer)
        else {
            panic!("missing peer must produce a tracked attempt");
        };
        let PeerSummaryForBroadcast::Missing {
            attempt: Some(second),
            ..
        } = manager.begin_peer_summary_broadcast(&contract, &missing_peer)
        else {
            panic!("overlapping missing send must produce another attempt");
        };
        assert_eq!(second.class, MissingSummaryClass::TrackedRepeatInflight);
        drop(manager.missing_summary_attempt_guard(first));
        drop(manager.missing_summary_attempt_guard(second));
        assert!(manager.remove_peer_interest_for(
            &contract,
            &known_peer,
            InterestRemovalCause::Unsubscribe,
        ));

        let snapshot = manager.interest_lifecycle_snapshot();
        assert_eq!(
            snapshot.registration_new_known[InterestRegistrationSource::Get.index()],
            1
        );
        assert_eq!(
            snapshot.registration_new_missing[InterestRegistrationSource::SubscribeRelay.index()],
            1
        );
        assert_eq!(
            snapshot.removals[InterestRemovalCause::Unsubscribe.index()],
            1
        );
        assert_eq!(snapshot.current_summary_state[0], 0);
        assert_eq!(
            snapshot.current_summary_state[SummaryMissingReason::NeverPopulated.index() + 1],
            1
        );
    }

    #[test]
    fn lifecycle_first_send_age_bucket_boundaries_are_exact() {
        for (seconds, expected) in [
            (0, 0),
            (1, 1),
            (9, 1),
            (10, 2),
            (59, 2),
            (60, 3),
            (299, 3),
            (300, 4),
        ] {
            assert_eq!(
                TestInterestManager::first_send_age_bucket(Duration::from_secs(seconds)),
                expected
            );
        }
    }

    #[test]
    fn lifecycle_correlation_overflow_is_bounded_and_observable() {
        let (manager, _time) = make_manager();

        for seed in 0..=MISSING_SUMMARY_HISTORY_SIZE as u32 {
            let PeerSummaryForBroadcast::Missing {
                attempt: Some(attempt),
                ..
            } = manager.begin_peer_summary_broadcast(
                &make_unique_contract_key(seed),
                &make_unique_peer_key(seed),
            )
            else {
                panic!("untracked pair must produce an attempt");
            };
            drop(manager.missing_summary_attempt_guard(attempt));
        }

        let mut guards = Vec::new();
        // Seeds must stay disjoint from the first loop's `0..=HISTORY_SIZE`
        // range (freenet-core#5097) — otherwise these "untracked" pairs are
        // actually already-tracked recreations, breaking the panic below.
        let active_probe_start = MISSING_SUMMARY_HISTORY_SIZE as u32 + 10_000;
        for seed in active_probe_start..active_probe_start + MISSING_SUMMARY_ACTIVE_SIZE as u32 + 1
        {
            let PeerSummaryForBroadcast::Missing {
                attempt: Some(attempt),
                ..
            } = manager.begin_peer_summary_broadcast(
                &make_unique_contract_key(seed),
                &make_unique_peer_key(seed),
            )
            else {
                panic!("untracked pair must produce an attempt");
            };
            guards.push(manager.missing_summary_attempt_guard(attempt));
        }

        let snapshot = manager.interest_lifecycle_snapshot();
        assert!(snapshot.history_overflow >= 1);
        assert_eq!(snapshot.active_overflow, 1);
        drop(guards);
    }

    /// Regression for the undersized correlation cache (freenet-core#5097).
    /// Live production telemetry showed the OLD 4,096-entry
    /// `MISSING_SUMMARY_HISTORY_SIZE` overflowing on ~31% of new
    /// registrations on a single busy gateway. This test registers a
    /// working set (8,192 distinct pairs) that comfortably exceeds that old
    /// cap but stays well under the new one: it fails (asserts wrongly)
    /// against the pre-fix 4,096 cap, and passes against the current one.
    #[test]
    fn lifecycle_correlation_survives_realistic_working_set_without_overflow() {
        let (manager, _time) = make_manager();
        const WORKING_SET: u32 = 8_192;
        assert!(
            WORKING_SET as usize > 4_096,
            "must exceed the pre-fix cap to be a real regression test"
        );
        assert!(
            WORKING_SET as usize <= MISSING_SUMMARY_HISTORY_SIZE,
            "must stay within the current cap or this test degenerates into \
             the overflow test above"
        );

        for seed in 0..WORKING_SET {
            let PeerSummaryForBroadcast::Missing {
                attempt: Some(attempt),
                ..
            } = manager.begin_peer_summary_broadcast(
                &make_unique_contract_key(seed),
                &make_unique_peer_key(seed),
            )
            else {
                panic!("untracked pair must produce an attempt");
            };
            drop(manager.missing_summary_attempt_guard(attempt));
        }

        let snapshot = manager.interest_lifecycle_snapshot();
        assert_eq!(
            snapshot.history_overflow, 0,
            "a working set well within the current cap must not overflow \
             the correlation history"
        );
    }

    /// Regression for the InterestManager desync on subscribed eviction
    /// (PR #4734 Fix 1). When a subscriber-primary eviction shed + tore down a
    /// still-in-use contract, the hosting maps are cleared by
    /// `HostingManager::teardown_evicted_in_use_contract`, but the
    /// InterestManager lives on `OpManager` and must be synced separately by the
    /// consumer via `remove_evicted_in_use`. Before this fix, ghost
    /// `interested_peers` / `peer_contracts` / `local_client_count` entries
    /// survived (they drive UPDATE broadcast targeting + upstream interest
    /// counts) and did NOT self-heal. Assert every map is ZERO afterward — the
    /// gap the HostingManager-level `torn_down_...` test did not cover.
    #[test]
    fn remove_evicted_in_use_clears_all_interest_maps() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let downstream_a = make_peer_key(1);
        let downstream_b = make_peer_key(2);

        // Mirror the real add path: per downstream peer,
        // register_peer_interest (interested_peers/peer_contracts) +
        // add_downstream_subscriber (downstream_subscriber_count). Plus two
        // local client subscriptions (local_client_count).
        manager.register_peer_interest(&contract, downstream_a.clone(), None, false);
        manager.add_downstream_subscriber(&contract);
        manager.register_peer_interest(&contract, downstream_b.clone(), None, false);
        manager.add_downstream_subscriber(&contract);
        manager.add_local_client(&contract);
        manager.add_local_client(&contract);

        // Sanity: interest present in all three maps before teardown.
        assert_eq!(manager.get_interested_peers(&contract).len(), 2);
        assert!(!manager.get_contracts_for_peer(&downstream_a).is_empty());
        assert!(!manager.get_contracts_for_peer(&downstream_b).is_empty());
        manager.with_local_interest(&contract, |li| {
            assert_eq!(li.local_client_count, 2);
            assert_eq!(li.downstream_subscriber_count, 2);
        });

        // Replay the hosting teardown against the InterestManager exactly as the
        // eviction consumers do.
        manager.remove_evicted_in_use(&contract, &[downstream_a.clone(), downstream_b.clone()], 2);

        // interested_peers / peer_contracts / local_client_count all ZERO — no
        // ghost survives to mis-target UPDATE broadcasts or inflate counts.
        assert!(
            manager.get_interested_peers(&contract).is_empty(),
            "interested_peers must be cleared for the evicted contract"
        );
        assert!(
            manager.get_contracts_for_peer(&downstream_a).is_empty(),
            "peer_contracts[downstream_a] must be cleared"
        );
        assert!(
            manager.get_contracts_for_peer(&downstream_b).is_empty(),
            "peer_contracts[downstream_b] must be cleared"
        );
        // has_local_interest reads via `.get` (no entry re-creation), so a false
        // result proves the local_interests entry — local_client_count and
        // downstream_subscriber_count — is fully gone.
        assert!(
            !manager.has_local_interest(&contract),
            "no local interest (client or downstream count) may remain"
        );
        let stats = manager.stats();
        assert_eq!(
            stats.total_contracts, 0,
            "no contract may retain interested peers"
        );
        assert_eq!(stats.total_peer_interests, 0);
        assert_eq!(
            stats.local_interests, 0,
            "no local_interests entry may survive"
        );
        assert_eq!(
            stats.hash_index_size, 0,
            "the contract hash index must be cleaned up once no interest remains"
        );

        // Idempotent: replaying on an already-clean contract is a no-op.
        manager.remove_evicted_in_use(&contract, &[downstream_a], 1);
        assert_eq!(manager.stats().total_contracts, 0);
        assert_eq!(manager.stats().local_interests, 0);
    }

    #[test]
    fn test_register_peer_interest_caps_at_max() {
        // #3798 Gap 2: a single contract's interested_peers map must be bounded
        // so a peer flooding distinct identities cannot amplify every broadcast.
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);

        // Fill to exactly MAX distinct peers — each is new and accepted.
        // Keys are deterministic AND pairwise-distinct (derived from a u32
        // counter), so the test never relies on RNG distinctness: a leaked
        // thread-local GlobalRng seed or a one-in-a-billion keypair collision
        // can no longer make the 513th registration spuriously non-new and
        // skip the cap branch (the cold-build flake this hardening fixes).
        let mut peers = Vec::with_capacity(MAX_INTERESTED_PEERS_PER_CONTRACT);
        for i in 0..MAX_INTERESTED_PEERS_PER_CONTRACT {
            let peer = make_unique_peer_key(i as u32);
            assert!(
                manager.register_peer_interest(&contract, peer.clone(), None, false),
                "registering a fresh peer below capacity must return is_new = true"
            );
            peers.push(peer);
        }
        assert_eq!(
            manager.get_interested_peers(&contract).len(),
            MAX_INTERESTED_PEERS_PER_CONTRACT
        );

        // One MORE distinct peer is rejected: returns is_new = false (so it does
        // NOT trigger the #4359 first-viable-target broadcast flush) and the map
        // length is unchanged. Its seed is past the fill range, so it is
        // guaranteed not already tracked.
        let overflow_peer = make_unique_peer_key(MAX_INTERESTED_PEERS_PER_CONTRACT as u32);
        assert!(
            !manager.register_peer_interest(&contract, overflow_peer.clone(), None, false),
            "a new peer at capacity must be rejected (is_new = false)"
        );
        assert_eq!(
            manager.get_interested_peers(&contract).len(),
            MAX_INTERESTED_PEERS_PER_CONTRACT,
            "capacity must not be exceeded"
        );

        // Invariant: the rejected peer left NO zombie reverse-index entry.
        assert!(
            manager.get_contracts_for_peer(&overflow_peer).is_empty(),
            "rejected peer must not appear in the peer_contracts reverse index"
        );

        // Renewals of an ALREADY-tracked peer are never rejected by capacity:
        // re-registering an existing peer with an updated summary returns false
        // (not new) but still refreshes the entry.
        let existing = peers[0].clone();
        let summary = StateSummary::from(vec![9, 9, 9]);
        assert!(
            !manager.register_peer_interest(
                &contract,
                existing.clone(),
                Some(summary.clone()),
                false
            ),
            "renewal of an existing peer must return is_new = false"
        );
        assert_eq!(
            manager.get_interested_peers(&contract).len(),
            MAX_INTERESTED_PEERS_PER_CONTRACT,
            "renewal must not change capacity"
        );
        let refreshed = manager
            .get_peer_summary(&contract, &existing)
            .expect("existing peer must still be present after renewal");
        assert_eq!(
            refreshed.as_ref(),
            summary.as_ref(),
            "renewal must update the existing peer's summary"
        );
    }

    #[test]
    fn test_update_peer_summary() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_peer_key(1);

        // Register without summary
        manager.register_peer_interest(&contract, peer.clone(), None, false);
        assert!(manager.get_peer_summary(&contract, &peer).is_none());

        // Update with summary
        let summary = StateSummary::from(vec![1, 2, 3]);
        manager.update_peer_summary(&contract, &peer, summary.clone());

        let retrieved = manager.get_peer_summary(&contract, &peer);
        assert!(retrieved.is_some());
        assert_eq!(retrieved.unwrap().as_ref(), summary.as_ref());
    }

    /// `has_peer_summary` is the clone-free form of `get_peer_summary`, used by
    /// the broadcast queue to predict whether a send will carry a delta (#4961).
    /// It must agree with `get_peer_summary` in every state, including the two
    /// that differ: no interest entry at all, and an entry with no summary.
    #[test]
    fn has_peer_summary_agrees_with_get_peer_summary() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_peer_key(1);

        for stage in ["untracked", "tracked-without-summary", "with-summary"] {
            match stage {
                "tracked-without-summary" => {
                    assert!(manager.register_peer_interest(&contract, peer.clone(), None, false));
                }
                "with-summary" => {
                    manager.update_peer_summary(
                        &contract,
                        &peer,
                        StateSummary::from(vec![1, 2, 3]),
                    );
                }
                _ => {}
            }
            assert_eq!(
                manager.has_peer_summary(&contract, &peer),
                manager.get_peer_summary(&contract, &peer).is_some(),
                "[{stage}] the cheap predicate must not drift from the cloning one"
            );
        }
        assert!(
            manager.has_peer_summary(&contract, &peer),
            "sanity: the loop above ended with a cached summary"
        );
    }

    /// Issue #4857: `begin_resync_request` must emit at most one
    /// `ResyncRequest` per (contract, peer) per `RESYNC_REQUEST_MIN_INTERVAL`.
    /// The first drop heals immediately (returning `Some(deadline)`); a burst of
    /// further drops within the window is throttled (`None`, bounding the #4251
    /// amplification); after the window elapses a fresh request is allowed
    /// again. The returned deadline is the reservation window close
    /// (`now + RESYNC_REQUEST_MIN_INTERVAL`) on the manager's clock (#4857 P2).
    #[test]
    fn begin_resync_request_rate_limits_per_contract_peer() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        let addr: SocketAddr = "127.0.0.1:5001".parse().unwrap();

        // First drop for this (contract, peer) → allowed (immediate heal), and
        // the returned deadline is exactly now + RESYNC_REQUEST_MIN_INTERVAL.
        let deadline = manager
            .begin_resync_request(&contract, addr)
            .expect("first ResyncRequest for a fresh (contract, peer) must be allowed");
        assert_eq!(
            deadline,
            manager.now() + RESYNC_REQUEST_MIN_INTERVAL,
            "reservation deadline must be now + RESYNC_REQUEST_MIN_INTERVAL (#4857 P2)"
        );
        // Immediate repeat within the window → throttled.
        assert!(
            manager.begin_resync_request(&contract, addr).is_none(),
            "a second ResyncRequest within RESYNC_REQUEST_MIN_INTERVAL must be throttled"
        );

        // A DIFFERENT peer for the same contract is an independent bucket.
        let other_addr: SocketAddr = "127.0.0.1:5002".parse().unwrap();
        assert!(
            manager
                .begin_resync_request(&contract, other_addr)
                .is_some(),
            "a distinct peer must not share the first peer's throttle bucket"
        );
        // A DIFFERENT contract for the same peer is also independent.
        let other_contract = make_contract_key(2);
        assert!(
            manager
                .begin_resync_request(&other_contract, addr)
                .is_some(),
            "a distinct contract must not share the first contract's throttle bucket"
        );

        // Just before the interval elapses → still throttled.
        time.advance_time(RESYNC_REQUEST_MIN_INTERVAL - Duration::from_millis(1));
        assert!(
            manager.begin_resync_request(&contract, addr).is_none(),
            "ResyncRequest must stay throttled until the full interval elapses"
        );
        // After the interval elapses → allowed again.
        time.advance_time(Duration::from_millis(2));
        assert!(
            manager.begin_resync_request(&contract, addr).is_some(),
            "ResyncRequest must be allowed again once RESYNC_REQUEST_MIN_INTERVAL has elapsed"
        );
    }

    /// Digest mismatches ask one peer at most once a minute and one contract's
    /// peers at most once every 10 seconds; contracts do not share a limit.
    #[test]
    fn digest_summary_requests_are_limited_per_peer_and_per_contract() {
        let (manager, time) = make_manager();
        let (a, b) = (make_contract_key(1), make_contract_key(2));
        let peer: SocketAddr = "127.0.0.1:5001".parse().unwrap();
        let other: SocketAddr = "127.0.0.1:5002".parse().unwrap();
        let ask = |key, to| manager.begin_digest_summary_request(key, to);

        assert!(ask(&a, peer));
        assert!(!ask(&a, other), "contract limit");
        assert!(ask(&b, peer), "another contract");

        time.advance_time(DIGEST_SUMMARY_REQUEST_CONTRACT_INTERVAL);
        assert!(!ask(&a, peer), "peer limit");
        assert!(
            ask(&a, other),
            "a refusal must not restart the contract limit"
        );

        time.advance_time(
            DIGEST_SUMMARY_REQUEST_PEER_INTERVAL - DIGEST_SUMMARY_REQUEST_CONTRACT_INTERVAL,
        );
        assert!(ask(&a, peer));
    }

    /// #4864 round-6 item 2: the begin/cancel reservation-commit semantics.
    /// `begin` reserves the window (records under the lock); `cancel` releases it
    /// (so a downstream rejection does not burn the 30s window); `begin` without a
    /// `cancel` holds the window (a second immediate begin is rejected).
    #[test]
    fn begin_cancel_resync_request_reservation_semantics() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        let addr: SocketAddr = "127.0.0.1:5003".parse().unwrap();

        // begin reserves; cancel releases → a subsequent begin succeeds immediately
        // (the window was NOT burned).
        assert!(
            manager.begin_resync_request(&contract, addr).is_some(),
            "first begin reserves"
        );
        manager.cancel_resync_request(&contract, addr);
        assert!(
            manager.begin_resync_request(&contract, addr).is_some(),
            "begin after cancel must succeed — cancel releases the reserved window"
        );

        // This last begin was NOT cancelled → the window is held: an immediate
        // second begin is rejected (the reservation stands, as after a real emit).
        assert!(
            manager.begin_resync_request(&contract, addr).is_none(),
            "a begin without a matching cancel must hold the 30s window (second begin rejected)"
        );

        // cancel is idempotent-safe on an absent bucket (no panic) and, once the
        // interval elapses, begin is allowed again.
        time.advance_time(RESYNC_REQUEST_MIN_INTERVAL);
        assert!(
            manager.begin_resync_request(&contract, addr).is_some(),
            "begin allowed once RESYNC_REQUEST_MIN_INTERVAL elapses"
        );
    }

    #[test]
    fn test_local_interest_tracking() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);

        // Initially no interest
        assert!(!manager.has_local_interest(&contract));

        // Add hosting interest
        manager.with_local_interest(&contract, |interest| {
            interest.set_hosting(true);
        });
        assert!(manager.has_local_interest(&contract));

        // Add client interest
        manager.with_local_interest(&contract, |interest| {
            interest.add_client();
        });
        assert!(manager.has_local_interest(&contract));

        // Remove hosting - still interested due to client
        manager.with_local_interest(&contract, |interest| {
            interest.set_hosting(false);
        });
        assert!(manager.has_local_interest(&contract));

        // Remove client - no longer interested
        manager.with_local_interest(&contract, |interest| {
            interest.remove_client();
        });
        assert!(!manager.has_local_interest(&contract));
    }

    #[test]
    fn test_local_interest_transitions() {
        let mut interest = LocalInterest::default();

        // Initially not interested
        assert!(!interest.is_interested());

        // First client triggers interest
        assert!(interest.add_client()); // Returns true - gained interest
        assert!(interest.is_interested());

        // Second client doesn't change interest state
        assert!(!interest.add_client()); // Returns false - already interested
        assert!(interest.is_interested());

        // Remove one client - still interested
        assert!(!interest.remove_client()); // Returns false - still interested
        assert!(interest.is_interested());

        // Remove last client - interest lost
        assert!(interest.remove_client()); // Returns true - lost interest
        assert!(!interest.is_interested());
    }

    #[test]
    fn test_contract_hash_consistency() {
        let contract = make_contract_key(42);

        // Same contract should produce same hash
        let hash1 = contract_hash(&contract);
        let hash2 = contract_hash(&contract);
        assert_eq!(hash1, hash2);

        // Different contracts should (usually) produce different hashes
        let other_contract = make_contract_key(43);
        let other_hash = contract_hash(&other_contract);
        // Note: hash collision is theoretically possible but extremely unlikely
        // for these test values
        assert_ne!(hash1, other_hash);
    }

    #[test]
    fn test_contract_hash_index() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_peer_key(1);

        // Register interest (should also index the hash)
        manager.register_peer_interest(&contract, peer, None, false);

        // Look up by hash
        let hash = contract_hash(&contract);
        let retrieved = manager.lookup_by_hash(hash);
        assert_eq!(retrieved, vec![contract]);

        // Unknown hash returns empty vec
        assert!(manager.lookup_by_hash(12345).is_empty());
    }

    #[test]
    fn test_get_all_interest_hashes() {
        let (manager, _time) = make_manager();
        let contract1 = make_contract_key(1);
        let contract2 = make_contract_key(2);
        let peer = make_peer_key(1);

        // Register interests (use methods that properly index)
        manager.register_peer_interest(&contract1, peer.clone(), None, false);
        manager.register_local_hosting(&contract2);

        let hashes = manager.get_all_interest_hashes();
        assert_eq!(hashes.len(), 2);
        assert!(hashes.contains(&contract_hash(&contract1)));
        assert!(hashes.contains(&contract_hash(&contract2)));
    }

    /// Pins the [`is_delta_efficient`] heuristic itself. Since #4923 the
    /// function is no longer consulted by `compute_delta` (the efficiency
    /// gate moved POST-compute, onto the actual delta size — see
    /// `oversized_computed_delta_returns_not_efficient`); it is kept as the
    /// documented summary-size heuristic, and these assertions pin its
    /// boundary behavior.
    #[test]
    fn test_delta_efficiency_check() {
        // Small summary relative to state - efficient
        assert!(is_delta_efficient(100, 1000));

        // Summary is 50% of state - not efficient
        assert!(!is_delta_efficient(500, 1000));

        // Summary larger than state - not efficient
        assert!(!is_delta_efficient(1500, 1000));

        // Zero state size - not efficient
        assert!(!is_delta_efficient(100, 0));
    }

    #[test]
    fn test_delta_cache() {
        let (manager, _time) = make_manager();
        let contract1 = make_contract_key(1);
        let contract2 = make_contract_key(2);

        let peer_summary = vec![1, 2, 3];
        let our_summary = vec![4, 5, 6];
        let delta = StateDelta::from(vec![7, 8, 9]);

        // Cache miss
        assert!(
            manager
                .get_cached_delta(&contract1, &peer_summary, &our_summary)
                .is_none()
        );

        // Cache the delta for contract1
        manager.cache_delta(&contract1, &peer_summary, &our_summary, delta.clone());

        // Cache hit for contract1
        let cached = manager.get_cached_delta(&contract1, &peer_summary, &our_summary);
        assert!(cached.is_some());
        assert_eq!(cached.unwrap().as_ref(), delta.as_ref());

        // Cache miss for contract2 with same summaries (contract key isolates cache entries)
        assert!(
            manager
                .get_cached_delta(&contract2, &peer_summary, &our_summary)
                .is_none()
        );
    }

    /// Tests for the delta cache's BYTE bound (#4805).
    ///
    /// The pre-fix cache was a plain `LruCache` capped at
    /// [`DELTA_CACHE_SIZE`] entries. Since every value is a contract-produced
    /// `StateDelta` (up to `MAX_STATE_SIZE`, 50 MiB), that count bounded no
    /// amount of RAM: 1024 entries is ~51 GiB in the worst case.
    mod delta_cache_byte_bound {
        use super::*;
        use crate::util::byte_bounded_lru::CACHE_ENTRY_OVERHEAD_BYTES;

        /// P1 regression, mirroring #4804's
        /// `byte_budget_bounds_ram_for_large_values` at the `InterestManager`
        /// level: a contract emitting LARGE deltas must not be able to pin
        /// arbitrary RAM here while staying far under the entry-count cap.
        ///
        /// The primary assertion is deliberately computed from figures the
        /// TEST owns (`retained entries × the delta size it inserted`), not
        /// from the cache's own byte accounting, so it does not check the fix
        /// against itself. It is red against the pre-fix `LruCache`
        /// (64 entries × 1 MiB = 64 MiB retained, vs. a 16 MiB ceiling) and
        /// green with the byte backstop.
        #[test]
        fn large_deltas_stay_within_the_byte_budget() {
            let (manager, _time) = make_manager();
            let contract = make_contract_key(1);
            let our_summary = vec![0u8; 8];

            const DELTA_BYTES: usize = 1024 * 1024; // 1 MiB per delta
            // 64 MiB of deltas — 4x the widest budget any host resolves to —
            // while the ENTRY COUNT stays far below the count cap, so only a
            // byte bound can stop this.
            const INSERTS: usize = 64;
            const _: () = assert!(INSERTS < DELTA_CACHE_SIZE);

            let budget = interest_delta_cache_budget_bytes();
            assert!(
                budget <= INTEREST_DELTA_CACHE_MAX_BYTES,
                "budget {budget} must never exceed the documented ceiling \
                 {INTEREST_DELTA_CACHE_MAX_BYTES}"
            );
            assert!(
                INSERTS * DELTA_BYTES > budget,
                "precondition: the test must insert MORE bytes ({}) than the \
                 budget ({budget}) or it cannot observe eviction",
                INSERTS * DELTA_BYTES
            );

            for i in 0..INSERTS {
                // A distinct peer-summary per insert, exactly as fan-out
                // produces (the cache key carries the peer's summary hash).
                let peer_summary = (i as u64).to_le_bytes().to_vec();
                manager.cache_delta(
                    &contract,
                    &peer_summary,
                    &our_summary,
                    StateDelta::from(vec![0u8; DELTA_BYTES]),
                );

                // Independent bound: entries retained × the size WE inserted.
                let retained = manager.delta_cache.lock().len();
                assert!(
                    retained * DELTA_BYTES <= budget,
                    "after {} inserts the cache retains {retained} × {DELTA_BYTES} B = {} B, \
                     which must stay within the {budget} B budget",
                    i + 1,
                    retained * DELTA_BYTES
                );
            }

            let retained = manager.delta_cache.lock().len();
            assert!(
                retained < INSERTS,
                "eviction must have occurred: {retained} of {INSERTS} inserts retained"
            );
            // Secondary: the cache's own accounting agrees.
            assert!(
                manager.delta_cache.lock().total_bytes() <= budget,
                "accounted total {} must stay within the {budget} B budget",
                manager.delta_cache.lock().total_bytes()
            );
        }

        /// The byte bound must not degrade the SMALL-delta case it is a
        /// backstop for. Empty deltas are the entries that matter most here —
        /// they are the memoized "this peer is converged" verdicts whose loss
        /// re-arms the #4857 summarize storm — so the floor budget has to keep
        /// the COUNT target binding for them on every host.
        #[test]
        fn count_target_still_binds_for_small_deltas() {
            let (manager, _time) = make_manager();
            let contract = make_contract_key(1);
            let our_summary = vec![0u8; 8];

            for i in 0..DELTA_CACHE_SIZE {
                let peer_summary = (i as u64).to_le_bytes().to_vec();
                manager.cache_delta(
                    &contract,
                    &peer_summary,
                    &our_summary,
                    StateDelta::from(Vec::<u8>::new()),
                );
            }

            assert_eq!(
                manager.delta_cache.lock().len(),
                DELTA_CACHE_SIZE,
                "a full count-cap worth of EMPTY deltas must all be retained; \
                 the byte budget is a backstop, not a coverage limit"
            );
        }

        /// A single delta larger than the whole budget is not cached at all
        /// (`ByteBoundedLruCache::put`'s skip-oversized guard) — retaining one
        /// would break the hard cap, and `StateDelta` is contract-controlled.
        ///
        /// The behavioural consequence, stated so it is not rediscovered as a
        /// bug: `compute_delta` caches even an oversized delta on purpose, so
        /// `cached_staleness_verdict` can answer "peer is stale" without a
        /// WASM probe. For a delta above the budget that memoization is gone
        /// and the staleness path falls back to the contract round-trip
        /// (bounded per message by `MAX_STALENESS_PROBES_PER_SUMMARIES`).
        /// That costs work in exactly the abusive case this bound exists for,
        /// and costs no correctness: a miss never reports "converged".
        #[test]
        fn a_single_oversized_delta_is_not_cached() {
            let (manager, _time) = make_manager();
            let contract = make_contract_key(1);
            let our_summary = vec![0u8; 8];
            let peer_summary = vec![1u8; 8];

            let oversized = interest_delta_cache_budget_bytes() + 1;
            manager.cache_delta(
                &contract,
                &peer_summary,
                &our_summary,
                StateDelta::from(vec![0u8; oversized]),
            );

            assert!(
                manager
                    .get_cached_delta(&contract, &peer_summary, &our_summary)
                    .is_none(),
                "a delta larger than the whole budget must not be retained"
            );
            assert_eq!(
                manager.delta_cache.lock().total_bytes(),
                0,
                "refusing the oversized entry must leave the byte total at zero"
            );
        }

        #[test]
        fn new_with_memory_limit_applies_desktop_delta_budget() {
            let desktop_budget =
                interest_delta_budget_for(crate::config::DESKTOP_MEMORY_LIMIT_BYTES);
            assert_eq!(desktop_budget, 4 * 1024 * 1024);

            let manager = InterestManager::new_with_memory_limit(
                crate::util::time_source::InstantTimeSrc::new(),
                crate::config::DESKTOP_MEMORY_LIMIT_BYTES,
            );
            let contract = make_contract_key(7);
            let our_summary = vec![0u8; 8];
            let peer_summary = vec![1u8; 8];

            // Positive control 1: a delta within the 4 MiB desktop budget IS cached.
            let fits_payload = vec![0xABu8; 4096];
            manager.cache_delta(
                &contract,
                &peer_summary,
                &our_summary,
                StateDelta::from(fits_payload.clone()),
            );
            assert_eq!(
                manager
                    .get_cached_delta(&contract, &peer_summary, &our_summary)
                    .map(|d| d.as_ref().to_vec()),
                Some(fits_payload),
                "desktop InterestManager must cache a delta within the 4 MiB desktop budget"
            );

            // A 4 MiB + 1 delta exceeds the desktop budget and must be refused.
            let oversized_key = make_contract_key(8);
            let oversized_payload = vec![0u8; desktop_budget + 1];
            manager.cache_delta(
                &oversized_key,
                &peer_summary,
                &our_summary,
                StateDelta::from(oversized_payload.clone()),
            );
            assert!(
                manager
                    .get_cached_delta(&oversized_key, &peer_summary, &our_summary)
                    .is_none(),
                "desktop InterestManager must refuse a delta exceeding the 4 MiB desktop budget"
            );

            // Positive control 2: the same 4 MiB + 1 delta IS cached under a Server memory limit.
            let server_manager = InterestManager::new_with_memory_limit(
                crate::util::time_source::InstantTimeSrc::new(),
                64 * 1024 * 1024 * 1024,
            );
            server_manager.cache_delta(
                &oversized_key,
                &peer_summary,
                &our_summary,
                StateDelta::from(oversized_payload),
            );
            assert!(
                server_manager
                    .get_cached_delta(&oversized_key, &peer_summary, &our_summary)
                    .is_some(),
                "server InterestManager must accept a delta that fits the 16 MiB server budget"
            );
        }

        /// The resolved budget at the host shapes that actually ship, so a
        /// future edit to the divisor or the clamps has to state its effect
        /// here rather than moving them silently.
        #[test]
        fn budget_resolves_as_documented_across_host_shapes() {
            const MIB: usize = 1024 * 1024;
            for (label, ram, expected) in [
                (
                    "128 MiB container",
                    128 * MIB,
                    INTEREST_DELTA_CACHE_MIN_BYTES,
                ),
                ("512 MiB host", 512 * MIB, 4 * MIB),
                ("1 GiB host (the OS-query fallback)", 1024 * MIB, 8 * MIB),
                (
                    "2 GiB peer (older units' MemoryMax=2G)",
                    2048 * MIB,
                    16 * MIB,
                ),
                (
                    "7600 MiB gateway",
                    7600 * MIB,
                    INTEREST_DELTA_CACHE_MAX_BYTES,
                ),
            ] {
                assert_eq!(
                    interest_delta_budget_for(ram),
                    expected,
                    "{label}: budget must resolve to {expected} bytes"
                );
            }
        }

        /// The floor is what keeps the byte bound a BACKSTOP rather than a
        /// coverage limit: at the per-entry overhead floor it must still hold
        /// more than the count target, so no host ever loses empty-delta
        /// coverage to bytes. Pins the arithmetic behind
        /// `count_target_still_binds_for_small_deltas` at the SMALLEST budget,
        /// which the test machine's own RAM may not produce.
        #[test]
        fn floor_budget_holds_more_than_the_count_target() {
            let entries_at_floor = INTEREST_DELTA_CACHE_MIN_BYTES / CACHE_ENTRY_OVERHEAD_BYTES;
            assert!(
                entries_at_floor >= DELTA_CACHE_SIZE,
                "the floor budget holds {entries_at_floor} minimum-weight entries, which \
                 must be at least the {DELTA_CACHE_SIZE}-entry count target"
            );
        }
    }

    #[test]
    fn test_sweep_expired_interests() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_peer_key(1);

        // Register interest
        manager.register_peer_interest(&contract, peer.clone(), None, false);

        // Advance time past TTL
        time.advance_time(INTEREST_TTL + Duration::from_secs(1));

        // Sweep should remove expired entry
        let expired = manager.sweep_expired_interests();
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].0, contract);

        // Verify removed
        assert!(manager.get_peer_interest(&contract, &peer).is_none());
    }

    #[test]
    fn test_refresh_prevents_expiration() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_peer_key(1);

        // Register interest
        manager.register_peer_interest(&contract, peer.clone(), None, false);

        // Advance time to nearly expired
        time.advance_time(INTEREST_TTL - Duration::from_secs(10));

        // Refresh the interest
        manager.refresh_peer_interest(&contract, &peer);

        // Advance time a bit more (past original registration but not past refresh)
        time.advance_time(Duration::from_secs(20));

        // Sweep should not remove it (refresh reset the TTL)
        let expired = manager.sweep_expired_interests();
        assert!(expired.is_empty());
        assert!(manager.get_peer_interest(&contract, &peer).is_some());
    }

    #[test]
    fn test_stats() {
        let (manager, _time) = make_manager();
        let contract1 = make_contract_key(1);
        let contract2 = make_contract_key(2);
        let peer1 = make_peer_key(1);
        let peer2 = make_peer_key(2);

        // Add various interests
        manager.register_peer_interest(&contract1, peer1.clone(), None, false);
        manager.register_peer_interest(&contract1, peer2.clone(), None, false);
        manager.register_peer_interest(&contract2, peer1, None, true);
        manager.with_local_interest(&contract1, |i| i.set_hosting(true));

        let stats = manager.stats();
        assert_eq!(stats.total_contracts, 2);
        assert_eq!(stats.total_peer_interests, 3);
        assert_eq!(stats.local_interests, 1);
        assert!(stats.hash_index_size >= 2);
    }

    #[test]
    fn test_delta_sync_metrics() {
        let (manager, _time) = make_manager();

        // Initially all metrics should be zero
        let stats = manager.stats();
        assert_eq!(stats.delta_sends, 0);
        assert_eq!(stats.full_state_sends, 0);
        assert_eq!(stats.delta_bytes_saved, 0);

        // Record some delta sends
        // state_size=1000, delta_size=100 -> 900 bytes saved
        manager.record_delta_send(1000, 100);
        manager.record_delta_send(2000, 200);

        // Record a full state send
        manager.record_full_state_send();
        manager.record_full_state_send();

        let stats = manager.stats();
        assert_eq!(stats.delta_sends, 2);
        assert_eq!(stats.full_state_sends, 2);
        // 900 + 1800 = 2700 bytes saved
        assert_eq!(stats.delta_bytes_saved, 2700);
    }

    #[test]
    fn test_get_matching_contracts() {
        let (manager, _time) = make_manager();
        let contract1 = make_contract_key(1);
        let contract2 = make_contract_key(2);
        let contract3 = make_contract_key(3);

        // Register local interest in contracts 1 and 2 (using set_hosting which indexes)
        manager.register_local_hosting(&contract1);
        manager.register_local_hosting(&contract2);

        // Get hashes
        let hash1 = contract_hash(&contract1);
        let hash2 = contract_hash(&contract2);
        let hash3 = contract_hash(&contract3);

        // Matching with partial overlap
        let matching = manager.get_matching_contracts(&[hash1, hash3]);
        assert_eq!(matching.len(), 1);
        assert!(matching.contains(&contract1));

        // Matching with full overlap
        let matching = manager.get_matching_contracts(&[hash1, hash2]);
        assert_eq!(matching.len(), 2);
        assert!(matching.contains(&contract1));
        assert!(matching.contains(&contract2));

        // No overlap
        let matching = manager.get_matching_contracts(&[hash3, 99999]);
        assert!(matching.is_empty());

        // Empty input
        let matching = manager.get_matching_contracts(&[]);
        assert!(matching.is_empty());
    }

    #[test]
    fn test_interest_sync_flow_simulation() {
        // Simulate the Interests -> Summaries flow that handle_interest_sync_message uses
        let (manager_a, _time_a) = make_manager();
        let (manager_b, _time_b) = make_manager();

        let contract1 = make_contract_key(1);
        let contract2 = make_contract_key(2);
        let contract3 = make_contract_key(3);

        let peer_a = make_peer_key(1);
        let peer_b = make_peer_key(2);

        let summary1 = StateSummary::from(vec![1, 1, 1]);
        let summary2 = StateSummary::from(vec![2, 2, 2]);

        // Setup: A is interested in contracts 1, 2 (using set_hosting which indexes)
        manager_a.register_local_hosting(&contract1);
        manager_a.register_local_hosting(&contract2);

        // Setup: B is interested in contracts 2, 3 (using set_hosting which indexes)
        manager_b.register_local_hosting(&contract2);
        manager_b.register_local_hosting(&contract3);

        // Step 1: A sends its interest hashes to B
        let a_hashes = manager_a.get_all_interest_hashes();
        assert_eq!(a_hashes.len(), 2);

        // Step 2: B finds matching contracts and registers A's interest
        let matching = manager_b.get_matching_contracts(&a_hashes);
        // Only contract2 is in both A and B's interests
        assert_eq!(matching.len(), 1);
        assert!(matching.contains(&contract2));

        // B registers A's interest in the matching contract
        for contract in &matching {
            manager_b.register_peer_interest(contract, peer_a.clone(), None, false);
        }

        // Verify B now tracks A's interest in contract2
        assert!(
            manager_b
                .get_interested_peers(&contract2)
                .iter()
                .any(|(pk, _)| pk == &peer_a)
        );

        // Step 3: B sends summaries back for matching contracts
        // A receives and updates B's summary
        manager_a.register_peer_interest(&contract2, peer_b.clone(), Some(summary2.clone()), false);

        // Verify A has B's summary
        let cached_summary = manager_a.get_peer_summary(&contract2, &peer_b);
        assert!(cached_summary.is_some());
        assert_eq!(cached_summary.unwrap().as_ref(), summary2.as_ref());

        // Step 4: A sends its summary back
        manager_b.update_peer_summary(&contract2, &peer_a, summary1.clone());

        // Verify B has A's summary
        let cached_summary = manager_b.get_peer_summary(&contract2, &peer_a);
        assert!(cached_summary.is_some());
        assert_eq!(cached_summary.unwrap().as_ref(), summary1.as_ref());
    }

    #[test]
    fn test_change_interests_flow_simulation() {
        // Simulate the ChangeInterests flow
        let (manager, _time) = make_manager();
        let contract1 = make_contract_key(1);
        let contract2 = make_contract_key(2);
        let peer = make_peer_key(1);

        let hash1 = contract_hash(&contract1);
        let hash2 = contract_hash(&contract2);

        // Setup: local interest in contract1 (using set_hosting which indexes)
        manager.register_local_hosting(&contract1);

        // Peer declares interest in contract1 and contract2
        let added_hashes = vec![hash1, hash2];

        // For each added hash, lookup contracts and register if we have local interest
        for hash in &added_hashes {
            for contract in manager.lookup_by_hash(*hash) {
                if manager.has_local_interest(&contract) {
                    manager.register_peer_interest(&contract, peer.clone(), None, false);
                }
            }
        }

        // Only contract1 should have peer interest (we have local interest in it)
        assert!(
            manager
                .get_interested_peers(&contract1)
                .iter()
                .any(|(pk, _)| pk == &peer)
        );
        // contract2 wasn't registered because we don't have local interest
        assert!(
            !manager
                .get_interested_peers(&contract2)
                .iter()
                .any(|(pk, _)| pk == &peer)
        );

        // Later: peer removes interest in contract1
        let removed_hashes = vec![hash1];
        for hash in &removed_hashes {
            for contract in manager.lookup_by_hash(*hash) {
                manager.remove_peer_interest(&contract, &peer);
            }
        }

        // Verify peer is no longer interested
        assert!(
            !manager
                .get_interested_peers(&contract1)
                .iter()
                .any(|(pk, _)| pk == &peer)
        );
    }

    #[test]
    fn test_resync_clears_summary() {
        // Simulate ResyncRequest clearing a peer's summary
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_peer_key(1);
        let summary = StateSummary::from(vec![1, 2, 3]);

        // Setup: register peer with summary
        manager.register_peer_interest(&contract, peer.clone(), Some(summary.clone()), false);

        // Verify summary is cached
        let cached = manager.get_peer_summary(&contract, &peer);
        assert!(cached.is_some());

        // Simulate ResyncRequest: clear the summary
        manager.clear_peer_summary(&contract, &peer, SummaryMissingReason::ClearedByResync);

        // Verify summary is now None
        let cached = manager.get_peer_summary(&contract, &peer);
        assert!(cached.is_none());

        // Peer should still be interested (just no summary)
        assert!(
            manager
                .get_interested_peers(&contract)
                .iter()
                .any(|(pk, _)| pk == &peer)
        );
    }

    /// #4961: an entry that never had a summary written reports
    /// `NeverPopulated`, and one that HAS a summary reports no reason at all.
    ///
    /// The second half is the load-bearing one: `summary_absence` keeps its
    /// last value once a summary is cached, so a naive field read would
    /// attribute a live, summary-holding peer to whichever path last cleared
    /// it. Only the accessor's `is_none()` guard prevents that, and that is
    /// exactly the mis-attribution this instrumentation exists to avoid.
    #[test]
    fn summary_missing_reason_is_never_populated_until_cleared_and_absent_when_cached() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_peer_key(1);

        manager.register_peer_interest(&contract, peer.clone(), None, false);
        assert_eq!(
            manager
                .get_peer_interest(&contract, &peer)
                .and_then(|i: PeerInterest| i.summary_missing_reason()),
            Some(SummaryMissingReason::NeverPopulated),
            "a fresh summaryless entry must report NeverPopulated"
        );

        manager.update_peer_summary(&contract, &peer, StateSummary::from(vec![1u8, 2, 3]));
        assert_eq!(
            manager
                .get_peer_interest(&contract, &peer)
                .and_then(|i: PeerInterest| i.summary_missing_reason()),
            None,
            "a peer WITH a cached summary must report no missing-reason — \
             reading the raw field here would mis-attribute it"
        );
    }

    /// #4961: each clear path is distinguishable, and a re-cached summary
    /// hides the reason again.
    ///
    /// Without the per-path tag the `full_no_their_summary_tracked` arm (26.9%
    /// of broadcast bytes on the aged 0.2.109 fleet) is one number covering
    /// three causes with three different fixes.
    #[test]
    fn clear_peer_summary_records_the_distinguishing_reason() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_peer_key(1);
        let summary = StateSummary::from(vec![1u8, 2, 3]);

        for reason in SummaryMissingReason::ALL {
            manager.register_peer_interest(&contract, peer.clone(), Some(summary.clone()), false);
            manager.clear_peer_summary(&contract, &peer, reason);
            assert_eq!(
                manager
                    .get_peer_interest(&contract, &peer)
                    .and_then(|i: PeerInterest| i.summary_missing_reason()),
                Some(reason),
                "clear must record {reason:?}, not a different path's tag"
            );

            // Re-caching hides the reason; the arm no longer applies.
            manager.update_peer_summary(&contract, &peer, summary.clone());
            assert_eq!(
                manager
                    .get_peer_interest(&contract, &peer)
                    .and_then(|i: PeerInterest| i.summary_missing_reason()),
                None
            );
        }
    }

    /// Every reason has a distinct index and label — a collision would silently
    /// merge two causes into one telemetry bucket, which is the exact failure
    /// this split exists to prevent.
    #[test]
    fn summary_missing_reason_indices_and_labels_are_distinct() {
        let indices: std::collections::HashSet<_> = SummaryMissingReason::ALL
            .iter()
            .map(|r| r.index())
            .collect();
        assert_eq!(
            indices.len(),
            SummaryMissingReason::ALL.len(),
            "duplicate index would merge two causes into one counter"
        );
        assert!(
            indices.iter().all(|i| *i < SummaryMissingReason::ALL.len()),
            "index must stay in bounds of the counter array"
        );
        let labels: std::collections::HashSet<_> = SummaryMissingReason::ALL
            .iter()
            .map(|r| r.as_str())
            .collect();
        assert_eq!(
            labels.len(),
            SummaryMissingReason::ALL.len(),
            "duplicate label would collide as a JSON field name"
        );
    }

    /// `update_peer_summary` is a SILENT no-op for a peer that has no
    /// `PeerInterest` entry for the contract — it cannot create one.
    ///
    /// This is the mechanism behind the `FullNoTheirSummaryUntracked` payload
    /// arm, and it is load-bearing rather than incidental. Since #4642 step 9
    /// removed the interest-manager fan-out arm, live broadcast targets are
    /// resolved from `neighbor_hosting` (advertised co-hosts) while the
    /// peer-summary cache still lives here, keyed on interest registration.
    /// The two populations are maintained by independent mechanisms — the
    /// advertisement exchange never touches `InterestManager`.
    ///
    /// So for a target present in one and absent from the other,
    /// `get_peer_summary` returns None (the fan-out sends FULL STATE) and the
    /// post-delivery `update_peer_summary` that is supposed to fix that
    /// (#4442's fix for exactly this chicken-and-egg) silently does nothing —
    /// so the pair never escapes to deltas via THIS method. This was a fixed
    /// point until #4952 routed the delivery path (and the Summaries handler)
    /// through `upsert_peer_summary`, which creates the entry; the no-op
    /// semantics pinned here remain correct and load-bearing for writes of
    /// unknown provenance. Historically it was a fixed point, not a cold
    /// start.
    ///
    /// The pre-existing broadcast-path tests all `register_peer_interest`
    /// first, so none of them exercise this state.
    #[test]
    fn update_peer_summary_is_a_silent_noop_for_an_untracked_peer() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_peer_key(1);
        let summary = StateSummary::from(vec![1u8, 2, 3]);

        // No register_peer_interest: this peer is an advertised co-host that
        // the InterestSync heartbeat has not registered.
        assert!(
            manager.get_peer_interest(&contract, &peer).is_none(),
            "precondition: the peer must be untracked"
        );

        manager.update_peer_summary(&contract, &peer, summary);

        assert!(
            manager.get_peer_summary(&contract, &peer).is_none(),
            "update_peer_summary silently dropped the write for an untracked \
             peer. A broadcast target in this state can never cache a summary, \
             so every broadcast to it is FULL STATE forever — if this ever \
             starts passing, the structural full-state trap is closed and the \
             FullNoTheirSummaryUntracked arm should go to zero in production."
        );

        // And it stays that way no matter how many deliveries land.
        for _ in 0..5 {
            manager.update_peer_summary(&contract, &peer, StateSummary::from(vec![9u8]));
        }
        assert!(
            manager.get_peer_summary(&contract, &peer).is_none(),
            "repeated deliveries must not accumulate a summary either — the \
             trap is a fixed point, not a slow warm-up"
        );

        // Contrast: once the peer IS tracked, the very same call sticks.
        manager.register_peer_interest(&contract, peer.clone(), None, false);
        manager.update_peer_summary(&contract, &peer, StateSummary::from(vec![7u8]));
        assert_eq!(
            manager
                .get_peer_summary(&contract, &peer)
                .map(|s| s.as_ref().to_vec()),
            Some(vec![7u8]),
            "a TRACKED peer caches the summary, so it escapes to deltas — this \
             is what makes the untracked case a distinct bug rather than cold \
             start"
        );
    }

    /// #4952 regression: `upsert_peer_summary` closes the untracked-co-host
    /// full-state fixed point that `update_peer_summary` (pinned no-op above)
    /// cannot. The post-delivery cache in
    /// `broadcast_queue::record_delivery_to_interest` routes through the
    /// upsert, so one delivered full state seeds the summary and every later
    /// broadcast to the same peer can be a delta.
    #[test]
    fn upsert_peer_summary_seeds_summary_for_untracked_peer() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_peer_key(1);

        assert!(
            manager.get_peer_interest(&contract, &peer).is_none(),
            "precondition: the peer must be untracked"
        );

        assert!(manager.upsert_peer_summary(&contract, &peer, StateSummary::from(vec![1u8, 2])));

        assert_eq!(
            manager
                .get_peer_summary(&contract, &peer)
                .map(|s| s.as_ref().to_vec()),
            Some(vec![1u8, 2]),
            "the upsert must CREATE the entry so the pair escapes to deltas"
        );
        let interest = manager
            .get_peer_interest(&contract, &peer)
            .expect("entry created");
        assert!(
            !interest.is_upstream,
            "a delivery-seeded entry is not our upstream"
        );

        // Later deliveries keep the cached summary current.
        assert!(manager.upsert_peer_summary(&contract, &peer, StateSummary::from(vec![9u8])));
        assert_eq!(
            manager
                .get_peer_summary(&contract, &peer)
                .map(|s| s.as_ref().to_vec()),
            Some(vec![9u8]),
        );

        // The reverse index is maintained, so peer-disconnect cleanup works.
        assert!(manager.get_contracts_for_peer(&peer).contains(&contract));
        assert!(manager.remove_peer_interest(&contract, &peer));
        assert!(manager.get_peer_summary(&contract, &peer).is_none());
        assert!(!manager.get_contracts_for_peer(&peer).contains(&contract));

        // Summary bookkeeping must not fabricate local demand (invariant 3):
        // no local-interest entry appears as a side effect.
        assert!(
            !manager.has_local_interest(&contract),
            "upsert must not create local interest / demand state"
        );
    }

    /// A subscribe RENEWAL must not wipe the cached delta-sync summary.
    ///
    /// `finalize_originator_subscribe` / `finalize_host_subscribe` previously
    /// called a bare `register_peer_interest`, which inserts a fresh
    /// `PeerInterest` over the existing entry. The summary was silently lost and
    /// the entry then reported `NeverPopulated` — both wrong (it HAD been
    /// populated) and expensive, since every subsequent broadcast to that peer
    /// falls back to full state. Renewals run at 120s against an 8-minute lease,
    /// so this fired ~30x per subscribed contract per hour.
    #[test]
    fn refresh_with_upstream_preserves_summary_and_sets_flag() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_peer_key(1);

        // A downstream entry that has since been seeded by a real delivery.
        manager.register_peer_interest(&contract, peer.clone(), None, false);
        assert!(manager.upsert_peer_summary(&contract, &peer, StateSummary::from(vec![7u8, 7])));

        // The renewal path asserts upstream-ness on the existing entry.
        assert!(
            manager.refresh_peer_interest_with_upstream(&contract, &peer, true),
            "an existing entry must report as refreshed, so the caller does not \
             fall through to register_peer_interest"
        );

        assert_eq!(
            manager
                .get_peer_summary(&contract, &peer)
                .map(|s| s.as_ref().to_vec()),
            Some(vec![7u8, 7]),
            "the cached summary MUST survive a renewal — losing it is the \
             never_populated clobber this method exists to prevent"
        );
        let interest = manager
            .get_peer_interest(&contract, &peer)
            .expect("entry still present");
        assert!(
            interest.is_upstream,
            "the flag must be SET, not merely left alone: it is the Unsubscribe \
             routing target and the bare register it replaces also set it"
        );
        assert!(
            interest.summary_missing_reason().is_none(),
            "a preserved summary must not be tagged with an absence reason"
        );
    }

    /// The absent case: nothing to refresh, so the caller must register.
    #[test]
    fn refresh_with_upstream_reports_false_for_untracked_peer() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_peer_key(1);

        assert!(
            !manager.refresh_peer_interest_with_upstream(&contract, &peer, true),
            "an untracked peer must report false so the caller registers it"
        );
        assert!(
            manager.get_peer_interest(&contract, &peer).is_none(),
            "the refresh must not create an entry as a side effect"
        );
    }

    /// The production-code slice of a source file: everything before its test
    /// module.
    ///
    /// `subscribe.rs` declares its tests as `#[cfg(test)] mod tests;` — an
    /// EXTERNAL module with no brace — so a cut at `"\nmod tests {"` finds
    /// nothing and silently returns the whole file, test modules included.
    /// `subscribe.rs` also has an INLINE `#[cfg(test)] mod source_pin_tests {`,
    /// so a needle added to a future pin there would inflate the counts below
    /// and mask a real drift. Cutting at the EARLIER of the two markers covers
    /// both shapes (the `cfg-test-cut-disarms-source-pins` trap). Earlier, not
    /// first-found: `#[cfg(test)]` precedes the `mod tests {` it annotates, so
    /// preferring the brace form would leave the attribute in the "production"
    /// slice.
    fn prod_source(src: &str) -> String {
        let cut = [src.find("\nmod tests {"), src.find("\n#[cfg(test)]")]
            .into_iter()
            .flatten()
            .min()
            .unwrap_or(src.len());
        src[..cut].chars().filter(|c| !c.is_whitespace()).collect()
    }

    /// The cut above must actually cut. A fallback that silently no-ops leaves
    /// every count below reading the test modules too, which is how a source
    /// pin stops pinning without anyone noticing.
    #[test]
    fn prod_source_cut_excludes_test_modules() {
        for (name, src) in [
            (
                "subscribe.rs",
                include_str!("../operations/subscribe.rs") as &str,
            ),
            (
                "get/op_ctx_task.rs",
                include_str!("../operations/get/op_ctx_task.rs") as &str,
            ),
        ] {
            let prod = prod_source(src);
            let whole: String = src.chars().filter(|c| !c.is_whitespace()).collect();
            assert!(
                prod.len() < whole.len(),
                "{name}: prod_source must exclude the test module(s); it returned \
                 the whole file, so every count derived from it is reading test \
                 code as production code"
            );
            assert!(
                !prod.contains("#[cfg(test)]"),
                "{name}: prod_source must cut BEFORE the first #[cfg(test)]"
            );
        }
    }

    /// Source pin: neither subscribe finalizer may go back to a bare
    /// `register_peer_interest` without first trying the refresh. Guarding by
    /// convention already failed once — three sites had the guard and these two
    /// did not, and the drift was invisible because the symptom is a bandwidth
    /// regression rather than a broken test.
    #[test]
    fn subscribe_finalizers_do_not_clobber_cached_summaries() {
        let stripped = prod_source(include_str!("../operations/subscribe.rs"));

        let bare = stripped
            .matches("register_peer_interest_from(&key,peer_key,None,true,")
            .count();
        let guarded = stripped
            .matches("refresh_peer_interest_with_upstream(&key,&peer_key,true)")
            .count();

        assert_eq!(
            guarded, 2,
            "both subscribe finalizers must consult refresh_peer_interest_with_upstream \
             before registering (found {guarded})"
        );
        assert_eq!(
            bare, 2,
            "the two register calls must remain as the else-branch of that guard \
             (found {bare}); if this changed, re-check that neither path can wipe \
             a cached summary"
        );
        // Bind each guard to its register: the counts alone would stay green if
        // one finalizer refreshed and then registered unconditionally.
        assert_eq!(
            stripped
                .matches(
                    "refresh_peer_interest_with_upstream(&key,&peer_key,true){false}else{op_manager.interest_manager.register_peer_interest_from(&key,peer_key,None,true,"
                )
                .count(),
            2,
            "each subscribe finalizer's register must be the ELSE branch of its \
             own refresh guard, not a separate unconditional statement"
        );

        // Third site, `register_downstream_subscriber`: same clobber, but with
        // the PLAIN refresh — it registers with is_upstream=false, and
        // asserting that on an existing entry would downgrade a real upstream.
        assert!(
            stripped.contains(
                "refresh_peer_interest(key,&peer_key){op_manager.interest_manager.register_peer_interest_from(key,peer_key,None,false,"
            ),
            "register_downstream_subscriber must register only when the refresh \
             reports no existing entry (a bare register wipes the cached summary \
             on every lease renewal)"
        );
    }

    /// Same clobber, third site (#4672): the remote-GET interest registration.
    ///
    /// Guarded with plain `refresh_peer_interest`, NOT the `_with_upstream`
    /// variant — this call passes `is_upstream = false`, and asserting that on
    /// an existing entry would DOWNGRADE a peer that is legitimately our
    /// upstream, which is the `Unsubscribe` routing target. A GET requester's
    /// interest must not clear an upstream edge established by SUBSCRIBE.
    #[test]
    fn get_interest_registration_does_not_clobber_or_downgrade() {
        let stripped = prod_source(include_str!("../operations/get/op_ctx_task.rs"));

        // Bind the guard to the register rather than merely asserting both
        // appear: the needle spans `refresh(..) { false } else { register(..) }`,
        // so a register that runs regardless of the refresh fails here.
        assert!(
            stripped.contains(
                "refresh_peer_interest(&key,&peer_key){false}else{op_manager.interest_manager.register_peer_interest_from(&key,peer_key,None,false,"
            ),
            "the remote-GET registration must register ONLY when the refresh \
             reports no existing entry — otherwise it inserts a fresh \
             PeerInterest over the existing one and wipes its cached summary \
             (#4672)"
        );

        // Exactly one of each in the whole production file: a second, unguarded
        // register elsewhere would leave the assertion above green while
        // reintroducing the clobber.
        assert_eq!(
            stripped.matches("register_peer_interest_from(").count(),
            1,
            "get/op_ctx_task.rs must contain exactly ONE register_peer_interest \
             call — the guarded one; a second is an unguarded clobber"
        );
        assert_eq!(
            stripped.matches("refresh_peer_interest(").count(),
            1,
            "exactly one refresh_peer_interest call — the one gating that register"
        );

        // Falsifiable form of "must not downgrade": the `_with_upstream`
        // variant must not appear here AT ALL. Using it on this path would
        // assert is_upstream=false on an existing entry, clearing an upstream
        // edge established by SUBSCRIBE and breaking Unsubscribe routing.
        assert_eq!(
            stripped
                .matches("refresh_peer_interest_with_upstream(")
                .count(),
            0,
            "the remote-GET path must use the plain refresh; the _with_upstream \
             variant SETS the flag, and this call site's is_upstream is false"
        );
    }

    /// #4952: at the per-contract cap the upsert must reject a NEW peer (no
    /// amplification vector, no zombie side-writes) while still updating a
    /// peer that is already tracked.
    #[test]
    fn upsert_peer_summary_respects_interested_peer_cap() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);

        for i in 0..MAX_INTERESTED_PEERS_PER_CONTRACT {
            assert!(manager.register_peer_interest(
                &contract,
                make_unique_peer_key(i as u32),
                None,
                false
            ));
        }

        let newcomer = make_unique_peer_key(u32::MAX);
        assert!(
            !manager.upsert_peer_summary(&contract, &newcomer, StateSummary::from(vec![1u8])),
            "a new peer at cap must be rejected"
        );
        assert!(manager.get_peer_interest(&contract, &newcomer).is_none());
        assert!(
            !manager
                .get_contracts_for_peer(&newcomer)
                .contains(&contract),
            "a rejected upsert must leave no reverse-index zombie"
        );

        // An EXISTING peer at cap must still take the update path — the
        // get_mut-before-cap-check branch order is load-bearing: popular
        // 512-peer contracts are exactly the #4952 population, and a
        // register_peer_interest-shaped refactor (cap check first) would
        // silently freeze summary refreshes for all of them.
        let existing = make_unique_peer_key(0);
        assert!(
            manager.upsert_peer_summary(&contract, &existing, StateSummary::from(vec![42u8])),
            "an already-tracked peer at cap must still update"
        );
        assert_eq!(
            manager
                .get_peer_summary(&contract, &existing)
                .map(|s| s.as_ref().to_vec()),
            Some(vec![42u8]),
        );
    }

    /// #4952: upserting an already-tracked peer takes the update path —
    /// summary replaced, `is_upstream` preserved.
    #[test]
    fn upsert_peer_summary_updates_existing_entry_preserving_upstream_flag() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_peer_key(1);

        manager.register_peer_interest(&contract, peer.clone(), None, true);
        assert!(manager.upsert_peer_summary(&contract, &peer, StateSummary::from(vec![5u8])));

        let interest = manager
            .get_peer_interest(&contract, &peer)
            .expect("tracked");
        assert!(
            interest.is_upstream,
            "upsert on an existing entry must not clobber the upstream flag"
        );
        assert_eq!(
            interest.summary().map(|s| s.as_ref().to_vec()),
            Some(vec![5u8])
        );
    }

    /// #4952: an upsert-created entry is ordinary interest state — the TTL
    /// sweep removes it (entry + reverse index) with no GC exemption, per the
    /// cleanup-exemptions-must-be-time-bounded rule.
    #[test]
    fn upsert_created_entry_expires_via_ttl_sweep() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_peer_key(1);

        assert!(manager.upsert_peer_summary(&contract, &peer, StateSummary::from(vec![1u8])));
        time.advance_time(INTEREST_TTL + Duration::from_secs(60));
        manager.sweep_expired_interests();

        assert!(manager.get_peer_interest(&contract, &peer).is_none());
        assert!(!manager.get_contracts_for_peer(&peer).contains(&contract));
    }

    #[test]
    fn test_resync_full_flow() {
        // Simulate the complete ResyncRequest -> ResyncResponse flow
        // Peer A has corrupted state and requests resync from Peer B
        let (manager_a, _time_a) = make_manager();
        let (manager_b, _time_b) = make_manager();

        let contract = make_contract_key(1);
        let peer_a = make_peer_key(1);
        let peer_b = make_peer_key(2);

        let old_summary = StateSummary::from(vec![1, 2, 3]); // A's corrupted summary
        let new_summary = StateSummary::from(vec![4, 5, 6]); // B's correct summary

        // Setup: both peers have interest in the contract
        manager_a.register_local_hosting(&contract);
        manager_b.register_local_hosting(&contract);

        // A tracks B's summary, B tracks A's summary
        manager_a.register_peer_interest(
            &contract,
            peer_b.clone(),
            Some(new_summary.clone()),
            false,
        );
        manager_b.register_peer_interest(
            &contract,
            peer_a.clone(),
            Some(old_summary.clone()),
            false,
        );

        // Step 1: A sends ResyncRequest
        // B receives it and clears A's cached summary
        manager_b.clear_peer_summary(&contract, &peer_a, SummaryMissingReason::ClearedByResync);

        // Verify B cleared A's summary
        let cached = manager_b.get_peer_summary(&contract, &peer_a);
        assert!(cached.is_none(), "B should have cleared A's summary");

        // Step 2: B sends ResyncResponse with full state and summary
        // A receives it and updates B's summary
        manager_a.update_peer_summary(&contract, &peer_b, new_summary.clone());

        // Verify A has B's new summary
        let cached = manager_a.get_peer_summary(&contract, &peer_b);
        assert!(cached.is_some(), "A should have B's summary");
        assert_eq!(
            cached.unwrap().as_ref(),
            new_summary.as_ref(),
            "A should have B's correct summary"
        );

        // Both peers should still be interested
        assert!(
            manager_a
                .get_interested_peers(&contract)
                .iter()
                .any(|(pk, _)| pk == &peer_b)
        );
        assert!(
            manager_b
                .get_interested_peers(&contract)
                .iter()
                .any(|(pk, _)| pk == &peer_a)
        );
    }

    #[test]
    fn test_delta_vs_full_state_decision() {
        // This test verifies the inputs to the delta-vs-full-state decision:
        // 1. Whether we have peer's summary (None = full state)
        // 2. The is_delta_efficient summary-size heuristic's boundaries.
        //
        // NOTE (#4923): the heuristic is no longer a pre-compute refusal in
        // `compute_delta` — a large summary now still gets a real delta
        // computed, and only a delta that is not smaller than the full state
        // is refused (post-compute). The assertions below pin the heuristic
        // function itself, not the (removed) gate wiring.

        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let peer_with_summary = make_peer_key(1);
        let peer_without_summary = make_peer_key(2);

        // Register local hosting to index the contract
        manager.register_local_hosting(&contract);

        // Small summary (efficient for delta)
        let small_summary = StateSummary::from(vec![1; 100]); // 100 bytes
        let large_state_size = 1000; // 1000 bytes -> summary is 10%, delta efficient

        // Large summary (not efficient for delta)
        let large_summary = StateSummary::from(vec![1; 600]); // 600 bytes
        // 600/1000 = 60% > 50%, delta NOT efficient

        // Register peer1 with small summary (delta should be efficient)
        manager.register_peer_interest(
            &contract,
            peer_with_summary.clone(),
            Some(small_summary.clone()),
            false,
        );

        // Register peer2 with no summary (should send full state)
        manager.register_peer_interest(&contract, peer_without_summary.clone(), None, false);

        // Test 1: Peer with summary - check if delta is efficient
        let peer_summary = manager.get_peer_summary(&contract, &peer_with_summary);
        assert!(peer_summary.is_some(), "peer should have summary");
        let summary = peer_summary.unwrap();
        assert!(
            is_delta_efficient(summary.as_ref().len(), large_state_size),
            "small summary should be efficient for delta"
        );

        // Test 2: Peer without summary - should send full state
        let peer_summary = manager.get_peer_summary(&contract, &peer_without_summary);
        assert!(
            peer_summary.is_none(),
            "peer without summary should trigger full state"
        );

        // Test 3: Large summary - delta not efficient
        assert!(
            !is_delta_efficient(large_summary.as_ref().len(), large_state_size),
            "large summary (>50% of state) should not be efficient for delta"
        );

        // Test 4: Edge case - summary exactly 50% of state size
        let half_summary = StateSummary::from(vec![1; 500]); // 500 bytes
        // 500 * 2 = 1000, not < 1000, so not efficient
        assert!(
            !is_delta_efficient(half_summary.as_ref().len(), large_state_size),
            "summary at exactly 50% boundary should not be efficient"
        );

        // Test 5: Summary just under 50%
        let just_under_half = StateSummary::from(vec![1; 499]); // 499 bytes
        // 499 * 2 = 998 < 1000, so efficient
        assert!(
            is_delta_efficient(just_under_half.as_ref().len(), large_state_size),
            "summary just under 50% should be efficient"
        );
    }

    #[test]
    fn test_broadcast_peer_selection() {
        // Test that we correctly identify which peers to broadcast to
        // and whether to use delta or full state for each

        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);

        let peer1 = make_peer_key(1); // Has summary
        let peer2 = make_peer_key(2); // No summary
        let peer3 = make_peer_key(3); // Has summary

        let summary1 = StateSummary::from(vec![1, 2, 3]);
        let summary3 = StateSummary::from(vec![3, 2, 1]);

        // Setup: register all peers with interest
        manager.register_local_hosting(&contract);
        manager.register_peer_interest(&contract, peer1.clone(), Some(summary1.clone()), false);
        manager.register_peer_interest(&contract, peer2.clone(), None, false);
        manager.register_peer_interest(&contract, peer3.clone(), Some(summary3.clone()), false);

        // Get all interested peers
        let interested = manager.get_interested_peers(&contract);
        assert_eq!(interested.len(), 3);

        // For each peer, check what type of update they should receive
        let mut delta_peers = Vec::new();
        let mut full_state_peers = Vec::new();

        for (peer_key, _interest) in &interested {
            if let Some(_summary) = manager.get_peer_summary(&contract, peer_key) {
                delta_peers.push(peer_key.clone());
            } else {
                full_state_peers.push(peer_key.clone());
            }
        }

        // Verify classification
        assert_eq!(delta_peers.len(), 2);
        assert!(delta_peers.contains(&peer1));
        assert!(delta_peers.contains(&peer3));

        assert_eq!(full_state_peers.len(), 1);
        assert!(full_state_peers.contains(&peer2));
    }

    #[test]
    fn test_get_contracts_for_peer() {
        let (manager, _time) = make_manager();
        let contract1 = make_contract_key(1);
        let contract2 = make_contract_key(2);
        let contract3 = make_contract_key(3);
        let peer = make_peer_key(1);

        // Initially no contracts for peer
        let contracts = manager.get_contracts_for_peer(&peer);
        assert!(contracts.is_empty());

        // Register peer interest in contracts 1 and 2
        manager.register_peer_interest(&contract1, peer.clone(), None, false);
        manager.register_peer_interest(&contract2, peer.clone(), None, false);

        let contracts = manager.get_contracts_for_peer(&peer);
        assert_eq!(contracts.len(), 2);
        assert!(contracts.contains(&contract1));
        assert!(contracts.contains(&contract2));
        assert!(!contracts.contains(&contract3));

        // Remove interest in contract1
        manager.remove_peer_interest(&contract1, &peer);
        let contracts = manager.get_contracts_for_peer(&peer);
        assert_eq!(contracts.len(), 1);
        assert!(contracts.contains(&contract2));
    }

    #[test]
    fn test_full_replace_interest_sync() {
        // Simulate the full-replace semantics used by heartbeat handler:
        // receiving Interests { hashes } should add new entries, refresh shared
        // entries, and remove entries not in the incoming set.
        let (manager, time) = make_manager();
        let contract1 = make_contract_key(1);
        let contract2 = make_contract_key(2);
        let contract3 = make_contract_key(3);
        let peer = make_peer_key(1);

        // We have local interest in all three contracts
        manager.register_local_hosting(&contract1);
        manager.register_local_hosting(&contract2);
        manager.register_local_hosting(&contract3);

        // Initial state: peer is interested in contracts 1 and 2
        manager.register_peer_interest(&contract1, peer.clone(), None, false);
        manager.register_peer_interest(&contract2, peer.clone(), None, false);

        // Advance time so we can verify refresh
        time.advance_time(Duration::from_secs(60));

        // Simulate heartbeat: peer now sends hashes for contracts 2 and 3
        // (dropped 1, kept 2, added 3)
        let incoming_hashes: HashSet<u32> = [contract_hash(&contract2), contract_hash(&contract3)]
            .into_iter()
            .collect();

        // Step 1: Get peer's current interest set
        let current_contracts = manager.get_contracts_for_peer(&peer);
        assert_eq!(current_contracts.len(), 2);

        // Step 2: Remove entries whose hash is NOT in incoming set
        // (mirrors the handler's hash-domain comparison, not resolved keys)
        for contract in &current_contracts {
            let h = contract_hash(contract);
            if !incoming_hashes.contains(&h) {
                manager.remove_peer_interest(contract, &peer);
            }
        }

        // Step 3: Find matching contracts and register/refresh
        let matching =
            manager.get_matching_contracts(&incoming_hashes.iter().copied().collect::<Vec<_>>());
        for contract in &matching {
            if manager.get_peer_interest(contract, &peer).is_some() {
                // Existing entry: refresh TTL (preserves cached summary)
                manager.refresh_peer_interest(contract, &peer);
            } else {
                // New entry
                manager.register_peer_interest(contract, peer.clone(), None, false);
            }
        }

        // Verify: contract1 removed, contract2 refreshed, contract3 added
        assert!(
            manager.get_peer_interest(&contract1, &peer).is_none(),
            "contract1 should have been removed"
        );
        assert!(
            manager.get_peer_interest(&contract2, &peer).is_some(),
            "contract2 should still exist (refreshed)"
        );
        assert!(
            manager.get_peer_interest(&contract3, &peer).is_some(),
            "contract3 should have been added"
        );

        // Verify contract2 was refreshed (TTL reset)
        let interest2 = manager.get_peer_interest(&contract2, &peer).unwrap();
        assert!(
            !interest2.is_expired_at(time.now()),
            "contract2 interest should not be expired after refresh"
        );
    }

    #[test]
    fn test_refresh_preserves_summary() {
        // Verify that refresh_peer_interest preserves the cached summary,
        // unlike register_peer_interest which overwrites it.
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_peer_key(1);
        let summary = StateSummary::from(vec![1, 2, 3]);

        // Register with a summary
        manager.register_peer_interest(&contract, peer.clone(), Some(summary.clone()), false);

        // Advance time
        time.advance_time(Duration::from_secs(60));

        // Refresh TTL (should preserve summary)
        manager.refresh_peer_interest(&contract, &peer);

        // Verify summary is still there
        let cached = manager.get_peer_summary(&contract, &peer);
        assert!(
            cached.is_some(),
            "summary should be preserved after refresh"
        );
        assert_eq!(cached.unwrap().as_ref(), summary.as_ref());

        // Verify TTL was reset
        let interest = manager.get_peer_interest(&contract, &peer).unwrap();
        assert!(
            !interest.is_expired_at(time.now()),
            "interest should not be expired after refresh"
        );
    }

    #[test]
    fn test_is_upstream_flag_registration() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let upstream_peer = make_peer_key(1);
        let downstream_peer = make_peer_key(2);

        // Register upstream peer with is_upstream=true
        manager.register_peer_interest(&contract, upstream_peer.clone(), None, true);

        // Register downstream peer with is_upstream=false
        manager.register_peer_interest(&contract, downstream_peer.clone(), None, false);

        // Verify the is_upstream flag is preserved correctly
        let upstream_interest = manager
            .get_peer_interest(&contract, &upstream_peer)
            .unwrap();
        assert!(
            upstream_interest.is_upstream,
            "Peer registered with is_upstream=true should have is_upstream=true"
        );

        let downstream_interest = manager
            .get_peer_interest(&contract, &downstream_peer)
            .unwrap();
        assert!(
            !downstream_interest.is_upstream,
            "Peer registered with is_upstream=false should have is_upstream=false"
        );

        // Verify get_interested_peers returns both with correct flags
        let peers = manager.get_interested_peers(&contract);
        assert_eq!(peers.len(), 2);

        let upstream_entry = peers.iter().find(|(k, _)| k == &upstream_peer).unwrap();
        assert!(upstream_entry.1.is_upstream);

        let downstream_entry = peers.iter().find(|(k, _)| k == &downstream_peer).unwrap();
        assert!(!downstream_entry.1.is_upstream);
    }

    /// Primitive-contract pin underpinning the D2 clobber fix in the
    /// `ChangeInterests` interest-sync handler (`node.rs`): a peer that is
    /// already our UPSTREAM host (`is_upstream = true`, set when we subscribed
    /// through it) must not be downgraded to a plain downstream interest when it
    /// re-advertises interest via a `ChangeInterests { added }` gossip. (That
    /// gossip is EVENT-DRIVEN — emitted only on a 0->1 interest transition, not
    /// on the ~5-min heartbeat, which sends the already-guarded `Interests`
    /// full-replace arm.)
    ///
    /// `register_peer_interest(.., is_upstream = false)` overwrites the whole
    /// `PeerInterest`, flipping `is_upstream` true -> false and wiping the
    /// cached delta-sync summary to `None`. The handler therefore guards the
    /// re-registration of an EXISTING entry on `refresh_peer_interest()`'s own
    /// return value, and the refresh preserves both.
    ///
    /// SCOPE: this exercises the InterestManager PRIMITIVES directly, so it is a
    /// characterization of the contract the guard relies on — it PASSES on the
    /// pre-fix handler too (the bug was the handler calling the wrong
    /// primitive, not a primitive misbehaving). The handler-WIRING regression
    /// signal — the test that FAILS on the pre-fix unguarded arm — is
    /// `change_interests_arm_guards_register_with_refresh_pin` in `node.rs`.
    /// What this pins:
    ///   1. `refresh` PRESERVES `is_upstream` + summary, so
    ///      `send_unsubscribe_upstream`'s lookup
    ///      (`get_interested_peers().find(|i| i.is_upstream)`) still resolves,
    ///      keeping event-driven chain collapse working; and
    ///   2. a bare `register(false)` CLOBBERS both — the failure mode the
    ///      `ChangeInterests` handler exhibited before the guard was added.
    #[test]
    fn upstream_interest_survives_refresh_but_bare_register_clobbers_it() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);
        let upstream = make_peer_key(1);
        let summary = StateSummary::from(vec![1u8, 2, 3]);

        // We subscribed through `upstream`, so it is registered as our upstream
        // host with a cached delta-sync summary.
        manager.register_peer_interest(&contract, upstream.clone(), Some(summary.clone()), true);
        let before = manager.get_peer_interest(&contract, &upstream).unwrap();
        assert!(before.is_upstream);
        assert_eq!(before.summary(), Some(&summary));

        // FIXED handler path: an existing entry is refreshed, not
        // re-registered. Refresh preserves is_upstream AND the cached summary.
        manager.refresh_peer_interest(&contract, &upstream);
        let after_refresh = manager.get_peer_interest(&contract, &upstream).unwrap();
        assert!(
            after_refresh.is_upstream,
            "refresh must preserve is_upstream so send_unsubscribe_upstream can \
             still find the upstream"
        );
        assert_eq!(
            after_refresh.summary(),
            Some(&summary),
            "refresh must preserve the cached delta-sync summary"
        );

        // `send_unsubscribe_upstream` locates the upstream exactly this way;
        // assert it still resolves after the heartbeat refresh.
        let found = manager
            .get_interested_peers(&contract)
            .into_iter()
            .find(|(_, i)| i.is_upstream)
            .map(|(p, _)| p);
        assert_eq!(
            found,
            Some(upstream.clone()),
            "the upstream lookup used by send_unsubscribe_upstream must still \
             find the peer after a refresh"
        );

        // BUG path (the pre-fix unguarded `ChangeInterests` handler): a bare
        // register(false) overwrites the entry, clobbering BOTH fields.
        manager.register_peer_interest(&contract, upstream.clone(), None, false);
        let clobbered = manager.get_peer_interest(&contract, &upstream).unwrap();
        assert!(
            !clobbered.is_upstream,
            "documents the clobber: a bare register(false) flips is_upstream \
             true -> false"
        );
        assert!(
            clobbered.summary().is_none(),
            "documents the clobber: a bare register(false) wipes the cached summary"
        );
        assert!(
            manager
                .get_interested_peers(&contract)
                .into_iter()
                .all(|(_, i)| !i.is_upstream),
            "after the clobber, send_unsubscribe_upstream can no longer find any \
             upstream — the event-driven-collapse defeat this fix prevents"
        );
    }

    #[test]
    fn test_register_peer_interest_resets_ttl() {
        // Verify that register_peer_interest resets TTL for existing entries.
        // The heartbeat relies on this for new-entry registration.
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_peer_key(1);

        // Register interest
        manager.register_peer_interest(&contract, peer.clone(), None, false);

        // Advance time to nearly expired
        time.advance_time(INTEREST_TTL - Duration::from_secs(10));

        // Re-register (as heartbeat would for a new entry)
        manager.register_peer_interest(&contract, peer.clone(), None, false);

        // Advance time past original registration but not past re-registration
        time.advance_time(Duration::from_secs(20));

        // Should not be expired
        let expired = manager.sweep_expired_interests();
        assert!(expired.is_empty(), "re-registration should have reset TTL");
        assert!(manager.get_peer_interest(&contract, &peer).is_some());
    }

    #[test]
    fn test_subscribe_registers_local_interest() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);

        assert!(!manager.has_local_interest(&contract));

        let became_interested = manager.add_local_client(&contract);
        assert!(became_interested);
        assert!(manager.has_local_interest(&contract));

        // Second call should not report "became interested" (already was)
        let became_interested_again = manager.add_local_client(&contract);
        assert!(!became_interested_again);
        assert!(manager.has_local_interest(&contract));
    }

    /// Regression test for #3467: relay nodes must have has_local_interest() = true
    /// when they have downstream subscribers, otherwise ChangeInterests processing
    /// is blocked and interest-based broadcast targeting breaks.
    #[test]
    fn test_downstream_subscriber_creates_local_interest() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(50);

        // Before adding downstream: no local interest
        assert!(!manager.has_local_interest(&contract));

        // Add downstream subscriber — should create local interest
        let became_interested = manager.add_downstream_subscriber(&contract);
        assert!(
            became_interested,
            "First downstream subscriber should create interest"
        );
        assert!(
            manager.has_local_interest(&contract),
            "Relay node with downstream subscriber must have local interest"
        );

        // Second downstream subscriber should not re-report "became interested"
        let became_interested_again = manager.add_downstream_subscriber(&contract);
        assert!(!became_interested_again);
        assert!(manager.has_local_interest(&contract));

        // Remove one downstream — still have one left
        let lost_interest = manager.remove_downstream_subscriber(&contract);
        assert!(!lost_interest, "Still have one downstream subscriber");
        assert!(manager.has_local_interest(&contract));

        // Remove last downstream — should lose interest
        let lost_interest = manager.remove_downstream_subscriber(&contract);
        assert!(lost_interest, "Last downstream subscriber removed");
        assert!(
            !manager.has_local_interest(&contract),
            "No downstream subscribers left — should lose interest"
        );
    }

    /// `active_demand_count()` counts only contracts backed by REAL demand — a
    /// local client subscription or a downstream subscriber — and EXCLUDES
    /// cache-only `hosting` interest. This is the denominator for the #3763
    /// no-storm invariant, so the exclusion of hosting-only contracts is the
    /// load-bearing behavior and is asserted directly here (not just logged in
    /// the sim harness).
    #[test]
    fn test_active_demand_count_excludes_cache_only_hosting() {
        let (manager, _time) = make_manager();

        assert_eq!(manager.active_demand_count(), 0, "empty manager → 0 demand");

        // Cache-only hosting (no client, no downstream) is interest but NOT demand.
        let hosting_only = make_contract_key(1);
        manager.register_local_hosting(&hosting_only);
        assert!(
            manager.has_local_interest(&hosting_only),
            "register_local_hosting creates local interest"
        );
        assert_eq!(
            manager.active_demand_count(),
            0,
            "a hosting-only contract is interest but must NOT count as active demand"
        );

        // A local client subscription IS demand.
        let client = make_contract_key(2);
        manager.add_local_client(&client);
        assert_eq!(
            manager.active_demand_count(),
            1,
            "a local client subscription is active demand"
        );

        // A downstream subscriber IS demand.
        let downstream = make_contract_key(3);
        manager.add_downstream_subscriber(&downstream);
        assert_eq!(
            manager.active_demand_count(),
            2,
            "a downstream subscriber is active demand"
        );

        // Adding cache-only hosting on top of the client-demand contract must
        // neither double-count it nor change the total.
        manager.register_local_hosting(&client);
        assert_eq!(
            manager.active_demand_count(),
            2,
            "hosting layered on top of an already-demanded contract does not change the count"
        );

        // The hosting-only contract is genuinely tracked as interest — the
        // point is that interest (which includes hosting) and demand (which
        // does not) are distinct: it is interested but excluded from demand.
        assert!(
            manager.has_local_interest(&hosting_only),
            "the hosting-only contract is still tracked as local interest"
        );
        assert_eq!(
            manager.active_demand_count(),
            2,
            "...yet it is still excluded from the active-demand count"
        );
    }

    #[test]
    fn test_deferred_removal_executes_after_grace_period() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_peer_key(1);

        // Register interest
        manager.register_peer_interest(&contract, peer.clone(), None, false);
        assert!(manager.get_peer_interest(&contract, &peer).is_some());

        // Schedule deferred removal
        manager.schedule_deferred_removal(&peer);

        // Before grace period expires, interests should still exist
        time.advance_time(INTEREST_DISCONNECT_GRACE_PERIOD - Duration::from_secs(1));
        let removed = manager.execute_pending_removals();
        assert_eq!(removed, 0);
        assert!(manager.get_peer_interest(&contract, &peer).is_some());

        // After grace period expires, interests should be removed
        time.advance_time(Duration::from_secs(2));
        let removed = manager.execute_pending_removals();
        assert_eq!(removed, 1);
        assert!(manager.get_peer_interest(&contract, &peer).is_none());
    }

    #[test]
    fn test_deferred_removal_cancelled_on_reconnect() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_peer_key(1);

        // Register interest
        manager.register_peer_interest(&contract, peer.clone(), None, false);

        // Schedule deferred removal (peer disconnected)
        manager.schedule_deferred_removal(&peer);

        // Peer reconnects within grace period
        time.advance_time(Duration::from_secs(30));
        let cancelled = manager.cancel_deferred_removal(&peer);
        assert!(cancelled);

        // Even after grace period, interests should still exist
        time.advance_time(INTEREST_DISCONNECT_GRACE_PERIOD);
        let removed = manager.execute_pending_removals();
        assert_eq!(removed, 0);
        assert!(manager.get_peer_interest(&contract, &peer).is_some());
    }

    #[test]
    fn test_deferred_removal_replaces_on_repeated_disconnect() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_peer_key(1);

        manager.register_peer_interest(&contract, peer.clone(), None, false);

        // First disconnect
        manager.schedule_deferred_removal(&peer);
        time.advance_time(Duration::from_secs(60));

        // Second disconnect before first grace period expires — resets deadline
        manager.schedule_deferred_removal(&peer);

        // Original deadline would have passed, but new one hasn't
        time.advance_time(Duration::from_secs(60));
        let removed = manager.execute_pending_removals();
        assert_eq!(removed, 0, "Second schedule should have reset the deadline");
        assert!(manager.get_peer_interest(&contract, &peer).is_some());

        // Now exceed the second deadline
        time.advance_time(Duration::from_secs(31));
        let removed = manager.execute_pending_removals();
        assert_eq!(removed, 1);
        assert!(manager.get_peer_interest(&contract, &peer).is_none());
    }

    #[test]
    fn test_cancel_deferred_removal_returns_false_when_none_pending() {
        let (manager, _time) = make_manager();
        let peer = make_peer_key(1);

        // No pending removal — cancel should return false
        assert!(!manager.cancel_deferred_removal(&peer));
    }

    /// Regression test: if cancel_deferred_removal runs between the collect phase
    /// and the removal phase of execute_pending_removals, the removal must be
    /// skipped (the peer reconnected). Without the guard on pending_removals.remove(),
    /// interests would be wiped even though the peer is back.
    #[test]
    fn test_execute_skips_removal_if_cancelled_between_collect_and_remove() {
        let (manager, time) = make_manager();
        let contract = make_contract_key(1);
        let peer = make_peer_key(1);

        manager.register_peer_interest(&contract, peer.clone(), None, false);
        manager.schedule_deferred_removal(&peer);

        // Advance past grace period
        time.advance_time(INTEREST_DISCONNECT_GRACE_PERIOD + Duration::from_secs(1));

        // Simulate reconnect cancelling the pending removal before sweep executes
        manager.cancel_deferred_removal(&peer);

        // execute_pending_removals should return 0 — the entry was already cancelled
        let removed = manager.execute_pending_removals();
        assert_eq!(removed, 0);
        assert!(
            manager.get_peer_interest(&contract, &peer).is_some(),
            "Interests must be preserved when peer reconnected before sweep executed"
        );
    }

    /// Verify that summary mismatch detection correctly identifies stale peers
    /// and that only the specific stale peer needs updating (not all subscribers).
    ///
    /// Regression test for #3791: summary mismatch triggered BroadcastStateChange
    /// to ALL subscribers instead of SyncStateToPeer to just the stale peer,
    /// causing O(peers^2) broadcast storms.
    #[test]
    fn test_summary_mismatch_targets_only_stale_peer() {
        let (manager, _time) = make_manager();

        let contract = make_contract_key(1);
        let peer_a = make_peer_key(1);
        let peer_b = make_peer_key(2);
        let peer_c = make_peer_key(3);

        manager.register_local_hosting(&contract);

        // Our state summary
        let our_summary = StateSummary::from(vec![1, 2, 3]);

        // Peer A and C have our current summary (up to date)
        manager.register_peer_interest(&contract, peer_a.clone(), Some(our_summary.clone()), false);
        manager.register_peer_interest(&contract, peer_c.clone(), Some(our_summary.clone()), false);

        // Peer B has an old summary (stale)
        let stale_summary = StateSummary::from(vec![0, 0, 0]);
        manager.register_peer_interest(
            &contract,
            peer_b.clone(),
            Some(stale_summary.clone()),
            false,
        );

        // Use the same stale-detection logic as production (node.rs):
        // zip both Option<StateSummary> and compare bytes.
        let peer_b_summary = manager.get_peer_summary(&contract, &peer_b);
        let is_stale = Some(&our_summary)
            .zip(peer_b_summary.as_ref())
            .is_some_and(|(ours, theirs)| ours.as_ref() != theirs.as_ref());
        assert!(is_stale, "Peer B should be detected as stale");

        // Peers A and C have our current summary and should NOT be stale
        for (label, peer) in [("A", &peer_a), ("C", &peer_c)] {
            let summary = manager.get_peer_summary(&contract, peer);
            let stale = Some(&our_summary)
                .zip(summary.as_ref())
                .is_some_and(|(ours, theirs)| ours.as_ref() != theirs.as_ref());
            assert!(!stale, "Peer {label} should NOT be stale");
        }

        // The fix (#3791): only peer B needs a state sync, not all 3 peers.
        // Before the fix, BroadcastStateChange would send to all 3 peers.
        // After the fix, SyncStateToPeer sends only to peer B.
        let interested_peers = manager.get_interested_peers(&contract);
        assert_eq!(
            interested_peers.len(),
            3,
            "All 3 peers should be interested"
        );

        // Count how many peers actually need syncing
        let stale_count = interested_peers
            .iter()
            .filter(|(pk, _)| {
                let summary = manager.get_peer_summary(&contract, pk);
                summary
                    .as_ref()
                    .map(|s| s.as_ref() != our_summary.as_ref())
                    .unwrap_or(false)
            })
            .count();
        assert_eq!(
            stale_count,
            1,
            "Only 1 peer (B) should need syncing, not all {}",
            interested_peers.len()
        );
    }

    /// Regression test for the PR #4129 add-then-index race in
    /// `InterestManager`.
    ///
    /// Before the fix, `add_local_client` / `register_local_hosting` /
    /// `add_downstream_subscriber` / `register_peer_interest` /
    /// `register_local_interest` released the `local_interests` (or
    /// `interested_peers`) shard guard before calling
    /// `index_contract_hash`. A concurrent `remove_*` for the same
    /// contract could then acquire the guard, decrement the last reason,
    /// run `cleanup_contract_if_no_interest` → `unindex_contract_hash`
    /// (a no-op because we haven't indexed yet), and the deferred index
    /// would leak a zombie entry into `contract_hash_index`.
    ///
    /// Two properties make this race awkward to test:
    ///
    /// 1. The zombie only PERSISTS if the contract sees no further
    ///    activity — a later add re-establishes backing interest, a
    ///    later remove's cleanup unindexes it. A stress test that
    ///    hammers one shared contract therefore continuously heals it.
    /// 2. The racy window (`local_interests` guard drop → deferred
    ///    `index_contract_hash`) is a handful of instructions wide.
    ///
    /// This test addresses both: each ROUND uses a fresh contract and
    /// runs exactly ONE add racing exactly ONE remove. A barrier
    /// releases the adder and remover simultaneously to maximize
    /// overlap. Because there is only one add and one remove, nothing
    /// can heal a zombie once created — it persists to the post-round
    /// check, which reads the three maps directly and calls no
    /// `remove_*` (which would trigger cleanup and heal it).
    ///
    /// Each of the four real add/remove PAIRS is exercised round-robin:
    /// `register_peer_interest`/`remove_peer_interest`,
    /// `register_local_hosting`/`unregister_local_hosting`,
    /// `add_local_client`/`remove_local_client`,
    /// `add_downstream_subscriber`/`remove_downstream_subscriber`. The
    /// fifth fixed site, `register_local_interest`, gets the same
    /// lock-across-index discipline but is NOT raced here: it is dead
    /// code (no workspace caller) with no symmetric remove operation, so
    /// there is no natural pair to race it against. It is structurally
    /// identical to the tested `register_local_hosting` and is guarded
    /// by code review plus the `.claude/rules/ring.md` rule entry.
    ///
    /// The fix holds the shard guard across `index_contract_hash`, so
    /// the racy interleaving cannot occur and no round produces a
    /// zombie.
    #[test]
    fn test_concurrent_add_remove_preserves_hash_index_invariant() {
        use std::sync::{Arc, Barrier, Mutex};
        use std::thread;

        let (manager, _time) = make_manager();
        let manager = Arc::new(manager);

        let rounds: u32 = 120_000;

        // Per-round spec shared with the two worker threads:
        // (contract, which-pair, stop-sentinel).
        let spec: Arc<Mutex<(ContractKey, u32, bool)>> =
            Arc::new(Mutex::new((make_unique_contract_key(0), 0, false)));
        // 3 parties: adder, remover, main.
        let round_start = Arc::new(Barrier::new(3));
        let round_end = Arc::new(Barrier::new(3));

        // Single shared peer key for the peer-interest pair. The remover
        // drains by enumerating `interested_peers` so it needs no key.
        let peer = make_peer_key(0);

        let adder = {
            let manager = Arc::clone(&manager);
            let spec = Arc::clone(&spec);
            let round_start = Arc::clone(&round_start);
            let round_end = Arc::clone(&round_end);
            let peer = peer.clone();
            thread::spawn(move || {
                loop {
                    round_start.wait();
                    let (contract, which, stop) = *spec.lock().unwrap();
                    if stop {
                        break;
                    }
                    match which {
                        0 => {
                            manager.register_peer_interest(&contract, peer.clone(), None, false);
                        }
                        1 => {
                            manager.register_local_hosting(&contract);
                        }
                        2 => {
                            manager.add_local_client(&contract);
                        }
                        _ => {
                            manager.add_downstream_subscriber(&contract);
                        }
                    }
                    round_end.wait();
                }
            })
        };

        let remover = {
            let manager = Arc::clone(&manager);
            let spec = Arc::clone(&spec);
            let round_start = Arc::clone(&round_start);
            let round_end = Arc::clone(&round_end);
            thread::spawn(move || {
                loop {
                    round_start.wait();
                    let (contract, which, stop) = *spec.lock().unwrap();
                    if stop {
                        break;
                    }
                    match which {
                        0 => {
                            let peers: Vec<PeerKey> = manager
                                .interested_peers
                                .get(&contract)
                                .map(|e| e.keys().cloned().collect())
                                .unwrap_or_default();
                            for p in peers {
                                manager.remove_peer_interest(&contract, &p);
                            }
                        }
                        1 => {
                            manager.unregister_local_hosting(&contract);
                        }
                        2 => {
                            manager.remove_local_client(&contract);
                        }
                        _ => {
                            manager.remove_downstream_subscriber(&contract);
                        }
                    }
                    round_end.wait();
                }
            })
        };

        let mut zombies: Vec<(u32, u32)> = Vec::new();
        for round in 0..rounds {
            let contract = make_unique_contract_key(round);
            let which = round % 4;
            *spec.lock().unwrap() = (contract, which, false);

            round_start.wait(); // release adder + remover simultaneously
            round_end.wait(); // both have completed their single op

            // Activity on `contract` has fully stopped — exactly one add
            // and one remove ran, nothing can heal a zombie now. Check
            // the shard-consistency invariant directly, calling no
            // `remove_*` (which would trigger cleanup). A zombie =
            // indexed in `contract_hash_index`, absent from BOTH
            // `local_interests` and `interested_peers`.
            // `lookup_by_hash` returns every contract sharing the 32-bit
            // hash, so check membership of THIS contract specifically —
            // `!is_empty()` would false-positive on a hash collision.
            let in_chi = manager
                .lookup_by_hash(contract_hash(&contract))
                .contains(&contract);
            let in_li = manager.local_interests.contains_key(&contract);
            let in_ip = manager.interested_peers.contains_key(&contract);
            if in_chi && !in_li && !in_ip {
                zombies.push((round, which));
            }
        }

        // Signal both workers to exit, then release them off round_start.
        *spec.lock().unwrap() = (make_unique_contract_key(0), 0, true);
        round_start.wait();
        adder.join().unwrap();
        remover.join().unwrap();

        assert!(
            zombies.is_empty(),
            "{} of {rounds} single-add/single-remove rounds leaked a \
             zombie entry into contract_hash_index (no backing \
             local_interests or interested_peers). This is the PR #4129 \
             race that PR #4171 fixes. First offenders (round, pair): \
             {:?}",
            zombies.len(),
            &zombies[..zombies.len().min(10)]
        );
    }

    /// Regression test for issue #4174: `remove_all_peer_interests` must
    /// preserve the bidirectional invariant
    /// `peer ∈ peer_contracts[peer] ⇔ peer ∈ interested_peers[contract]`
    /// when racing against a concurrent `register_peer_interest`.
    ///
    /// The bug: the old `remove_all_peer_interests` removed the
    /// `peer_contracts[peer]` entry up front, captured a snapshot of the
    /// contract set, then iterated that snapshot and mutated
    /// `interested_peers` directly. A concurrent
    /// `register_peer_interest(C, peer, ..)` for a contract `C` that is
    /// already in the snapshot — running in the window AFTER the up-front
    /// `peer_contracts.remove` but BEFORE the per-contract
    /// `interested_peers[C]` mutation — re-inserts `peer` into BOTH maps.
    /// `remove_all_peer_interests` then strips `peer` from
    /// `interested_peers[C]` (it still has `C` in its stale snapshot) but
    /// the freshly-re-created reverse entry in `peer_contracts[peer]`
    /// survives — leaving a one-sided "ghost": `peer ∈ peer_contracts`
    /// while `peer ∉ interested_peers[C]`.
    ///
    /// The fix delegates per-contract cleanup to `remove_peer_interest`,
    /// which holds the `interested_peers[contract]` shard guard across
    /// the `peer_contracts` update so each removal is atomic against a
    /// concurrent `register_peer_interest`.
    ///
    /// Test design (mirrors
    /// `test_concurrent_add_remove_preserves_hash_index_invariant`):
    /// barrier-synced rounds with a fresh contract per round. CRITICAL —
    /// to reproduce the race the contract must already be in the peer's
    /// `peer_contracts` set when `remove_all_peer_interests` snapshots
    /// it, so each round PRE-REGISTERS the contract on the main thread
    /// before opening the barrier. The two workers then race a
    /// re-`register_peer_interest` (refresh) of that already-registered
    /// contract against `remove_all_peer_interests`. After each round
    /// all activity on the contract has stopped, so the bidirectional
    /// invariant must hold regardless of interleaving — any violation is
    /// a real ghost left behind by the race.
    ///
    /// Sensitivity: with the fix reverted to the racy body, this test
    /// caught the race in 10/10 runs of 200_000 rounds each (the
    /// pre-registration is what makes it reliable — without it the
    /// snapshot never contains the raced contract and the test cannot
    /// see the bug). With the fix applied it passes 10/10.
    #[test]
    fn test_concurrent_remove_all_preserves_bidirectional_invariant() {
        use std::sync::{Arc, Barrier, Mutex};
        use std::thread;

        let (manager, _time) = make_manager();
        let manager = Arc::new(manager);

        let rounds: u32 = 200_000;

        // Per-round spec shared with the two worker threads:
        // (contract, stop-sentinel).
        let spec: Arc<Mutex<(ContractKey, bool)>> =
            Arc::new(Mutex::new((make_unique_contract_key(0), false)));
        // 3 parties: registrar, remover, main.
        let round_start = Arc::new(Barrier::new(3));
        let round_end = Arc::new(Barrier::new(3));

        // Single shared peer key raced across every round.
        let peer = make_peer_key(0);

        // Registrar: re-registers (refreshes) the peer's interest in the
        // round's contract — which the main thread has already
        // registered before the barrier opened.
        let registrar = {
            let manager = Arc::clone(&manager);
            let spec = Arc::clone(&spec);
            let round_start = Arc::clone(&round_start);
            let round_end = Arc::clone(&round_end);
            let peer = peer.clone();
            thread::spawn(move || {
                loop {
                    round_start.wait();
                    let (contract, stop) = *spec.lock().unwrap();
                    if stop {
                        break;
                    }
                    manager.register_peer_interest(&contract, peer.clone(), None, false);
                    round_end.wait();
                }
            })
        };

        // Remover: wipes ALL of the peer's interests, racing the
        // registrar above.
        let remover = {
            let manager = Arc::clone(&manager);
            let spec = Arc::clone(&spec);
            let round_start = Arc::clone(&round_start);
            let round_end = Arc::clone(&round_end);
            let peer = peer.clone();
            thread::spawn(move || {
                loop {
                    round_start.wait();
                    let (_contract, stop) = *spec.lock().unwrap();
                    if stop {
                        break;
                    }
                    manager.remove_all_peer_interests(&peer);
                    round_end.wait();
                }
            })
        };

        let mut ghosts: Vec<u32> = Vec::new();
        for round in 0..rounds {
            let contract = make_unique_contract_key(round);

            // Pre-register the contract BEFORE opening the barrier so it
            // is guaranteed to be in `remove_all_peer_interests`'s
            // snapshot — this is what makes the #4174 race observable.
            manager.register_peer_interest(&contract, peer.clone(), None, false);

            *spec.lock().unwrap() = (contract, false);

            round_start.wait(); // release registrar + remover simultaneously
            round_end.wait(); // both have completed their single op

            // Activity on `contract` has fully stopped. Check the
            // bidirectional invariant directly, without calling any
            // `remove_*` (which would trigger cleanup and mask a
            // ghost). A ghost = `peer` present on exactly one side:
            //   peer ∈ peer_contracts[peer]  XOR  peer ∈ interested_peers[contract]
            let in_peer_contracts = manager
                .peer_contracts
                .get(&peer)
                .map(|e| e.value().contains(&contract))
                .unwrap_or(false);
            let in_interested_peers = manager
                .interested_peers
                .get(&contract)
                .map(|e| e.contains_key(&peer))
                .unwrap_or(false);
            if in_peer_contracts != in_interested_peers {
                ghosts.push(round);
            }

            // Clean slate for the next round: if the registrar won the
            // race the contract may still be registered. Drop it so the
            // peer's contract set does not grow unboundedly (which would
            // slow every later `remove_all_peer_interests` snapshot).
            manager.remove_peer_interest(&contract, &peer);
        }

        // Signal both workers to exit, then release them off round_start.
        *spec.lock().unwrap() = (make_unique_contract_key(0), true);
        round_start.wait();
        registrar.join().unwrap();
        remover.join().unwrap();

        assert!(
            ghosts.is_empty(),
            "{} of {rounds} register/remove-all rounds left a one-sided \
             ghost: `peer` present in exactly one of peer_contracts / \
             interested_peers for the round's contract. This is the \
             issue #4174 bidirectional-consistency race. First offending \
             rounds: {:?}",
            ghosts.len(),
            &ghosts[..ghosts.len().min(10)]
        );
    }

    // ---- Semantic staleness (#4857 secondary finding / summarize storm) ----
    //
    // The InterestSync heartbeat used to decide "is this peer stale?" with a
    // raw byte comparison of `summarize_state` output. A contract whose summary
    // serializes non-deterministically (HashMap/HashSet iteration order,
    // per-process RandomState) produces DIFFERENT summary bytes for the SAME
    // logical state across peers, so the byte compare flagged a fully-converged
    // peer stale and fired a full-state heal every heartbeat — the 2.56M
    // rate-limited `summarize_contract_state` storm observed on the 0.2.102
    // gateway. The fix asks the CONTRACT (via its own `get_state_delta`,
    // surfaced here through the shared delta cache / `cached_staleness_verdict`)
    // whether we actually hold state the peer lacks.

    #[test]
    fn nondeterministic_summary_does_not_flag_converged_peer_stale() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(1);

        // Two summaries of the SAME logical state that serialize to DIFFERENT
        // bytes (models cross-peer HashMap/HashSet iteration-order divergence).
        let ours = StateSummary::from(vec![1u8, 2, 3]);
        let theirs = StateSummary::from(vec![3u8, 2, 1]);

        // Precondition / reproduction: the pre-fix logic was exactly
        // `is_stale = our_bytes != their_bytes`, which flags this converged
        // peer stale and triggers the spurious heal.
        assert_ne!(
            ours.as_ref(),
            theirs.as_ref(),
            "precondition: summaries differ byte-wise (the false-stale trigger)"
        );
        assert!(
            summary_indicates_stale_peer(&ours, &theirs, None),
            "pre-fix byte comparison (no contract verdict) flags the converged \
             peer stale — this is the storm we are reproducing"
        );

        // The contract, asked for the delta of our state against their summary,
        // returns an EMPTY delta: logically converged despite differing bytes.
        // Model it exactly as production does — via the shared delta cache the
        // staleness oracle consults.
        manager.cache_delta(
            &contract,
            theirs.as_ref(),
            ours.as_ref(),
            StateDelta::from(Vec::<u8>::new()),
        );
        let verdict = manager.cached_staleness_verdict(&contract, theirs.as_ref(), ours.as_ref());
        assert_eq!(
            verdict,
            Some(false),
            "an empty cached delta means the contract sees the peer as converged"
        );

        // FIX: byte-differing summaries + empty delta => NOT stale => no heal.
        assert!(
            !summary_indicates_stale_peer(&ours, &theirs, verdict),
            "empty delta must suppress the spurious heal (fixes the storm)"
        );
    }

    #[test]
    fn genuinely_diverged_peer_is_still_flagged_stale() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(2);

        let ours = StateSummary::from(vec![9u8, 9, 9]);
        let theirs = StateSummary::from(vec![1u8]);

        // Contract returns a NON-EMPTY delta: our state holds data theirs lacks.
        manager.cache_delta(
            &contract,
            theirs.as_ref(),
            ours.as_ref(),
            StateDelta::from(vec![42u8]),
        );
        let verdict = manager.cached_staleness_verdict(&contract, theirs.as_ref(), ours.as_ref());
        assert_eq!(
            verdict,
            Some(true),
            "a non-empty delta is a real divergence"
        );

        // A genuine divergence must STILL heal — the fix only removes spurious
        // heals, never a real one.
        assert!(
            summary_indicates_stale_peer(&ours, &theirs, verdict),
            "genuine divergence must still be flagged stale and heal"
        );
    }

    #[test]
    fn identical_summaries_are_never_stale_without_probing() {
        let ours = StateSummary::from(vec![7u8, 7, 7]);
        let theirs = StateSummary::from(vec![7u8, 7, 7]);

        // Byte-identical summaries are trivially converged; the decision is
        // `false` regardless of (indeed, without needing) any delta verdict.
        assert!(!summary_indicates_stale_peer(&ours, &theirs, None));
        assert!(!summary_indicates_stale_peer(&ours, &theirs, Some(true)));
    }

    #[test]
    fn missing_delta_verdict_falls_back_to_byte_comparison() {
        let ours = StateSummary::from(vec![1u8, 2, 3]);
        let theirs_differ = StateSummary::from(vec![3u8, 2, 1]);
        let theirs_same = StateSummary::from(vec![1u8, 2, 3]);

        // When no semantic verdict is available (probe failed/timed out), we
        // preserve the conservative pre-fix behaviour: bytes differ => stale,
        // bytes equal => not stale. This guarantees we never SILENTLY skip a
        // real heal just because the delta probe was unavailable.
        assert!(summary_indicates_stale_peer(&ours, &theirs_differ, None));
        assert!(!summary_indicates_stale_peer(&ours, &theirs_same, None));
    }

    #[test]
    fn cached_staleness_verdict_reports_absence_and_emptiness() {
        let (manager, _time) = make_manager();
        let contract = make_contract_key(3);
        let ours = StateSummary::from(vec![5u8]);
        let theirs = StateSummary::from(vec![6u8]);

        // Not cached yet => no verdict (caller falls back to a contract probe).
        assert_eq!(
            manager.cached_staleness_verdict(&contract, theirs.as_ref(), ours.as_ref()),
            None
        );

        // Empty delta => converged; non-empty => diverged.
        manager.cache_delta(
            &contract,
            theirs.as_ref(),
            ours.as_ref(),
            StateDelta::from(Vec::<u8>::new()),
        );
        assert_eq!(
            manager.cached_staleness_verdict(&contract, theirs.as_ref(), ours.as_ref()),
            Some(false)
        );

        manager.cache_delta(
            &contract,
            theirs.as_ref(),
            ours.as_ref(),
            StateDelta::from(vec![1u8]),
        );
        assert_eq!(
            manager.cached_staleness_verdict(&contract, theirs.as_ref(), ours.as_ref()),
            Some(true)
        );
    }

    // ---- Post-compute efficiency gate (#4923) ------------------------------
    //
    // Production incident: `compute_delta` refused to even ASK the contract
    // for a delta whenever the peer's summary was >= 50% of our state size
    // (the pre-compute `is_delta_efficient` gate), and every caller answers
    // that refusal by sending FULL STATE — which is never smaller than the
    // delta that was declined. On the live network that arm was 41% of ALL
    // wire bytes (87.4% for the hottest contract), flat over time. The gate
    // now runs POST-compute, on the actual delta size. These tests drive the
    // real `compute_delta` against a real `OpManager` whose contract-handler
    // side is a mock responder task, so the whole path (cache lookup →
    // `GetDeltaQuery` → post-compute gate) is exercised.

    /// Build a real `OpManager` backed by a temp-dir `Config` (mirrors
    /// `summarize_delta_cache_tests::build_op_manager`) and spawn a mock
    /// contract handler that answers every `GetDeltaQuery` with
    /// `delta_bytes`, counting the queries it serves. The returned guard
    /// bundle keeps the other channel receivers + task monitor alive for the
    /// whole test (dropping them mid-run would tear down the OpManager's
    /// channels).
    async fn op_manager_with_mock_delta_handler(
        id: &str,
        delta_bytes: Vec<u8>,
    ) -> (
        std::sync::Arc<crate::node::OpManager>,
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
        Box<dyn std::any::Any>,
    ) {
        use crate::contract::ContractHandlerEvent;

        let config_args = crate::config::ConfigArgs {
            id: Some(id.to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");

        let (notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, mut ch_channel, wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, result_router_rx) = tokio::sync::mpsc::channel(100);
        let task_monitor = crate::node::background_task_monitor::BackgroundTaskMonitor::new();

        let op_manager = std::sync::Arc::new(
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

        // The mock contract handler: serve `delta_bytes` for every
        // GetDeltaQuery, exactly as a real handler would after running the
        // contract's `get_state_delta`.
        let queries_served = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = queries_served.clone();
        let responder = tokio::spawn(async move {
            while let Ok((id, ev, _priority)) = ch_channel.recv_from_sender().await {
                if let ContractHandlerEvent::GetDeltaQuery { key, .. } = ev {
                    counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let sent = ch_channel
                        .send_to_sender(
                            id,
                            ContractHandlerEvent::GetDeltaResponse {
                                key,
                                delta: Ok(StateDelta::from(delta_bytes.clone())),
                            },
                        )
                        .await;
                    if sent.is_err() {
                        // The querying side dropped (test teardown) — stop.
                        break;
                    }
                }
            }
        });

        let guards: Box<dyn std::any::Any> = Box::new((
            notification_rx,
            wait_for_event,
            result_router_rx,
            task_monitor,
            responder,
        ));
        (op_manager, queries_served, guards)
    }

    /// THE incident pin (#4923): a peer whose cached summary is large (here
    /// state-sized, so the removed pre-compute gate would refuse outright:
    /// `1000 * 2 >= 1000`) must no longer force a full-state fallback when
    /// the contract's ACTUAL delta is small. Pre-fix this returned
    /// `Err(NotEfficient)` without running any contract code, and the caller
    /// (`broadcast_to_single_peer`) shipped the entire state — 41% of all
    /// network wire bytes in production. Post-fix the delta is computed and
    /// returned.
    #[tokio::test(flavor = "current_thread")]
    async fn oversized_peer_summary_no_longer_forces_full_state_when_delta_is_small() {
        let small_delta = vec![42u8, 43, 44]; // 3 bytes vs a 1000-byte state
        let (op_manager, queries_served, _guards) =
            op_manager_with_mock_delta_handler("post_gate_incident_pin", small_delta.clone()).await;

        let key = make_contract_key(101);
        let our_state_size = 1000usize;
        // State-sized peer summary: the exact shape production saw for the
        // hot contract (their_summary.len() * 2 >= our_state_size).
        let their_summary = StateSummary::from(vec![7u8; 1000]);
        let our_summary = StateSummary::from(vec![1u8, 2, 3]);

        let result = op_manager
            .interest_manager
            .compute_delta(
                &op_manager,
                &key,
                &their_summary,
                &our_summary,
                our_state_size,
            )
            .await;

        let delta = result
            .expect(
                "an oversized peer summary must no longer refuse the delta \
                 pre-compute — the fallback (full state) is never smaller than \
                 the delta being declined (#4923)",
            )
            .expect("the contract returned a non-empty delta");
        assert_eq!(
            delta.as_ref(),
            small_delta.as_slice(),
            "the computed small delta must be handed back verbatim"
        );
        assert_eq!(
            queries_served.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the contract handler must have been consulted exactly once"
        );
        // The result is memoized in the shared delta cache.
        assert!(
            op_manager
                .interest_manager
                .get_cached_delta(&key, their_summary.as_ref(), our_summary.as_ref())
                .is_some(),
            "the computed delta must be cached for subsequent fan-out targets"
        );
    }

    /// The post-compute gate: a delta that comes back NOT smaller than our
    /// full state still yields `NotEfficient` — so the caller's full-state
    /// fallback is taken exactly when it is genuinely optimal. Also pins the
    /// deliberate cache interaction: the oversized delta IS cached (so
    /// `cached_staleness_verdict` still reports genuine divergence and no
    /// WASM re-runs), and a second `compute_delta` call answers from the
    /// cache — same refusal, zero additional contract queries.
    #[tokio::test(flavor = "current_thread")]
    async fn oversized_computed_delta_returns_not_efficient() {
        // Must exceed the state by more than MIN_FULL_STATE_SAVING_BYTES for
        // the switch to full state to be worth making.
        let oversized_delta = vec![9u8; 4 + MIN_FULL_STATE_SAVING_BYTES + 1];
        let (op_manager, queries_served, _guards) =
            op_manager_with_mock_delta_handler("post_gate_oversized_delta", oversized_delta).await;

        let key = make_contract_key(102);
        let our_state_size = 4usize;
        // Small peer summary: the OLD pre-compute gate would have let this
        // through (1 * 2 < 4), so this failure mode is reachable only via the
        // post-compute check.
        let their_summary = StateSummary::from(vec![5u8]);
        let our_summary = StateSummary::from(vec![6u8, 6, 6]);

        for pass in 1..=2u32 {
            let result = op_manager
                .interest_manager
                .compute_delta(
                    &op_manager,
                    &key,
                    &their_summary,
                    &our_summary,
                    our_state_size,
                )
                .await;
            assert_eq!(
                result,
                Err(DeltaUnavailable::NotEfficient {
                    summary_size: their_summary.as_ref().len(),
                    state_size: our_state_size,
                }),
                "pass {pass}: a computed delta >= full state must refuse with \
                 NotEfficient so the caller's full-state fallback is optimal"
            );
        }
        assert_eq!(
            queries_served.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the second call must be served from the delta cache (memoized \
             refusal), not a second WASM run"
        );
        // The oversized delta is cached ON PURPOSE: it is still a genuine
        // divergence, so the staleness machinery must keep reporting "peer is
        // stale" (the fan-out then heals with full state).
        assert_eq!(
            op_manager.interest_manager.cached_staleness_verdict(
                &key,
                their_summary.as_ref(),
                our_summary.as_ref()
            ),
            Some(true),
            "an oversized (non-empty) cached delta must still read as genuine \
             divergence for the staleness verdict"
        );
    }

    /// Boundary pin for the switch margin. A delta merely EQUAL to (or a few
    /// bytes larger than) our state must still be SHIPPED: flipping to full
    /// state there buys nothing and re-creates the #4233 full-state fan-out
    /// shape for every small contract. Only a delta that clears
    /// `state + MIN_FULL_STATE_SAVING_BYTES` refuses.
    ///
    /// The 144-vs-136 case is the real one observed in
    /// `test_summary_first_put_holder_found_ships_delta`: a bare `>=`
    /// comparison abandoned the delta to save 8 bytes and broke both the
    /// summary-first PUT reverse leg and the storm pin.
    #[tokio::test(flavor = "current_thread")]
    async fn delta_slightly_larger_than_state_is_still_shipped() {
        let our_state_size = 136usize;
        let slightly_larger = vec![3u8; 144]; // the observed real-world pair
        let (op_manager, _queries_served, _guards) =
            op_manager_with_mock_delta_handler("post_gate_margin_delta", slightly_larger.clone())
                .await;

        let key = make_contract_key(103);
        let their_summary = StateSummary::from(vec![4u8]);
        let our_summary = StateSummary::from(vec![5u8, 5]);

        let delta = op_manager
            .interest_manager
            .compute_delta(
                &op_manager,
                &key,
                &their_summary,
                &our_summary,
                our_state_size,
            )
            .await
            .expect(
                "a delta only 8 bytes larger than the state must NOT be \
                 refused — switching to full state to save 8 bytes is the \
                 #4233 full-state fan-out shape",
            )
            .expect("the contract returned a non-empty delta");
        assert_eq!(delta.as_ref(), slightly_larger.as_slice());
    }

    /// The exact refusal threshold: `state + MIN_FULL_STATE_SAVING_BYTES` is
    /// the first size that loses. One byte under it must still ship, so an
    /// off-by-one in the margin comparison is caught in both directions.
    #[tokio::test(flavor = "current_thread")]
    async fn delta_at_margin_threshold_refuses_but_one_byte_under_ships() {
        let our_state_size = 100usize;
        let key = make_contract_key(104);
        let their_summary = StateSummary::from(vec![4u8]);
        let our_summary = StateSummary::from(vec![5u8, 5]);

        // One byte UNDER the threshold: still shipped.
        let under = vec![1u8; 100 + MIN_FULL_STATE_SAVING_BYTES - 1];
        let (op_under, _q, _g) =
            op_manager_with_mock_delta_handler("post_gate_margin_under", under).await;
        assert!(
            op_under
                .interest_manager
                .compute_delta(
                    &op_under,
                    &key,
                    &their_summary,
                    &our_summary,
                    our_state_size
                )
                .await
                .is_ok(),
            "one byte under the switch margin must still ship the delta"
        );

        // Exactly AT the threshold: refused.
        let at = vec![1u8; 100 + MIN_FULL_STATE_SAVING_BYTES];
        let (op_at, _q2, _g2) = op_manager_with_mock_delta_handler("post_gate_margin_at", at).await;
        assert_eq!(
            op_at
                .interest_manager
                .compute_delta(&op_at, &key, &their_summary, &our_summary, our_state_size)
                .await,
            Err(DeltaUnavailable::NotEfficient {
                summary_size: their_summary.as_ref().len(),
                state_size: our_state_size,
            }),
            "a delta at state + MIN_FULL_STATE_SAVING_BYTES must refuse"
        );
    }

    /// Converged-peer companion to the incident pin: with the SAME oversized
    /// peer summary the pre-compute gate used to refuse before the contract
    /// could report an EMPTY delta, so a logically-converged peer was
    /// re-flooded with full state. Post-#4923 the empty delta is seen and
    /// `Ok(None)` lets the caller skip the send entirely.
    #[tokio::test(flavor = "current_thread")]
    async fn oversized_peer_summary_with_empty_delta_reports_converged() {
        let (op_manager, queries_served, _guards) =
            op_manager_with_mock_delta_handler("post_gate_empty_delta", Vec::new()).await;

        let key = make_contract_key(103);
        let their_summary = StateSummary::from(vec![8u8; 1000]); // state-sized
        let our_summary = StateSummary::from(vec![4u8, 2]);

        let result = op_manager
            .interest_manager
            .compute_delta(&op_manager, &key, &their_summary, &our_summary, 1000)
            .await;
        assert_eq!(
            result,
            Ok(None),
            "an empty delta behind an oversized peer summary must report \
             converged (skip), not NotEfficient (full-state re-flood)"
        );
        assert_eq!(
            queries_served.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the contract must have been consulted for the verdict"
        );
    }

    // ===== #5155: bounded, rotating full-bytes summary fallback =====

    /// One round of the rotation over `sorted`, resuming after `cursor`.
    /// Returns the ids covered and the new cursor.
    ///
    /// `cursor: None` starts at index 0 here rather than at the random offset
    /// production uses at a cycle boundary. That is deliberate: these tests
    /// pin the WITHIN-cycle contiguity and coverage properties, which must hold
    /// from any starting offset, so the tests below sweep the starts explicitly
    /// instead of sampling them. `summary_window_start_randomises_the_cycle_
    /// boundary` covers the production entry point.
    fn rotation_round(
        sorted: &[ContractKey],
        cursor: Option<ContractInstanceId>,
        limit: usize,
    ) -> (Vec<ContractInstanceId>, Option<ContractInstanceId>) {
        let start = match cursor {
            Some(ref after) => first_index_after(sorted, after),
            None => 0,
        };
        let sent: Vec<ContractInstanceId> = rotation_window_indices(sorted.len(), start, limit)
            .into_iter()
            .map(|i| *sorted[i].id())
            .collect();
        let next = sent.last().copied();
        (sent, next)
    }

    /// `sorted` in the order `get_matching_contracts` produces (ascending by
    /// contract id), which the rotation's binary search depends on.
    fn sorted_keys(seeds: impl IntoIterator<Item = u32>) -> Vec<ContractKey> {
        let mut keys: Vec<ContractKey> = seeds.into_iter().map(make_unique_contract_key).collect();
        keys.sort_by(|a, b| a.id().as_bytes().cmp(b.id().as_bytes()));
        keys
    }

    /// The window never exceeds the limit, never exceeds the set, and wraps
    /// past the end rather than returning a short tail.
    ///
    /// The wrap is the part worth pinning: a window that truncated at the end
    /// of the set would give the tail a smaller share of every cycle than the
    /// head, so the "covered in ceil(n/k) rounds" claim below would be false
    /// for exactly the contracts furthest from the cursor's starting point.
    #[test]
    fn rotation_window_is_bounded_and_wraps() {
        assert!(rotation_window_indices(0, 0, 64).is_empty(), "empty set");
        assert!(rotation_window_indices(10, 0, 0).is_empty(), "zero limit");

        // Limit binds.
        assert_eq!(rotation_window_indices(10, 0, 4), vec![0, 1, 2, 3]);
        // Set size binds.
        assert_eq!(rotation_window_indices(3, 0, 64), vec![0, 1, 2]);
        // Wraps rather than truncating.
        assert_eq!(rotation_window_indices(10, 8, 4), vec![8, 9, 0, 1]);
        // A start past the end (every id below the cursor) restarts at 0
        // instead of producing nothing, which would stall the rotation.
        assert_eq!(rotation_window_indices(4, 4, 2), vec![0, 1]);
        assert_eq!(rotation_window_indices(4, 99, 2), vec![0, 1]);

        for len in [1usize, 2, 7, 64, 65, 266, 2448] {
            for start in [0usize, 1, len / 2, len - 1] {
                let w = rotation_window_indices(len, start, 64);
                assert!(w.len() <= 64, "window exceeded the limit at len={len}");
                assert!(w.len() <= len, "window exceeded the set at len={len}");
                assert!(
                    w.iter().collect::<HashSet<_>>().len() == w.len(),
                    "window repeated an index at len={len} start={start}"
                );
            }
        }
    }

    /// A stable shared set is fully covered within `ceil(n / limit)` rounds.
    ///
    /// This is the convergence claim the bound rests on: bounding the reply
    /// only trades detection LATENCY, never detection itself. If this fails,
    /// some contract is never advertised to that peer at all, which is
    /// permanent silent divergence rather than a slower safety net.
    /// Coverage must hold from ANY starting offset, not just from index 0, and
    /// for set sizes that do not divide evenly by the limit.
    ///
    /// Both conditions matter. Production starts each cycle at a random offset,
    /// so a coverage property that only holds from 0 would not describe it. And
    /// a set size divisible by the limit never produces a short final round,
    /// which is exactly the case where a window that truncated at the end of
    /// the set instead of wrapping would still look correct.
    #[test]
    fn rotation_covers_every_contract_within_ceil_n_over_limit_rounds() {
        const LIMIT: usize = 64;
        for n in [1usize, 5, 63, 64, 65, 100, 128, 266, 2448] {
            let sorted = sorted_keys(0..n as u32);
            let expected: HashSet<ContractInstanceId> =
                sorted.iter().map(|k| *k.id()).collect::<HashSet<_>>();
            let rounds = n.div_ceil(LIMIT);

            // Sweep the starting offsets a random cycle boundary could pick.
            for first in [0usize, 1, n / 3, n / 2, n - 1] {
                let mut covered: HashSet<ContractInstanceId> = HashSet::new();
                // Seed the cursor so round one begins at `first`.
                let mut cursor = if first == 0 {
                    None
                } else {
                    Some(*sorted[first - 1].id())
                };
                for _ in 0..rounds {
                    let (sent, next) = rotation_round(&sorted, cursor, LIMIT);
                    assert!(
                        sent.len() <= LIMIT,
                        "a round exceeded the entry bound at n={n}"
                    );
                    covered.extend(sent);
                    cursor = next;
                }
                assert_eq!(
                    covered, expected,
                    "n={n} starting at {first} was not fully covered in \
                     {rounds} rounds (ceil({n}/{LIMIT}))"
                );
            }
        }
    }

    /// Contracts removed mid-cycle must not cost the rotation its coverage
    /// BOUND: every contract still shared after `ceil(n / limit)` rounds must
    /// have been advertised within those rounds.
    ///
    /// This is the property that justifies bounding the reply at all. The
    /// safety argument is "a divergence goes unnoticed for at most one cycle",
    /// and a cursor that loses entries under churn downgrades that to "at some
    /// point", which is not a bound and not what the change was reviewed on.
    ///
    /// The second half runs the identical removal schedule with an INDEX
    /// cursor. It is not permanently starved — wrapping revisits everything
    /// eventually — but it does miss contracts inside the cycle, which is what
    /// makes the assertion above discriminating rather than true of any cursor.
    #[test]
    fn rotation_does_not_lose_the_coverage_bound_when_contracts_are_removed() {
        const LIMIT: usize = 4;
        const N: usize = 12;
        let rounds = N.div_ceil(LIMIT);
        let full = sorted_keys(0..N as u32);

        // Key-based cursor.
        let mut sorted = full.clone();
        let mut covered: HashSet<ContractInstanceId> = HashSet::new();
        let mut cursor = None;
        for _ in 0..rounds {
            let (sent, next) = rotation_round(&sorted, cursor, LIMIT);
            covered.extend(sent);
            cursor = next;
            // Drop the lowest-sorting contract, i.e. one at or below the
            // cursor — the direction that shifts positions under a cursor
            // that stored one.
            if !sorted.is_empty() {
                sorted.remove(0);
            }
        }
        let survivors: HashSet<ContractInstanceId> = sorted.iter().map(|k| *k.id()).collect();
        let missed: Vec<_> = survivors.difference(&covered).collect();
        assert!(
            missed.is_empty(),
            "key cursor left {} still-shared contract(s) unadvertised within \
             {rounds} rounds — the coverage bound the change is sold on",
            missed.len()
        );

        // The same schedule with an INDEX cursor, as the control.
        let mut sorted = full.clone();
        let mut idx_covered: HashSet<ContractInstanceId> = HashSet::new();
        let mut idx_cursor = 0usize;
        for _ in 0..rounds {
            let w = rotation_window_indices(sorted.len(), idx_cursor, LIMIT);
            for i in &w {
                idx_covered.insert(*sorted[*i].id());
            }
            // Resume at the position after the last one sent. Nothing records
            // WHICH contract that was, which is the whole defect.
            idx_cursor = w.last().map_or(0, |i| i + 1);
            if !sorted.is_empty() {
                sorted.remove(0);
            }
        }
        let idx_survivors: HashSet<ContractInstanceId> = sorted.iter().map(|k| *k.id()).collect();
        assert!(
            !idx_survivors.is_subset(&idx_covered),
            "premise of this test: under this removal schedule an index cursor \
             is supposed to miss a contract inside the cycle. If it no longer \
             does, the scenario stopped discriminating between the two designs \
             and the assertion above proves nothing about the key cursor."
        );
    }

    /// A contract added mid-cycle is picked up rather than waiting behind a
    /// cursor that has already passed its position.
    ///
    /// Insertion ABOVE the cursor lands in the very next window; insertion
    /// BELOW it is covered when the rotation wraps. Both are bounded, which is
    /// the property that matters — neither is skipped indefinitely.
    #[test]
    fn rotation_picks_up_contracts_added_mid_cycle() {
        const LIMIT: usize = 4;
        let mut sorted = sorted_keys(0..12);
        let mut cursor = None;
        // Two rounds in, so the cursor sits in the middle of the set.
        for _ in 0..2 {
            let (_, next) = rotation_round(&sorted, cursor, LIMIT);
            cursor = next;
        }

        // Add contracts on both sides of the cursor.
        sorted = sorted_keys((0..12).chain(100..112));
        let added: HashSet<ContractInstanceId> = sorted_keys(100..112)
            .iter()
            .map(|k| *k.id())
            .collect::<HashSet<_>>();

        let mut covered: HashSet<ContractInstanceId> = HashSet::new();
        let rounds = sorted.len().div_ceil(LIMIT);
        for _ in 0..rounds {
            let (sent, next) = rotation_round(&sorted, cursor, LIMIT);
            covered.extend(sent);
            cursor = next;
        }
        let missed: Vec<_> = added.difference(&covered).collect();
        assert!(
            missed.is_empty(),
            "{} newly added contract(s) were not covered within one full cycle",
            missed.len()
        );
    }

    /// `first_index_after` resumes correctly when the cursor's own contract is
    /// the one that was removed — the cursor is compared as bytes, not looked
    /// up, so a missing id still orders against the rest.
    #[test]
    fn first_index_after_handles_a_removed_cursor() {
        let sorted = sorted_keys(0..8);
        let cursor = *sorted[3].id();

        assert_eq!(
            first_index_after(&sorted, &cursor),
            4,
            "with the cursor present, resume at the next contract"
        );

        let mut without = sorted.clone();
        without.remove(3);
        let resumed = first_index_after(&without, &cursor);
        assert_eq!(
            *without[resumed].id(),
            *sorted[4].id(),
            "with the cursor's own contract gone, resume at the SAME successor \
             rather than stepping over it"
        );

        // Cursor at the end: signals a completed cycle to the caller, which
        // restarts at a random offset rather than at 0.
        let beyond = *sorted[7].id();
        assert_eq!(first_index_after(&sorted, &beyond), sorted.len());
    }

    /// Mid-cycle the stored cursor round-trips and resumes deterministically,
    /// and cursors do not leak between peers.
    #[test]
    fn summary_cursor_round_trips_and_resumes_mid_cycle() {
        let (mgr, _clock) = make_manager();
        let peer = make_peer_key(1);
        let sorted = sorted_keys(0..8);

        assert_eq!(mgr.peek_summary_cursor(&peer), None);

        mgr.seed_summary_cursor(&peer, *sorted[2].id(), 1, sorted.len());
        assert_eq!(mgr.peek_summary_cursor(&peer), Some(*sorted[2].id()));
        assert_eq!(
            mgr.begin_summary_window(&peer, &sorted),
            3,
            "mid-cycle the resume point must be exactly after the last id sent"
        );

        // Cursors are per peer: one peer's progress must not advance another's.
        let other = make_peer_key(2);
        mgr.seed_summary_cursor(&other, *sorted[6].id(), 1, sorted.len());
        assert_eq!(mgr.begin_summary_window(&peer, &sorted), 3);
        assert_eq!(mgr.begin_summary_window(&other, &sorted), 7);

        // An empty shared set has no valid offset; it must not panic or draw.
        assert_eq!(mgr.begin_summary_window(&peer, &[]), 0);
    }

    /// At a CYCLE BOUNDARY the start is random, not a fixed 0.
    ///
    /// A boundary is reached with no cursor (first reply, our own restart, LRU
    /// eviction) or once a cycle has genuinely completed. Restarting at 0 every
    /// time would re-send the head of the set and starve the tail for any peer
    /// that keeps returning to a boundary, which is the failure
    /// `emit_stale_peer_syncs` and the `SummaryDigests` arm both already rotate
    /// to avoid.
    ///
    /// Note what this test does NOT claim any more: a cursor sitting on the
    /// highest id is a mid-cycle WRAP, not a boundary. That case moved to
    /// `a_window_ending_on_the_highest_id_wraps_instead_of_re_randomising`,
    /// where it is asserted to be deterministic. Reading it as a boundary was
    /// #5181.
    #[test]
    fn summary_window_start_randomises_the_cycle_boundary() {
        let (mgr, _clock) = make_manager();
        let sorted = sorted_keys(0..64);

        // No cursor: many draws, all in range, and not all the same value.
        let mut seen = HashSet::new();
        for i in 0..40u32 {
            let peer = make_unique_peer_key(9200 + i);
            let start = mgr.begin_summary_window(&peer, &sorted);
            assert!(start < sorted.len(), "start {start} out of range");
            seen.insert(start);
        }
        assert!(
            seen.len() > 1,
            "a missing cursor must not always restart at the same offset — 40 \
             draws over 64 contracts all landed on {seen:?}"
        );

        // A COMPLETED cycle is the other boundary, and is also randomised.
        let peer = make_unique_peer_key(9300);
        let mut seen_completed = HashSet::new();
        for _ in 0..40 {
            // A whole cycle's worth of entries covered: genuinely finished.
            mgr.seed_summary_cursor(
                &peer,
                *sorted[sorted.len() - 1].id(),
                sorted.len(),
                sorted.len(),
            );
            seen_completed.insert(mgr.begin_summary_window(&peer, &sorted));
        }
        assert!(
            seen_completed.iter().all(|s| *s < sorted.len()),
            "completed-cycle start out of range"
        );
        assert!(
            seen_completed.len() > 1,
            "a COMPLETED cycle must restart at a random offset, not \
             deterministically at 0 — got {seen_completed:?}"
        );
    }

    /// #5181 regression: a window ending exactly on the highest id has WRAPPED,
    /// not finished, so the next window must continue at index 0.
    ///
    /// `first_index_after` returns `sorted.len()` both for a cursor genuinely
    /// past the end and for one sitting ON the last id. The pre-fix code read
    /// the second as a cycle boundary and drew a fresh random origin partway
    /// through a cycle, breaking the contiguity `ceil(len / limit)` depends on.
    ///
    /// Constructed directly over several set sizes rather than waiting for the
    /// ~1-in-`limit` chance that produced the original flake.
    #[test]
    fn a_window_ending_on_the_highest_id_wraps_instead_of_re_randomising() {
        let (mgr, _clock) = make_manager();

        for len in [2usize, 3, 5, 8, 16, 33, 64] {
            let sorted = sorted_keys(0..len as u32);
            let peer = make_unique_peer_key(9400 + len as u32);

            // Mid-cycle by construction: one entry covered out of `len`, and
            // the cursor parked on the highest id in the set.
            mgr.seed_summary_cursor(&peer, *sorted[len - 1].id(), 1, len);

            // Deterministic: assert over repeats so a lucky random draw of 0
            // cannot be mistaken for a correct wrap.
            for _ in 0..8 {
                assert_eq!(
                    mgr.begin_summary_window(&peer, &sorted),
                    0,
                    "len={len}: a cursor on the highest id is a mid-cycle WRAP \
                     and must resume at 0, not re-randomise (#5181)"
                );
            }
        }
    }

    /// The real API, driven end to end, covers every contract from every
    /// possible origin within `ceil(len / limit)` rounds.
    ///
    /// Drives `begin_summary_window` and `record_summary_cursor` rather than
    /// the pure helpers. That matters: the pre-existing
    /// `rotation_covers_every_contract_within_ceil_n_over_limit_rounds` stayed
    /// green through this entire bug because it drives the helpers with a
    /// test-local resume rule that wraps on its own, and the defect lived in
    /// the resume decision BETWEEN them.
    #[test]
    fn the_real_api_covers_every_contract_from_every_origin() {
        for (len, limit) in [(8usize, 3usize), (10, 5), (16, 4), (33, 8), (64, 64)] {
            let sorted = sorted_keys(0..len as u32);
            let rounds = len.div_ceil(limit);

            for origin in 0..len {
                let (mgr, _clock) = make_manager();
                let peer = make_unique_peer_key(9500 + origin as u32);
                mgr.seed_summary_cursor_at_origin(&peer, &sorted, origin);

                let mut covered = HashSet::new();
                for _ in 0..rounds {
                    let start = mgr.begin_summary_window(&peer, &sorted);
                    let window = rotation_window_indices(len, start, limit);
                    assert!(!window.is_empty(), "empty window");
                    for &i in &window {
                        covered.insert(i);
                    }
                    let last = *sorted[*window.last().expect("non-empty")].id();
                    mgr.record_summary_cursor(&peer, last, window.len(), &sorted);
                }

                assert_eq!(
                    covered.len(),
                    len,
                    "len={len} limit={limit} origin={origin}: {} of {len} \
                     contracts covered in {rounds} rounds",
                    covered.len()
                );
            }
        }
    }

    /// The boundary is ATOMIC: drawing an origin publishes it, so a second
    /// reply that arrives before the first records resumes from the SAME
    /// origin instead of drawing its own.
    ///
    /// Without this, two concurrent replies from one peer both see no cursor,
    /// draw different origins, and have both entry counts charged to one cycle
    /// for two non-contiguous windows — the count running ahead of the ground
    /// covered, which is #5181's own failure class.
    ///
    /// Repeated so a coincidental agreement between two independent draws
    /// (~1/len) cannot pass for the published-origin property.
    #[test]
    fn a_published_boundary_makes_a_second_reader_agree_on_the_origin() {
        let sorted = sorted_keys(0..64);
        for i in 0..40u32 {
            let (mgr, _clock) = make_manager();
            let peer = make_unique_peer_key(9600 + i);
            let first = mgr.begin_summary_window(&peer, &sorted);
            let second = mgr.begin_summary_window(&peer, &sorted);
            assert_eq!(
                first, second,
                "a second reader with no record in between must resume from the \
                 PUBLISHED origin, not draw its own"
            );
        }
    }

    /// A record is accepted only when it advances the cycle by exactly the
    /// number of entries it sent, measured circularly from the previous
    /// position.
    ///
    /// Each case is one of the traps a coverage assertion passes under, so
    /// none of them would be caught by the sweep above.
    #[test]
    fn records_must_advance_the_cycle_and_forward_is_circular() {
        let sorted = sorted_keys(0..40);
        let len = sorted.len();

        // 1. A well-formed round is accepted and charged exactly.
        {
            let (mgr, _clock) = make_manager();
            let peer = make_peer_key(1);
            mgr.seed_summary_cursor_at_origin(&peer, &sorted, 10);
            mgr.record_summary_cursor(&peer, *sorted[13].id(), 4, &sorted);
            let c = mgr.peek_summary_cursor_state(&peer).expect("cursor");
            assert_eq!(c.advertised_in_cycle, 4, "a well-formed round is charged");
            assert_eq!(c.last_sent, *sorted[13].id());
        }

        // 2. CIRCULAR, not linear: a window that wraps past the highest id ends
        // on an id that sorts BELOW the previous one. A linear test calls that
        // a rewind and rejects a legitimate round.
        {
            let (mgr, _clock) = make_manager();
            let peer = make_peer_key(2);
            mgr.seed_summary_cursor_at_origin(&peer, &sorted, 38);
            // 4 entries from 38: 38, 39, 0, 1 -> last is index 1.
            mgr.record_summary_cursor(&peer, *sorted[1].id(), 4, &sorted);
            let c = mgr.peek_summary_cursor_state(&peer).expect("cursor");
            assert_eq!(
                c.advertised_in_cycle, 4,
                "a wrapping window is well-formed and must be accepted"
            );
        }

        // 3. A whole-set round mid-cycle lands back on its own predecessor, so
        // the circular advance is 0 — and `entries_sent % len` is also 0. It
        // must be ACCEPTED. An `advance == 0` rejection wedges the cursor here.
        {
            let (mgr, _clock) = make_manager();
            let peer = make_peer_key(3);
            mgr.seed_summary_cursor_at_origin(&peer, &sorted, 7);
            mgr.record_summary_cursor(&peer, *sorted[6].id(), len, &sorted);
            let c = mgr.peek_summary_cursor_state(&peer).expect("cursor");
            assert_eq!(
                c.advertised_in_cycle, len,
                "a whole-set round advances by len, which is 0 mod len, and \
                 must be accepted rather than rejected as non-advancing"
            );
        }

        // 4. A STALE record is discarded: it would both double-charge the cycle
        // and rewind `last_sent` so covered ground is re-sent.
        {
            let (mgr, _clock) = make_manager();
            let peer = make_peer_key(4);
            mgr.seed_summary_cursor_at_origin(&peer, &sorted, 0);
            mgr.record_summary_cursor(&peer, *sorted[7].id(), 8, &sorted);
            let before = mgr.peek_summary_cursor_state(&peer).expect("cursor");
            // A slow reply carrying the FIRST window, recording second.
            mgr.record_summary_cursor(&peer, *sorted[3].id(), 4, &sorted);
            let after = mgr.peek_summary_cursor_state(&peer).expect("cursor");
            assert_eq!(
                (after.last_sent, after.advertised_in_cycle, after.cycle_len),
                (
                    before.last_sent,
                    before.advertised_in_cycle,
                    before.cycle_len
                ),
                "a stale record must be discarded: charging it double-counts \
                 the cycle AND rewinding re-sends ground already covered"
            );
            assert_eq!(
                after.consecutive_rejections, 1,
                "the discard must be counted, so a RUN of them can break the wedge"
            );
            assert_eq!(mgr.summary_cursor_rejections(), 1);
        }

        // 5. A DUPLICATE of the round just recorded covers no new distance and
        // is discarded by the same rule — no separate special case needed.
        {
            let (mgr, _clock) = make_manager();
            let peer = make_peer_key(5);
            mgr.seed_summary_cursor_at_origin(&peer, &sorted, 20);
            mgr.record_summary_cursor(&peer, *sorted[23].id(), 4, &sorted);
            let before = mgr.peek_summary_cursor_state(&peer).expect("cursor");
            mgr.record_summary_cursor(&peer, *sorted[23].id(), 4, &sorted);
            let after = mgr.peek_summary_cursor_state(&peer).expect("cursor");
            assert_eq!(
                (after.last_sent, after.advertised_in_cycle),
                (before.last_sent, before.advertised_in_cycle),
                "a duplicate round must not be charged twice"
            );
        }

        // 6. A single-entry set: every round is a whole-set round.
        {
            let solo = sorted_keys(0..1);
            let (mgr, _clock) = make_manager();
            let peer = make_peer_key(6);
            mgr.seed_summary_cursor_at_origin(&peer, &solo, 0);
            mgr.record_summary_cursor(&peer, *solo[0].id(), 1, &solo);
            let c = mgr.peek_summary_cursor_state(&peer).expect("cursor");
            assert_eq!(c.advertised_in_cycle, 1, "len=1 must not wedge");
            // ...and the completed cycle re-randomises (trivially, to 0).
            assert_eq!(mgr.begin_summary_window(&peer, &solo), 0);
        }
    }

    /// Churn inside the arc already swept must not read as a stale record.
    ///
    /// The window is built and the cursor recorded against the SAME snapshot
    /// for one reply, and the window is chosen by index in that snapshot
    /// starting at the resume position, so insertions shift both positions
    /// together and the advance is still exactly the entry count.
    #[test]
    fn churn_inside_the_swept_arc_does_not_look_like_a_stale_record() {
        let (mgr, _clock) = make_manager();
        let peer = make_peer_key(1);

        // Round one against a 20-contract set.
        let first = sorted_keys(0..20);
        mgr.seed_summary_cursor_at_origin(&peer, &first, 5);
        let start = mgr.begin_summary_window(&peer, &first);
        let window = rotation_window_indices(first.len(), start, 4);
        let last = *first[*window.last().expect("non-empty")].id();
        mgr.record_summary_cursor(&peer, last, window.len(), &first);
        assert_eq!(mgr.summary_cursor_rejections(), 0);

        // The set grows: ids interleave both below and above the cursor.
        let grown = sorted_keys(0..40);
        let start2 = mgr.begin_summary_window(&peer, &grown);
        let window2 = rotation_window_indices(grown.len(), start2, 4);
        let last2 = *grown[*window2.last().expect("non-empty")].id();
        mgr.record_summary_cursor(&peer, last2, window2.len(), &grown);

        assert_eq!(
            mgr.summary_cursor_rejections(),
            0,
            "churn between rounds must not make a well-formed round look stale"
        );
        let c = mgr.peek_summary_cursor_state(&peer).expect("cursor");
        assert_eq!(c.last_sent, last2, "the round must have been recorded");
    }

    /// A peer that shrinks the shared set must NOT be able to pin our window.
    ///
    /// The peer chooses `sorted` — it is the intersection with the hashes it
    /// advertised — so if cycle completion were measured against the CURRENT
    /// length, alternating a single-hash `Interests` with a full one would end
    /// our cycle on demand and re-seed the rotation from an id the peer picked.
    /// Every full round would then begin at the same index and everything past
    /// the first window would go unadvertised indefinitely.
    ///
    /// That is not a theoretical concern about a hostile peer: it is what the
    /// first version of this fix did, and it was strictly WORSE than the #5181
    /// bug it replaced. Pre-#5181 the same alternation hit a boundary and drew
    /// a random offset, so coverage was coupon-collector but complete. Trading
    /// a random, self-correcting failure for a deterministic, permanent one is
    /// not a fix. Completion is measured against `SummaryCursor::cycle_len`,
    /// captured when the cycle began, which the peer cannot move.
    #[test]
    fn a_peer_that_shrinks_the_shared_set_cannot_pin_the_window() {
        let (mgr, _clock) = make_manager();
        let peer = make_peer_key(1);
        let full = sorted_keys(0..64);
        let pinned = vec![full[63]];

        let mut full_round_starts = HashSet::new();
        let mut covered = HashSet::new();
        for _ in 0..20 {
            // The peer advertises just its highest-id contract.
            let s1 = mgr.begin_summary_window(&peer, &pinned);
            let w1 = rotation_window_indices(pinned.len(), s1, 64);
            mgr.record_summary_cursor(
                &peer,
                *pinned[*w1.last().expect("non-empty")].id(),
                w1.len(),
                &pinned,
            );

            // Then the full set. The start must MOVE across rounds, and the
            // union must eventually reach every contract.
            let s2 = mgr.begin_summary_window(&peer, &full);
            full_round_starts.insert(s2);
            let w2 = rotation_window_indices(full.len(), s2, 8);
            for &i in &w2 {
                covered.insert(i);
            }
            mgr.record_summary_cursor(
                &peer,
                *full[*w2.last().expect("non-empty")].id(),
                w2.len(),
                &full,
            );
        }

        assert!(
            full_round_starts.len() > 1,
            "a peer that alternates a one-hash Interests with a full one must \
             not pin the full-round start: 20 rounds all began at {:?}",
            full_round_starts
        );
        assert_eq!(
            covered.len(),
            full.len(),
            "20 rounds of 8 must still cover all {} contracts; covered {}",
            full.len(),
            covered.len()
        );
        assert!(
            mgr.summary_cursor_rejections() > 0,
            "the one-hash rounds must be IGNORED by the frame guard rather than \
             dragging the cursor; if none were, the guard is not firing and the \
             coverage above is passing for some other reason"
        );
    }

    /// An ORDINARY shrink — the shared set losing an element to churn — must
    /// pass the frame guard.
    ///
    /// `sorted` is our interest index intersected with the hashes the peer
    /// advertised, and both sides churn: interest entries carry a 20-minute TTL
    /// and are swept every minute. A set one element below the cycle frame is
    /// therefore routine, and the guard's earlier `len < cycle_len` form
    /// rejected it outright.
    ///
    /// The cost of that was bandwidth, which is the scarce resource this whole
    /// rotation exists to ration (#5153): a rejected round leaves the cursor
    /// parked, so the NEXT round re-sends a byte-identical window. Measured
    /// here, the un-narrowed guard needs 6 rounds and 3 rejections where the
    /// narrowed one needs 4 and none — a 50% surcharge on ordinary churn, for
    /// no coverage gain.
    ///
    /// Deliberately NOT an alternation between a full set and a tiny one: that
    /// shape is `a_peer_that_shrinks_the_shared_set_cannot_pin_the_window` and
    /// `probe_peer_pins_window_with_a_set_larger_than_the_limit`. The existing
    /// churn test only ever GROWS the set (20 -> 40), which is why this bug had
    /// no coverage.
    #[test]
    fn an_ordinary_shrink_is_not_rejected() {
        const LEN: usize = 200;
        const LIMIT: usize = 64;
        const DROPPED: usize = 100;

        let full = sorted_keys(0..LEN as u32);
        // One contract drops out of the intersection on alternate rounds.
        let dipped: Vec<ContractKey> = full
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != DROPPED)
            .map(|(_, k)| *k)
            .collect();
        let always_present: HashSet<ContractInstanceId> = dipped.iter().map(|k| *k.id()).collect();

        let (mgr, _clock) = make_manager();
        let peer = make_peer_key(1);
        mgr.seed_summary_cursor_at_origin(&peer, &full, 0);

        let mut covered: HashSet<ContractInstanceId> = HashSet::new();
        let mut rounds = 0usize;
        while !always_present.is_subset(&covered) && rounds < 20 {
            let set: &[ContractKey] = if rounds % 2 == 1 { &dipped } else { &full };
            let start = mgr.begin_summary_window(&peer, set);
            let window = rotation_window_indices(set.len(), start, LIMIT);
            assert!(!window.is_empty(), "empty window on round {rounds}");
            for &i in &window {
                covered.insert(*set[i].id());
            }
            let last = *set[*window.last().expect("non-empty")].id();
            mgr.record_summary_cursor(&peer, last, window.len(), set);
            rounds += 1;
        }

        assert_eq!(
            rounds,
            LEN.div_ceil(LIMIT),
            "a set dipping by one element must still cover its {} stable \
             contracts in ceil({LEN}/{LIMIT}) rounds; took {rounds}",
            always_present.len(),
        );
        assert_eq!(
            mgr.summary_cursor_rejections(),
            0,
            "ordinary churn must not be rejected: a rejected round parks the \
             cursor and the next round re-sends a byte-identical window"
        );
    }

    /// The peer must not be able to drive the rotation through the REJECTION
    /// ESCAPE HATCH.
    ///
    /// The hatch exists for a caller-side defect that makes every record
    /// ill-formed; after `MAX_CONSECUTIVE_CURSOR_REJECTIONS` it abandons the
    /// cursor and draws a fresh random origin. A peer that can force rejections
    /// on demand can therefore force a boundary on demand, and the boundary is
    /// framed against whatever it is advertising AT THAT MOMENT — a one-hash
    /// `Interests` gives a cycle of length one, which completes on its very
    /// next round.
    ///
    /// That is survivable only because the boundary draws a RANDOM origin: the
    /// peer gets to choose WHEN we re-originate, but not WHERE. If the boundary
    /// ever becomes deterministic, this is a second door to the steering that
    /// `a_peer_that_shrinks_the_shared_set_cannot_pin_the_window` closes, and
    /// this test is what notices.
    ///
    /// The alternation is deliberately LONGER than that test's: one full round
    /// per `MAX_CONSECUTIVE_CURSOR_REJECTIONS + 1` one-hash rounds, so the
    /// hatch has room to fire between full rounds. The existing test alternates
    /// one for one, so a full round always resets the count first and the hatch
    /// is never reached.
    #[test]
    fn a_peer_cannot_drive_the_rotation_through_the_rejection_escape_hatch() {
        const LIMIT: usize = 8;
        let (mgr, _clock) = make_manager();
        let peer = make_peer_key(1);
        let full = sorted_keys(0..64);
        let pinned = vec![full[63]];

        let mut full_round_starts = HashSet::new();
        let mut covered = HashSet::new();
        for _ in 0..20 {
            // Enough one-hash rounds to reach the hatch.
            for _ in 0..=MAX_CONSECUTIVE_CURSOR_REJECTIONS {
                let s = mgr.begin_summary_window(&peer, &pinned);
                let w = rotation_window_indices(pinned.len(), s, LIMIT);
                mgr.record_summary_cursor(
                    &peer,
                    *pinned[*w.last().expect("non-empty")].id(),
                    w.len(),
                    &pinned,
                );
            }

            let s = mgr.begin_summary_window(&peer, &full);
            full_round_starts.insert(s);
            let w = rotation_window_indices(full.len(), s, LIMIT);
            for &i in &w {
                covered.insert(i);
            }
            mgr.record_summary_cursor(
                &peer,
                *full[*w.last().expect("non-empty")].id(),
                w.len(),
                &full,
            );
        }

        assert!(
            full_round_starts.len() > 1,
            "a peer that spends {} one-hash rounds between full ones must not \
             pin the full-round start: 20 full rounds all began at {:?}",
            MAX_CONSECUTIVE_CURSOR_REJECTIONS as usize + 1,
            full_round_starts
        );
    }

    /// A round covering the WHOLE of a set that is NOT a material shrink must
    /// not move the cursor.
    ///
    /// The two clauses of the frame guard cover different cases and neither
    /// implies the other; this pins the one the material-shrink clause misses.
    /// A set at 136 of a 200 frame is well over half, so
    /// `len * 2 < cycle_len` does not fire — but if the round sends the WHOLE
    /// of it, the advance check below is VACUOUS: a full-set round wraps to
    /// where it began, so its circular advance is `0` and `entries_sent % len`
    /// is `0` too, and any last id the peer arranges passes. The window ends on
    /// the entry cyclically BEFORE its start — the greatest advertised id at or
    /// below the cursor — so by advertising exactly one low id the peer names
    /// where `last_sent` lands.
    ///
    /// # What this test deliberately does NOT claim
    ///
    /// It asserts the record is not APPLIED, not that the peer is thereby
    /// unable to pin the rotation. Measured: with this clause removed the
    /// attack still fails to pin, because the accepted 136-entry round drives
    /// the cycle to completion and the redraw scatters the origin (starts over
    /// 20 rounds: 19 distinct values, coverage 200/200). The general defence is
    /// the redraw — see [`InterestManager::begin_summary_window`]. What this
    /// clause buys is narrower and still worth having: we do not apply a record
    /// whose only check cannot fail. An end-to-end pin assertion here would be
    /// claiming more than the mechanism delivers, and would pass for the wrong
    /// reason.
    #[test]
    fn a_whole_set_round_is_rejected_even_when_the_shrink_is_not_material() {
        const FRAME: usize = 200;
        let full = sorted_keys(0..FRAME as u32);

        // One id below the cursor, everything else above it: 136 of 200, so
        // `len * 2 < cycle_len` is false (272 >= 200) and only the whole-set
        // clause can catch this.
        let attack: Vec<ContractKey> = std::iter::once(full[0])
            .chain(full[65..].iter().copied())
            .collect();
        assert_eq!(attack.len(), 136);
        assert!(
            attack.len() * 2 >= FRAME,
            "the point of this test is a shrink the material clause ignores"
        );

        let (mgr, _clock) = make_manager();
        let peer = make_peer_key(1);
        mgr.seed_summary_cursor_at_origin(&peer, &full, 0);

        // One honest round, so there is a real cursor to drag.
        let s = mgr.begin_summary_window(&peer, &full);
        let w = rotation_window_indices(full.len(), s, 64);
        mgr.record_summary_cursor(
            &peer,
            *full[*w.last().expect("non-empty")].id(),
            w.len(),
            &full,
        );
        let before = mgr.peek_summary_cursor(&peer).expect("cursor");

        // The whole advertised set in one round.
        let sa = mgr.begin_summary_window(&peer, &attack);
        let wa = rotation_window_indices(attack.len(), sa, FRAME);
        assert_eq!(wa.len(), attack.len(), "the round must cover the whole set");
        let last = *attack[*wa.last().expect("non-empty")].id();
        assert_ne!(
            last, before,
            "the attack is only meaningful if the whole-set round ends on a \
             DIFFERENT id than the cursor already holds"
        );
        mgr.record_summary_cursor(&peer, last, wa.len(), &attack);

        assert_eq!(
            mgr.peek_summary_cursor(&peer).expect("cursor"),
            before,
            "a round covering the whole of a smaller set must not move the \
             cursor: its circular advance is 0 whatever last id it names, so \
             the advance check cannot reject it"
        );
        assert!(
            mgr.summary_cursor_rejections() > 0,
            "the whole-set round must be counted as a rejection"
        );
    }

    /// The HONEST revisit bound is two cycles, not one.
    ///
    /// This is the figure the rotation may be sold on, and it is weaker than
    /// the within-cycle coverage bound it is easy to confuse it with. A cycle
    /// covers a stable set in `ceil(len / limit)` rounds — that is
    /// `rotation_covers_every_contract_within_ceil_n_over_limit_rounds`. But
    /// each completed cycle draws a FRESH random origin (see
    /// [`InterestManager::begin_summary_window`] for why that redraw is
    /// load-bearing against steering), so a contract covered early in one cycle
    /// and late in the next waits up to `2 * ceil(len / limit) - 1` rounds.
    ///
    /// Pinning the honest figure is the point. An earlier revision of this test
    /// asserted the single-cycle bound and passed only because it ran exactly
    /// ONE cycle; `the_real_api_covers_every_contract_from_every_origin` has
    /// the same blind spot by construction. Tightening this to
    /// `ceil(len / limit)` requires a cursor that is not resolved through the
    /// peer's set at all (#5313) — until then, a test asserting the tighter
    /// bound is asserting something the code does not do.
    #[test]
    fn the_revisit_gap_spans_at_most_two_cycles() {
        for (len, limit) in [(200usize, 64usize), (40, 8), (33, 8), (17, 4)] {
            let sorted = sorted_keys(0..len as u32);
            let cycle = len.div_ceil(limit);
            let bound = 2 * cycle - 1;
            let rounds = cycle * 12;

            for origin in [0usize, 1, len / 3, len / 2, len - 1] {
                let (mgr, _clock) = make_manager();
                let peer = make_unique_peer_key(9900 + origin as u32);
                mgr.seed_summary_cursor_at_origin(&peer, &sorted, origin);

                let mut last_seen: Vec<Option<usize>> = vec![None; len];
                let mut worst = 0usize;
                let mut worst_at = (0usize, 0usize);
                for r in 0..rounds {
                    let start = mgr.begin_summary_window(&peer, &sorted);
                    let window = rotation_window_indices(len, start, limit);
                    assert!(!window.is_empty(), "empty window");
                    for &i in &window {
                        if let Some(prev) = last_seen[i] {
                            if r - prev > worst {
                                worst = r - prev;
                                worst_at = (i, r);
                            }
                        }
                        last_seen[i] = Some(r);
                    }
                    let last = *sorted[*window.last().expect("non-empty")].id();
                    mgr.record_summary_cursor(&peer, last, window.len(), &sorted);
                }

                assert!(
                    last_seen.iter().all(Option::is_some),
                    "len={len} limit={limit} origin={origin}: some contract was \
                     never advertised in {rounds} rounds"
                );
                assert!(
                    worst <= bound,
                    "len={len} limit={limit} origin={origin}: contract {} went \
                     {worst} rounds without being advertised (bound {bound}), \
                     last at round {}",
                    worst_at.0,
                    worst_at.1
                );
            }
        }
    }

    /// A cycle COMPLETES and then re-randomises, so the anti-starvation redraw
    /// keeps firing.
    ///
    /// Pins `advertised_in_cycle` ACCUMULATING across rounds. Replacing the
    /// `saturating_add` with a bare assignment leaves every other test in this
    /// module green while cycles never complete for `limit < len`, so the
    /// boundary redraw never fires again and tail starvation returns silently.
    #[test]
    fn a_cycle_completes_and_then_re_randomises() {
        let sorted = sorted_keys(0..40);
        let limit = 8usize;
        let rounds = sorted.len().div_ceil(limit);

        let mut second_cycle_starts = HashSet::new();
        for i in 0..40u32 {
            let (mgr, _clock) = make_manager();
            let peer = make_unique_peer_key(9700 + i);
            mgr.seed_summary_cursor_at_origin(&peer, &sorted, 3);

            for r in 0..rounds {
                let start = mgr.begin_summary_window(&peer, &sorted);
                let w = rotation_window_indices(sorted.len(), start, limit);
                mgr.record_summary_cursor(
                    &peer,
                    *sorted[*w.last().expect("non-empty")].id(),
                    w.len(),
                    &sorted,
                );
                let c = mgr.peek_summary_cursor_state(&peer).expect("cursor");
                assert_eq!(
                    c.advertised_in_cycle,
                    (r + 1) * limit,
                    "the count must ACCUMULATE across rounds, not be replaced"
                );
            }

            // The cycle is now complete, so the next window is a boundary.
            second_cycle_starts.insert(mgr.begin_summary_window(&peer, &sorted));
        }

        assert!(
            second_cycle_starts.len() > 1,
            "a completed cycle must draw a fresh random origin; 40 trials all \
             restarted at {second_cycle_starts:?}"
        );
    }

    /// A run of ill-formed records must degrade to a fresh random origin, not
    /// to permanent silence.
    ///
    /// A rejected record leaves the cursor untouched, so without a bound a
    /// caller-side defect that made every record ill-formed would re-send the
    /// same window forever and starve every other contract for the process
    /// lifetime — strictly worse than the staleness the check exists to stop.
    #[test]
    fn a_run_of_rejected_records_falls_back_to_a_boundary() {
        let sorted = sorted_keys(0..64);
        let mut starts = HashSet::new();
        for i in 0..40u32 {
            let (mgr, _clock) = make_manager();
            let peer = make_unique_peer_key(9800 + i);
            mgr.seed_summary_cursor_at_origin(&peer, &sorted, 10);
            let first = mgr.begin_summary_window(&peer, &sorted);

            // Feed it records that can never be well-formed against the cycle.
            for _ in 0..MAX_CONSECUTIVE_CURSOR_REJECTIONS {
                mgr.record_summary_cursor(&peer, *sorted[30].id(), 1, &sorted);
            }
            assert_eq!(
                mgr.summary_cursor_rejections(),
                MAX_CONSECUTIVE_CURSOR_REJECTIONS as usize
            );
            starts.insert((first, mgr.begin_summary_window(&peer, &sorted)));
        }
        assert!(
            starts.iter().any(|(a, b)| a != b),
            "after {MAX_CONSECUTIVE_CURSOR_REJECTIONS} consecutive rejections \
             the rotation must redraw rather than re-send the same window \
             forever; every trial stayed put: {starts:?}"
        );
    }

    /// A cursor evicted between drawing the window and recording it starts a
    /// fresh cycle rather than discarding the round.
    #[test]
    fn a_record_with_no_cursor_starts_a_fresh_cycle() {
        let (mgr, _clock) = make_manager();
        let peer = make_peer_key(1);
        let sorted = sorted_keys(0..16);

        assert_eq!(mgr.peek_summary_cursor_state(&peer), None);
        mgr.record_summary_cursor(&peer, *sorted[5].id(), 4, &sorted);
        let c = mgr.peek_summary_cursor_state(&peer).expect("cursor");
        assert_eq!(c.advertised_in_cycle, 4);
        assert_eq!(c.last_sent, *sorted[5].id());
        assert_eq!(
            mgr.summary_cursor_rejections(),
            0,
            "there is nothing to check a first record against"
        );

        // Degenerate inputs must be no-ops, not panics.
        mgr.record_summary_cursor(&peer, *sorted[5].id(), 0, &sorted);
        mgr.record_summary_cursor(&peer, *sorted[5].id(), 4, &[]);
        assert_eq!(
            mgr.peek_summary_cursor_state(&peer).expect("cursor"),
            c,
            "an empty round or an empty set must leave the cursor alone"
        );
    }

    /// Source pin: the cycle-boundary offset must come from `GlobalRng`.
    ///
    /// Two things ride on this and neither is visible in the behavioural test
    /// above: a non-random restart re-opens the tail-starvation failure, and an
    /// offset drawn from anything other than `GlobalRng` is not reproducible
    /// under the deterministic simulation harness, which would make any
    /// convergence simulation covering this path silently non-deterministic.
    #[test]
    fn summary_window_start_draws_its_offset_from_global_rng() {
        let src = include_str!("interest.rs");
        // The needle must land in PRODUCTION code, not in this test's own
        // source. When #5181 renamed the function, the old needle stopped
        // matching anything above and silently resolved to the `.expect`
        // string literal below it — the body then spanned this assertion,
        // whose own text contains "GlobalRng::random_range", so the pin passed
        // vacuously and a `random_range(..) -> 0` mutation stayed green. Guard
        // against the whole class rather than the one spelling.
        let test_mod_start = src
            .find("\n#[cfg(test)]\nmod tests {")
            .expect("test module not found");
        let at = src
            .find("pub(crate) fn begin_summary_window(")
            .expect("begin_summary_window not found — did it get renamed again?");
        assert!(
            at < test_mod_start,
            "the pin's needle matched inside the test module, so it would \
             assert against its own source rather than production code"
        );
        let body_end = at + src[at..].find("\n    }\n").expect("body end not found");
        let body = &src[at..body_end];
        assert!(
            body.contains("GlobalRng::random_range"),
            "the cycle-boundary offset is no longer drawn from GlobalRng — a \
             fixed restart starves the tail of the set for any peer that keeps \
             returning to a boundary, and a non-GlobalRng source breaks \
             simulation determinism"
        );
    }

    /// REVIEW PROBE: a peer that advertises a set LARGER than the window but
    /// SMALLER than the cycle frame can drag `last_sent` wherever it likes,
    /// because the frame guard now only fires when the round covered the WHOLE
    /// shared set.
    #[test]
    fn probe_peer_pins_window_with_a_set_larger_than_the_limit() {
        const LIMIT: usize = 8;
        let (mgr, _clock) = make_manager();
        let peer = make_peer_key(1);
        let full = sorted_keys(0..64);
        mgr.seed_summary_cursor_at_origin(&peer, &full, 0);

        // 9 elements: one below the window we want to re-send, then the seven
        // just after it, then the highest id. |S| = 9 > LIMIT = 8, so the
        // narrowed frame guard does NOT fire.
        let attack: Vec<ContractKey> = {
            let mut v = vec![full[0]];
            v.extend_from_slice(&full[8..15]);
            v.push(full[63]);
            v
        };
        assert_eq!(attack.len(), 9);

        let mut full_round_starts = HashSet::new();
        let mut covered = HashSet::new();
        for _ in 0..20 {
            let s = mgr.begin_summary_window(&peer, &full);
            full_round_starts.insert(s);
            let w = rotation_window_indices(full.len(), s, LIMIT);
            for &i in &w {
                covered.insert(i);
            }
            mgr.record_summary_cursor(&peer, *full[*w.last().expect("ne")].id(), w.len(), &full);

            let sa = mgr.begin_summary_window(&peer, &attack);
            let wa = rotation_window_indices(attack.len(), sa, LIMIT);
            mgr.record_summary_cursor(
                &peer,
                *attack[*wa.last().expect("ne")].id(),
                wa.len(),
                &attack,
            );
        }

        eprintln!(
            "PROBE: full_round_starts={:?} covered={} rejections={}",
            full_round_starts,
            covered.len(),
            mgr.summary_cursor_rejections()
        );
        assert!(
            full_round_starts.len() > 1,
            "PINNED: 20 full rounds all began at {full_round_starts:?}"
        );
        assert_eq!(
            covered.len(),
            full.len(),
            "STARVED: covered {} of 64",
            covered.len()
        );
    }

    /// REVIEW PROBE: same lever, but the peer shrinks to a set that is smaller
    /// than the window and yet still not fully covered because the reply was
    /// cut short by the byte/summarize budget (`entries_sent < len`).
    #[test]
    fn probe_budget_cut_round_bypasses_the_frame_guard() {
        let (mgr, _clock) = make_manager();
        let peer = make_peer_key(2);
        let full = sorted_keys(0..64);
        mgr.seed_summary_cursor_at_origin(&peer, &full, 0);

        // Round one, full set, window of 8.
        let s = mgr.begin_summary_window(&peer, &full);
        let w = rotation_window_indices(full.len(), s, 8);
        mgr.record_summary_cursor(&peer, *full[*w.last().expect("ne")].id(), w.len(), &full);
        let before = mgr.peek_summary_cursor(&peer).expect("cursor");

        // Peer advertises a 3-element set; the reply is cut after 2 entries by
        // the budget, so entries_sent (2) < len (3): guard does not fire.
        let small = vec![full[0], full[9], full[10]];
        let sa = mgr.begin_summary_window(&peer, &small);
        let wa = rotation_window_indices(small.len(), sa, 8);
        // Simulate a budget cut: send only the first 2 of the window.
        let sent = &wa[..2];
        mgr.record_summary_cursor(
            &peer,
            *small[*sent.last().expect("ne")].id(),
            sent.len(),
            &small,
        );
        let after = mgr.peek_summary_cursor(&peer).expect("cursor");
        eprintln!(
            "PROBE budget-cut: start_in_small={sa} window={wa:?} moved={} rejections={}",
            before != after,
            mgr.summary_cursor_rejections()
        );
        assert_eq!(
            before, after,
            "a budget-cut short round against a smaller set moved the cursor"
        );
    }

    /// REVIEW PROBE 3: same-SIZE re-composition. The peer never shrinks the
    /// set below the frame, so the frame guard cannot fire at all; it simply
    /// advertises a DIFFERENT set of the same size on alternate rounds.
    #[test]
    fn probe_same_size_recomposition_pins_the_window() {
        const LIMIT: usize = 8;
        let (mgr, _clock) = make_manager();
        let peer = make_peer_key(3);
        let full = sorted_keys(0..64);

        let set_a: Vec<ContractKey> = full[0..16].to_vec();
        let set_b: Vec<ContractKey> = {
            let mut v = full[0..8].to_vec();
            v.extend_from_slice(&full[8..15]);
            v.push(full[63]);
            v
        };
        assert_eq!(set_a.len(), set_b.len());

        mgr.seed_summary_cursor_at_origin(&peer, &set_a, 0);
        let mut a_starts = HashSet::new();
        let mut covered = HashSet::new();
        for _ in 0..20 {
            let s = mgr.begin_summary_window(&peer, &set_a);
            a_starts.insert(s);
            let w = rotation_window_indices(set_a.len(), s, LIMIT);
            for &i in &w {
                covered.insert(*set_a[i].id());
            }
            mgr.record_summary_cursor(&peer, *set_a[*w.last().expect("ne")].id(), w.len(), &set_a);

            let sb = mgr.begin_summary_window(&peer, &set_b);
            let wb = rotation_window_indices(set_b.len(), sb, LIMIT);
            mgr.record_summary_cursor(
                &peer,
                *set_b[*wb.last().expect("ne")].id(),
                wb.len(),
                &set_b,
            );
        }
        eprintln!(
            "PROBE3: a_starts={:?} covered_of_set_a={} rejections={}",
            a_starts,
            covered.len(),
            mgr.summary_cursor_rejections()
        );
        assert!(
            a_starts.len() > 1,
            "PROBE3 PINNED: all set_a rounds began at {a_starts:?}"
        );
    }

    /// REVIEW PROBE 4: a shared set that shrinks PERMANENTLY below the frame.
    /// `cycle_len` never re-frames downward. Is that benign?
    #[test]
    fn probe_permanent_shrink_leaves_a_stale_cycle_len() {
        // Production shape: MAX_SUMMARY_ENTRIES_PER_MESSAGE = 128.
        const LIMIT: usize = 128;
        let full = sorted_keys(0..200);
        let small: Vec<ContractKey> = full[0..40].to_vec();
        let small_ids: HashSet<ContractInstanceId> = small.iter().map(|k| *k.id()).collect();

        let (mgr, _c) = make_manager();
        let peer = make_peer_key(4);
        mgr.seed_summary_cursor_at_origin(&peer, &full, 0);
        // Two rounds of 128 over 200: the cycle genuinely completes at 200.
        for _ in 0..2 {
            let s = mgr.begin_summary_window(&peer, &full);
            let w = rotation_window_indices(full.len(), s, LIMIT);
            mgr.record_summary_cursor(&peer, *full[*w.last().expect("ne")].id(), w.len(), &full);
        }
        let before = mgr.peek_summary_cursor_state(&peer).expect("cursor");

        // CONTROL: an identically-driven cursor that starts life framed at 40.
        let (ctl, _c2) = make_manager();
        let cpeer = make_peer_key(5);
        ctl.seed_summary_cursor_at_origin(&cpeer, &small, 0);

        // The set drops to 40 and stays there.
        let mut stale_entries = Vec::new();
        let mut ctl_entries = Vec::new();
        let mut stale_cov: Vec<usize> = Vec::new();
        for _ in 0..50 {
            let s = mgr.begin_summary_window(&peer, &small);
            let w = rotation_window_indices(small.len(), s, LIMIT);
            let cov: HashSet<ContractInstanceId> = w.iter().map(|&i| *small[i].id()).collect();
            stale_cov.push(cov.len());
            stale_entries.push(w.len());
            mgr.record_summary_cursor(&peer, *small[*w.last().expect("ne")].id(), w.len(), &small);

            let cs = ctl.begin_summary_window(&cpeer, &small);
            let cw = rotation_window_indices(small.len(), cs, LIMIT);
            ctl_entries.push(cw.len());
            ctl.record_summary_cursor(
                &cpeer,
                *small[*cw.last().expect("ne")].id(),
                cw.len(),
                &small,
            );
        }
        let after = mgr.peek_summary_cursor_state(&peer).expect("cursor");
        eprintln!(
            "RESIDUAL-A stale: cycle_len {}->{} advertised {}->{} last_sent_moved={} \
             rejections={} entries/round={:?} coverage/round(min,max)=({},{})",
            before.cycle_len,
            after.cycle_len,
            before.advertised_in_cycle,
            after.advertised_in_cycle,
            before.last_sent != after.last_sent,
            mgr.summary_cursor_rejections(),
            &stale_entries[..3],
            stale_cov.iter().min().expect("ne"),
            stale_cov.iter().max().expect("ne"),
        );
        let cc = ctl.peek_summary_cursor_state(&cpeer).expect("cursor");
        eprintln!(
            "RESIDUAL-A control: cycle_len={} advertised={} rejections={} entries/round={:?}",
            cc.cycle_len,
            cc.advertised_in_cycle,
            ctl.summary_cursor_rejections(),
            &ctl_entries[..3],
        );

        assert!(small_ids.len() == 40);
        assert_eq!(
            stale_cov.iter().copied().min().expect("ne"),
            40,
            "BENIGN-CLAIM-A: every round must still cover the whole shrunken set"
        );
        assert_eq!(
            stale_entries, ctl_entries,
            "BENIGN-CLAIM-B: a stale cycle_len must not cost extra entries vs a correctly-framed cursor"
        );

        // Recovery: the set grows back to 200.
        let mut regrown = HashSet::new();
        for _ in 0..2 {
            let s = mgr.begin_summary_window(&peer, &full);
            let w = rotation_window_indices(full.len(), s, LIMIT);
            for &i in &w {
                regrown.insert(i);
            }
            mgr.record_summary_cursor(&peer, *full[*w.last().expect("ne")].id(), w.len(), &full);
        }
        eprintln!(
            "RESIDUAL-A recovery: covered {}/200 in 2 rounds",
            regrown.len()
        );
        assert_eq!(
            regrown.len(),
            200,
            "BENIGN-CLAIM-C: the rotation must resume on regrowth"
        );
    }

    /// REVIEW PROBE 5: the same permanent shrink, but the reply is CUT by the
    /// byte budget so `entries_sent < len` and the frame guard never fires.
    #[test]
    fn probe_permanent_shrink_with_a_budget_cut_latches_completion() {
        let full = sorted_keys(0..200);
        let small: Vec<ContractKey> = full[0..40].to_vec();
        const CUT: usize = 20;

        let (mgr, _c) = make_manager();
        let peer = make_peer_key(6);
        mgr.seed_summary_cursor_at_origin(&peer, &full, 0);
        for _ in 0..2 {
            let s = mgr.begin_summary_window(&peer, &full);
            let w = rotation_window_indices(full.len(), s, 128);
            mgr.record_summary_cursor(&peer, *full[*w.last().expect("ne")].id(), w.len(), &full);
        }

        let mut completions = 0usize;
        let mut prev_adv = mgr
            .peek_summary_cursor_state(&peer)
            .expect("c")
            .advertised_in_cycle;
        let mut covered = HashSet::new();
        for _ in 0..60 {
            let s = mgr.begin_summary_window(&peer, &small);
            let now = mgr.peek_summary_cursor_state(&peer).expect("c");
            if now.advertised_in_cycle < prev_adv {
                completions += 1;
            }
            let w = rotation_window_indices(small.len(), s, CUT);
            for &i in &w {
                covered.insert(i);
            }
            mgr.record_summary_cursor(&peer, *small[*w.last().expect("ne")].id(), w.len(), &small);
            prev_adv = mgr
                .peek_summary_cursor_state(&peer)
                .expect("c")
                .advertised_in_cycle;
        }
        let c = mgr.peek_summary_cursor_state(&peer).expect("c");
        eprintln!(
            "RESIDUAL-B: cycle_len={} advertised={} (never reset; 60 rounds x {CUT}) \
             count_resets={completions} covered={}/40 rejections={}",
            c.cycle_len,
            c.advertised_in_cycle,
            covered.len(),
            mgr.summary_cursor_rejections()
        );
        assert_eq!(covered.len(), 40, "coverage must still be complete");
        assert!(
            completions > 0,
            "OBSERVATION: the cycle count never resets again"
        );
    }

    #[test]
    fn interest_hash_digest_tracks_full_and_incremental_updates_and_disconnect() {
        let time = crate::util::time_source::MockTimeSource::new(Instant::now());
        let mgr = InterestManager::new(time.clone());
        let peer = PeerKey::from(crate::transport::TransportKeypair::new().public().clone());

        // Empty slice produces zero digest and count.
        assert_eq!(interest_hashes_digest(&[]), (0, 0));

        // Cold cache misses any digest.
        let (d0, c0) = interest_hashes_digest(&[10, 20, 30]);
        assert_eq!(c0, 3);
        assert!(mgr.matching_peer_interest_hashes(&peer, d0, c0).is_none());

        // Order-independent and deduplicated digest calculation.
        assert_eq!(interest_hashes_digest(&[30, 10, 20, 10]), (d0, 3));

        // Recording full Interests seeds the view so digest matches.
        mgr.record_peer_interest_hashes(&peer, &[10, 20, 30]);
        let matched = mgr
            .matching_peer_interest_hashes(&peer, d0, c0)
            .expect("matching digest returns cached hashes");
        assert_eq!(matched.hashes(), &[10, 20, 30]);

        // Incremental ChangeInterests keeps digest synchronized without full resend.
        mgr.apply_peer_interest_changes(&peer, &[40], &[20]);
        let (d1, c1) = interest_hashes_digest(&[10, 30, 40]);
        assert!(mgr.matching_peer_interest_hashes(&peer, d0, c0).is_none());
        let matched_after = mgr
            .matching_peer_interest_hashes(&peer, d1, c1)
            .expect("digest matches after ChangeInterests");
        assert_eq!(matched_after.hashes(), &[10, 30, 40]);

        // Same hash in both `added` and `removed` follows added-wins (matching node.rs).
        mgr.apply_peer_interest_changes(&peer, &[30, 50], &[30, 50]);
        let (d2, c2) = interest_hashes_digest(&[10, 30, 40, 50]);
        let matched_both = mgr
            .matching_peer_interest_hashes(&peer, d2, c2)
            .expect("added-wins on overlapping added/removed");
        assert_eq!(matched_both.hashes(), &[10, 30, 40, 50]);

        // Disconnect clears cached hashes so reconnecting peer re-syncs cleanly.
        mgr.remove_all_peer_interests(&peer);
        assert!(mgr.matching_peer_interest_hashes(&peer, d2, c2).is_none());

        // ChangeInterests on an uncached peer does NOT create a partial cache entry.
        mgr.apply_peer_interest_changes(&peer, &[99], &[]);
        let (d99, c99) = interest_hashes_digest(&[99]);
        assert!(mgr.matching_peer_interest_hashes(&peer, d99, c99).is_none());

        // Over-cap raw slice pops existing cache entry and bumps counter.
        mgr.record_peer_interest_hashes(&peer, &[1, 2]);
        let (d12, c12) = interest_hashes_digest(&[1, 2]);
        assert!(mgr.matching_peer_interest_hashes(&peer, d12, c12).is_some());
        let oversized = vec![7u32; MAX_CACHED_INTEREST_HASHES_PER_PEER + 1];
        mgr.record_peer_interest_hashes(&peer, &oversized);
        assert!(mgr.matching_peer_interest_hashes(&peer, d12, c12).is_none());
        assert_eq!(mgr.peer_interest_hashes_over_cap.load(Ordering::Relaxed), 1);

        // Exact cap allows capacity-neutral swaps and duplicate re-adds, but drops on +1.
        let at_cap: Vec<u32> = (0..MAX_CACHED_INTEREST_HASHES_PER_PEER as u32).collect();
        mgr.record_peer_interest_hashes(&peer, &at_cap);
        let (d_cap, c_cap) = interest_hashes_digest(&at_cap);
        assert!(
            mgr.matching_peer_interest_hashes(&peer, d_cap, c_cap)
                .is_some()
        );
        // Duplicate add at cap stays cached.
        mgr.apply_peer_interest_changes(&peer, &[0], &[]);
        assert!(
            mgr.matching_peer_interest_hashes(&peer, d_cap, c_cap)
                .is_some()
        );
        // Capacity-neutral swap at cap stays cached.
        let replacement = MAX_CACHED_INTEREST_HASHES_PER_PEER as u32 + 100;
        mgr.apply_peer_interest_changes(&peer, &[replacement], &[0]);
        let expected_swap_digest =
            d_cap ^ interest_hash_digest64(0) ^ interest_hash_digest64(replacement);
        assert!(
            mgr.matching_peer_interest_hashes(&peer, expected_swap_digest, c_cap)
                .is_some(),
            "capacity-neutral swap at cap must stay cached"
        );
        // Exceeding cap via ChangeInterests pops the entry.
        mgr.apply_peer_interest_changes(&peer, &[replacement + 1], &[]);
        assert!(
            mgr.matching_peer_interest_hashes(&peer, expected_swap_digest, c_cap)
                .is_none(),
            "exceeding cap via ChangeInterests must evict cached view"
        );
        assert_eq!(mgr.peer_interest_hashes_over_cap.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn interests_request_and_digest_replies_are_rate_limited_and_cleared_on_disconnect() {
        let (mgr, time) = make_manager();
        let peer_a = PeerKey::from(crate::transport::TransportKeypair::new().public().clone());
        let peer_b = PeerKey::from(crate::transport::TransportKeypair::new().public().clone());

        assert!(mgr.try_allow_interests_request_reply(&peer_a));
        assert!(
            !mgr.try_allow_interests_request_reply(&peer_a),
            "second request within INTERESTS_REQUEST_MIN_INTERVAL must be throttled"
        );
        assert_eq!(mgr.interests_request_throttled.load(Ordering::Relaxed), 1);
        assert!(
            mgr.try_allow_interests_request_reply(&peer_b),
            "other peer must not be affected by peer_a's throttle"
        );

        assert!(mgr.try_allow_interests_digest_reply(&peer_a));
        assert!(
            !mgr.try_allow_interests_digest_reply(&peer_a),
            "second digest within INTERESTS_DIGEST_MIN_INTERVAL must be throttled"
        );
        assert_eq!(mgr.interests_digest_throttled.load(Ordering::Relaxed), 1);

        time.advance_time(INTERESTS_REQUEST_MIN_INTERVAL - Duration::from_millis(1));
        assert!(!mgr.try_allow_interests_request_reply(&peer_a));
        assert!(!mgr.try_allow_interests_digest_reply(&peer_a));

        time.advance_time(Duration::from_millis(1));
        assert!(mgr.try_allow_interests_request_reply(&peer_a));
        assert!(mgr.try_allow_interests_digest_reply(&peer_a));

        // Disconnect clears both throttles immediately.
        assert!(!mgr.try_allow_interests_request_reply(&peer_a));
        assert!(!mgr.try_allow_interests_digest_reply(&peer_a));
        mgr.remove_all_peer_interests(&peer_a);
        assert!(mgr.try_allow_interests_request_reply(&peer_a));
        assert!(mgr.try_allow_interests_digest_reply(&peer_a));
    }

    /// A hash list at the per-message limit is admitted and one longer is
    /// not, in each list of each message that carries one.
    #[test]
    fn messages_with_too_many_interest_hashes_are_refused() {
        use crate::message::InterestMessage;
        let (mgr, _time) = make_manager();
        let from: std::net::SocketAddr = "127.0.0.1:1".parse().unwrap();
        let list = |over: usize| vec![7u32; MAX_INTEREST_HASHES_PER_MESSAGE + over];
        for (over, admitted) in [(0, true), (1, false)] {
            for message in [
                InterestMessage::Interests { hashes: list(over) },
                InterestMessage::ChangeInterests {
                    added: list(over),
                    removed: vec![],
                },
                InterestMessage::ChangeInterests {
                    added: vec![],
                    removed: list(over),
                },
            ] {
                assert_eq!(mgr.admit_interest_message(from, &message), admitted);
            }
        }
        assert_eq!(mgr.interest_lists_over_limit.load(Ordering::Relaxed), 3);
        assert_eq!(mgr.interests_throttled.load(Ordering::Relaxed), 0);
    }

    /// `Interests` is limited per address to a burst, then one per refill
    /// interval; other addresses and other messages are not affected.
    #[test]
    fn repeated_interests_messages_are_limited_per_address() {
        use crate::message::InterestMessage;
        let (mgr, time) = make_manager();
        let a: std::net::SocketAddr = "127.0.0.1:1".parse().unwrap();
        let b: std::net::SocketAddr = "127.0.0.1:2".parse().unwrap();
        let interests = InterestMessage::Interests { hashes: vec![1] };
        let admit = |from| mgr.admit_interest_message(from, &interests);

        for _ in 0..INTERESTS_BURST {
            assert!(admit(a));
        }
        assert!(!admit(a));
        assert!(admit(b));
        assert!(mgr.admit_interest_message(
            a,
            &InterestMessage::ChangeInterests {
                added: vec![1],
                removed: vec![]
            }
        ));

        // Refused attempts do not postpone the next token.
        time.advance_time(INTERESTS_REFILL_INTERVAL - Duration::from_millis(1));
        assert!(!admit(a));
        time.advance_time(Duration::from_millis(1));
        assert!(admit(a));
        assert!(!admit(a));

        // Time past a refill counts toward the next one.
        time.advance_time(INTERESTS_REFILL_INTERVAL * 3 / 2);
        assert!(admit(a));
        time.advance_time(INTERESTS_REFILL_INTERVAL / 2);
        assert!(admit(a));
        assert!(!admit(a));

        // A long quiet spell earns the burst back, no more.
        time.advance_time(INTERESTS_REFILL_INTERVAL * 100);
        for _ in 0..INTERESTS_BURST {
            assert!(admit(a));
        }
        assert!(!admit(a));
        assert_eq!(mgr.interests_throttled.load(Ordering::Relaxed), 5);
    }

    #[test]
    fn current_interest_hashes_digest_tracks_local_index_live() {
        let (mgr, _time) = make_manager();
        assert_eq!(mgr.current_interest_hashes_digest(), (0, 0));

        let k1 = ContractKey::from_id_and_code(
            ContractInstanceId::new([1u8; 32]),
            CodeHash::new([2u8; 32]),
        );
        let k2 = ContractKey::from_id_and_code(
            ContractInstanceId::new([3u8; 32]),
            CodeHash::new([4u8; 32]),
        );
        mgr.register_local_hosting(&k1);
        assert_eq!(
            mgr.current_interest_hashes_digest(),
            interest_hashes_digest(&mgr.get_all_interest_hashes())
        );
        mgr.register_local_hosting(&k2);
        assert_eq!(
            mgr.current_interest_hashes_digest(),
            interest_hashes_digest(&mgr.get_all_interest_hashes())
        );
        // Duplicate registration must not double-XOR.
        mgr.register_local_hosting(&k1);
        assert_eq!(
            mgr.current_interest_hashes_digest(),
            interest_hashes_digest(&mgr.get_all_interest_hashes())
        );
        mgr.unregister_local_hosting(&k1);
        assert_eq!(
            mgr.current_interest_hashes_digest(),
            interest_hashes_digest(&mgr.get_all_interest_hashes())
        );
        mgr.unregister_local_hosting(&k2);
        assert_eq!(mgr.current_interest_hashes_digest(), (0, 0));
    }

    #[test]
    fn summary_notify_timestamps_is_bounded_and_swept_for_unhosted_contracts() {
        let (mgr, time) = make_manager();
        let count = SUMMARY_NOTIFY_THROTTLE_CACHE_SIZE + 104;
        let mut last_key = None;
        for i in 0..count {
            let mut id_bytes = [0u8; 32];
            id_bytes[..8].copy_from_slice(&(i as u64).to_le_bytes());
            let key = ContractKey::from_id_and_code(
                ContractInstanceId::new(id_bytes),
                CodeHash::new([0xAA; 32]),
            );
            assert!(mgr.should_send_summary_notification(&key));
            last_key = Some(key);
        }

        // Unhosted contracts never hit `cleanup_contract_if_no_interest`, so
        // the LRU must hold exactly its configured upper bound.
        assert_eq!(
            mgr.summary_notify_timestamps.lock().len(),
            SUMMARY_NOTIFY_THROTTLE_CACHE_SIZE,
            "summary_notify_timestamps must cap at SUMMARY_NOTIFY_THROTTLE_CACHE_SIZE"
        );

        // Throttle suppresses immediate duplicates for a recent key without
        // promoting it past newer entries.
        let recent = last_key.unwrap();
        assert!(!mgr.should_send_summary_notification(&recent));

        // Sweep all initial entries after 150ms.
        time.advance_time(Duration::from_millis(150));
        mgr.sweep_expired_interests();
        assert_eq!(
            mgr.summary_notify_timestamps.lock().len(),
            0,
            "sweep_expired_interests must prune expired summary_notify_timestamps"
        );

        // Mixed-age test: verify `peek` non-promotion, exact 99ms vs 100ms
        // boundary, selective LRU tail pruning (stopping at fresh entries),
        // and in-place expiry without a sweep.
        let old = ContractKey::from_id_and_code(
            ContractInstanceId::new([0xE1; 32]),
            CodeHash::new([0xAA; 32]),
        );
        let fresh = ContractKey::from_id_and_code(
            ContractInstanceId::new([0xE2; 32]),
            CodeHash::new([0xAA; 32]),
        );
        assert!(mgr.should_send_summary_notification(&old));
        time.advance_time(Duration::from_millis(60));
        assert!(mgr.should_send_summary_notification(&fresh));
        // Throttled check on `old` must return false AND not promote `old`
        // ahead of `fresh` in the LRU.
        assert!(!mgr.should_send_summary_notification(&old));

        // At 99ms since `old`: neither entry is expired yet.
        time.advance_time(Duration::from_millis(39));
        assert!(!mgr.should_send_summary_notification(&old));
        mgr.sweep_expired_interests();
        assert_eq!(mgr.summary_notify_timestamps.lock().len(), 2);

        // At 100ms since `old` (40ms since `fresh`): sweep removes `old` and
        // stops before `fresh`.
        time.advance_time(Duration::from_millis(1));
        mgr.sweep_expired_interests();
        {
            let timestamps = mgr.summary_notify_timestamps.lock();
            assert_eq!(timestamps.len(), 1);
            assert!(!timestamps.contains(&old));
            assert!(timestamps.contains(&fresh));
        }
        assert!(!mgr.should_send_summary_notification(&fresh));

        // In-place expiry without sweep: advance 60ms (100ms since `fresh`).
        time.advance_time(Duration::from_millis(60));
        assert!(mgr.should_send_summary_notification(&fresh));
        assert!(!mgr.should_send_summary_notification(&fresh));

        // Removing the last local interest for `fresh` clears its throttle
        // entry while leaving another contract's timestamp intact.
        mgr.register_local_hosting(&fresh);
        mgr.register_local_hosting(&old);
        assert!(mgr.should_send_summary_notification(&old));
        mgr.unregister_local_hosting(&fresh);
        {
            let timestamps = mgr.summary_notify_timestamps.lock();
            assert!(!timestamps.contains(&fresh));
            assert!(timestamps.contains(&old));
        }
    }
}
