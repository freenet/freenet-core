//! # Lock Ordering
//!
//! To prevent deadlocks, nested locks in [`ConnectionManager`] **must** be
//! acquired in the following order whenever multiple locks are held simultaneously:
//!
//! 0. `unreachable_joiners` (`Mutex`, nested above `location_for_peer`,
//!    `connections_by_location`, and `pending_reservations` in
//!    `should_accept_first_hop_fallback`; never acquired while holding any of
//!    those locks)
//! 1. `location_for_peer`
//! 2. `connections_by_location`
//! 3. `pending_reservations`
//! 4. Leaf per-peer state (`own_addr`, `ready_peers`, `connected_since`,
//!    `peer_health`, `preseeded`), nested under `connections_by_location` in
//!    `apply_observed_address`, `add_connection_detailed`, and
//!    `prune_connection` -> `forget_pruned_peer`; none of these ever acquire
//!    any lock above.
//!
//! Acquiring locks in any other order risks an ABBA deadlock. This ordering was established
//! after a deadlock introduced in PR #3091 (fixed in PR #3095), where
//! `cleanup_stale_reservations` acquired `pending_reservations` before `connections_by_location`,
//! while `prune_connection` acquired them in the opposite order.
//!
//! The following locks are **always acquired independently** (never nested with each other or
//! with the locks above) so they do not participate in the ordering:
//!
//! - `connect_jitter_failures` (`parking_lot::Mutex<(u32, Option<Instant>)>`)
//! - `acceptor_reliability` (`parking_lot::RwLock<BTreeMap<SocketAddr, AcceptorStats>>`)
//! - `recently_failed_addrs` (`parking_lot::Mutex<TrackedBackoff<SocketAddr>>`)

use dashmap::DashMap;
use parking_lot::Mutex;
use std::collections::{BTreeMap, btree_map::Entry};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::time::Instant;

use crate::config::GlobalRng;
use crate::operations::put::stream_admission::Source as TransientSource;
use crate::topology::{Limits, TopologyManager};
use crate::util::backoff::{ExponentialBackoff, TrackedBackoff};

use super::leaves::{LeafRefusal, LeafTable, RingLinks, is_leaf_pair};
use super::*;

#[derive(Clone)]
pub(crate) struct TransientEntry {
    /// Entry tracking a transient connection that hasn't been added to the ring topology yet.
    /// Transient connections are typically unsolicited inbound connections to gateways.
    /// Advertised location for the transient peer, if known at admission time.
    pub location: Option<Location>,
    /// When this transient entry was created (for expiration cleanup).
    pub created_at: Instant,
    /// Set once an open connection kept outside the ring owns the entry
    /// (`ConnectionManager::hold_transient`). Such an entry is exempt from
    /// age expiry: it is given back only when the connection is promoted
    /// (`drop_transient`, `add_connection`) or closed
    /// (`Ring::prune_connection` or `Ring::prune_unpromoted_transport`, one of
    /// which every teardown path calls). Its life
    /// is bounded ONLY by its connection closing, through the zombie sweep or
    /// the transport idle timeout; nothing guarantees that a connection held
    /// open indefinitely is ever closed, a known gap: peer connections have no
    /// time bound (#5922 bounded only client WebSockets). Eviction at the budget
    /// (`oldest_held_transient`) limits how many slots such entries can take.
    pub held: bool,
    /// Distinguishes this entry from earlier and later ones at the same
    /// address (`ConnectionManager::transient_generation`).
    pub generation: u64,
}

/// What became of a transient entry when its TTL elapsed
/// (`ConnectionManager::transient_ttl_outcome`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TransientTtlOutcome {
    /// Promoted into the ring before the TTL (or never registered).
    Promoted,
    /// Still held by its open, unpromoted connection.
    StillHeld,
    /// Its connection closed without being promoted.
    Closed,
}

/// Why a transient registration was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TransientRefusal {
    /// The node-wide transient budget is spent.
    Budget,
    /// The address's source already holds its share of the budget.
    SourceShare,
}

/// A source's share of the transient budget is at least this many slots, so
/// many joiners behind one carrier-grade NAT still fit on a small budget.
const MIN_TRANSIENT_SOURCE_SHARE: usize = 16;
/// A source holds at most this fraction (1/N) of the transient budget: 128 of
/// the default 2048.
const TRANSIENT_SOURCE_SHARE_DIVISOR: usize = 16;

/// The most transient slots one source may hold under `budget`.
fn transient_source_share(budget: usize) -> usize {
    (budget / TRANSIENT_SOURCE_SHARE_DIVISOR).max(MIN_TRANSIENT_SOURCE_SHARE)
}

/// Maximum time a pending reservation can remain before being considered stale.
/// Reservations that exceed this TTL are cleaned up by `cleanup_stale_reservations`
/// to prevent permanent node isolation when CONNECT operations fail to complete.
const PENDING_RESERVATION_TTL: Duration = Duration::from_secs(60);

/// Minimum connections before applying Kleinberg distance scoring on inbound
/// connections. Below this threshold, all inbound connections are accepted to
/// avoid blocking initial bootstrap. With fewer than 3 connections the gap
/// score is too noisy to be useful.
const KLEINBERG_FILTER_MIN_CONNECTIONS: usize = 3;

/// The share of `max_connections`, as numerator over
/// [`UNREACHABLE_JOINER_FILL_DENOMINATOR`], up to which a first hop admits a
/// stranded joiner (#6247 `ConnectFailed`, #6735 `Rejected`,
/// [`ConnectionManager::should_accept_first_hop_fallback`]), counting open
/// connections and pending reservations. The rest stays for connections chosen
/// by the topology filter. Three quarters, not a half: the gateway in #6247
/// held about 100 of its 200 connections when it left the joiner stranded, so
/// a half would have refused it.
const UNREACHABLE_JOINER_FILL_NUMERATOR: usize = 3;
const UNREACHABLE_JOINER_FILL_DENOMINATOR: usize = 4;

/// How many live ring connections or pending reservations from one source (an
/// IPv4 address, or an IPv6 /48) a first hop may hold, AND how many fallback
/// admissions that source may take within [`UNREACHABLE_JOINER_REPORT_WINDOW`],
/// for the first-hop fallback to still admit another joiner from that source
/// (#6247, #6735). Users behind one carrier-grade NAT share an address, so the
/// bound is above one, but one host cannot take more than this many slots or
/// burn more than this many rate-window admissions by cycling connections. IPv6
/// is grouped by /48, not by the /64 of the transient budget, because one
/// subscriber is commonly delegated a /56 or a /48 and so holds hundreds of
/// /64s; peer locations mask IPv6 to /48 for the same reason.
const UNREACHABLE_JOINER_PER_SOURCE: usize = 2;

/// Failure reports (`ConnectFailed` under #6247, or failed downstream-rejected
/// transactions under #6735) for one joiner, within
/// [`UNREACHABLE_JOINER_REPORT_WINDOW`], after which a first hop takes the
/// joiner itself.
///
/// Three, because a stranded joiner produces few reports. The 2026-12-07
/// joiner's CONNECT went through its gateway about 5 times before the gateway
/// dropped its transient connection, and the regression simulation's
/// partitioned node sends 5 reports in 600 s; a threshold above that never
/// fires for the case it exists for. Ordinary joiners also see some punch
/// failures or rejections; what bounds the gateway's cost of admitting them is
/// the fill ceiling, the per-source bound and the admission rate, not this
/// count.
pub(crate) const UNREACHABLE_JOINER_MIN_REPORTS: u32 = 3;

/// How long a first hop keeps a joiner's fallback failure reports
/// ([`UNREACHABLE_JOINER_MIN_REPORTS`]) counted from its most recent report.
const UNREACHABLE_JOINER_REPORT_WINDOW: Duration = Duration::from_secs(600);

/// How many joiners a first hop keeps fallback failure reports for. At the
/// bound, expired entries are pruned first and then the oldest entry of the
/// largest non-loopback source is dropped, so one address cycling ports cannot
/// evict honest joiners' reports or grow memory past the cap.
const UNREACHABLE_JOINER_MAX_TRACKED: usize = 1024;

/// How many joiners the first-hop fallback may admit per
/// [`UNREACHABLE_JOINER_REPORT_WINDOW`], as a divisor of `max_connections`
/// (at least one): 20 per 10 minutes for a 200-connection gateway. The fill
/// ceiling bounds how many such joiners a first hop holds; this bounds how
/// fast it can reach it.
const UNREACHABLE_JOINER_ADMISSIONS_DIVISOR: usize = 10;

// ---------------------------------------------------------------------------
// Nearest-neighbor ring lattice (successor + predecessor base edges)
// ---------------------------------------------------------------------------
//
// Kleinberg gap-fill (the k-2 long links) gives O(log^2 n) routing *iff* the
// short-range base lattice — each peer's immediate ring neighbors — is also
// present. Freenet builds the long links but never guaranteed the base lattice:
// the gap-fill objective scores the *nearest* candidate LOWEST (an ordinal
// "who is my immediate neighbor" property cannot emerge from a log-distance
// metric), so greedy routing dead-ends at local minima with no connected
// neighbor closer to the key. This module adds the two-tier structure Chord and
// Symphony ship: guarantee an edge to the nearest connected SUCCESSOR (closest
// higher location, wrapping) AND the nearest connected PREDECESSOR (closest
// lower location), leaving the remaining slots to the untouched Kleinberg
// machinery. Two guaranteed edges per peer is all Kleinberg needs (Theta(1)
// lattice edges); routing stays O(log^2 n).
//
// The behavior is UNCONDITIONALLY ON in production (`nn_lattice_enabled()`
// folds to `const true` and the branch optimizes away). Under `test`/`testing`
// a thread-local override lets a validation harness run the stock (lattice-off)
// arm against the fix (lattice-on) arm on identical seeds. The override is
// THREAD-LOCAL because the simulation harness runs every node on the test's own
// current-thread runtime and relies on thread-local globals (`GlobalRng`,
// simulation time) to stay parallel-test-safe; a process-global flag would
// bleed across concurrently-running sim tests on other threads. It is NOT a
// production config knob.
#[cfg(any(test, feature = "testing"))]
thread_local! {
    static NN_LATTICE_ENABLED: std::cell::Cell<bool> = const { std::cell::Cell::new(true) };
    // Test-only "force active regardless of the min-`max_connections` floor"
    // override (see `nn_lattice_active_for`). DEFAULTS TO FALSE so the broad
    // simulation suite — which never touches these toggles and runs at a sparse
    // `max_connections` (e.g. 5) far below the floor — observes the REAL
    // production gate (feature off below the floor). The dedicated control-vs-fix
    // / benefit tests explicitly opt in via `set_nn_lattice_enabled(true)`, which
    // sets this too so those tests keep exercising the ON path at their sparse
    // `max_connections`.
    static NN_LATTICE_FORCE_ACTIVE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Enable/disable the nearest-neighbor ring lattice for the CURRENT THREAD
/// (test/validation only — production is always enabled). The control arm of the
/// findability validation calls `set_nn_lattice_enabled(false)` to reproduce
/// stock (v0.2.95) topology behavior on the same seed as the treatment arm.
///
/// This ALSO sets the `NN_LATTICE_FORCE_ACTIVE` override to `enabled`: any test
/// that explicitly opts into the lattice runs it FULLY ACTIVE regardless of the
/// [`NN_LATTICE_MIN_MAX_CONNECTIONS`] floor (so the dedicated benefit/unit tests
/// keep exercising the mechanism at a sparse `max_connections`). Tests that never
/// call this — the broad simulation suite — keep the default (force-active FALSE)
/// and therefore see the real production gate: the feature is OFF below the floor.
#[cfg(any(test, feature = "testing"))]
pub fn set_nn_lattice_enabled(enabled: bool) {
    NN_LATTICE_ENABLED.with(|c| c.set(enabled));
    NN_LATTICE_FORCE_ACTIVE.with(|c| c.set(enabled));
}

/// Set ONLY the min-`max_connections` floor bypass for the CURRENT THREAD
/// (test/validation only). Independent of the enabled flag. Its main use is the
/// benefit-test cleanup guard, which restores the TRUE production default —
/// enabled `true` (via [`set_nn_lattice_enabled`]) but force-active `false` (the
/// floor applies) — after a run, since `set_nn_lattice_enabled(true)` alone would
/// leave force-active set.
#[cfg(any(test, feature = "testing"))]
pub fn set_nn_lattice_force_active(force: bool) {
    NN_LATTICE_FORCE_ACTIVE.with(|c| c.set(force));
}

/// Whether the min-`max_connections` floor is being bypassed on this thread
/// (test-only; always `false` in production). See [`set_nn_lattice_enabled`] and
/// [`nn_lattice_active_for`].
#[inline]
pub(crate) fn nn_lattice_force_active() -> bool {
    #[cfg(any(test, feature = "testing"))]
    {
        NN_LATTICE_FORCE_ACTIVE.with(|c| c.get())
    }
    #[cfg(not(any(test, feature = "testing")))]
    {
        false
    }
}

/// Whether the nearest-neighbor ring lattice flag is set. Always `true` in
/// production; overridable per-thread in test/testing builds (see
/// [`set_nn_lattice_enabled`]).
///
/// NOTE: this is the raw flag, NOT the full activation gate — a peer with too
/// small a connection budget disables the feature even when this is `true`. Every
/// gate site uses the full gate [`nn_lattice_active_for`] (or
/// `ConnectionManager::nn_lattice_active`); this bare predicate exists only as the
/// flag input to `nn_lattice_active_for` itself.
#[inline]
pub(crate) fn nn_lattice_enabled() -> bool {
    #[cfg(any(test, feature = "testing"))]
    {
        NN_LATTICE_ENABLED.with(|c| c.get())
    }
    #[cfg(not(any(test, feature = "testing")))]
    {
        true
    }
}

/// Atomic outcome of [`ConnectionManager::add_connection_detailed`] (#6707).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RingAddOutcome {
    /// Connection was rejected (e.g. own address or capacity cap).
    Rejected,
    /// Address was not in the ring; inserted as a new ring peer.
    AddedNew,
    /// Address was in the ring under a different public key; replaced with the
    /// new peer identity.
    ReplacedKey,
    /// Address was already in the ring under the same public key (idempotent
    /// re-add or location relocation).
    UpdatedSamePeer,
}

impl RingAddOutcome {
    pub(crate) fn is_added(self) -> bool {
        !matches!(self, Self::Rejected)
    }

    /// True when the ring gained a new peer identity (`AddedNew` or
    /// `ReplacedKey`), false for same-peer relocation/re-add or rejection.
    pub(crate) fn is_new_peer(self) -> bool {
        matches!(self, Self::AddedNew | Self::ReplacedKey)
    }
}

/// Minimum CONFIGURED `max_connections` at which the nearest-neighbor ring
/// lattice (mechanisms 1-4) activates. Below this floor the feature disables
/// itself. Anchored to [`Ring::DEFAULT_MIN_CONNECTIONS`].
///
/// This is keyed on the `max_connections` a node is built with (64 by
/// default for regular peers via `DEFAULT_MAX_CONNECTIONS`, 200 for gateways
/// via `DEFAULT_GATEWAY_MAX_CONNECTIONS`), NOT the live
/// connection count. While a node may carry QUIC data, that limit is lowered
/// to the QUIC connection cap (`Config::connection_limit`), but never
/// below min-number-of-connections (default 25, this floor), so on defaults
/// every production node stays at or above the floor and the feature is
/// active. The exception: an operator who set min-number-of-connections below
/// 25 on a host under about 530 MiB (QUIC cap 24) runs below the floor with
/// data on, and the lattice switches itself off there. Otherwise the floor's
/// only effect is to disable the feature at the sparse scales used by the
/// simulation harness: any value in `(max sim config, 25]` behaves identically
/// for a production node on defaults.
///
/// Two-tier routing (2 reserved base-lattice edges + `k - 2` Kleinberg long
/// links) needs enough long links to keep the O(log^2 n) structure; below a
/// minimum degree, reserving the 2 edges destabilizes routing. `DEFAULT_MIN_CONNECTIONS`
/// (25) is the principled anchor: a node whose configured `max_connections` is
/// below the network's own minimum-degree target cannot sustain the two-tier
/// structure, so it should not run the lattice.
///
/// Setting the floor at `DEFAULT_MIN_CONNECTIONS` also keeps the WHOLE sparse
/// simulation suite at its pre-lattice baseline: sim configs stay below
/// `max_connections = 25` (with a handful of production-scale max=200 tests that
/// DO exercise the lattice and pass), so a floor of 25 disables the feature for
/// every sparse sim test — they run exactly as they did before this feature
/// existed. A lower floor (e.g. 15) was evaluated but rejected: the sim's DEFAULT
/// config is max=15/16, so a 15 floor would flip those default hosting /
/// subscription / determinism tests to feature-ON — a change from their stock
/// baseline — for no production benefit (the gate reads CONFIGURED max, which is
/// 200 in production, so 15 vs 25 is identical for real nodes). Keeping the sparse
/// suite feature-off is the lower-risk choice.
pub(crate) const NN_LATTICE_MIN_MAX_CONNECTIONS: usize = super::Ring::DEFAULT_MIN_CONNECTIONS;

/// Whether the nearest-neighbor ring lattice is ACTIVE for a peer whose
/// connection budget is `max_connections`. This is the full activation gate used
/// at every feature gate site (acceptance clause, over-cap admission, discovery
/// probe, retention exemption): the flag must be set AND the budget must clear
/// the [`NN_LATTICE_MIN_MAX_CONNECTIONS`] floor (or the test-only force override
/// bypasses the floor — see [`nn_lattice_force_active`]).
#[inline]
pub(crate) fn nn_lattice_active_for(max_connections: usize) -> bool {
    nn_lattice_enabled()
        && (nn_lattice_force_active() || max_connections >= NN_LATTICE_MIN_MAX_CONNECTIONS)
}

/// Maximum number of concurrent CONNECT operations a gateway will route simultaneously.
/// This prevents thundering-herd scenarios where many joiners hit the same gateway at once.
/// The value 8 balances throughput (parallel joins) against overload protection. Non-gateways
/// use `usize::MAX` since they see far fewer concurrent connects.
const MAX_CONCURRENT_GATEWAY_CONNECTS: usize = 8;

/// Absolute over-`max_connections` slack within which a strictly-closer per-side
/// nearest-neighbor lattice edge (mechanism 3) may be admitted at capacity.
///
/// A lattice edge that arrives while the node is at `max_connections` is admitted
/// over the cap (it displaces a long link), but only while the established count
/// is below `max_connections + LATTICE_OVERMAX_SLACK`. This is a HARD ceiling: it
/// bounds the transient over-max excess to a small constant so a burst of
/// ever-closer lattice arrivals can never grow the connection set without limit
/// (the security lens's "no unbounded over-max" requirement). The topology
/// maintenance loop's over-max prune (`topology.rs`, which never sheds a
/// protected lattice edge) sheds a farther non-lattice link each tick to bring
/// the node back to `max_connections`, so the ceiling is only ever reached
/// transiently between ticks. Sized at 2 = the two reserved lattice slots
/// (successor + predecessor), so both edges can tighten in the same window before
/// the prune catches up.
pub(crate) const LATTICE_OVERMAX_SLACK: usize = 2;

/// Base TTL for a peer address in the recently-failed cache after a NAT traversal
/// failure. Repeated failures to the same address scale the TTL exponentially:
/// `min(BASE * 2^count, MAX)` — so 5 min → 10 → 20 → 40 → 60 min (cap).
const FAILED_ADDR_BASE_TTL: Duration = Duration::from_secs(300);

/// Maximum TTL for a repeatedly-failing address. Permanent NAT incompatibility
/// (e.g., symmetric NAT on both sides) caps at 1 hour between retries.
const FAILED_ADDR_MAX_TTL: Duration = Duration::from_secs(3600);

/// Maximum number of failed addresses tracked in the recently-failed cache.
/// Entries are evicted LRU-style when the limit is reached.
const FAILED_ADDR_MAX_ENTRIES: usize = 1024;

/// Per-peer CONNECT acceptance success/failure counts.
/// See [`ConnectionManager::peer_acceptor_reliability`] for scoring formula.
#[derive(Debug, Clone)]
struct AcceptorStats {
    successes: u32,
    attempts: u32,
    last_updated: Instant,
}

/// RAII guard that releases a connect admission slot when dropped.
///
/// This ensures the slot is always released, even when `?` operators cause early returns
/// from error paths. Without this guard, transient errors between `try_admit_connect()`
/// and the manual `release_connect()` call would permanently leak slots, eventually
/// bricking the gateway (with only 8 slots available).
pub(crate) struct ConnectAdmissionGuard {
    connect_in_flight: Arc<AtomicUsize>,
    released: bool,
}

impl ConnectAdmissionGuard {
    fn new(connect_in_flight: Arc<AtomicUsize>) -> Self {
        Self {
            connect_in_flight,
            released: false,
        }
    }

    /// Explicitly release the slot (e.g., when forwarding to the next hop).
    /// After calling this, the Drop impl is a no-op.
    #[cfg(test)]
    pub fn release(mut self) {
        if !self.released {
            self.released = true;
            let prev = self.connect_in_flight.fetch_sub(1, Ordering::SeqCst);
            debug_assert!(prev > 0, "connect_in_flight underflow on explicit release");
        }
    }
}

impl Drop for ConnectAdmissionGuard {
    fn drop(&mut self) {
        if !self.released {
            self.released = true;
            let prev = self.connect_in_flight.fetch_sub(1, Ordering::SeqCst);
            debug_assert!(prev > 0, "connect_in_flight underflow on drop");
        }
    }
}

// ==================== Peer Health Tracking ====================

/// Per-peer routing health statistics.
#[derive(Debug, Clone)]
pub(crate) struct PeerHealthStats {
    pub successes: u64,
    pub failures: u64,
    /// Failures recorded after `last_success` (all of them if there is none).
    pub failures_since_success: u64,
    pub last_success: Option<Instant>,
    pub added_at: Instant,
}

/// Tracks routing success/failure rates per peer for eviction decisions.
///
/// Peers with sustained high failure rates are candidates for eviction from
/// the ring topology. This prevents "black hole" peers that accept connections
/// but fail to route traffic from permanently occupying connection slots.
#[derive(Debug, Clone, Default)]
pub(crate) struct PeerHealthTracker {
    stats: BTreeMap<SocketAddr, PeerHealthStats>,
}

/// Minimum number of routing events before failure-rate eviction applies.
const HEALTH_MIN_EVENTS: u64 = 10;
/// Failure rate threshold (0.0–1.0) above which a peer is considered unhealthy.
const HEALTH_FAILURE_RATE_THRESHOLD: f64 = 0.90;
/// Duration in the ring with zero successes before eviction (with at least 1 failure).
const HEALTH_NO_SUCCESS_TIMEOUT: Duration = Duration::from_secs(600);
/// Duration since last success before a failure burst triggers eviction.
const HEALTH_LAST_SUCCESS_TIMEOUT: Duration = Duration::from_secs(600);
/// Minimum failures since last success for the "recent failure burst" criterion.
const HEALTH_BURST_MIN_FAILURES: u64 = 10;

impl PeerHealthTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// `(successes, failures)` recorded for the peer at `addr`, if tracked.
    pub fn counts(&self, addr: &SocketAddr) -> Option<(u64, u64)> {
        self.stats
            .get(addr)
            .map(|stats| (stats.successes, stats.failures))
    }

    /// Initialize health tracking for a newly added peer.
    pub fn init_peer(&mut self, addr: SocketAddr) {
        self.stats.insert(
            addr,
            PeerHealthStats {
                successes: 0,
                failures: 0,
                failures_since_success: 0,
                last_success: None,
                added_at: Instant::now(),
            },
        );
    }

    /// Remove health tracking for a pruned peer.
    pub fn remove_peer(&mut self, addr: SocketAddr) {
        self.stats.remove(&addr);
    }

    /// Record a successful routing outcome for a peer.
    pub fn record_success(&mut self, addr: SocketAddr) {
        if let Some(stats) = self.stats.get_mut(&addr) {
            stats.successes += 1;
            stats.failures_since_success = 0;
            stats.last_success = Some(Instant::now());
        }
    }

    /// Record a failed routing outcome for a peer.
    pub fn record_failure(&mut self, addr: SocketAddr) {
        if let Some(stats) = self.stats.get_mut(&addr) {
            stats.failures += 1;
            stats.failures_since_success += 1;
        }
    }

    /// Identify peers that should be evicted based on health criteria.
    ///
    /// Never-succeeded peers (0 successes) are always evictable — a peer that
    /// never routes successfully is actively harmful (blocks routing and connection
    /// growth). Other unhealthy peers are protected by `min_connections`.
    pub fn unhealthy_peers(&self, min_connections: usize, current_count: usize) -> Vec<SocketAddr> {
        let now = Instant::now();
        let candidates: Vec<(SocketAddr, bool)> = self
            .stats
            .iter()
            .filter(|(_, stats)| {
                let total = stats.successes + stats.failures;

                // Criterion 1: High failure rate with sufficient sample size
                if total >= HEALTH_MIN_EVENTS {
                    let failure_rate = stats.failures as f64 / total as f64;
                    if failure_rate >= HEALTH_FAILURE_RATE_THRESHOLD {
                        return true;
                    }
                }

                // Criterion 2: In ring > timeout with zero successes and at least 1 failure
                if stats.successes == 0
                    && stats.failures >= 1
                    && now.duration_since(stats.added_at) > HEALTH_NO_SUCCESS_TIMEOUT
                {
                    return true;
                }

                // Criterion 3: Last success was long ago and the failures since then exceed
                // the burst threshold. Lifetime failures would condemn any long-lived peer.
                if let Some(last_ok) = stats.last_success {
                    if now.duration_since(last_ok) > HEALTH_LAST_SUCCESS_TIMEOUT
                        && stats.failures_since_success > HEALTH_BURST_MIN_FAILURES
                    {
                        return true;
                    }
                }

                false
            })
            .map(|(addr, stats)| (*addr, stats.successes == 0))
            .collect();

        // Partition: never-succeeded peers are always evictable (they block routing
        // and connection growth), other unhealthy peers are protected by min_connections.
        // Note: never-succeeded peers must still pass criterion 2's HEALTH_NO_SUCCESS_TIMEOUT
        // (600s) + at least 1 failure, so freshly connected peers are not affected.
        let (never_succeeded, degraded): (Vec<_>, Vec<_>) = candidates
            .into_iter()
            .partition(|(_, zero_success)| *zero_success);
        // Safety floor: always retain at least 1 connection to avoid total isolation.
        // The gateway bootstrap recovery path has a 120s delay; keeping one connection
        // gives the node a chance to route while waiting for fresh connections.
        let max_never_succeeded = if current_count > 1 {
            never_succeeded.len().min(current_count - 1)
        } else {
            0
        };
        let mut result: Vec<SocketAddr> = never_succeeded
            .into_iter()
            .take(max_never_succeeded)
            .map(|(a, _)| a)
            .collect();
        let remaining = current_count.saturating_sub(result.len());
        if remaining > min_connections {
            let budget = remaining.saturating_sub(min_connections);
            result.extend(degraded.into_iter().take(budget).map(|(a, _)| a));
        }
        result
    }
}

/// Result of [`ConnectionManager::apply_observed_address`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ObservedAddrOutcome {
    /// Observation was refused (invalid/remote address, private or CGNAT
    /// downgrade against a public address, or a differing location while live
    /// ring connections exist or location/address is statically configured).
    Ignored,
    /// `own_addr` was replaced. `location_changed` is false when the ring
    /// location was left as it was (configured, or same-prefix rebind).
    Applied { location_changed: bool },
}

/// Provenance of [`ConnectionManager::own_addr`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OwnAddrState {
    /// No address known yet.
    Unset,
    /// Local listener fallback installed by [`ConnectionManager::try_set_own_addr`]
    /// before any peer observation arrived.
    Fallback(SocketAddr),
    /// Learned from peer `ObservedAddress` (or test-only setters).
    Observed(SocketAddr),
    /// Statically configured in [`NodeConfig::own_addr`] (gateways and static
    /// nodes). Never overwritten by peer observations.
    Configured(SocketAddr),
}

impl OwnAddrState {
    fn addr(self) -> Option<SocketAddr> {
        match self {
            Self::Unset => None,
            Self::Fallback(addr) | Self::Observed(addr) | Self::Configured(addr) => Some(addr),
        }
    }
}

/// Returns true for RFC 6598 Shared Address Space (`100.64.0.0/10`, used by
/// ISP CGNAT and Tailscale), including unnormalized IPv4-mapped IPv6 forms.
fn is_ipv4_cgnat(ip: &std::net::IpAddr) -> bool {
    let v4 = match ip {
        std::net::IpAddr::V4(v4) => Some(*v4),
        std::net::IpAddr::V6(v6) => v6.to_ipv4_mapped(),
    };
    v4.is_some_and(|v4| {
        let [a, b, ..] = v4.octets();
        a == 100 && (b & 0b1100_0000) == 64
    })
}

/// Non-global addresses for `ObservedAddress` tiering: RFC 1918 / loopback /
/// link-local / ULA (`crate::server::is_private_ip`) plus RFC 6598 CGNAT
/// (`100.64.0.0/10`). Defined here rather than by widening
/// `server::is_private_ip`, which the HTTP/WS API allowlist shares. Used for
/// `ObservedAddress` tiering and by the CONNECT relay's address-scope rule
/// (`operations::connect::ScopeFilter`, #6378).
pub(crate) fn is_non_global_observed_ip(ip: &std::net::IpAddr) -> bool {
    crate::server::is_private_ip(ip) || is_ipv4_cgnat(ip)
}

/// Rejects non-unicast and unroutable/reserved addresses in `ObservedAddress`
/// after IPv4-mapped IPv6 normalization. TEST-NET (`192.0.2.0/24`,
/// `198.51.100.0/24`, `203.0.113.0/24`) and `2001:db8::/32` remain permitted
/// because unit and simulation tests use them as mock public addresses.
fn is_invalid_observed_addr(addr: &SocketAddr) -> bool {
    if addr.port() == 0 || addr.ip().is_unspecified() || addr.ip().is_multicast() {
        return true;
    }
    match addr.ip() {
        std::net::IpAddr::V4(v4) => {
            let [a, b, c, _] = v4.octets();
            v4.is_broadcast()
                || a == 0 // 0.0.0.0/8 ("this network")
                || a >= 240 // 240.0.0.0/4 (reserved Class E + broadcast)
                || (a == 192 && b == 0 && c == 0) // 192.0.0.0/24 (IETF protocol assignments)
                || (a == 198 && (b & 0xfe) == 18) // 198.18.0.0/15 (benchmarking)
        }
        std::net::IpAddr::V6(v6) => {
            let segs = v6.segments();
            // Reject 0000:0000:0000::/48 except ::1 (prevents deprecated ::a.b.c.d
            // or ::2 from being accepted as public and hashing ports in Location::deterministic_loc).
            (!v6.is_loopback() && segs[0] == 0 && segs[1] == 0 && segs[2] == 0)
                || (segs[0] == 0x0100 && segs[1] == 0 && segs[2] == 0 && segs[3] == 0) // 100::/64 discard-only
                || (segs[0] & 0xffc0) == 0xfec0 // fec0::/10 deprecated site-local
        }
    }
}

/// Entry in `ConnectionManager::pending_reservations`: advertised location,
/// creation timestamp, and monotonic ownership token.
type PendingReservationEntry = (Location, Instant, u64);

/// The source unit of the first-hop fallback per-source bound
/// ([`UNREACHABLE_JOINER_PER_SOURCE`]) and of `hosting::RequestSource`: an IPv4
/// address (IPv4-mapped IPv6 included) or an IPv6 /48.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum JoinerSource {
    V4(u32),
    V6Prefix48(u64),
}

impl JoinerSource {
    pub(crate) fn of(addr: SocketAddr) -> Self {
        match addr.ip() {
            std::net::IpAddr::V4(v4) => JoinerSource::V4(u32::from(v4)),
            std::net::IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
                Some(v4) => JoinerSource::V4(u32::from(v4)),
                None => JoinerSource::V6Prefix48((u128::from(v6) >> 80) as u64),
            },
        }
    }
}

/// Which failure path triggered a first-hop fallback admission (#6247, #6735).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FirstHopFallbackCause {
    /// Repeated `ConnectMsg::ConnectFailed` reports for relayed acceptors (#6247).
    UnreachableAcceptor,
    /// Repeated failed CONNECT transactions with downstream `ConnectMsg::Rejected` (#6735).
    RepeatedRejected,
}

/// Outcome counts of the first-hop fallback admission (#6247, #6735),
/// cumulative since start, so how often each path fires and which bound
/// refuses can be read from the log line every decision emits.
///
/// Both paths share one per-joiner report counter, so `admitted_unreachable`
/// and `admitted_rejected` reflect the threshold-crossing event that triggered
/// admission.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct UnreachableJoinerCounts {
    pub admitted: u64,
    pub admitted_unreachable: u64,
    pub admitted_rejected: u64,
    pub refused_known: u64,
    pub refused_ceiling: u64,
    pub refused_source: u64,
    pub refused_rate: u64,
}

/// Which bound decided a first-hop fallback admission.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum UnreachableVerdict {
    Admitted,
    Known,
    Ceiling,
    Source,
    Rate,
}

#[derive(Default)]
struct UnreachableJoiners {
    /// Joiner address -> (failure reports, time of the last report).
    reports: std::collections::HashMap<SocketAddr, (u32, Instant)>,
    /// Start of the current admission rate window and total admissions in it.
    rate_window: Option<(Instant, usize)>,
    /// Admissions in the current `rate_window` attributed to
    /// [`FirstHopFallbackCause::RepeatedRejected`] (#6735). Capped at
    /// `(rate_cap / 2).max(1)` so saturation waves cannot starve
    /// `#6247` (`UnreachableAcceptor`) joiners of the shared window.
    rejected_admitted_in_window: usize,
    /// Per-source admissions in the current `rate_window` (non-loopback only;
    /// cleared when `rate_window` rolls over). Stops one IPv4 or IPv6 /48 from
    /// burning the gateway's entire global rate cap by repeatedly admitting and
    /// dropping its own slot. Bounded by `rate_cap` entries.
    source_admissions: std::collections::HashMap<JoinerSource, usize>,
    counts: UnreachableJoinerCounts,
}

/// The most silence closes [`ConnectionManager`] remembers (#6637). Read
/// only by a GET just woken by the close, so a few recent entries suffice.
const SILENT_CLOSES_MAX: usize = 256;

/// How long a recorded silence close counts (#6637). A GET reads it as soon
/// as the close orphans its attempt, so this only has to cover the event
/// loop delivering that.
const SILENT_CLOSE_FRESH: Duration = Duration::from_secs(10);

#[derive(Clone)]
pub(crate) struct ConnectionManager {
    /// Pending connection reservations, keyed by socket address.
    /// Each entry records the advertised location, creation timestamp, and a
    /// monotonic ownership token so an exiting attempt can release only its
    /// own reservation without wiping a newer one.
    pending_reservations: Arc<RwLock<BTreeMap<SocketAddr, PendingReservationEntry>>>,
    /// Failure reports per joiner and the admission rate window for the
    /// first-hop fallback admission (#6247, #6735). Bounded by
    /// [`UNREACHABLE_JOINER_MAX_TRACKED`]; entries expire after
    /// [`UNREACHABLE_JOINER_REPORT_WINDOW`].
    unreachable_joiners: Arc<Mutex<UnreachableJoiners>>,
    /// Monotonic token allocator for `pending_reservations` entries.
    next_reservation_token: Arc<AtomicU64>,
    /// Peers whose connection was recently closed because they went silent
    /// ([`crate::tracing::DisconnectReason::is_peer_silence`]), with when
    /// (#6637). Read by a client GET whose first hop dropped, to tell a peer
    /// cut off for silence (worth waiting for) from one that left or that
    /// this node dropped. Bounded: at most [`SILENT_CLOSES_MAX`] entries,
    /// oldest replaced first, and an entry older than [`SILENT_CLOSE_FRESH`]
    /// is ignored.
    silent_closes: Arc<Mutex<std::collections::VecDeque<(SocketAddr, tokio::time::Instant)>>>,
    /// Addresses whose ring entry a simulation injected with no transport
    /// (`apply_preseeded_connections`, #4233), so the ghost sweep leaves them
    /// for the transport made on first use (#6666). Written only by the
    /// simulation harness, and compiled only into test and simulation
    /// builds. Cleared when the entry is pruned.
    #[cfg(any(test, feature = "testing", feature = "simulation_tests"))]
    preseeded: Arc<DashMap<SocketAddr, ()>>,
    /// Mapping from socket address to location for established and in-progress connections.
    /// Entries are added by `add_connection` (established) and `record_pending_location`
    /// (speculative, during `should_accept`). Removed by `prune_connection` and
    /// `cleanup_stale_reservations` (orphan sweep).
    pub(super) location_for_peer: Arc<RwLock<BTreeMap<SocketAddr, Location>>>,
    pub(super) topology_manager: Arc<RwLock<TopologyManager>>,
    connections_by_location: Arc<RwLock<BTreeMap<Location, Vec<Connection>>>>,
    /// IPv6-only peers this gateway serves without them being in the ring
    /// (#7074, see [`super::leaves`]). Its lock is never held while another is
    /// taken. Entries end with their connection, in `prune_connection`.
    leaves: Arc<LeafTable>,
    /// Interim connections ongoing handshake or successfully open connections
    /// Is important to keep track of this so no more connections are accepted prematurely.
    own_location: Arc<AtomicU64>,
    /// Our own socket address and its provenance (unset, startup fallback,
    /// peer-observed, or statically configured).
    own_addr: Arc<Mutex<OwnAddrState>>,
    /// Mirror of `own_addr` that telemetry emitters read at emit time (see
    /// `TelemetryPeerId`). Written under the `own_addr` lock at every write of
    /// `own_addr`. Per node, shared with that node's `NodeConfig`.
    telemetry_learned_addr: crate::tracing::telemetry::TelemetryAddrCell,
    /// Whether `own_location` was set from an observed address, as opposed to
    /// configuration (#6378).
    location_from_observation: Arc<std::sync::atomic::AtomicBool>,
    is_gateway: bool,
    /// Mirror of `P2pConnManager.connections[addr].remote_version`, kept on
    /// `ConnectionManager` so op drivers (`operations::put::op_ctx_task`,
    /// reached via `op_manager.ring.connection_manager`) can gate emission of
    /// version-sensitive wire variants. The network-bridge layer
    /// (`P2pConnManager`) is not reachable from op drivers, so the
    /// `peer_supports_subscribe_hint`-style version check cannot read
    /// `P2pConnManager.connections` directly; this mirror closes that gap for
    /// the summary-first PUT probe (#4642 step 3-bis).
    ///
    /// Populated at connection establishment
    /// (`p2p_protoc::connection_lifecycle`, the same call site that populates
    /// `P2pConnManager.connections[addr].remote_version`) via
    /// `record_remote_version`, which writes the `Option` THROUGH — a `None`
    /// clears any prior entry.
    ///
    /// That unconditional write is load-bearing, and the reasoning this
    /// rustdoc used to carry was wrong. It claimed a stale entry could not
    /// matter because "any real reconnection at that address overwrites the
    /// entry before it is ever consulted". That holds only when the
    /// reconnection yields `Some`. It does NOT on the joiner->gateway path,
    /// where the gateway's `AckConnection` carries no version and the
    /// handshake yields `None`: under the old `if let Some(version)` guard
    /// nothing was written, so a peer that reconnected on an OLDER build kept
    /// its stale entry, we kept believing it was current, and it received a
    /// wire variant it could not decode — which closes the connection
    /// (`p2p_protoc.rs`, `ConnectionError::Serialization`) and reads as a
    /// transport fault.
    ///
    /// Pre-existing (`SUMMARY_FIRST_PUT_MIN_VERSION` had the same exposure),
    /// but hash-first (#4965) changes the frequency from rare to persistent:
    /// summary-first PUT consults the mirror only when PUTting to that peer,
    /// while hash-first consults it on EVERY interest-sync exchange with it.
    ///
    /// Unknown addresses (`None`) fail closed in every
    /// `version_supports_*` predicate.
    #[allow(clippy::type_complexity)]
    remote_version: Arc<RwLock<BTreeMap<SocketAddr, (u8, u8, u16)>>>,
    /// Test-only override for the summary-first PUT probe version floor,
    /// threaded exactly like `subscribe_hint_floor_override`. `None` in
    /// production (the real `SUMMARY_FIRST_PUT_MIN_VERSION` applies);
    /// `Some(floor)` only in a sim test that opted in via
    /// `SimNetwork::enable_summary_first_put`. See `NodeConfig`.
    summary_first_put_floor_override: Option<(u8, u8, u16)>,
    /// Test-only override for the hash-first summary version floor (#4965),
    /// threaded exactly like `summary_first_put_floor_override`. `None` in
    /// production (the real `HASH_FIRST_SUMMARIES_MIN_VERSION` applies).
    /// Simulations default it to an always-passing floor so the suite
    /// exercises the hash-first path before the crate version reaches the
    /// production floor. See `NodeConfig`.
    hash_first_summaries_floor_override: Option<(u8, u8, u16)>,
    /// How this node encodes and decodes the QUIC-native connect variants:
    /// the floor (`NodeConfig::quic_native_floor_override` or the production
    /// one) and the simulation's pre-floor decoder mode.
    native_wire: crate::operations::connect::native::NativeWire,
    /// This node's QUIC-native connect state: readiness.
    native_connect: Arc<crate::operations::connect::native::NativeConnectState>,
    /// Version-gate refusal counters (#5156). Both `supports_hash_first_summaries`
    /// and `supports_summary_first_put` fail closed to the full-bytes fallback
    /// for two causes with opposite implications — a pre-floor peer self-heals
    /// as the fleet upgrades, an unknown remote version never does (it is
    /// documented on joiner->gateway `AckConnection` links, `peer_connection.rs`)
    /// — and until now nothing told the two apart. Each gate increments its own
    /// pair directly, at the point it decides, so the count can never drift from
    /// the decision it describes (see the "Metric describing a filtering
    /// decision" row in `.claude/rules/bug-prevention-patterns.md`: a count
    /// re-derived at the call site, e.g. by subtracting set sizes, silently
    /// keeps reporting a plausible number after the filter it claims to measure
    /// is deleted). Cheap `Relaxed` atomics, read once per `router_snapshot`
    /// cadence via `version_gate_refusal_stats`; never blocks.
    hash_first_declined_unknown_version: Arc<AtomicU64>,
    hash_first_declined_pre_floor: Arc<AtomicU64>,
    summary_first_put_declined_unknown_version: Arc<AtomicU64>,
    summary_first_put_declined_pre_floor: Arc<AtomicU64>,
    /// Test-only override for the originator-target-list version floor
    /// (#5147), threaded exactly like `summary_first_put_floor_override`.
    /// `None` in production (the real `BROADCAST_TARGET_LIST_MIN_VERSION`
    /// applies). Simulations default it OFF — this gate changes fan-out
    /// BEHAVIOUR, not just an encoding — so a sim opts in explicitly via
    /// `SimNetwork::enable_broadcast_target_list`. See `NodeConfig`.
    broadcast_target_list_floor_override: Option<(u8, u8, u16)>,
    /// Test-only override for the digest-first anti-entropy version floor
    /// (#5157). `None` in production (`ANTI_ENTROPY_DIGEST_MIN_VERSION`).
    anti_entropy_digest_floor_override: Option<(u8, u8, u16)>,
    /// Test-only override for the hash-before-stream version floor. `None` in
    /// production (`HASH_BEFORE_STREAM_MIN_VERSION`).
    hash_before_stream_floor_override: Option<(u8, u8, u16)>,
    /// Test-only override for the code-hash-first GET/PUT version floor. `None`
    /// in production (`CODE_HASH_FIRST_MIN_VERSION`).
    code_hash_first_floor_override: Option<(u8, u8, u16)>,
    /// Test-only override for the Plumtree broadcast-tree version floor. `None`
    /// in production (`PLUMTREE_MIN_VERSION`).
    plumtree_floor_override: Option<(u8, u8, u16)>,
    /// Test-only override for the streamed large broadcast delta version floor.
    /// `None` in production (`STREAM_DELTA_MIN_VERSION`).
    stream_delta_floor_override: Option<(u8, u8, u16)>,
    /// Test-only override for the delta summary-digest version floor. `None` in
    /// production (`DELTA_SUMMARY_DIGEST_MIN_VERSION`).
    delta_summary_digest_floor_override: Option<(u8, u8, u16)>,
    /// Transient connections keyed by socket address.
    transient_connections: Arc<DashMap<SocketAddr, TransientEntry>>,
    /// Addresses of the transports the network bridge holds open, whether or
    /// not they are ring connections or still tracked as transient (a
    /// transient entry expires while its transport can stay open). Written by
    /// the bridge's `ConnectionMap::insert` / `remove`, the only ways that
    /// map's keys change, so it holds exactly those keys; bounded by it.
    open_transports: Arc<crate::util::CompactDashSet<SocketAddr>>,
    /// Configured remote gateway addresses (excluding this node's own public
    /// key). Used by `apply_observed_address` to reject peer-reported external
    /// addresses that collide with a configured remote gateway.
    remote_gateway_addrs: Arc<HashSet<SocketAddr>>,
    /// The configured gateways' addresses at which they would serve this node
    /// as a leaf ([`super::leaves::leaf_addresses`]).
    leaf_gateway_addrs: Arc<HashSet<SocketAddr>>,
    transient_in_use: Arc<AtomicUsize>,
    transient_budget: usize,
    /// Transient entries per source (IPv4 address or IPv6 /64), each at most
    /// `transient_source_share`. Kept equal to the sources of
    /// `transient_connections`: every insert counts, every removal releases.
    transient_per_source: Arc<DashMap<TransientSource, usize>>,
    /// `max(MIN_TRANSIENT_SOURCE_SHARE, transient_budget / TRANSIENT_SOURCE_SHARE_DIVISOR)`.
    transient_source_share: usize,
    transient_source_refusals: Arc<AtomicU64>,
    transient_evictions: Arc<AtomicU64>,
    /// Transient evictions per victim address, for tests that bound how often
    /// one joiner is evicted.
    #[cfg(test)]
    transient_evictions_by_victim: Arc<DashMap<SocketAddr, u64>>,
    /// `should_accept` refusals made because open connections, pending
    /// reservations and the candidate together reach `max_connections` (and
    /// no lattice exemption admitted it), for tests that must tell a
    /// saturated ring from one with room (#6744). Other gates that refuse
    /// near the cap (the first-hop fallback ceiling, promotion at the cap) are
    /// not counted.
    #[cfg(test)]
    refused_at_max_connections: Arc<AtomicU64>,
    /// Transient entries in registration order, as `(addr, generation)`;
    /// entries no longer in the map are skipped and dropped lazily.
    transient_order: Arc<Mutex<std::collections::VecDeque<(SocketAddr, u64)>>>,
    transient_generation: Arc<AtomicU64>,
    /// Generations of held entries promoted before their TTL, until their
    /// TTL timer asks (`take_promoted_within_ttl`), with when.
    transient_promoted_within_ttl: Arc<DashMap<u64, Instant>>,
    transient_ttl: Duration,
    pub min_connections: usize,
    pub max_connections: usize,
    pub rnd_if_htl_above: usize,
    pub pub_key: Arc<TransportPublicKey>,
    /// Number of CONNECT operations currently being routed through this node.
    connect_in_flight: Arc<AtomicUsize>,
    /// Maximum concurrent CONNECT operations this node will route.
    /// Gateways use a bounded value; non-gateways use usize::MAX (unlimited).
    max_concurrent_connects: usize,
    /// Addresses that recently failed NAT traversal. Pre-populated into the
    /// CONNECT `visited` bloom filter so routing nodes skip these peers.
    /// Jitter is applied once at `record_failed_addr` time and stored as a
    /// `retry_after` instant, so consecutive reads are always consistent.
    recently_failed_addrs: Arc<parking_lot::Mutex<TrackedBackoff<SocketAddr>>>,
    /// Peers that have advertised readiness to accept non-CONNECT operations.
    ready_peers: Arc<crate::util::CompactDashSet<SocketAddr>>,
    /// Minimum connections before this peer advertises readiness.
    /// 0 means readiness gating is disabled (all peers treated as ready).
    pub min_ready_connections: usize,
    /// Tracks when each peer connection was established.
    /// Used for optimistic readiness timeout: if a peer hasn't sent a ReadyState
    /// message but has been connected for longer than `OPTIMISTIC_READY_TIMEOUT`,
    /// we treat them as ready (assuming the ReadyState message was lost).
    connected_since: Arc<RwLock<BTreeMap<SocketAddr, Instant>>>,
    /// Per-peer routing health statistics for eviction decisions.
    pub(crate) peer_health: Arc<Mutex<PeerHealthTracker>>,
    /// Consecutive CONNECT failures for location jitter and the time of the last failure.
    /// Incremented on failed hole-punch, reset on successful connect.
    /// The stored `Option<Instant>` enables time-based decay: consecutive failures
    /// accumulated during an idle period are partially wound down before the next
    /// attempt, preventing artificially inflated jitter after idle periods.
    connect_jitter_failures: Arc<parking_lot::Mutex<(u32, Option<Instant>)>>,
    /// Per-peer CONNECT acceptor reliability. Tracks success/attempt counts
    /// to estimate the probability that a peer can successfully accept a
    /// connection (primarily: NAT hole-punch success rate). Bounded to
    /// [`Self::ACCEPTOR_STATS_MAX_ENTRIES`] entries between periodic sweeps.
    ///
    /// Key: peer socket address
    /// Value: AcceptorStats (successes, attempts, last_updated)
    acceptor_reliability: Arc<parking_lot::RwLock<BTreeMap<SocketAddr, AcceptorStats>>>,
    /// Nearest-neighbor lattice discovery health counters (telemetry only).
    /// `lattice_probes_issued`: route-to-self probes fired since startup;
    /// `lattice_probe_improvements`: probes that found a strictly-closer peer
    /// (filled or tightened an edge). Incremented from the maintenance loop,
    /// surfaced via the dashboard ring-stats provider.
    lattice_probes_issued: Arc<AtomicU64>,
    lattice_probe_improvements: Arc<AtomicU64>,
    /// Latest probe generation whose acceptor was not a lattice edge (#5814),
    /// on the successor ([0]) and predecessor ([1]) side.
    lattice_probe_misses: Arc<[AtomicU64; 2]>,
    /// Latest probe generation whose acceptor WAS a lattice edge but could not
    /// be connected (#5814).
    lattice_probe_failed_hit: Arc<AtomicU64>,
    lattice_probe_miss_total: Arc<AtomicU64>,
}

/// Lattice probe evidence by scheduler generation, see
/// [`ConnectionManager::record_lattice_probe_result`]: the latest generation
/// with a miss on each side, and the latest with a closer peer that could not
/// be connected.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct LatticeProbeMisses {
    pub succ: u64,
    pub pred: u64,
    pub failed_hit: u64,
}

/// A point-in-time read of the version-gate refusal counters (#5156). See
/// [`ConnectionManager::version_gate_refusal_stats`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct VersionGateRefusalStats {
    pub hash_first_declined_unknown_version: u64,
    pub hash_first_declined_pre_floor: u64,
    pub summary_first_put_declined_unknown_version: u64,
    pub summary_first_put_declined_pre_floor: u64,
}

/// `ceil(min(min_connections, max_connections) / PUT_TERMINUS_MIN_CONNECTIONS_DIVISOR)`.
///
/// Measured against "well below the connectivity this node is configured to
/// reach": a node configured with a `max_connections` below its
/// `min_connections` cannot reach the latter, so the smaller of the two is the
/// target. Production is unchanged (min 25 is below max 64 or 200, floor 9).
/// An operator who sets max below min therefore lowers the floor
/// proportionally. The field data is in absolute counts (the split is at 8
/// connections), so that scaling is an assumption.
pub(crate) fn put_terminus_floor(min_connections: usize, max_connections: usize) -> usize {
    min_connections
        .min(max_connections)
        .div_ceil(ConnectionManager::PUT_TERMINUS_MIN_CONNECTIONS_DIVISOR)
}

/// The PUT under-connected decision on plain numbers (see
/// [`ConnectionManager::is_underconnected_for_put_terminus`]).
/// `min_ready_connections == 0` disables the joining half, as for
/// `is_self_ready`.
pub(crate) fn put_is_underconnected(
    established_connections: usize,
    min_connections: usize,
    max_connections: usize,
    min_ready_connections: usize,
) -> bool {
    established_connections < put_terminus_floor(min_connections, max_connections)
        || (min_ready_connections != 0 && established_connections < min_ready_connections)
}

impl ConnectionManager {
    pub fn new(config: &NodeConfig) -> Self {
        let min_connections = if let Some(v) = config.min_number_conn {
            v
        } else {
            Ring::DEFAULT_MIN_CONNECTIONS
        };

        let max_connections = if let Some(v) = config.max_number_conn {
            v
        } else if config.is_gateway {
            // Gateways keep a higher connection cap (200) for bootstrap and
            // routing diversity while regular peers stay in the small-world
            // degree range (64).
            Ring::DEFAULT_GATEWAY_MAX_CONNECTIONS.max(min_connections)
        } else {
            Ring::DEFAULT_MAX_CONNECTIONS.max(min_connections)
        };

        let max_upstream_bandwidth = if let Some(v) = config.max_upstream_bandwidth {
            v
        } else {
            Ring::DEFAULT_MAX_UPSTREAM_BANDWIDTH
        };

        let max_downstream_bandwidth = if let Some(v) = config.max_downstream_bandwidth {
            v
        } else {
            Ring::DEFAULT_MAX_DOWNSTREAM_BANDWIDTH
        };

        let rnd_if_htl_above = if let Some(v) = config.rnd_if_htl_above {
            v
        } else {
            Ring::DEFAULT_RAND_WALK_ABOVE_HTL
        };

        let own_location = if let Some(location) = config.location {
            AtomicU64::new(u64::from_le_bytes(location.as_f64().to_le_bytes()))
        } else if let Some(addr) = config.own_addr {
            // if the address is set, compute location from it (gateway case)
            let location = Location::from_address(&addr);
            AtomicU64::new(u64::from_le_bytes(location.as_f64().to_le_bytes()))
        } else {
            // for location here consider -1 == None
            AtomicU64::new(u64::from_le_bytes((-1f64).to_le_bytes()))
        };

        let min_ready_connections = config.relay_ready_connections.unwrap_or(0);

        let mut cm = Self::init(
            max_upstream_bandwidth,
            max_downstream_bandwidth,
            min_connections,
            max_connections,
            rnd_if_htl_above,
            (
                config.key_pair.public().clone(),
                config.own_addr,
                own_location,
            ),
            config.is_gateway,
            config.transient_budget,
            config.transient_ttl,
            min_ready_connections,
        );
        // Set after init (rather than threading through init's many call sites):
        // None for test-helper constructions, Some(floor) when a sim opts in.
        cm.telemetry_learned_addr = config.telemetry_learned_addr.clone();
        *cm.telemetry_learned_addr.write() = config.own_addr;
        cm.summary_first_put_floor_override = config.summary_first_put_floor_override;
        cm.hash_first_summaries_floor_override = config.hash_first_summaries_floor_override;
        cm.native_wire = crate::operations::connect::native::NativeWire::new(
            config.quic_native_floor_override,
            config.native_wire_pre_floor,
        );
        let native_connect = crate::operations::connect::native::NativeConnectState::new(
            config.native_connect_override,
        )
        .with_gateway_join_override(config.native_gateway_join_override)
        .with_joiner_off(config.native_joiner_off)
        .with_refuses_decisions(config.native_refuses_decisions)
        .with_acceptor_setup_limit(cm.max_connections);
        native_connect.set_native_gateways(
            config
                .gateways
                .iter()
                .flat_map(crate::node::InitPeerNode::native_addrs),
        );
        cm.native_connect = Arc::new(native_connect);
        let own_pub_key = config.key_pair.public();
        cm.remote_gateway_addrs = Arc::new(
            config
                .gateways
                .iter()
                .filter(|gw| &gw.peer_key_location().pub_key != own_pub_key)
                .flat_map(crate::node::InitPeerNode::peers)
                .filter_map(|gw| gw.socket_addr())
                .map(crate::transport::normalize_mapped_addr)
                .collect(),
        );
        cm.leaf_gateway_addrs = Arc::new(super::leaves::leaf_addresses(
            config.gateways.iter().map(|gw| {
                gw.peers()
                    .filter_map(|gw| gw.socket_addr())
                    .map(crate::transport::normalize_mapped_addr)
                    .collect()
            }),
        ));
        cm.broadcast_target_list_floor_override = config.broadcast_target_list_floor_override;
        cm.anti_entropy_digest_floor_override = config.anti_entropy_digest_floor_override;
        cm.hash_before_stream_floor_override = config.hash_before_stream_floor_override;
        cm.code_hash_first_floor_override = config.code_hash_first_floor_override;
        cm.plumtree_floor_override = config.plumtree_floor_override;
        cm.stream_delta_floor_override = config.stream_delta_floor_override;
        cm.delta_summary_digest_floor_override = config.delta_summary_digest_floor_override;
        cm
    }

    #[allow(clippy::too_many_arguments)]
    fn init(
        max_upstream_bandwidth: Rate,
        max_downstream_bandwidth: Rate,
        min_connections: usize,
        max_connections: usize,
        rnd_if_htl_above: usize,
        (pub_key, own_addr, own_location): (TransportPublicKey, Option<SocketAddr>, AtomicU64),
        is_gateway: bool,
        transient_budget: usize,
        transient_ttl: Duration,
        min_ready_connections: usize,
    ) -> Self {
        let topology_manager = Arc::new(RwLock::new(TopologyManager::new(Limits {
            max_upstream_bandwidth,
            max_downstream_bandwidth,
            min_connections,
            max_connections,
        })));

        Self {
            connections_by_location: Arc::new(RwLock::new(BTreeMap::new())),
            leaves: Arc::new(LeafTable::new(max_connections)),
            location_for_peer: Arc::new(RwLock::new(BTreeMap::new())),
            pending_reservations: Arc::new(RwLock::new(BTreeMap::new())),
            unreachable_joiners: Arc::new(Mutex::new(UnreachableJoiners::default())),
            #[cfg(any(test, feature = "testing", feature = "simulation_tests"))]
            preseeded: Arc::new(crate::util::compact_dashmap()),
            next_reservation_token: Arc::new(AtomicU64::new(1)),
            silent_closes: Arc::new(Mutex::new(std::collections::VecDeque::new())),
            topology_manager,
            own_location: own_location.into(),
            own_addr: Arc::new(Mutex::new(
                own_addr.map_or(OwnAddrState::Unset, OwnAddrState::Configured),
            )),
            telemetry_learned_addr: Arc::new(parking_lot::RwLock::new(own_addr)),
            location_from_observation: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            is_gateway,
            remote_version: Arc::new(RwLock::new(BTreeMap::new())),
            // Default off; `new(config)` overrides from config after init.
            summary_first_put_floor_override: None,
            hash_first_summaries_floor_override: None,
            native_wire: crate::operations::connect::native::NativeWire::new(None, false),
            native_connect: Arc::new(crate::operations::connect::native::NativeConnectState::new(
                None,
            )),
            hash_first_declined_unknown_version: Arc::new(AtomicU64::new(0)),
            hash_first_declined_pre_floor: Arc::new(AtomicU64::new(0)),
            summary_first_put_declined_unknown_version: Arc::new(AtomicU64::new(0)),
            summary_first_put_declined_pre_floor: Arc::new(AtomicU64::new(0)),
            broadcast_target_list_floor_override: None,
            anti_entropy_digest_floor_override: None,
            hash_before_stream_floor_override: None,
            code_hash_first_floor_override: None,
            plumtree_floor_override: None,
            stream_delta_floor_override: None,
            delta_summary_digest_floor_override: None,
            transient_connections: Arc::new(crate::util::compact_dashmap()),
            open_transports: Arc::new(crate::util::CompactDashSet::new()),
            remote_gateway_addrs: Arc::new(HashSet::new()),
            leaf_gateway_addrs: Arc::new(HashSet::new()),
            transient_in_use: Arc::new(AtomicUsize::new(0)),
            transient_budget,
            transient_per_source: Arc::new(crate::util::compact_dashmap()),
            transient_source_share: transient_source_share(transient_budget),
            transient_source_refusals: Arc::new(AtomicU64::new(0)),
            transient_evictions: Arc::new(AtomicU64::new(0)),
            #[cfg(test)]
            transient_evictions_by_victim: Arc::default(),
            #[cfg(test)]
            refused_at_max_connections: Arc::new(AtomicU64::new(0)),
            transient_order: Arc::new(Mutex::new(std::collections::VecDeque::new())),
            transient_generation: Arc::new(AtomicU64::new(0)),
            transient_promoted_within_ttl: Arc::new(crate::util::compact_dashmap()),
            transient_ttl,
            min_connections,
            max_connections,
            rnd_if_htl_above,
            pub_key: Arc::new(pub_key),
            connect_in_flight: Arc::new(AtomicUsize::new(0)),
            max_concurrent_connects: if is_gateway {
                MAX_CONCURRENT_GATEWAY_CONNECTS
            } else {
                usize::MAX
            },
            recently_failed_addrs: Arc::new(parking_lot::Mutex::new(TrackedBackoff::new(
                ExponentialBackoff::new(FAILED_ADDR_BASE_TTL, FAILED_ADDR_MAX_TTL),
                FAILED_ADDR_MAX_ENTRIES,
            ))),
            ready_peers: Arc::new(crate::util::CompactDashSet::new()),
            min_ready_connections,
            connected_since: Arc::new(RwLock::new(BTreeMap::new())),
            peer_health: Arc::new(Mutex::new(PeerHealthTracker::new())),
            connect_jitter_failures: Arc::new(parking_lot::Mutex::new((0, None))),
            acceptor_reliability: Arc::new(parking_lot::RwLock::new(BTreeMap::new())),
            lattice_probes_issued: Arc::new(AtomicU64::new(0)),
            lattice_probe_improvements: Arc::new(AtomicU64::new(0)),
            lattice_probe_misses: Arc::new([AtomicU64::new(0), AtomicU64::new(0)]),
            lattice_probe_failed_hit: Arc::new(AtomicU64::new(0)),
            lattice_probe_miss_total: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Try to admit a new connect operation for routing.
    /// Returns `None` if the node is at capacity for concurrent connects.
    /// Returns `Some(ConnectAdmissionGuard)` on success — the slot is automatically
    /// released when the guard is dropped, preventing leaks on error paths.
    #[must_use]
    pub fn try_admit_connect(&self) -> Option<ConnectAdmissionGuard> {
        loop {
            let current = self.connect_in_flight.load(Ordering::Acquire);
            if current >= self.max_concurrent_connects {
                return None;
            }
            if self
                .connect_in_flight
                .compare_exchange_weak(current, current + 1, Ordering::SeqCst, Ordering::Relaxed)
                .is_ok()
            {
                return Some(ConnectAdmissionGuard::new(self.connect_in_flight.clone()));
            }
        }
    }

    /// Whether a node should accept a new node connection or not based
    /// on the relative location and other conditions.
    ///
    /// Does not panic when this node has no location assigned yet: every clause
    /// that needs the own location guards `get_stored_location()` and falls
    /// through to a location-independent decision.
    pub fn should_accept(&self, location: Location, addr: SocketAddr) -> bool {
        self.should_accept_with_token(location, addr).is_some()
    }

    /// Like [`Self::should_accept`], returning the exact monotonic reservation
    /// token allocated on acceptance so callers can release only their own
    /// reservation via [`Self::release_pending_reservation_if_token`] without
    /// a separate lookup race.
    pub fn should_accept_with_token(&self, location: Location, addr: SocketAddr) -> Option<u64> {
        // Don't accept connections from ourselves
        if let Some(own_addr) = self.get_own_addr() {
            if own_addr == addr {
                tracing::warn!(
                    addr = %addr,
                    peer_location = %location,
                    "should_accept: rejecting self-connection attempt"
                );
                return None;
            }
        }
        let open = self.connection_count();
        let now = Instant::now();
        let reserved_before = self
            .pending_reservations
            .read()
            .iter()
            .filter(|(_, (_, created, _))| now.duration_since(*created) <= PENDING_RESERVATION_TTL)
            .count();

        tracing::debug!(
            addr = %addr,
            peer_location = %location,
            open,
            reserved_before,
            is_gateway = self.is_gateway,
            min = self.min_connections,
            max = self.max_connections,
            rnd_if_htl_above = self.rnd_if_htl_above,
            "should_accept: evaluating direct acceptance guard"
        );

        if self.is_gateway && (open > 0 || reserved_before > 0) {
            tracing::debug!(
                addr = %addr,
                peer_location = %location,
                open,
                reserved_before,
                "Gateway evaluating additional direct connection (post-bootstrap)"
            );
        }

        if self.location_for_peer.read().get(&addr).is_some() {
            // Already connected or pending with this peer. Reject so the CONNECT
            // routes uphill to discover new, unconnected peers. Without this,
            // gap-based targeting repeatedly terminates at the same already-connected
            // peer, preventing connection growth beyond the initial neighborhood.
            tracing::debug!(
                addr = %addr,
                peer_location = %location,
                "Peer already pending/connected; rejecting to route uphill for diversity"
            );
            return None;
        }

        let token = self
            .next_reservation_token
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        {
            let mut pending = self.pending_reservations.write();
            pending.insert(addr, (location, Instant::now(), token));
        }

        let total_conn = match reserved_before
            .checked_add(1)
            .and_then(|val| val.checked_add(open))
        {
            Some(val) => val,
            None => {
                tracing::error!(
                    addr = %addr,
                    peer_location = %location,
                    reserved_before,
                    open,
                    "connection counters would overflow; rejecting connection"
                );
                self.pending_reservations.write().remove(&addr);
                return None;
            }
        };

        if open == 0 {
            tracing::debug!(
                addr = %addr,
                peer_location = %location,
                "should_accept: first connection -> accepting"
            );
            return Some(token);
        }

        // Nearest-neighbor lattice clause (mechanism 3). BEFORE the Kleinberg
        // score paths: unconditionally accept a candidate that would become this
        // peer's new nearest ring-neighbor ON ITS OWN SIDE — its successor side
        // (higher location, signed_distance > 0) or its predecessor side (lower
        // location, signed_distance < 0). The test is STRICTLY PER-SIDE: a
        // candidate on the successor side is compared only to the current nearest
        // successor, never to the predecessor. A global "closer than any current
        // connection" test would only ever tighten ONE edge and let the other
        // side go quiet, which dead-ends ~half of last-mile lookups; both edges
        // are required for the closed undirected cycle greedy-to-closest needs.
        //
        // Under `max_connections` this fires for a fill OR a tighten (bypassing
        // Kleinberg, no displacement). AT/OVER max a strictly-closer per-side
        // nearest (tighten OR fill) is admitted up to the bounded ceiling
        // `max_connections + LATTICE_OVERMAX_SLACK` — see
        // `admits_lattice_edge_over_cap`. Admitting over max displaces one long
        // link (the over-max prune in topology.rs then drops a farther,
        // non-lattice connection — never a protected lattice edge). TIGHTENING at
        // capacity is deliberate: the lattice continuously pulls each peer toward
        // its TRUE nearest ring neighbors, not just filling empty sides.
        // Self-bounding on each side: it fires only for a candidate closer than
        // every current connection on that side, a strictly decreasing sequence,
        // so it cannot admit an unbounded stream.
        //
        // SECURITY (eclipse) — DISCLOSED and ACCEPTED tradeoff: this makes
        // per-side nearest admission DETERMINISTIC (pre-lattice a very-close peer
        // was often REJECTED by the probabilistic Kleinberg evaluator), and the
        // retention exemption (topology.rs) removes the score-based swap as a
        // safety valve, leaving LIVENESS eviction only — a responsive-but-malicious
        // nearest neighbor is not shed by scoring. The candidate location is
        // ADDRESS-DERIVED (`Location::from_address` masks host bits — a whole IPv4
        // /24, or IPv6 /48, collapses to one location; port participates only for
        // loopback), and the operator blocklist is checked in connect.rs BEFORE
        // should_accept so this force-accept cannot bypass it.
        //
        // The IPv6 cost is NOT symmetric with IPv4, and the honest disclosure is:
        // a single routed IPv6 allocation (an ISP hands out a /48, /56, or /64 per
        // customer) already yields a VAST number of distinct /48 `Location`s
        // essentially for free, so an attacker can cheaply mint locations that
        // straddle a chosen victim's own location and become BOTH of that victim's
        // per-side nearest edges — a targeted last-mile eclipse of that one
        // victim's 2 lattice slots. What it is NOT: a network partition or a global
        // takeover. The damage is bounded to the two slots of a
        // SPECIFICALLY-TARGETED victim (it does not compound across the ring), the
        // exemption only ever protects whoever is GENUINELY per-side nearest, and a
        // closer HONEST peer force-displaces the attacker. The project lead has
        // EXPLICITLY ACCEPTED this tradeoff: cheap IPv6 last-mile eclipse of a
        // single victim's 2 slots, in exchange for the findability the guaranteed
        // lattice buys. A routing-correctness eviction signal (shedding a
        // responsive peer that drops/corrupts payloads) is future work.
        let nn_override = if self.nn_lattice_active() {
            if let Some(me) = self.get_stored_location() {
                let cand_signed = me.signed_distance(location);
                let cand_dist = cand_signed.abs();
                if cand_dist == 0.0 {
                    // A candidate exactly at own location is on neither side.
                    false
                } else {
                    let successor_side = cand_signed > 0.0;
                    let current_nearest = self
                        .nearest_lattice_neighbor_dist(successor_side)
                        .unwrap_or(f64::INFINITY);
                    let fires = cand_dist < current_nearest;
                    if fires {
                        tracing::debug!(
                            addr = %addr,
                            peer_location = %location,
                            cand_dist,
                            current_nearest,
                            side = if successor_side { "successor" } else { "predecessor" },
                            "should_accept: nearest-neighbor lattice force-accept (new nearest on its side)"
                        );
                    }
                    fires
                }
            } else {
                false
            }
        } else {
            false
        };

        // Use actual open connections (not inflated total_conn) for the
        // min_connections threshold. Pending reservations are speculative —
        // many fail to complete — so counting them pushes nodes into the
        // topology evaluator path prematurely, causing rejections when the
        // node genuinely needs more connections.
        // total_conn (which includes pending) is still used for max_connections
        // to prevent over-commitment.
        let accepted = if total_conn >= self.max_connections {
            tracing::debug!(
                addr = %addr,
                peer_location = %location,
                total_conn,
                "should_accept: rejected (max connections reached)"
            );
            false
        } else if open < self.min_connections {
            // Below min_connections: use gap score as a soft probabilistic
            // filter to shape the distribution during bootstrap. We don't use
            // the strict ConnectionEvaluator here because its "beat all in
            // window" policy would accept at most one connection per window,
            // stalling bootstrap when many peers try to connect.
            //
            // Below KLEINBERG_FILTER_MIN_CONNECTIONS we always accept (too few
            // connections for a meaningful gap score). Above that, selectivity
            // scales with how close we are to min_connections:
            //   - At KLEINBERG_FILTER_MIN_CONNECTIONS: floor ~0.9 (accept almost all)
            //   - Approaching min_connections: floor ~0.3 (be selective)
            // This prevents bootstrap stalls when NAT traversal is unreliable
            // while still shaping topology as the node fills up.
            let accepted = if open < KLEINBERG_FILTER_MIN_CONNECTIONS {
                true
            } else if let Some(me) = self.get_stored_location() {
                let score = self.compute_kleinberg_score(me, location);
                // Compute a sliding floor based on how far we are from min_connections.
                // progress=0.0 at KLEINBERG_FILTER_MIN_CONNECTIONS, 1.0 at min_connections.
                let range = self
                    .min_connections
                    .saturating_sub(KLEINBERG_FILTER_MIN_CONNECTIONS);
                let progress = if range > 0 {
                    (open - KLEINBERG_FILTER_MIN_CONNECTIONS) as f64 / range as f64
                } else {
                    1.0
                };
                // Floor slides from 0.9 (desperate for connections) to 0.3 (nearly full).
                let floor = 0.9 - 0.6 * progress;
                let accept_prob = (floor + score).min(1.0);
                tracing::debug!(
                    open,
                    min = self.min_connections,
                    %progress,
                    %floor,
                    %score,
                    %accept_prob,
                    "should_accept: sliding Kleinberg floor"
                );
                GlobalRng::random_range(0.0..1.0) < accept_prob
            } else {
                true
            };

            tracing::debug!(
                addr = %addr,
                peer_location = %location,
                open,
                total_conn,
                accepted,
                "should_accept: below min_connections (Kleinberg soft filter)"
            );
            accepted
        } else {
            // At/above min_connections: feed gap score through the
            // ConnectionEvaluator which picks the best candidate from recent
            // arrivals. This rate-limits acceptance to maintain topology
            // quality while the node has enough connections for routing.
            let accepted = if let Some(me) = self.get_stored_location() {
                let score = self.compute_kleinberg_score(me, location);
                self.topology_manager
                    .write()
                    .evaluate_new_connection_with_score(addr, score, Instant::now())
            } else {
                true
            };

            tracing::debug!(
                addr = %addr,
                peer_location = %location,
                total_conn,
                accepted,
                "should_accept: above min_connections (Kleinberg evaluator)"
            );
            accepted
        };
        // Nearest-neighbor lattice force-accept (mechanism 3). A new per-side
        // nearest neighbor is admitted regardless of the Kleinberg verdict. UNDER
        // max this admits a fill OR a tighten (no displacement, just bypassing
        // Kleinberg). AT/OVER max, a strictly-closer per-side nearest (tighten OR
        // fill) is admitted within the over-cap ceiling, displacing a non-lattice
        // long link on the next over-max prune tick (see
        // `admits_lattice_edge_over_cap`).
        let accepted = accepted
            || (nn_override && total_conn < self.max_connections)
            // At/over max, admit a strictly-closer per-side nearest (tighten OR
            // fill) within the over-cap ceiling.
            || self.admits_lattice_edge_over_cap(location);
        tracing::debug!(
            addr = %addr,
            peer_location = %location,
            accepted,
            total_conn,
            open_connections = open,
            reserved_connections = self.pending_reservations.read().len(),
            max_connections = self.max_connections,
            min_connections = self.min_connections,
            "should_accept: final decision"
        );
        if !accepted {
            #[cfg(test)]
            if total_conn >= self.max_connections {
                self.refused_at_max_connections
                    .fetch_add(1, Ordering::Relaxed);
            }
            self.pending_reservations.write().remove(&addr);
            None
        } else {
            tracing::debug!(
                addr = %addr,
                peer_location = %location,
                total_conn,
                "should_accept: accepted (reserving spot)"
            );
            self.record_pending_location(addr, location);
            Some(token)
        }
    }

    /// Records a first-hop fallback failure report for the joiner at `addr`
    /// (`ConnectFailed` for a relayed acceptor under #6247, or a failed
    /// transaction that saw a real downstream `Rejected` under #6735), and
    /// returns the joiner's reports within [`UNREACHABLE_JOINER_REPORT_WINDOW`]
    /// including this one. Kept across the joiner's CONNECT transactions: a
    /// stranded joiner starts a new transaction after each one ends, so one
    /// transaction rarely sees more than one failure.
    pub fn record_unreachable_joiner_report(&self, addr: SocketAddr) -> u32 {
        // A joiner that is already a ring peer of this node is not stranded:
        // its maintenance CONNECTs fail punches like anyone's, and counting
        // them would only send it through an admission that refuses it.
        if self.location_for_peer.read().contains_key(&addr) {
            return 0;
        }
        let now = Instant::now();
        let mut state = self.unreachable_joiners.lock();
        let reports = &mut state.reports;
        if let Some((count, last)) = reports.get_mut(&addr) {
            // The window runs from the LAST report, so a joiner retrying
            // every few minutes keeps its count.
            let within = now.duration_since(*last) <= UNREACHABLE_JOINER_REPORT_WINDOW;
            *count = if within { count.saturating_add(1) } else { 1 };
            *last = now;
            return *count;
        }
        if reports.len() >= UNREACHABLE_JOINER_MAX_TRACKED {
            reports.retain(|_, (_, last)| {
                now.duration_since(*last) <= UNREACHABLE_JOINER_REPORT_WINDOW
            });
        }
        if reports.len() >= UNREACHABLE_JOINER_MAX_TRACKED {
            // Prefer evicting the oldest entry from the largest non-loopback
            // source (when any source holds multiple entries) so one host
            // cycling ephemeral ports cannot evict honest joiners' reports.
            // Uses a BTreeMap (ordered by JoinerSource) and breaks ties by
            // oldest entry timestamp for deterministic eviction.
            let mut per_source: BTreeMap<JoinerSource, (usize, Instant)> = BTreeMap::new();
            for (addr, (_, last)) in reports.iter() {
                if !addr.ip().to_canonical().is_loopback() {
                    per_source
                        .entry(JoinerSource::of(*addr))
                        .and_modify(|(count, oldest)| {
                            *count += 1;
                            if *last < *oldest {
                                *oldest = *last;
                            }
                        })
                        .or_insert((1, *last));
                }
            }
            let dominant_source = per_source
                .into_iter()
                .filter(|(_, (count, _))| *count > 1)
                .max_by(|(_, (c1, old1)), (_, (c2, old2))| c1.cmp(c2).then_with(|| old2.cmp(old1)))
                .map(|(src, _)| src);
            let victim = match dominant_source {
                Some(src) => reports
                    .iter()
                    .filter(|(a, _)| {
                        !a.ip().to_canonical().is_loopback() && JoinerSource::of(**a) == src
                    })
                    .min_by_key(|(a, (_, last))| (*last, *a))
                    .map(|(a, _)| *a),
                None => reports
                    .iter()
                    .min_by_key(|(a, (_, last))| (*last, *a))
                    .map(|(a, _)| *a),
            };
            if let Some(victim) = victim {
                reports.remove(&victim);
            }
        }
        reports.insert(addr, (1, now));
        1
    }

    /// Cumulative outcome counts of [`Self::should_accept_first_hop_fallback`].
    #[cfg(test)]
    pub fn unreachable_joiner_counts(&self) -> UnreachableJoinerCounts {
        self.unreachable_joiners.lock().counts
    }

    /// Test convenience wrapper for [`Self::should_accept_first_hop_fallback`]
    /// with [`FirstHopFallbackCause::UnreachableAcceptor`] (#6247).
    #[cfg(test)]
    pub fn should_accept_unreachable_joiner(&self, location: Location, addr: SocketAddr) -> bool {
        self.should_accept_first_hop_fallback(
            location,
            addr,
            FirstHopFallbackCause::UnreachableAcceptor,
        )
    }

    /// Admission for a joiner this node can reach directly that no acceptor
    /// could reach (#6247) or whose downstream relays repeatedly rejected it
    /// (#6735), checked by the first hop of a CONNECT once the joiner has
    /// [`UNREACHABLE_JOINER_MIN_REPORTS`] failure reports
    /// ([`Self::record_unreachable_joiner_report`]). Reserves a slot like
    /// [`Self::should_accept_with_token`] on success.
    ///
    /// It skips the topology filter (Kleinberg score, evaluator), whose refusal
    /// is what left such joiners with no ring connection at all, and keeps hard
    /// limits: never self, never an address already connected or pending, never
    /// above [`UNREACHABLE_JOINER_FILL_NUMERATOR`] /
    /// [`UNREACHABLE_JOINER_FILL_DENOMINATOR`] of `max_connections` counting
    /// pending reservations, never more than [`UNREACHABLE_JOINER_PER_SOURCE`]
    /// live ring connections/reservations OR admissions per window from the
    /// joiner's source, and at most `max_connections /
    /// UNREACHABLE_JOINER_ADMISSIONS_DIVISOR` total admissions per window,
    /// with [`FirstHopFallbackCause::RepeatedRejected`] further capped at
    /// `(rate_cap / 2).max(1)` so saturation waves reserve half of `rate_cap`
    /// for [`FirstHopFallbackCause::UnreachableAcceptor`] (#6247).
    /// Loopback sources are exempt from the per-source bound: every peer of a
    /// loopback network shares the address.
    ///
    /// Admissions by this path are serialized by the `unreachable_joiners`
    /// lock, which nothing takes while holding another lock, so two of them
    /// cannot both pass the per-source or capacity check. A concurrent
    /// [`Self::should_accept_with_token`] for the same address is refused by
    /// the pending check made under the reservation guard.
    pub(crate) fn should_accept_first_hop_fallback(
        &self,
        location: Location,
        addr: SocketAddr,
        cause: FirstHopFallbackCause,
    ) -> bool {
        if self.get_own_addr() == Some(addr) {
            return false;
        }
        let now = Instant::now();
        let ceiling = self.max_connections * UNREACHABLE_JOINER_FILL_NUMERATOR
            / UNREACHABLE_JOINER_FILL_DENOMINATOR;
        let rate_cap = (self.max_connections / UNREACHABLE_JOINER_ADMISSIONS_DIVISOR).max(1);
        // Reserve half of `rate_cap` for #6247 (`UnreachableAcceptor`) whenever
        // `rate_cap >= 2` so #6735 (`RepeatedRejected`) saturation waves cannot
        // starve strict-NAT joiners of the shared window.
        let rejected_rate_cap = (rate_cap / 2).max(1);
        let source = JoinerSource::of(addr);
        let loopback = addr.ip().to_canonical().is_loopback();

        let mut state = self.unreachable_joiners.lock();
        let (already_known, mut same_source_addrs) = {
            let locations = self.location_for_peer.read();
            let same: std::collections::HashSet<SocketAddr> = if loopback {
                Default::default()
            } else {
                locations
                    .keys()
                    .filter(|a| JoinerSource::of(**a) == source)
                    .copied()
                    .collect()
            };
            (locations.contains_key(&addr), same)
        };
        let window_active = state.rate_window.is_some_and(|(start, _)| {
            now.duration_since(start) <= UNREACHABLE_JOINER_REPORT_WINDOW
        });
        let admitted_in_window = if window_active {
            state.rate_window.map_or(0, |(_, n)| n)
        } else {
            0
        };
        let rejected_admitted_in_window = if window_active {
            state.rejected_admitted_in_window
        } else {
            0
        };
        let source_admitted_in_window = if !loopback && window_active {
            state.source_admissions.get(&source).copied().unwrap_or(0)
        } else {
            0
        };
        let open = self.connection_count();
        let token = self
            .next_reservation_token
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (verdict, total, same_source) = {
            let mut pending = self.pending_reservations.write();
            let reserved = pending
                .iter()
                .filter(|(_, (_, created, _))| {
                    now.duration_since(*created) <= PENDING_RESERVATION_TTL
                })
                .count();
            let total = open + reserved;
            // Count pending reservations from the source too: an admission
            // records its peer location only after this lock is released.
            if !loopback {
                same_source_addrs.extend(
                    pending
                        .keys()
                        .filter(|a| JoinerSource::of(**a) == source)
                        .copied(),
                );
            }
            let same_source = same_source_addrs.len();
            let verdict = if already_known || pending.contains_key(&addr) {
                UnreachableVerdict::Known
            } else if total >= ceiling {
                UnreachableVerdict::Ceiling
            } else if same_source >= UNREACHABLE_JOINER_PER_SOURCE
                || source_admitted_in_window >= UNREACHABLE_JOINER_PER_SOURCE
            {
                UnreachableVerdict::Source
            } else if admitted_in_window >= rate_cap
                || (cause == FirstHopFallbackCause::RepeatedRejected
                    && rejected_admitted_in_window >= rejected_rate_cap)
            {
                UnreachableVerdict::Rate
            } else {
                pending.insert(addr, (location, now, token));
                UnreachableVerdict::Admitted
            };
            (verdict, total, same_source)
        };
        match verdict {
            UnreachableVerdict::Admitted => {
                state.counts.admitted += 1;
                match cause {
                    FirstHopFallbackCause::UnreachableAcceptor => {
                        state.counts.admitted_unreachable += 1;
                    }
                    FirstHopFallbackCause::RepeatedRejected => {
                        state.counts.admitted_rejected += 1;
                    }
                }
                state.reports.remove(&addr);
                if window_active {
                    if let Some((start, n)) = state.rate_window {
                        state.rate_window = Some((start, n + 1));
                    }
                } else {
                    state.source_admissions.clear();
                    state.rejected_admitted_in_window = 0;
                    state.rate_window = Some((now, 1));
                }
                if cause == FirstHopFallbackCause::RepeatedRejected {
                    state.rejected_admitted_in_window += 1;
                }
                if !loopback {
                    *state.source_admissions.entry(source).or_insert(0) += 1;
                }
            }
            UnreachableVerdict::Known => state.counts.refused_known += 1,
            UnreachableVerdict::Ceiling => state.counts.refused_ceiling += 1,
            UnreachableVerdict::Source => state.counts.refused_source += 1,
            UnreachableVerdict::Rate => state.counts.refused_rate += 1,
        }
        let counts = state.counts;
        drop(state);
        let admitted = verdict == UnreachableVerdict::Admitted;
        macro_rules! log_verdict {
            ($level:ident) => {
                tracing::$level!(
            %addr,
            peer_location = %location,
            ?cause,
            ?verdict,
            total,
            ceiling,
            same_source,
            source_admitted_in_window,
            admitted_in_window,
            rate_cap,
            rejected_admitted_in_window,
            rejected_rate_cap,
            max_connections = self.max_connections,
            admitted_total = counts.admitted,
            admitted_unreachable_total = counts.admitted_unreachable,
            admitted_rejected_total = counts.admitted_rejected,
            refused_known_total = counts.refused_known,
            refused_ceiling_total = counts.refused_ceiling,
            refused_source_total = counts.refused_source,
            refused_rate_total = counts.refused_rate,
            "First-hop fallback admission (#6247, #6735)"
                )
            };
        }
        if admitted {
            log_verdict!(info);
        } else {
            log_verdict!(debug);
        }
        if admitted {
            self.record_pending_location(addr, location);
        }
        admitted
    }

    /// Compute the Kleinberg gap score for a candidate connection.
    ///
    /// Measures how much the candidate improves the 1/d distance distribution by
    /// finding the candidate's min distance to its nearest neighbor in log-space.
    ///
    /// Uses non-directional scoring: connection acceptance happens during bootstrap
    /// when the ring is forming. Directional (CW/CCW) analysis is applied later
    /// during steady-state topology management (swaps and pruning in topology.rs).
    fn compute_kleinberg_score(&self, my_location: Location, candidate: Location) -> f64 {
        let candidate_distance = my_location.distance(candidate).as_f64();
        let connections = self.connections_by_location.read();
        crate::topology::small_world_rand::kleinberg_score(
            candidate_distance,
            connections.iter().flat_map(|(loc, conns)| {
                std::iter::repeat_n(my_location.distance(*loc).as_f64(), conns.len())
            }),
        )
    }

    /// Unsigned ring distance to this peer's nearest connected neighbor on the
    /// given side (`successor_side = true` → closest higher location wrapping;
    /// `false` → closest lower location). `None` when own location is unknown or
    /// there is no connected neighbor on that side.
    ///
    /// This is the "who holds my reserved lattice slot on this side" query used
    /// by the per-side acceptance clause and by the route-to-self discovery
    /// probe. The reserved slot is derived on demand from the live connection set
    /// rather than tracked as separate state, so a strictly-closer arrival
    /// automatically becomes the new slot holder and the superseded former
    /// nearest demotes back into the ordinary long-link pool with no bookkeeping.
    pub(crate) fn nearest_lattice_neighbor_dist(&self, successor_side: bool) -> Option<f64> {
        self.nearest_lattice_neighbor_dist_in(&self.connections_by_location.read(), successor_side)
    }

    /// [`Self::nearest_lattice_neighbor_dist`] computed against an ALREADY-HELD
    /// `connections_by_location` map instead of taking a fresh read lock. This lets
    /// the atomic over-cap admission in [`Self::add_connection`] run the fill check
    /// under the SAME write guard that performs the insert (see the F4 note there),
    /// so the over-cap ceiling holds even under concurrent adds.
    fn nearest_lattice_neighbor_dist_in(
        &self,
        connections: &BTreeMap<Location, Vec<Connection>>,
        successor_side: bool,
    ) -> Option<f64> {
        self.nearest_lattice_neighbor_dist_excluding(connections, successor_side, None)
    }

    /// [`Self::nearest_lattice_neighbor_dist_in`], ignoring the connection to
    /// `exclude` (other connections at the same location still count).
    fn nearest_lattice_neighbor_dist_excluding(
        &self,
        connections: &BTreeMap<Location, Vec<Connection>>,
        successor_side: bool,
        exclude: Option<SocketAddr>,
    ) -> Option<f64> {
        let me = self.get_stored_location()?;
        connections
            .iter()
            .filter(|(_, conns)| {
                exclude.is_none() || conns.iter().any(|c| c.location.socket_addr() != exclude)
            })
            .filter_map(|(loc, _)| {
                let sd = me.signed_distance(*loc);
                // A neighbor exactly at own location (sd == 0.0) belongs to
                // neither side; exclude it.
                if sd != 0.0 && (sd > 0.0) == successor_side {
                    Some(sd.abs())
                } else {
                    None
                }
            })
            .fold(None, |acc, d| Some(acc.map_or(d, |a: f64| a.min(d))))
    }

    /// Whether this peer is at (or over) its `max_connections`. A lattice probe
    /// acceptor that failed to connect at the cap may have been refused by our
    /// own cap (see [`Self::record_lattice_probe_result`]).
    pub(crate) fn at_max_connections(&self) -> bool {
        self.connection_count() >= self.max_connections
    }

    /// Whether the peer `addr` at `loc` is, or on connecting would become, this
    /// peer's NEAREST connected neighbor on its own ring side, i.e. a lattice
    /// edge. A connection to `addr` itself is ignored (other peers at the same
    /// masked location still count), so the answer is the same whether it is
    /// asked before or after that connection is added to the ring. `false` for
    /// a location exactly at own location (on neither side) or when own location
    /// is unknown.
    ///
    /// This classifies a route-to-self lattice probe's result (#5814): an
    /// acceptor that neither fills nor tightens a side is a probe miss.
    pub(crate) fn is_per_side_nearest(&self, loc: Location, addr: SocketAddr) -> bool {
        let Some(me) = self.get_stored_location() else {
            return false;
        };
        let sd = me.signed_distance(loc);
        if sd == 0.0 {
            return false;
        }
        let others_nearest = self
            .nearest_lattice_neighbor_dist_excluding(
                &self.connections_by_location.read(),
                sd > 0.0,
                Some(addr),
            )
            .unwrap_or(f64::INFINITY);
        sd.abs() < others_nearest
    }

    /// Classify the acceptor `addr` at `loc` of a route-to-self lattice probe
    /// issued in scheduler `generation` (#5814). `connected` is whether the
    /// connection was established; `at_cap` whether this peer was at its
    /// `max_connections` when it was not, in which case our own cap may have
    /// refused it (the CONNECT failure does not say why).
    ///
    /// A connected acceptor that is not a lattice edge
    /// ([`Self::is_per_side_nearest`]) is a probe MISS: evidence that its side
    /// of the lattice is tight, since the probe aims at the nearest unconnected
    /// peer. The same miss is evidence for the OTHER side too when it lies
    /// farther out than that side's held nearest (an unconnected peer closer
    /// than that would have been nearer to the probe's target), so it is
    /// recorded there as well. Once both sides have missed in the current
    /// generation discovery sleeps (`ring::LatticeProbeScheduler`). An acceptor
    /// that could not be connected is not counted as a miss (a failed walk gets
    /// re-routed past the peer it failed on, so where it lands next is weak
    /// evidence), except at the cap: there our own cap refuses every
    /// non-lattice acceptor, and a peer at max would otherwise never sleep. A
    /// lattice edge that could not be connected, for any reason (a failed hole
    /// punch, or our own refusal once the over-cap ceiling is used up), is
    /// recorded as a failed hit, and the scheduler re-checks on its retry ladder.
    /// Returns whether a miss was recorded.
    pub(crate) fn record_lattice_probe_result(
        &self,
        loc: Location,
        addr: SocketAddr,
        generation: u64,
        connected: bool,
        at_cap: bool,
    ) -> bool {
        let Some(me) = self.get_stored_location() else {
            return false;
        };
        let sd = me.signed_distance(loc);
        if sd == 0.0 {
            return false;
        }
        if self.is_per_side_nearest(loc, addr) {
            if !connected {
                self.lattice_probe_failed_hit
                    .fetch_max(generation, Ordering::Relaxed);
            }
            return false;
        }
        if !connected && !at_cap {
            return false;
        }
        let successor_side = sd > 0.0;
        self.record_lattice_probe_miss(successor_side, generation);
        let other_nearest = self.nearest_lattice_neighbor_dist_excluding(
            &self.connections_by_location.read(),
            !successor_side,
            Some(addr),
        );
        if other_nearest.is_some_and(|d| d < sd.abs()) {
            self.record_lattice_probe_miss(!successor_side, generation);
        }
        self.lattice_probe_miss_total
            .fetch_add(1, Ordering::Relaxed);
        true
    }

    fn record_lattice_probe_miss(&self, successor_side: bool, generation: u64) {
        let side = if successor_side { 0 } else { 1 };
        self.lattice_probe_misses[side].fetch_max(generation, Ordering::Relaxed);
    }

    /// The latest scheduler generation with a probe miss on each side (0 if
    /// none).
    pub(crate) fn lattice_probe_misses(&self) -> LatticeProbeMisses {
        LatticeProbeMisses {
            succ: self.lattice_probe_misses[0].load(Ordering::Relaxed),
            pred: self.lattice_probe_misses[1].load(Ordering::Relaxed),
            failed_hit: self.lattice_probe_failed_hit.load(Ordering::Relaxed),
        }
    }

    /// Probe misses recorded since startup (telemetry).
    pub(crate) fn lattice_probe_miss_total(&self) -> u64 {
        self.lattice_probe_miss_total.load(Ordering::Relaxed)
    }

    /// Record that a route-to-self lattice discovery probe was ISSUED. Telemetry
    /// only — surfaced via the dashboard ring-stats provider.
    pub(crate) fn record_lattice_probe_issued(&self) {
        self.lattice_probes_issued.fetch_add(1, Ordering::Relaxed);
    }

    /// Record that the lattice IMPROVED (a side filled or an edge tightened
    /// toward the true nearest). Counted INDEPENDENTLY of probe issuance because
    /// the improvement lands a few maintenance ticks after the probe that caused
    /// it (the CONNECT completes asynchronously), so tying the two together (the
    /// old coupled counter) miscounted — it scored the first probe as an
    /// improvement on failure and missed the fill that ended a probe burst.
    /// Telemetry only.
    pub(crate) fn record_lattice_probe_improvement(&self) {
        self.lattice_probe_improvements
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Discovery-health counters: (probes issued, probes that found a strictly
    /// closer peer) since startup.
    pub(crate) fn lattice_probe_stats(&self) -> (u64, u64) {
        (
            self.lattice_probes_issued.load(Ordering::Relaxed),
            self.lattice_probe_improvements.load(Ordering::Relaxed),
        )
    }

    /// Whether the nearest-neighbor ring lattice is ACTIVE for THIS peer: the
    /// flag is set AND this peer's `max_connections` clears the minimum-degree
    /// floor ([`NN_LATTICE_MIN_MAX_CONNECTIONS`]). This is the single activation
    /// gate for every feature site on the acceptance path (the per-side
    /// acceptance clause and the over-cap admission); the discovery probe
    /// (`ring.rs`) and the retention exemption (`topology.rs`) apply the same gate
    /// via [`nn_lattice_active_for`] against their own `max_connections`.
    #[inline]
    pub(crate) fn nn_lattice_active(&self) -> bool {
        nn_lattice_active_for(self.max_connections)
    }

    /// Whether a candidate at `loc` would become this peer's new NEAREST connected
    /// neighbor on its own ring side — strictly closer to own location than the
    /// current per-side nearest. An EMPTY side is the degenerate case (current
    /// nearest = +inf), so this test also covers the FILL case: a fill is just the
    /// tighten where there was nothing to tighten against.
    ///
    /// This is the "tighten OR fill" predicate that TIGHTENING-AT-CAPACITY needs
    /// (see [`Self::admits_lattice_edge_over_cap`]): the lattice must continuously
    /// pull each peer toward its TRUE nearest ring neighbors, not merely fill empty
    /// sides. The former-nearest is demoted automatically — the reserved slot is
    /// derived on demand from the live connection set
    /// ([`Self::nearest_lattice_neighbor_dist_in`]), so once the strictly-closer
    /// candidate connects it IS the new per-side nearest and the superseded peer
    /// falls back into the ordinary long-link pool (the topology retention
    /// exemption then protects the new nearest, not the old one).
    fn is_strictly_closer_lattice_edge_in(
        &self,
        connections: &BTreeMap<Location, Vec<Connection>>,
        loc: Location,
    ) -> bool {
        if !self.nn_lattice_active() {
            return false;
        }
        let Some(me) = self.get_stored_location() else {
            return false;
        };
        let sd = me.signed_distance(loc);
        if sd == 0.0 {
            // A candidate exactly at own location is on neither side.
            return false;
        }
        let successor_side = sd > 0.0;
        let current_nearest = self
            .nearest_lattice_neighbor_dist_in(connections, successor_side)
            .unwrap_or(f64::INFINITY);
        sd.abs() < current_nearest
    }

    /// Whether a candidate at `loc` may be admitted even though the node is at or
    /// over `max_connections`. Over-cap admission fires for any candidate that
    /// would become this peer's new per-side NEAREST ring neighbor — a TIGHTEN of
    /// an already-held side OR a FILL of an empty one
    /// ([`Self::is_strictly_closer_lattice_edge_in`]) — within the absolute
    /// over-max ceiling (`max_connections + LATTICE_OVERMAX_SLACK`).
    ///
    /// TIGHTENING-AT-CAPACITY (the mechanism this predicate exists for): the
    /// lattice must CONTINUOUSLY pull each peer toward its TRUE nearest ring
    /// neighbors, not merely fill empty sides. A strictly-closer arrival at
    /// capacity is admitted over the cap; it becomes the new per-side nearest (the
    /// reserved slot is derived on demand, so the superseded former-nearest
    /// demotes into the long-link pool automatically), and the topology
    /// maintenance loop's over-max prune sheds the least-valuable NON-lattice long
    /// link next tick (`topology.rs`; protected lattice edges are never the prune
    /// victim), bringing the node back to `max_connections`.
    ///
    /// This is the SINGLE over-cap admission predicate shared by every gate that
    /// can add a ring connection: `should_accept`, the three connection-lifecycle
    /// cap gates (`p2p_protoc/connection_lifecycle.rs`: the outbound pre-flight
    /// check in `handle_connect_peer` and both promotion gates, through
    /// [`Self::refuses_connection_at_cap`]), and [`Self::add_connection`]. Keeping the decision in one place is deliberate —
    /// before it was wired through the lifecycle gates, mechanism 3's over-cap
    /// displacement was inert on the real CONNECT path (the gates rejected at
    /// `>= max_connections` first).
    ///
    /// SPECULATIVE-STATE CEILING (bounds the amplification an established-only
    /// check would leave open): the ceiling counts ESTABLISHED connections PLUS
    /// non-stale pending reservations, per the ring.md speculative-state invariant
    /// ("am I over-committed?" checks use speculative, not actual, state). Without
    /// the reservation term a FULL node (established count at `max_connections`)
    /// fed a stream of strictly-closer FRESH-ADDRESS requests would re-fire the
    /// over-cap accept on EVERY request — recording pending state and emitting an
    /// accept + NAT-traversal per request — because a pending reservation does not
    /// advance the established per-side nearest, so none of the requests raises the
    /// bar the next must beat, and per-target backoff does not bind them (each
    /// straddles the victim from a fresh IPv6 `Location`/address, so no single
    /// target repeats). Counting non-stale reservations bounds concurrent over-cap
    /// acceptances to [`LATTICE_OVERMAX_SLACK`] per reservation-TTL window
    /// ([`PENDING_RESERVATION_TTL`]), so what was a per-request accept+NAT
    /// amplification is now a small fixed number per window — squarely inside the
    /// cheap-IPv6 eclipse / NAT-amplification envelope the project lead already
    /// accepted (see the `should_accept` SECURITY note, F3).
    ///
    /// The reservation term counts ALL non-stale reservations, so the SLACK budget
    /// is GLOBAL (shared with unrelated in-flight handshakes), not lattice-private:
    /// a node genuinely AT max whose budget is already consumed by ordinary CONNECT
    /// traffic has its over-cap tightening throttled until those reservations drain
    /// or expire (bounded by [`PENDING_RESERVATION_TTL`]; when the far end
    /// refuses us this way our probe never sees it and lands farther out, a
    /// miss, which lattice discovery's finite re-checks may heal). This bites
    /// only for nodes at max (mostly busy gateways) — a peer below max tightens
    /// via the under-cap path, which never consults this ceiling. A
    /// lattice-private budget is a possible future refinement.
    ///
    /// This ceiling term is DISTINCT from the dropped F1 clause and much simpler:
    /// F1 was a PER-SIDE reservation clause (bounding concurrent over-cap FILLS to
    /// one per EMPTY side), whose concern — a concurrent fill flood on an empty
    /// side of a full node — was a near-non-case (a node at 200 connections almost
    /// always has both ring sides populated), so it was rightly dropped. The term
    /// here is instead a GLOBAL speculative count against the absolute ceiling; it
    /// needs no per-side bookkeeping and simply conforms the over-cap admission to
    /// the same speculative-state rule every other cap check already follows.
    ///
    /// SELF-BOUNDING for the ESTABLISHED set (a second, independent bound): each
    /// over-cap candidate that actually ESTABLISHES advances the per-side
    /// current-nearest, so a following establisher must be strictly closer STILL —
    /// the established sequence on one side is strictly decreasing in distance (a
    /// short records chain, O(log) expected), and the absolute ceiling hard-bounds
    /// the ESTABLISHED count regardless.
    pub(crate) fn admits_lattice_edge_over_cap(&self, loc: Location) -> bool {
        self.admits_lattice_edge_over_cap_in(&self.connections_by_location.read(), loc)
    }

    /// Whether a connection to a peer at `loc` must be refused to respect
    /// `max_connections`: at or over the cap, unless the peer would be a new
    /// per-side nearest lattice edge within the over-cap ceiling
    /// ([`Self::admits_lattice_edge_over_cap`]).
    ///
    /// The one predicate shared by the outbound pre-flight check in
    /// `handle_connect_peer` and both promotion gates
    /// (`p2p_protoc/connection_lifecycle.rs`), so every gate applies the same
    /// lattice exemption. They need not reach the same answer for the same
    /// candidate: the over-cap ceiling counts pending reservations, and when we
    /// are the acceptor the candidate's own reservation is still held at the
    /// pre-flight check (as in `should_accept`) but already released at the
    /// promotion gate in `handle_successful_connection`, so the pre-flight check
    /// can refuse one slot earlier than that gate.
    /// Before #5827 the pre-flight check had no lattice exemption, so a peer at
    /// max refused its own lattice probe's acceptor before NAT traversal began.
    pub(crate) fn refuses_connection_at_cap(&self, loc: Location) -> bool {
        self.connection_count() >= self.max_connections && !self.admits_lattice_edge_over_cap(loc)
    }

    /// [`Self::admits_lattice_edge_over_cap`] evaluated against an ALREADY-HELD
    /// `connections_by_location` map, so [`Self::add_connection`] can run the
    /// count-check under the SAME write guard that performs the insert. This is
    /// what makes the over-cap ceiling (`max_connections + LATTICE_OVERMAX_SLACK`)
    /// a HARD invariant under concurrent adds rather than a racy check-then-insert
    /// (F4). `connections` is the held map; the strict-closer check and the count
    /// both read it directly, no re-locking.
    fn admits_lattice_edge_over_cap_in(
        &self,
        connections: &BTreeMap<Location, Vec<Connection>>,
        loc: Location,
    ) -> bool {
        // Cheap ordinal check first: most candidates are not a strictly-closer
        // per-side nearest, so bail before taking the `pending_reservations` lock.
        if !self.is_strictly_closer_lattice_edge_in(connections, loc) {
            return false;
        }
        let established: usize = connections.values().map(|conns| conns.len()).sum();
        // Count NON-STALE pending reservations toward the over-cap ceiling too.
        // This is the ring.md speculative-state invariant ("am I over-committed?"
        // checks use speculative state) applied to the over-cap admission: a
        // pending reservation will establish and consume a slot, so a full node
        // fed a burst of strictly-closer FRESH-ADDRESS requests must not re-fire
        // the over-cap accept (and its NAT-traversal) on every one — the
        // amplification the established-only check left open. Counting them bounds
        // concurrent over-cap acceptances to LATTICE_OVERMAX_SLACK per
        // reservation-TTL window. This counts ALL non-stale reservations, not just
        // over-cap lattice ones, so the SLACK budget is GLOBAL (shared with
        // unrelated in-flight handshakes), not lattice-private: single-candidate
        // tightening has room only when the node holds fewer than SLACK other
        // non-stale reservations, and a node at max whose budget is already
        // consumed by ordinary CONNECT traffic throttles tightening until those
        // drain or expire (PENDING_RESERVATION_TTL). That is bounded, and
        // lattice discovery's finite re-checks may retry it; the global count
        // is also the more conservative choice
        // for the hard ceiling. It only bites at nodes
        // genuinely AT max (mostly busy gateways) — a peer below max tightens via
        // the under-cap path, which never consults this ceiling. A lattice-private
        // budget (counting only over-cap lattice reservations) would give
        // tightening dedicated slots and is a possible future refinement, not
        // taken here for simplicity.
        // Lock order: the caller holds `connections_by_location` (#2);
        // `pending_reservations` (#3) is acquired here, AFTER it — the documented
        // order (see the module-level hierarchy), never the reverse.
        let now = Instant::now();
        let pending: usize = self
            .pending_reservations
            .read()
            .values()
            .filter(|(_, created, _)| now.duration_since(*created) <= PENDING_RESERVATION_TTL)
            .count();
        established + pending < self.max_connections + LATTICE_OVERMAX_SLACK
    }

    /// Record the advertised location for a peer that we have decided to accept.
    ///
    /// This makes the peer discoverable to the routing layer even before the connection
    /// is fully established. The entry is removed automatically if the handshake fails
    /// via `prune_in_transit_connection`.
    pub fn record_pending_location(&self, addr: SocketAddr, location: Location) {
        // Perform the mutation under the write lock, then drop the lock
        // before emitting tracing. The tracing macro can be non-trivial
        // (subscriber appender + format work) and holding `location_for_peer`
        // across it serializes unrelated callers (clippy:
        // `significant_drop_tightening`).
        let already_known = {
            let mut locations = self.location_for_peer.write();
            match locations.entry(addr) {
                Entry::Occupied(_) => true,
                Entry::Vacant(v) => {
                    v.insert(location);
                    false
                }
            }
        };
        if already_known {
            tracing::debug!(
                addr = %addr,
                peer_location = %location,
                "record_pending_location: location already known"
            );
        } else {
            tracing::debug!(
                addr = %addr,
                peer_location = %location,
                "record_pending_location: registering advertised location for peer"
            );
        }
    }

    /// Update this node location, only if not already set.
    ///
    /// This preserves configured locations (set during initialization) while allowing
    /// peers behind NAT to learn their location from the observed address.
    pub fn update_location(&self, loc: Option<Location>) {
        let unset_bits = u64::from_le_bytes((-1f64).to_le_bytes());
        let preserved = {
            // Serialize with `apply_observed_address` under `own_addr` (lock #4)
            // so `own_location` and `location_from_observation` stay atomic.
            let _own_addr = self.own_addr.lock();
            if let Some(loc) = loc {
                // Only update if current location is unset (-1.0).
                let new_bits = u64::from_le_bytes(loc.as_f64().to_le_bytes());
                self.own_location
                    .compare_exchange(
                        unset_bits,
                        new_bits,
                        std::sync::atomic::Ordering::AcqRel,
                        std::sync::atomic::Ordering::Acquire,
                    )
                    .err()
                    .map(|bits| (f64::from_le_bytes(bits.to_le_bytes()), loc.as_f64()))
            } else {
                self.own_location
                    .store(unset_bits, std::sync::atomic::Ordering::Release);
                self.location_from_observation
                    .store(false, std::sync::atomic::Ordering::Release);
                None
            }
        };
        if let Some((current_location, new_location)) = preserved {
            tracing::debug!(
                current_location,
                new_location,
                "update_location: preserving existing location"
            );
        }
    }

    /// How this node encodes and decodes the QUIC-native connect variants.
    pub(crate) fn native_wire(&self) -> crate::operations::connect::native::NativeWire {
        self.native_wire
    }

    /// [`Self::native_connect`], shared, for a task that outlives the borrow.
    pub(crate) fn native_connect_shared(
        &self,
    ) -> Arc<crate::operations::connect::native::NativeConnectState> {
        Arc::clone(&self.native_connect)
    }

    /// This node's QUIC-native connect state.
    pub(crate) fn native_connect(&self) -> &crate::operations::connect::native::NativeConnectState {
        &self.native_connect
    }

    /// Record (or CLEAR) the negotiated protocol version for a peer at `addr`,
    /// mirroring `P2pConnManager.connections[addr].remote_version` so op
    /// drivers can read it via `op_manager.ring.connection_manager`.
    ///
    /// Takes the `Option` rather than a bare version, and writes it through:
    /// `Some` overwrites, **`None` REMOVES**. A fresh connection at a reused
    /// address always wins, including when that connection's version is
    /// unknown — which is the whole point. Accepting only `Some` let a stale
    /// entry outlive the connection that created it and made us send an
    /// undecodable wire variant to a downgraded peer; see the
    /// `remote_version` field rustdoc for the full failure.
    ///
    /// # Why #5161 did NOT relax this to "keep the old value on `None`"
    ///
    /// The issue read the clearing as information loss — a reconnect deleting a
    /// version we already knew. That was the SYMPTOM of the handshake gap, not
    /// a second bug, and relaxing it would have re-opened the downgrade failure
    /// above.
    ///
    /// What #5161 changed is what `None` MEANS. Enumerate where a `None` can
    /// now reach this function: the joiner->gateway ack path and the
    /// peer-to-peer ack race both yield `Some` for any remote at or above
    /// `GATEWAY_ACK_VERSION_MIN_VERSION`, and the intro-parsing path always
    /// did. So a remaining `None` is not "we failed to learn it" — it is the
    /// positive fact that the remote is BELOW the floor. Clearing a stale
    /// newer entry is then the accurate write, not a lossy one, and every
    /// `version_supports_*` predicate fails closed on the absence exactly as it
    /// would on a below-floor value. Pinned by
    /// `record_remote_version_none_clears_a_stale_entry`.
    ///
    /// Called from `p2p_protoc::connection_lifecycle` at the same point
    /// `P2pConnManager` records `remote_version` on its own `connections`
    /// entry — keep the two writes together if that call site changes.
    pub(crate) fn record_remote_version(&self, addr: SocketAddr, version: Option<(u8, u8, u16)>) {
        match version {
            Some(v) => {
                self.remote_version.write().insert(addr, v);
            }
            None => {
                self.remote_version.write().remove(&addr);
            }
        }
    }

    /// The recorded protocol version of each live ring connection, one entry
    /// per connection (`None` where none was recorded), for `join_versions`.
    /// Reads the live set, so a stale mirror entry for an address no longer
    /// connected is never counted. The two locks are taken one after the
    /// other, never together.
    pub(crate) fn live_neighbour_versions(&self) -> Vec<Option<(u8, u8, u16)>> {
        let addrs: Vec<Option<SocketAddr>> = self
            .connections_by_location
            .read()
            .values()
            .flatten()
            .map(|conn| conn.location.socket_addr())
            .collect();
        let versions = self.remote_version.read();
        addrs
            .into_iter()
            .map(|addr| addr.and_then(|addr| versions.get(&addr).copied()))
            .collect()
    }

    /// Look up the negotiated protocol version recorded for `addr` via
    /// [`Self::record_remote_version`]. `None` if no connection has been
    /// established at `addr` (or none since this node started).
    pub(crate) fn remote_version(&self, addr: SocketAddr) -> Option<(u8, u8, u16)> {
        self.remote_version.read().get(&addr).copied()
    }

    /// Test-only override for the summary-first PUT probe version floor
    /// (`None` in production). See `NodeConfig::summary_first_put_floor_override`.
    pub(crate) fn summary_first_put_floor_override(&self) -> Option<(u8, u8, u16)> {
        self.summary_first_put_floor_override
    }

    /// Whether the peer at `addr` reports a negotiated protocol version new
    /// enough to understand the summary-first PUT probe/dispatch variants
    /// (`PutMsg::ProbeRequest` / `ProbeResponse` / `ProbeReconcile`).
    ///
    /// Driver-reachable mirror of
    /// `P2pConnManager::peer_supports_subscribe_hint`: op drivers
    /// (`operations::put::op_ctx_task`) only reach `op_manager.ring`, not the
    /// network-bridge layer, so this reads the `remote_version` mirror above
    /// instead of `P2pConnManager.connections`. `None` (unknown version) is
    /// treated as unsupported (fail-closed): an older peer that cannot
    /// deserialize the appended `ProbeRequest` wire tag would drop the
    /// connection, so when in doubt the caller must not emit it.
    ///
    /// Refusals are attributed (#5156): a `None` remote version increments
    /// `summary_first_put_declined_unknown_version` (never self-heals — see
    /// [`Self::version_gate_refusal_stats`]), a known-but-below-floor version
    /// increments `summary_first_put_declined_pre_floor` (self-heals as the
    /// fleet upgrades). Recorded HERE, at the point the gate decides, not
    /// re-derived by a caller from set sizes.
    pub(crate) fn supports_summary_first_put(&self, addr: SocketAddr) -> bool {
        let remote = self.remote_version(addr);
        let floor = self
            .summary_first_put_floor_override()
            .unwrap_or(crate::node::SUMMARY_FIRST_PUT_MIN_VERSION);
        let supported = crate::node::version_supports_summary_first_put(remote, floor);
        if !supported {
            match remote {
                None => self
                    .summary_first_put_declined_unknown_version
                    .fetch_add(1, Ordering::Relaxed),
                Some(_) => self
                    .summary_first_put_declined_pre_floor
                    .fetch_add(1, Ordering::Relaxed),
            };
        }
        supported
    }

    /// Whether the peer at `addr` reports a version new enough to understand
    /// the hash-first `InterestSync` variants (`InterestMessage::SummaryDigests`
    /// / `SummaryRequest`, #4965).
    ///
    /// Same shape and same fail-closed rule as
    /// [`Self::supports_summary_first_put`]: an unknown version is treated as
    /// unsupported, because a peer that lacks the variant index drops the
    /// connection on the decode failure. Every caller's fallback is the
    /// existing full-bytes `InterestMessage::Summaries`, so failing closed
    /// costs bandwidth, never convergence.
    ///
    /// Honours `NodeConfig::hash_first_summaries_floor_override` exactly like
    /// [`Self::supports_summary_first_put`] does. Simulations run the real
    /// transport handshake, so `remote_version` IS populated there (with the
    /// crate version) — which is what makes the override load-bearing rather
    /// than decorative: it is the only way the simulation suite can exercise
    /// this path before the release that lifts the crate version over the
    /// production floor.
    ///
    /// Note the asymmetry a sim test must respect: a connection carries the
    /// version of the peer that introduced itself over it, so only one
    /// DIRECTION of a sim peer pair may have a known version. A test that
    /// picks the wrong direction gets `None`, fails closed, and silently
    /// exercises the fallback instead of the feature.
    ///
    /// Refusals are attributed (#5156) the same way as
    /// [`Self::supports_summary_first_put`]: a `None` remote version
    /// increments `hash_first_declined_unknown_version`, a known-but-below-
    /// floor version increments `hash_first_declined_pre_floor`. See
    /// [`Self::version_gate_refusal_stats`].
    pub(crate) fn supports_hash_first_summaries(&self, addr: SocketAddr) -> bool {
        let floor = self
            .hash_first_summaries_floor_override
            .unwrap_or(crate::node::HASH_FIRST_SUMMARIES_MIN_VERSION);
        let remote = self.remote_version(addr);
        let supported = crate::node::version_supports_hash_first_summaries(remote, floor);
        if !supported {
            match remote {
                None => self
                    .hash_first_declined_unknown_version
                    .fetch_add(1, Ordering::Relaxed),
                Some(_) => self
                    .hash_first_declined_pre_floor
                    .fetch_add(1, Ordering::Relaxed),
            };
        }
        supported
    }

    /// Read the version-gate refusal counters (#5156): why
    /// [`Self::supports_hash_first_summaries`] and
    /// [`Self::supports_summary_first_put`] fell back to the full-bytes /
    /// full-state path, split by cause. `*_declined_unknown_version` never
    /// self-heals (documented on joiner->gateway `AckConnection` links, which
    /// carry no negotiated version); `*_declined_pre_floor` self-heals as the
    /// fleet upgrades past the floor. Monotonic lifetime totals; the collector
    /// differences them across the `router_snapshot` cadence.
    pub(crate) fn version_gate_refusal_stats(&self) -> VersionGateRefusalStats {
        VersionGateRefusalStats {
            hash_first_declined_unknown_version: self
                .hash_first_declined_unknown_version
                .load(Ordering::Relaxed),
            hash_first_declined_pre_floor: self
                .hash_first_declined_pre_floor
                .load(Ordering::Relaxed),
            summary_first_put_declined_unknown_version: self
                .summary_first_put_declined_unknown_version
                .load(Ordering::Relaxed),
            summary_first_put_declined_pre_floor: self
                .summary_first_put_declined_pre_floor
                .load(Ordering::Relaxed),
        }
    }

    /// Whether the peer at `addr` reports a version new enough to understand
    /// the originator target list (`UpdateMsg::BroadcastToV2` /
    /// `BroadcastToStreamingV2`, #5147).
    ///
    /// Same shape and same fail-closed rule as
    /// [`Self::supports_hash_first_summaries`]. The fallback is the legacy
    /// `BroadcastTo` / `BroadcastToStreaming`, byte-identical to what every
    /// peer receives today, so failing closed costs the duplicate bandwidth we
    /// already spend and never costs convergence.
    ///
    /// Honours `NodeConfig::broadcast_target_list_floor_override`, which
    /// simulations must set explicitly — unlike the hash-first override it
    /// defaults OFF, because opening this gate changes which peers receive a
    /// broadcast at all.
    pub(crate) fn supports_broadcast_target_list(&self, addr: SocketAddr) -> bool {
        let floor = self
            .broadcast_target_list_floor_override
            .unwrap_or(crate::node::BROADCAST_TARGET_LIST_MIN_VERSION);
        crate::node::version_supports_broadcast_target_list(self.remote_version(addr), floor)
    }

    /// Whether the peer at `addr` supports digest-first `NeighborHosting` and
    /// `Interests` heartbeat anti-entropy (#5157). Fail-closed on unknown or
    /// pre-floor versions; fallback is legacy full `HostingStateRequest` and
    /// `Interests`.
    pub(crate) fn supports_anti_entropy_digests(&self, addr: SocketAddr) -> bool {
        let floor = self
            .anti_entropy_digest_floor_override
            .unwrap_or(crate::node::ANTI_ENTROPY_DIGEST_MIN_VERSION);
        crate::node::version_supports_anti_entropy_digests(self.remote_version(addr), floor)
    }

    /// Whether the peer at `addr` supports hash-before-send (`OfferState` /
    /// `OfferResponse`) for full-state broadcasts (`>= 8 KiB` or
    /// `> streaming_threshold`). Fail-closed on unknown or pre-floor versions;
    /// fallback is direct inline `BroadcastTo`/`BroadcastToV2` or
    /// `BroadcastToStreaming`/`BroadcastToStreamingV2`.
    pub(crate) fn supports_hash_before_stream(&self, addr: SocketAddr) -> bool {
        let floor = self
            .hash_before_stream_floor_override
            .unwrap_or(crate::node::HASH_BEFORE_STREAM_MIN_VERSION);
        crate::node::version_supports_hash_before_stream(self.remote_version(addr), floor)
    }

    /// Whether the peer at `addr` supports code-hash-first GET and PUT (#5707).
    /// Fail-closed on unknown or pre-floor versions; fallback is legacy
    /// full-contract `GetMsg::Response`/`ResponseStreaming` and
    /// `PutMsg::Request`/`RequestStreaming`.
    pub(crate) fn supports_code_hash_first(&self, addr: SocketAddr) -> bool {
        let floor = self
            .code_hash_first_floor_override
            .unwrap_or(crate::node::CODE_HASH_FIRST_MIN_VERSION);
        crate::node::version_supports_code_hash_first(self.remote_version(addr), floor)
    }

    /// Whether the peer at `addr` supports Plumtree broadcast-tree pruning
    /// (`BroadcastPrune` / `BroadcastGraft`) AND `OfferState` / `OfferResponse`
    /// lazy offers. Fail-closed on unknown or pre-floor versions; fallback is
    /// eager mesh broadcast.
    pub(crate) fn supports_plumtree(&self, addr: SocketAddr) -> bool {
        let floor = self
            .plumtree_floor_override
            .unwrap_or(crate::node::PLUMTREE_MIN_VERSION);
        crate::node::version_supports_plumtree(self.remote_version(addr), floor)
            && self.supports_hash_before_stream(addr)
    }

    /// Whether the peer at `addr` supports streamed large broadcast deltas
    /// (`UpdateMsg::BroadcastToDeltaStreaming`). Fail-closed on unknown or
    /// pre-floor versions; fallback is streaming full state or inline deltas.
    pub(crate) fn supports_stream_delta(&self, addr: SocketAddr) -> bool {
        let floor = self
            .stream_delta_floor_override
            .unwrap_or(crate::node::STREAM_DELTA_MIN_VERSION);
        crate::node::version_supports_stream_delta(self.remote_version(addr), floor)
    }

    /// Whether the peer at `addr` understands an inline delta that names the
    /// sender's summary by digest (`UpdateMsg::BroadcastDeltaDigest`).
    /// Fail-closed on unknown or pre-floor versions; fallback is the full
    /// summary on `BroadcastTo` / `BroadcastToV2`.
    pub(crate) fn supports_delta_summary_digest(&self, addr: SocketAddr) -> bool {
        let floor = self
            .delta_summary_digest_floor_override
            .unwrap_or(crate::node::DELTA_SUMMARY_DIGEST_MIN_VERSION);
        crate::node::version_supports_delta_summary_digest(self.remote_version(addr), floor)
    }

    pub fn own_location(&self) -> PeerKeyLocation {
        match self.get_own_addr() {
            Some(addr) => PeerKeyLocation::new((*self.pub_key).clone(), addr),
            None => PeerKeyLocation::with_unknown_addr((*self.pub_key).clone()),
        }
    }

    /// Returns all ring-connected peer locations.
    pub fn location_for_all_peers(&self) -> Vec<Location> {
        self.connections_by_location
            .read()
            .keys()
            .copied()
            .collect()
    }

    /// Returns our own socket address if set.
    pub fn get_own_addr(&self) -> Option<SocketAddr> {
        self.own_addr.lock().addr()
    }

    /// Returns our own socket address, or `RingError::PeerNotJoined` if not yet established.
    pub fn peer_addr(&self) -> Result<SocketAddr, super::RingError> {
        self.get_own_addr().ok_or(super::RingError::PeerNotJoined)
    }

    /// Returns the stored ring location, if set.
    /// This is the location that was set by update_location(), typically from
    /// the externally observed address received via ObservedAddress message.
    pub fn get_stored_location(&self) -> Option<Location> {
        let bits = self.own_location.load(std::sync::atomic::Ordering::Acquire);
        let val = f64::from_le_bytes(bits.to_le_bytes());
        if val < 0.0 {
            None
        } else {
            Some(Location::new(val))
        }
    }

    /// Look up a PeerKeyLocation by socket address from connections_by_location,
    /// or among the leaves this gateway serves.
    pub fn get_peer_by_addr(&self, addr: SocketAddr) -> Option<PeerKeyLocation> {
        // Phase 1: Check connections by location (direct address match).
        // We release the connections_by_location lock before phase 2 to
        // respect the lock ordering: location_for_peer → connections_by_location.
        {
            let connections = self.connections_by_location.read();
            for conns in connections.values() {
                for conn in conns {
                    if conn.location.socket_addr() == Some(addr) {
                        return Some(conn.location.clone());
                    }
                }
            }
        }

        // Phase 2 (fallback): The transport address may differ from the advertised
        // address stored in PeerKeyLocation. Use location_for_peer to bridge the
        // gap. We acquire location_for_peer first, then re-acquire
        // connections_by_location — this respects the documented lock ordering
        // (location_for_peer → connections_by_location) and avoids deadlock with
        // prune_connection which acquires them in the same order with write locks.
        if let Some(leaf) = self.leaves.get(addr) {
            return Some(leaf);
        }
        let location = *self.location_for_peer.read().get(&addr)?;
        // Materialize the resolved PeerKeyLocation under the read lock, then
        // drop the guard before emitting tracing (clippy:
        // `significant_drop_tightening`).
        let resolved = self
            .connections_by_location
            .read()
            .get(&location)
            .and_then(|conns| conns.first().map(|conn| conn.location.clone()));
        if let Some(resolved) = resolved {
            tracing::debug!(
                requested_addr = %addr,
                resolved_via = "location_for_peer",
                location = %location,
                "get_peer_by_addr: resolved via location_for_peer fallback"
            );
            return Some(resolved);
        }

        None
    }

    /// Look up the configured Location for a peer by socket address.
    /// This returns the actual ring location the peer was assigned, not the location
    /// computed from IP address (which would be different).
    #[allow(dead_code)] // Available for future use
    pub fn get_configured_location_for_peer(&self, addr: SocketAddr) -> Option<Location> {
        self.location_for_peer.read().get(&addr).copied()
    }

    /// Look up a PeerKeyLocation by socket address from connections_by_location or transient connections.
    /// Used for connection-based routing when we need full peer info from just an address.
    pub fn get_peer_location_by_addr(&self, addr: SocketAddr) -> Option<PeerKeyLocation> {
        // Check connections by location
        let connections = self.connections_by_location.read();
        for conns in connections.values() {
            for conn in conns {
                if conn.location.socket_addr() == Some(addr) {
                    return Some(conn.location.clone());
                }
            }
        }
        drop(connections);

        // Transient connections don't have full PeerKeyLocation info
        self.leaves.get(addr)
    }

    /// Look up a connected peer by public key, to deliver something to it (e.g.
    /// from the interest manager): a ring peer, or a leaf this gateway serves.
    /// To choose a peer that requests are sent to, use
    /// [`Self::get_ring_peer_by_pub_key`].
    pub fn get_peer_by_pub_key(
        &self,
        pub_key: &crate::transport::TransportPublicKey,
    ) -> Option<PeerKeyLocation> {
        self.get_ring_peer_by_pub_key(pub_key)
            .or_else(|| self.leaves.get_by_key(pub_key))
    }

    /// Look up a ring peer by public key. Never returns a leaf (#7074).
    pub(crate) fn get_ring_peer_by_pub_key(
        &self,
        pub_key: &crate::transport::TransportPublicKey,
    ) -> Option<PeerKeyLocation> {
        let connections = self.connections_by_location.read();
        for conns in connections.values() {
            for conn in conns {
                if &conn.location.pub_key == pub_key {
                    return Some(conn.location.clone());
                }
            }
        }
        None
    }

    pub fn is_gateway(&self) -> bool {
        self.is_gateway
    }

    /// How this node takes part in the network now. Read from the connections,
    /// so that it cannot disagree with them.
    pub(crate) fn ring_links(&self) -> RingLinks {
        let mut links = RingLinks::None;
        for conn in self.connections_by_location.read().values().flatten() {
            let to_leaf_addr = conn
                .location
                .socket_addr()
                .is_some_and(|addr| self.is_leaf_gateway_addr(addr));
            if self.is_gateway || !to_leaf_addr {
                return RingLinks::Ring;
            }
            links = RingLinks::Leaf;
        }
        links
    }

    /// Whether this node is a leaf of the gateways it is connected to: it has
    /// no place in the ring, so it is nobody's root or next hop (#7074).
    pub(crate) fn is_leaf_node(&self) -> bool {
        !self.leaf_gateway_addrs.is_empty() && self.ring_links() == RingLinks::Leaf
    }

    /// Whether `addr` is an address at which a configured gateway would serve
    /// this node as a leaf.
    pub(crate) fn is_leaf_gateway_addr(&self, addr: SocketAddr) -> bool {
        self.leaf_gateway_addrs
            .contains(&crate::transport::normalize_mapped_addr(addr))
    }

    /// The ring connections that go to such an address.
    pub(crate) fn leaf_gateway_connections(&self) -> Vec<SocketAddr> {
        self.connections_by_location
            .read()
            .values()
            .flatten()
            .filter_map(|conn| conn.location.socket_addr())
            .filter(|addr| self.is_leaf_gateway_addr(*addr))
            .collect()
    }

    /// Whether this node would serve a peer at `addr` as a leaf rather than
    /// take it into the ring. Only gateways serve leaves (#7074).
    pub(crate) fn serves_as_leaf(&self, addr: SocketAddr) -> bool {
        self.is_gateway
            && self
                .get_own_addr()
                .is_some_and(|own| is_leaf_pair(own, addr))
    }

    /// Whether a leaf at `addr` could be added now.
    pub(crate) fn has_room_for_leaf(&self, addr: SocketAddr) -> Result<(), LeafRefusal> {
        self.leaves.has_room_for(addr)
    }

    /// Serve the peer `key` at `addr` as a leaf, giving back the transient slot
    /// and any reservation it held. Returns whether it is new at that address.
    pub(crate) fn add_leaf(
        &self,
        addr: SocketAddr,
        key: TransportPublicKey,
    ) -> Result<bool, LeafRefusal> {
        let added = self.leaves.insert(addr, key)?;
        self.prune_in_transit_connection(addr);
        self.drop_transient(addr);
        if added {
            self.connected_since.write().insert(addr, Instant::now());
        }
        Ok(added)
    }

    /// Whether the peer at `addr` is a leaf this node serves.
    pub(crate) fn is_leaf(&self, addr: SocketAddr) -> bool {
        self.leaves.get(addr).is_some()
    }

    /// Whether the peer `key` is a leaf this node serves.
    pub(crate) fn is_leaf_key(&self, key: &TransportPublicKey) -> bool {
        self.leaves.get_by_key(key).is_some()
    }

    /// Whether the peer at `addr` is in the ring or a leaf this node serves,
    /// so its open connection is in use.
    pub(crate) fn is_in_ring_or_leaf(&self, addr: SocketAddr) -> bool {
        self.is_in_ring(addr) || self.is_leaf(addr)
    }

    /// The peers this node compares contract states and hosting announcements
    /// with at intervals, to repair what a lost message left behind: everyone
    /// it sends updates to, so the ring and the leaves it serves (#7074).
    pub(crate) fn heartbeat_peers(&self) -> Vec<(SocketAddr, TransportPublicKey)> {
        let mut seen = HashSet::new();
        let ring: Vec<_> = self
            .connections_by_location
            .read()
            .values()
            .flatten()
            .map(|conn| conn.location.clone())
            .collect();
        ring.into_iter()
            .chain(self.leaves.all())
            .filter_map(|peer| Some((peer.socket_addr()?, peer.pub_key().clone())))
            .filter(|(addr, _)| seen.insert(*addr))
            .collect()
    }

    /// Whether the peer `key` is still at `addr` and one of
    /// [`Self::heartbeat_peers`].
    pub(crate) fn is_heartbeat_peer(&self, addr: SocketAddr, key: &TransportPublicKey) -> bool {
        self.is_in_ring_or_leaf(addr)
            && self
                .get_peer_by_addr(addr)
                .is_some_and(|peer| peer.pub_key() == key)
    }

    /// How many requests to be served as a leaf found no free slot.
    pub(crate) fn leaves_refused(&self) -> u64 {
        self.leaves.refused()
    }

    /// How many leaves this node serves.
    pub(crate) fn leaf_count(&self) -> usize {
        self.leaves.len()
    }

    /// Attempts to register a transient connection, enforcing the configured budget.
    /// Returns `false` when the budget is exhausted, leaving the map unchanged.
    pub fn try_register_transient(&self, addr: SocketAddr, location: Option<Location>) -> bool {
        self.register_transient(addr, location).is_ok()
    }

    /// As [`Self::try_register_transient`], saying why a registration was
    /// refused: the node-wide budget is spent, or the address's source (its
    /// IPv4 address or IPv6 /64, `stream_admission::Source`) already holds its
    /// share of the budget (`transient_source_share`). The share keeps one
    /// host from holding every slot, which would refuse every other joiner.
    pub(crate) fn register_transient(
        &self,
        addr: SocketAddr,
        location: Option<Location>,
    ) -> Result<(), TransientRefusal> {
        use dashmap::mapref::entry::Entry as MapEntry;
        // The whole check-and-insert runs under the entry's shard lock, so two
        // registrations of one address cannot both count, and the budget slot
        // is taken by compare-and-swap, so concurrent registrations of
        // different addresses cannot pass it together.
        let generation = match self.transient_connections.entry(addr) {
            MapEntry::Occupied(mut entry) => {
                entry.get_mut().location = location;
                return Ok(());
            }
            MapEntry::Vacant(vacant) => {
                let reserve_slot = || {
                    self.transient_in_use
                        .try_update(Ordering::SeqCst, Ordering::SeqCst, |current| {
                            (current < self.transient_budget).then_some(current + 1)
                        })
                        .is_ok()
                };
                // No entry is created for a source that is refused, so
                // refused sources leave nothing behind.
                match self.transient_per_source.entry(TransientSource::of(addr)) {
                    MapEntry::Occupied(mut held) => {
                        if *held.get() >= self.transient_source_share {
                            drop(held);
                            self.record_source_refusal(addr);
                            return Err(TransientRefusal::SourceShare);
                        }
                        if !reserve_slot() {
                            return Err(TransientRefusal::Budget);
                        }
                        *held.get_mut() += 1;
                    }
                    // A source's share is at least MIN_TRANSIENT_SOURCE_SHARE.
                    MapEntry::Vacant(source) => {
                        if !reserve_slot() {
                            return Err(TransientRefusal::Budget);
                        }
                        source.insert(1);
                    }
                }
                let generation = self.transient_generation.fetch_add(1, Ordering::Relaxed);
                vacant.insert(TransientEntry {
                    location,
                    created_at: Instant::now(),
                    held: false,
                    generation,
                });
                generation
            }
        };
        // Taken after the entry's shard lock is released: `oldest_held_transient`
        // takes the queue first and then reads the map.
        let mut order = self.transient_order.lock();
        order.push_back((addr, generation));
        if order.len() > 2 * self.transient_connections.len() + 64 {
            order.retain(|(addr, generation)| {
                self.transient_connections
                    .get(addr)
                    .is_some_and(|entry| entry.generation == *generation)
            });
        }
        Ok(())
    }

    fn record_source_refusal(&self, addr: SocketAddr) {
        crate::node::network_status::record_transient_source_refused();
        let refused = self
            .transient_source_refusals
            .fetch_add(1, Ordering::Relaxed)
            + 1;
        if refused.is_power_of_two() {
            tracing::info!(
                remote = %addr,
                share = self.transient_source_share,
                refused_total = refused,
                "Transient connection refused: its source holds its share of the budget"
            );
        }
    }

    /// The transient entry to close when the budget is spent: among entries
    /// an open connection holds (`hold_transient`), the oldest one of the
    /// source that holds the most slots. Closing it gives its slot back for
    /// the newcomer. A host filling the budget from one source is the source
    /// with the most slots, so it mostly evicts its own connections and has
    /// to keep opening new ones to keep the budget full. A host spread over
    /// many sources that hold one slot each (many IPv6 /64s, say) ties with
    /// every honest joiner, and then the oldest held entry overall is
    /// evicted, which can be an honest joiner's.
    ///
    /// Cost: a scan of the registration queue (at most about twice the
    /// budget plus 64 entries) under its lock, once per arrival at the
    /// budget.
    ///
    /// `exclude` names addresses that are never victims (the bridge's native
    /// legs).
    pub(crate) fn oldest_held_transient(
        &self,
        exclude: impl Fn(SocketAddr) -> bool,
    ) -> Option<SocketAddr> {
        let mut order = self.transient_order.lock();
        // Entries that were removed or replaced are dropped from the front.
        while let Some((addr, generation)) = order.front().copied() {
            let live = self
                .transient_connections
                .get(&addr)
                .is_some_and(|entry| entry.generation == generation);
            if live {
                break;
            }
            order.pop_front();
        }
        // One pass, oldest first: the first held entry of the largest
        // source wins (a later one replaces it only from a larger source).
        let mut best: Option<(usize, SocketAddr)> = None;
        for (addr, generation) in order.iter() {
            let held = self
                .transient_connections
                .get(addr)
                .is_some_and(|entry| entry.generation == *generation && entry.held);
            if !held || exclude(*addr) {
                continue;
            }
            let slots = self
                .transient_per_source
                .get(&TransientSource::of(*addr))
                .map_or(0, |count| *count);
            if best.is_none_or(|(most, _)| slots > most) {
                best = Some((slots, *addr));
            }
        }
        best.map(|(_, addr)| addr)
    }

    /// Counts a transient entry closed to admit a newcomer.
    pub(crate) fn record_transient_eviction(&self, victim: SocketAddr) {
        crate::node::network_status::record_transient_evicted();
        let evicted = self.transient_evictions.fetch_add(1, Ordering::Relaxed) + 1;
        #[cfg(test)]
        {
            *self
                .transient_evictions_by_victim
                .entry(victim)
                .or_insert(0) += 1;
        }
        if evicted.is_power_of_two() {
            tracing::info!(
                %victim,
                budget = self.transient_budget,
                evicted_total = evicted,
                "Transient budget spent: closed the oldest unpromoted connection"
            );
        }
    }

    /// The generation of the transient entry at `addr`: a new one for every
    /// registration of an address that was not tracked, so a timer started
    /// for one entry can tell a later entry at the same address apart.
    pub(crate) fn transient_generation(&self, addr: SocketAddr) -> Option<u64> {
        self.transient_connections
            .get(&addr)
            .map(|entry| entry.generation)
    }

    /// What became of the entry of `generation` (read when its connection
    /// registered) when its TTL elapses: promoted into the ring before then,
    /// still held by its open connection, or closed without promotion. Asked
    /// once per entry, by its TTL timer.
    pub(crate) fn transient_ttl_outcome(
        &self,
        addr: SocketAddr,
        generation: Option<u64>,
    ) -> TransientTtlOutcome {
        let Some(generation) = generation else {
            return TransientTtlOutcome::Promoted;
        };
        if self.take_promoted_within_ttl(generation) {
            TransientTtlOutcome::Promoted
        } else if self.still_the_transient(addr, Some(generation)) {
            TransientTtlOutcome::StillHeld
        } else {
            TransientTtlOutcome::Closed
        }
    }

    /// Whether the transient entry whose generation was `generation` (read
    /// when its connection registered) is still the one at `addr`: false once
    /// it was promoted or closed, and for a later entry at the address.
    pub(crate) fn still_the_transient(&self, addr: SocketAddr, generation: Option<u64>) -> bool {
        generation.is_some() && self.transient_generation(addr) == generation
    }

    /// Notes that a held entry, whose connection's TTL timer is running, was
    /// promoted into the ring before its TTL, so the timer does not count
    /// it as expired (`take_promoted_within_ttl`).
    fn note_transient_promoted(&self, entry: &TransientEntry) {
        let now = Instant::now();
        if entry.held && now.duration_since(entry.created_at) <= self.transient_ttl {
            self.transient_promoted_within_ttl
                .insert(entry.generation, now);
        }
    }

    /// Whether the entry of `generation` was promoted into the ring before
    /// its TTL elapsed. Asked once, by that entry's TTL timer: a connection
    /// that was not is counted as expired, whether it is still open (and
    /// holding its slot) or has closed.
    pub(crate) fn take_promoted_within_ttl(&self, generation: u64) -> bool {
        self.transient_promoted_within_ttl
            .remove(&generation)
            .is_some()
    }

    /// The transient entry at `addr`, left in place.
    pub(crate) fn transient_entry(&self, addr: SocketAddr) -> Option<TransientEntry> {
        self.transient_connections
            .get(&addr)
            .map(|entry| entry.clone())
    }

    /// Gives back the share slot of `addr`'s source; called once for every
    /// entry removed from `transient_connections`.
    fn release_transient_source(&self, addr: SocketAddr) {
        if let dashmap::mapref::entry::Entry::Occupied(mut held) =
            self.transient_per_source.entry(TransientSource::of(addr))
        {
            *held.get_mut() = held.get().saturating_sub(1);
            if *held.get() == 0 {
                held.remove();
            }
        }
    }

    /// The most transient slots any one source holds now (a gauge for
    /// telemetry, against `transient_source_share`).
    pub fn transient_largest_source(&self) -> usize {
        self.transient_per_source
            .iter()
            .map(|held| *held.value())
            .max()
            .unwrap_or(0)
    }

    /// Transient registrations refused because their source held its share.
    #[cfg(test)]
    pub fn transient_source_refusals(&self) -> u64 {
        self.transient_source_refusals.load(Ordering::Relaxed)
    }

    /// Transient connections closed to admit a newcomer at the budget.
    #[cfg(test)]
    pub fn transient_evictions(&self) -> u64 {
        self.transient_evictions.load(Ordering::Relaxed)
    }

    /// See the `refused_at_max_connections` field.
    #[cfg(test)]
    pub fn refused_at_max_connections(&self) -> u64 {
        self.refused_at_max_connections.load(Ordering::Relaxed)
    }

    /// The most transient evictions any one victim address took.
    #[cfg(test)]
    pub fn max_transient_evictions_of_one_victim(&self) -> u64 {
        self.transient_evictions_by_victim
            .iter()
            .map(|e| *e.value())
            .max()
            .unwrap_or(0)
    }

    /// Most transient slots one source may hold.
    #[cfg(test)]
    pub fn transient_source_share(&self) -> usize {
        self.transient_source_share
    }

    /// Keeps the transient entry at `addr`, and with it its slot in the
    /// transient budget, until it is dropped: the entry belongs to an open
    /// connection, so `cleanup_expired_transients` does not release it by age
    /// (see `TransientEntry::held`). Does nothing when `addr` is not tracked.
    pub fn hold_transient(&self, addr: SocketAddr) {
        if let Some(mut entry) = self.transient_connections.get_mut(&addr) {
            entry.held = true;
        }
    }

    /// Record why the connection to `addr` was closed: for the peer's
    /// silence or not (#6637). A close for another reason clears an earlier
    /// silence record, so a later close at the same address is read as what
    /// it was. See the `silent_closes` field.
    pub(crate) fn record_close(&self, addr: SocketAddr, for_silence: bool) {
        let mut closes = self.silent_closes.lock();
        closes.retain(|(seen, _)| *seen != addr);
        if !for_silence {
            return;
        }
        if closes.len() >= SILENT_CLOSES_MAX {
            closes.pop_front();
        }
        // tokio's clock, like the GET driver that reads this: paused and
        // advanced by the simulation runtime, so deterministic there.
        closes.push_back((addr, tokio::time::Instant::now()));
    }

    /// Whether the connection to `addr` was closed for silence within the
    /// last [`SILENT_CLOSE_FRESH`] (#6637).
    pub(crate) fn closed_for_silence(&self, addr: SocketAddr) -> bool {
        self.silent_closes
            .lock()
            .iter()
            .any(|(seen, at)| *seen == addr && at.elapsed() <= SILENT_CLOSE_FRESH)
    }

    /// Drops a transient connection and returns its metadata, if it existed.
    /// Also decrements the transient budget counter.
    pub fn drop_transient(&self, addr: SocketAddr) -> Option<TransientEntry> {
        let removed = self
            .transient_connections
            .remove(&addr)
            .map(|(_, entry)| entry);
        if removed.is_some() {
            self.transient_in_use.fetch_sub(1, Ordering::SeqCst);
            self.release_transient_source(addr);
        }
        removed
    }

    /// The bridge opened a transport to `addr`.
    pub(crate) fn note_transport_open(&self, addr: SocketAddr) {
        self.open_transports.insert(addr);
    }

    /// The bridge closed its transport to `addr`.
    pub(crate) fn note_transport_closed(&self, addr: SocketAddr) {
        self.open_transports.remove(&addr);
    }

    /// How many addresses the open-transport set holds.
    pub(crate) fn open_transport_count(&self) -> usize {
        self.open_transports.len()
    }

    /// Whether the bridge holds an open transport to `addr`.
    pub(crate) fn has_open_transport(&self, addr: SocketAddr) -> bool {
        self.open_transports.contains(&addr)
    }

    /// The addresses in the open-transport set, for tests that check it
    /// against the bridge's connection map.
    #[cfg(test)]
    pub(crate) fn open_transport_addrs(&self) -> std::collections::BTreeSet<SocketAddr> {
        self.open_transports.iter().map(|addr| *addr).collect()
    }

    /// Check whether a peer is currently tracked as transient.
    pub fn is_transient(&self, addr: SocketAddr) -> bool {
        self.transient_connections.contains_key(&addr)
    }

    /// Number of tracked transient connections to configured remote gateways
    /// (addresses compared in IPv4-mapped-normalised form).
    /// Counted by one pass over the transient map with one predicate, not by
    /// subtracting collections (#6813).
    pub fn transient_gateway_count(&self) -> usize {
        self.transient_connections
            .iter()
            .filter(|e| {
                self.remote_gateway_addrs
                    .contains(&crate::transport::normalize_mapped_addr(*e.key()))
            })
            .count()
    }

    /// Current number of tracked transient connections.
    pub fn transient_count(&self) -> usize {
        self.transient_in_use.load(Ordering::Acquire)
    }

    /// Maximum transient slots allowed.
    pub fn transient_budget(&self) -> usize {
        self.transient_budget
    }

    /// Time-to-live for transients before automatic drop.
    pub fn transient_ttl(&self) -> Duration {
        self.transient_ttl
    }

    /// Sets the own address if it is not already set, or returns the current address.
    pub fn try_set_own_addr(&self, addr: SocketAddr) -> Option<SocketAddr> {
        let mut own_addr = self.own_addr.lock();
        if let Some(existing) = own_addr.addr() {
            tracing::debug!(
                existing = ?existing,
                attempted = %addr,
                "try_set_own_addr: address already set, keeping existing"
            );
            Some(existing)
        } else {
            *own_addr = OwnAddrState::Fallback(addr);
            *self.telemetry_learned_addr.write() = Some(addr);
            crate::node::network_status::set_external_address(addr);
            tracing::info!(
                addr = %addr,
                "try_set_own_addr: initialized own address"
            );
            None
        }
    }

    /// Sets the own address unconditionally. Production code goes through
    /// `apply_observed_address`, which guards against private overwrites (#6378).
    #[cfg(test)]
    pub fn set_own_addr(&self, addr: SocketAddr) {
        // Hold the `own_addr` mutex across the `network_status::set_external_address`
        // call so the two state writes are atomic with respect to each other.
        // `own_addr` and `network_status::external_address` mirror the same value;
        // if the lock is released between the writes, two concurrent
        // `set_own_addr(X)` / `set_own_addr(Y)` calls can interleave such that
        // `own_addr` ends up `Y` while `external_address` ends up `X` permanently
        // (writer B's mutex section completes before writer A reaches
        // `set_external_address`). See issue #4172 / PR #4129.
        //
        // This is the same cross-structure atomicity discipline described in
        // `.claude/rules/ring.md` ("Cross-DashMap Lock Discipline") — a Mutex
        // here rather than a DashMap shard guard, but the same spirit applies.
        //
        // The `significant_drop_tightening` clippy lint will want to narrow this
        // lock back down (as PR #4129 did, introducing the race). It MUST NOT:
        // the guard is load-bearing for cross-structure atomicity, not just for
        // serializing the mutex write itself. A blind `cargo clippy --fix` would
        // silently re-introduce the #4172 TOCTOU.
        let old_addr = {
            let mut own_addr = self.own_addr.lock();
            let old = own_addr.addr();
            *own_addr = OwnAddrState::Observed(addr);
            *self.telemetry_learned_addr.write() = Some(addr);
            crate::node::network_status::set_external_address(addr);
            old
        };
        // Tracing is deliberately outside the lock: only the two state writes
        // above need to be atomic w.r.t. each other; logging does not.
        tracing::debug!(
            old_addr = ?old_addr,
            new_addr = %addr,
            "set_own_addr called"
        );
    }

    /// Applies an address a peer observed for us (`ObservedAddress`) to
    /// `own_addr` and the ring location.
    ///
    /// Rules enforced atomically under `connections_by_location.read()` and
    /// `own_addr.lock()`:
    ///
    /// 1. **Reject invalid / remote addresses**: canonicalizes IPv4-mapped IPv6
    ///    via [`crate::transport::normalize_mapped_addr`] and ignores non-unicast
    ///    or unroutable/reserved addresses (port 0, unspecified, multicast,
    ///    broadcast, `0.0.0.0/8`, `240.0.0.0/4`, `192.0.0.0/24`, `198.18.0.0/15`,
    ///    `0000:0000:0000::/48` except `::1`, `100::/64`, `fec0::/10`) or any
    ///    address matching a connected peer, pending location/reservation,
    ///    transient connection, open transport, or configured remote gateway.
    /// 2. **Keep statically configured addresses pinned (#6515)**: when
    ///    `own_addr` was configured in `NodeConfig` (`OwnAddrState::Configured`),
    ///    gateways ignore all peer observations, and non-gateway configured
    ///    nodes ignore every observation that changes the IP or ring location
    ///    while still allowing same-IP NAT port rebinds (`location_changed:
    ///    false`, keeping `OwnAddrState::Configured`). Startup's local fallback
    ///    (`try_set_own_addr`, `OwnAddrState::Fallback`) is replaced by the
    ///    first valid peer observation unless it already holds a public address
    ///    and the observation is non-global (#6378).
    /// 3. **Never downgrade from public to non-global (#6378, #6515)**:
    ///    non-global means [`crate::server::is_private_ip`] or RFC 6598 CGNAT
    ///    (`100.64.0.0/10`, kept local so `is_private_ip` is not widened for the
    ///    HTTP/WS API allowlist). Non-global observations are accepted only while
    ///    no public address is known; once a public address is known, private or
    ///    CGNAT observations are ignored. All-LAN, loopback, and CGNAT-only
    ///    networks still adopt their observed address, and upgrade to a public
    ///    address if one later arrives. In the same way a public IPv4 address
    ///    replaces an IPv6 one if gateways serve IPv6-only nodes as leaves
    ///    (#7074).
    /// 4. **No location drift while connected (#6515)**: once `own_addr` is
    ///    observed, a same-tier observation with a different IP (or loopback port
    ///    with a different location) is ignored while active ring connections
    ///    exist or when `own_location` was statically configured. Same-IP port
    ///    rebinds (`prev.ip() == addr.ip()` with identical ring location) remain
    ///    allowed with `location_changed: false`.
    /// 5. **Synchronized roam at 0 connections (#6515)**: when a non-configured
    ///    node has 0 active ring connections (genuine network roam), a differing
    ///    same-tier observation updates both `own_addr` and `own_location`
    ///    together (`location_changed: true`) so `own_location().location()` and
    ///    `get_stored_location()` never split-brain. A statically configured
    ///    location never moves.
    pub fn apply_observed_address(&self, addr: SocketAddr) -> ObservedAddrOutcome {
        let addr = crate::transport::normalize_mapped_addr(addr);
        if is_invalid_observed_addr(&addr) {
            tracing::warn!(
                observed_address = %addr,
                "ignoring invalid ObservedAddress (port 0, unspecified, multicast, broadcast, or reserved)"
            );
            return ObservedAddrOutcome::Ignored;
        }
        // Reject any peer-reported address matching a connected ring peer,
        // pending location/reservation, transient connection, open transport,
        // or configured remote gateway before taking `connections_by_location`
        // and `own_addr` (preserving lock ordering).
        let is_known_remote = self.get_peer_by_addr(addr).is_some()
            || self.location_for_peer.read().contains_key(&addr)
            || self.pending_reservations.read().contains_key(&addr)
            || self.transient_connections.contains_key(&addr)
            || self.open_transports.contains(&addr)
            || self.remote_gateway_addrs.contains(&addr);
        if is_known_remote {
            tracing::warn!(
                observed_address = %addr,
                "ignoring ObservedAddress matching a remote peer, pending reservation, \
                 transient connection, open transport, or configured gateway"
            );
            return ObservedAddrOutcome::Ignored;
        }
        // Hold `connections_by_location.read()` across `own_addr.lock()`
        // (matching lock ordering: `connections_by_location` -> `own_addr`)
        // so a concurrent `add_connection` cannot promote a ring peer between
        // reading active connections and updating `own_addr` / `own_location`.
        let connections = self.connections_by_location.read();
        let mut has_active_ring_conns = false;
        let mut matches_connected_peer = false;
        for conns in connections.values() {
            if !conns.is_empty() {
                has_active_ring_conns = true;
                if conns.iter().any(|c| {
                    c.location
                        .socket_addr()
                        .map(crate::transport::normalize_mapped_addr)
                        == Some(addr)
                }) {
                    matches_connected_peer = true;
                    break;
                }
            }
        }
        if matches_connected_peer {
            drop(connections);
            tracing::warn!(
                observed_address = %addr,
                "ignoring ObservedAddress matching a concurrently added ring peer"
            );
            return ObservedAddrOutcome::Ignored;
        }
        let is_public = |a: &SocketAddr| !is_non_global_observed_ip(&a.ip());
        let mut own_addr = self.own_addr.lock();
        let state = *own_addr;
        let before = self.get_stored_location();
        let new_location = Location::from_address(&addr);
        let location_from_obs = self.location_from_observation.load(Ordering::Acquire);
        let new_public = is_public(&addr);

        let next_state = match state {
            OwnAddrState::Configured(prev) => {
                // Gateways have a fixed listening IP and port: never alter
                // either from peer observations. Non-gateway statically
                // configured nodes keep their configured IP and ring location
                // permanently pinned, while still adopting same-IP NAT port
                // rebinds with identical location (keeping `Configured`).
                let same_ip_same_location =
                    prev.ip() == addr.ip() && Location::from_address(&prev) == new_location;
                if self.is_gateway || !same_ip_same_location {
                    return ObservedAddrOutcome::Ignored;
                }
                OwnAddrState::Configured(addr)
            }
            OwnAddrState::Unset => OwnAddrState::Observed(addr),
            OwnAddrState::Fallback(prev) => {
                // Preserve #6378: if startup's fallback already holds a public
                // address (e.g. `--public-network-address` without a fixed port
                // or binding directly to a public NIC), never downgrade it to a
                // private or CGNAT observation.
                if is_public(&prev) && !new_public {
                    return ObservedAddrOutcome::Ignored;
                }
                OwnAddrState::Observed(addr)
            }
            OwnAddrState::Observed(prev) => {
                let prev_public = is_public(&prev);
                if prev_public && !new_public {
                    return ObservedAddrOutcome::Ignored;
                }
                // Where gateways serve IPv6-only nodes as leaves, the ring
                // knows peers by IPv4, so that address is the better one.
                let leaves_ipv6 = !self.leaf_gateway_addrs.is_empty() && is_leaf_pair(addr, prev);
                let is_upgrade = (!prev_public && new_public) || leaves_ipv6;
                let same_ip_same_location =
                    prev.ip() == addr.ip() && Location::from_address(&prev) == new_location;

                if !is_upgrade
                    && !same_ip_same_location
                    && (has_active_ring_conns || (!location_from_obs && before.is_some()))
                {
                    return ObservedAddrOutcome::Ignored;
                }
                OwnAddrState::Observed(addr)
            }
        };

        // Same atomicity discipline as `set_own_addr`: hold the lock across
        // the mirror writes.
        *own_addr = next_state;
        *self.telemetry_learned_addr.write() = Some(addr);
        crate::node::network_status::set_external_address(addr);

        // Keep `own_location` synchronized with `own_addr` for observed
        // locations (initial discovery, non-global -> public upgrade, and
        // 0-connection roam). A statically configured location never moves.
        let unset_bits = u64::from_le_bytes((-1f64).to_le_bytes());
        let new_bits = u64::from_le_bytes(new_location.as_f64().to_le_bytes());
        let location_changed = if before.is_none() {
            if self
                .own_location
                .compare_exchange(unset_bits, new_bits, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                self.location_from_observation
                    .store(true, Ordering::Release);
                true
            } else {
                false
            }
        } else if location_from_obs && before != Some(new_location) {
            self.own_location.store(new_bits, Ordering::Release);
            true
        } else {
            false
        };
        if location_changed {
            crate::node::network_status::set_own_location(new_location.as_f64());
        }

        ObservedAddrOutcome::Applied { location_changed }
    }

    /// Outbound requests the topology manager recorded for `peer`. Test-only.
    #[cfg(test)]
    pub(crate) fn outbound_request_count_for_test(&self, peer: &PeerKeyLocation) -> usize {
        self.topology_manager
            .read()
            .outbound_request_count_for_test(peer)
    }

    /// Set only the local `own_addr`, WITHOUT mirroring to the process-global
    /// `network_status::external_address`.
    ///
    /// For tests that need routing to know this node's address but do not
    /// exercise the external-address mirror. The full [`Self::set_own_addr`]
    /// writes a `OnceLock`-backed process global shared by every test in the
    /// binary; a test that calls it must hold
    /// [`crate::node::network_status::TEST_GLOBAL_STATE_LOCK`], or it races the
    /// `set_own_addr` atomicity regression test
    /// (`test_set_own_addr_atomic_with_network_status`) under `cargo test`'s
    /// shared-process model. Using this local-only setter sidesteps that
    /// coupling entirely — the write never touches the global, so there is
    /// nothing to serialize. See issue #4918.
    ///
    /// `test_no_test_calls_global_set_own_addr` pins that the test files which
    /// previously raced use this helper and not the mirroring setter.
    #[cfg(test)]
    pub(crate) fn set_own_addr_local_for_test(&self, addr: SocketAddr) {
        *self.own_addr.lock() = OwnAddrState::Observed(addr);
        *self.telemetry_learned_addr.write() = Some(addr);
    }

    /// Forgets this node's address, as for a fresh joiner (test-only).
    #[cfg(test)]
    pub(crate) fn clear_own_addr_for_test(&self) {
        *self.own_addr.lock() = OwnAddrState::Unset;
        *self.telemetry_learned_addr.write() = None;
    }

    pub fn prune_alive_connection(&self, addr: SocketAddr) -> Option<Location> {
        self.prune_connection(addr, true)
    }

    pub fn prune_in_transit_connection(&self, addr: SocketAddr) -> Option<Location> {
        self.prune_connection(addr, false)
    }

    /// Remove `location_for_peer` entries for `addrs` that are NOT backed by
    /// an established connection in `connections_by_location` or a fresh
    /// entry in `pending_reservations`.
    ///
    /// Lock ordering: `location_for_peer(W)` (#1) then
    /// `connections_by_location(R)` (#2) then `pending_reservations(R)` (#3).
    fn clear_unestablished_location_for_peers(&self, addrs: &[SocketAddr]) {
        if addrs.is_empty() {
            return;
        }
        let mut location_for_peer = self.location_for_peer.write();
        let connections = self.connections_by_location.read();
        let pending = self.pending_reservations.read();
        for addr in addrs {
            let established = location_for_peer.get(addr).is_some_and(|loc| {
                connections.get(loc).is_some_and(|conns| {
                    conns
                        .iter()
                        .any(|c| c.location.socket_addr() == Some(*addr))
                })
            });
            if established || pending.contains_key(addr) {
                continue;
            }
            location_for_peer.remove(addr);
            tracing::debug!(
                addr = %addr,
                "Cleared stale pending reservation for isolated peer recovery"
            );
        }
    }

    /// Clear pending reservations for specific addresses.
    ///
    /// Used during isolation recovery (#3319): when a peer has zero ring connections
    /// but all gateways appear "connected/pending" due to stale reservations from
    /// previous failed CONNECT attempts, this forces them to become retryable
    /// immediately instead of waiting for the 60-second TTL to expire.
    ///
    /// Uses two-phase locking to respect the documented lock ordering
    /// (`location_for_peer` before `pending_reservations`). See module-level
    /// comment for the ordering rationale.
    pub fn clear_pending_reservations_for(&self, addrs: &[SocketAddr]) -> usize {
        // Phase 1: Remove from pending_reservations, collect which were actually removed.
        // Release this lock before acquiring location_for_peer to avoid ABBA deadlock
        // with prune_connection (which acquires location_for_peer -> pending_reservations).
        let removed: Vec<SocketAddr> = {
            let mut pending = self.pending_reservations.write();
            addrs
                .iter()
                .filter(|addr| pending.remove(addr).is_some())
                .copied()
                .collect()
        }; // pending_reservations lock released

        // Phase 2: Remove corresponding location_for_peer entries unless
        // promoted to an established connection between the two phases.
        self.clear_unestablished_location_for_peers(&removed);
        removed.len()
    }

    /// Return the current monotonic ownership token for a pending reservation
    /// at `addr`, if one exists.
    #[cfg(test)]
    pub fn pending_reservation_token(&self, addr: SocketAddr) -> Option<u64> {
        self.pending_reservations
            .read()
            .get(&addr)
            .map(|(_, _, token)| *token)
    }

    /// Release a pending reservation for `addr` only if it still holds `token`.
    /// Never removes an established ring connection or a fresher reservation
    /// inserted after `token`, and never logs a warning if absent.
    pub fn release_pending_reservation_if_token(&self, addr: SocketAddr, token: u64) -> bool {
        let removed = {
            let mut pending = self.pending_reservations.write();
            match pending.get(&addr) {
                Some((_, _, current)) if *current == token => {
                    pending.remove(&addr);
                    true
                }
                _ => false,
            }
        };
        if !removed {
            return false;
        }
        self.clear_unestablished_location_for_peers(&[addr]);
        true
    }

    /// Silently consume a pending reservation for `addr`, returning its
    /// reserved `Location` if present. Cleans up any unestablished
    /// `location_for_peer` entry without touching an established ring
    /// connection and without warning when absent.
    pub fn take_pending_reservation(&self, addr: SocketAddr) -> Option<Location> {
        let loc = {
            let mut pending = self.pending_reservations.write();
            pending.remove(&addr).map(|(loc, _, _)| loc)
        };
        if loc.is_some() {
            self.clear_unestablished_location_for_peers(&[addr]);
        }
        loc
    }

    /// Release a pending reservation for `addr` without touching an established
    /// ring connection or logging a warning when no reservation exists.
    /// Returns `true` if a pending reservation was removed.
    pub fn release_pending_reservation(&self, addr: SocketAddr) -> bool {
        self.clear_pending_reservations_for(&[addr]) > 0
    }

    /// Clears the pending reservations a bootstrap round made: for each
    /// `(addr, sent)`, the reservation at `addr` only if it was created within
    /// [`Self::OWNED_RESERVATION_WINDOW`] after the round sent its CONNECT
    /// there. A reservation made later at the same address belongs to another
    /// attempt and is left alone (#5858).
    pub fn clear_owned_reservations(&self, owned: &[(SocketAddr, Instant)]) {
        let addrs: Vec<SocketAddr> = {
            let pending = self.pending_reservations.read();
            owned
                .iter()
                .filter(|(addr, sent)| {
                    pending.get(addr).is_some_and(|(_, created, _)| {
                        *created >= *sent
                            && created.duration_since(*sent) <= Self::OWNED_RESERVATION_WINDOW
                    })
                })
                .map(|(addr, _)| *addr)
                .collect()
        };
        self.clear_pending_reservations_for(&addrs);
    }

    /// How soon after a round sends its CONNECT the reservation it makes is
    /// created: the join reserves the gateway first thing, so seconds cover a
    /// busy runtime.
    const OWNED_RESERVATION_WINDOW: Duration = Duration::from_secs(5);

    /// Get the duration of an existing connection by address in milliseconds.
    /// Returns None if the connection doesn't exist.
    pub fn get_connection_duration_ms(&self, addr: SocketAddr) -> Option<u64> {
        let loc = {
            let locations_for_peer = self.location_for_peer.read();
            locations_for_peer.get(&addr).cloned()?
        };

        let conns = self.connections_by_location.read();
        if let Some(conns) = conns.get(&loc) {
            for conn in conns {
                if conn.location.socket_addr() == Some(addr) {
                    return Some(conn.duration_ms());
                }
            }
        }
        None
    }

    /// Bytes `(sent, received)` on the ring connection to `addr` since it
    /// joined the ring (see [`super::Connection::bytes_since_connect`]). `None` if
    /// there is no such connection.
    pub fn get_connection_bytes(
        &self,
        addr: SocketAddr,
        current: Option<(u64, u64)>,
    ) -> Option<(Option<u64>, Option<u64>)> {
        let loc = {
            let locations_for_peer = self.location_for_peer.read();
            locations_for_peer.get(&addr).cloned()?
        };
        let conns = self.connections_by_location.read();
        conns
            .get(&loc)?
            .iter()
            .find(|conn| conn.location.socket_addr() == Some(addr))
            .map(|conn| conn.bytes_since_connect(current))
    }

    /// Add a connection to the ring topology. Returns `true` if the connection
    /// was actually inserted, `false` if it was rejected (e.g., capacity cap).
    pub fn add_connection(
        &self,
        loc: Location,
        addr: SocketAddr,
        pub_key: TransportPublicKey,
        was_reserved: bool,
    ) -> bool {
        self.add_connection_detailed(loc, addr, pub_key, was_reserved)
            .is_added()
    }

    /// Add a connection to the ring topology, atomically reporting whether the
    /// peer is newly added, replaced an existing entry under a different public
    /// key at `addr`, updated/relocated the same peer, or was rejected (#6707).
    pub(crate) fn add_connection_detailed(
        &self,
        loc: Location,
        addr: SocketAddr,
        pub_key: TransportPublicKey,
        was_reserved: bool,
    ) -> RingAddOutcome {
        tracing::info!(
            addr = %addr,
            peer_location = %loc,
            was_reserved = %was_reserved,
            "Adding connection to ring topology"
        );
        // Reject adding a connection matching our own address cleanly instead
        // of panicking on a debug_assert! if an ObservedAddress race set
        // `own_addr` to `addr`.
        let norm_addr = crate::transport::normalize_mapped_addr(addr);
        if self
            .get_own_addr()
            .map(crate::transport::normalize_mapped_addr)
            == Some(norm_addr)
        {
            tracing::warn!(
                addr = %addr,
                "Refusing to add ring connection matching own_addr"
            );
            if was_reserved {
                self.pending_reservations.write().remove(&addr);
            }
            return RingAddOutcome::Rejected;
        }
        // Held from before the reservation goes until the ring entry is in
        // place: a `cleanup_stale_reservations` that got in between would take
        // the mapping for an orphan and remove it.
        let mut lop = self.location_for_peer.write();
        if was_reserved {
            self.pending_reservations.write().remove(&addr);
        }
        let previous_location = lop.insert(addr, loc);

        // Enforce the global cap when adding a new peer (relocations reuse the existing slot).
        // EXCEPTION (mechanism 3): admit a strictly-closer per-side
        // nearest-neighbor lattice edge even at capacity — it displaces a farther
        // long link rather than being rejected — but only within the bounded
        // over-max ceiling (`admits_lattice_edge_over_cap`, see
        // LATTICE_OVERMAX_SLACK). The over-max topology prune sheds a non-lattice
        // connection on the next maintenance tick (lattice edges are protected
        // there), bringing the node back to max. The three connection-lifecycle
        // cap gates (the outbound pre-flight check and both promotion gates)
        // apply the SAME predicate before reaching here, through
        // `refuses_connection_at_cap`, so a lattice edge is no longer silently
        // dropped at the cap on the real CONNECT path.
        //
        // F4 (atomicity): the cap count-check, the over-cap admission check, the
        // relocation removal, and the insert all run under ONE held
        // `connections_by_location` write guard, so the ceiling
        // (`max_connections + LATTICE_OVERMAX_SLACK`) is a HARD invariant even
        // under concurrent adds. Previously the check read `connection_count()`
        // (a separate read lock) and the insert took a fresh write lock — a
        // non-atomic check-then-insert that two concurrent adders could both pass,
        // each inserting past the ceiling (the stress tests breached it to 60+ vs
        // a ceiling of 52). In production every add runs on the single p2p
        // event-loop task so the race never fired, but holding the guard across
        // the whole decision makes the bound hold regardless. Lock ordering is
        // preserved: `location_for_peer` (lock #1) is acquired above and held
        // throughout, so the rollback below reuses that guard (locking it again
        // would deadlock); the over-cap admission check reads the already-held
        // `connections_by_location` map (#2) and BRIEFLY acquires `pending_reservations` (#3) for its
        // speculative-count term — in the documented order (#2 before #3), never
        // the reverse, so no ABBA (prune_connection nests #1→#2→#3 identically).
        // The candidate's own reservation was already removed above (`was_reserved`
        // → remove), so it is not double-counted against the ceiling here. (In the
        // `was_reserved == false` edge a lingering stale self-reservation for the
        // same addr would over-count, never under-count — a spurious retryable
        // reject at worst, never a ceiling breach; on the real over-cap lattice
        // path `was_reserved` is reliably true.)
        let (count_after, outcome) = {
            let mut cbl = self.connections_by_location.write();

            // Relocation removal FIRST, tracking whether an established entry was
            // actually removed. A peer with a `previous_location` is only a true
            // relocation (net-zero, cap-exempt) if it was genuinely present in the
            // ring; otherwise `previous_location` is a stale/pending
            // `location_for_peer` entry (e.g. a `record_pending_location` from
            // `should_accept` that never became a ring connection) and the insert
            // below is a genuine net-add that the cap MUST gate. Ordering the
            // removal before the count-check is what makes the ceiling hold on the
            // relocation path too — otherwise a `previous_location`-Some insert
            // skipped the cap entirely and could overshoot under concurrent adds.
            let mut removed_established: Option<(Location, Connection)> = None;
            if let Some(prev_loc) = previous_location {
                tracing::debug!(
                    addr = %addr,
                    prev_location = %prev_loc,
                    new_location = %loc,
                    "add_connection: replacing existing connection for peer"
                );
                if let Some(prev_list) = cbl.get_mut(&prev_loc) {
                    if let Some(pos) = prev_list
                        .iter()
                        .position(|c| c.location.socket_addr() == Some(addr))
                    {
                        let prev_conn = prev_list.swap_remove(pos);
                        removed_established = Some((prev_loc, prev_conn));
                    }
                    if prev_list.is_empty() {
                        cbl.remove(&prev_loc);
                    }
                }
            }
            // Fallback when `location_for_peer` was missing or pointed to a
            // stale bucket (mirrors `prune_connection` below, #6686 item 9):
            // an established entry may still exist in `connections_by_location`.
            // Extract it so a same-address relocation is treated as net-zero at
            // `max_connections` instead of being rejected, and never inserts a
            // duplicate `SocketAddr` below the cap.
            if removed_established.is_none() {
                let existing = cbl.iter().find_map(|(bucket_loc, conns)| {
                    conns
                        .iter()
                        .position(|c| c.location.socket_addr() == Some(addr))
                        .map(|pos| (*bucket_loc, pos))
                });
                if let Some((found_loc, pos)) = existing {
                    tracing::warn!(
                        addr = %addr,
                        found_location = %found_loc,
                        new_location = %loc,
                        "add_connection: relocating an established connection with missing or stale location mapping"
                    );
                    if let Some(bucket) = cbl.get_mut(&found_loc) {
                        let prev_conn = bucket.swap_remove(pos);
                        removed_established = Some((found_loc, prev_conn));
                        if bucket.is_empty() {
                            cbl.remove(&found_loc);
                        }
                    }
                }
            }

            // `current` is the post-removal count. A genuine net-add (the peer was
            // not already an established ring connection) must respect the cap; a
            // true relocation (net-zero) does not change the count and is exempt.
            let current: usize = cbl.values().map(|conns| conns.len()).sum();
            if removed_established.is_none() && current >= self.max_connections {
                // Admit a strictly-closer per-side nearest (tighten OR fill) within
                // the over-cap ceiling; the over-max prune sheds a non-lattice long
                // link next tick and the superseded former-nearest demotes into the
                // long-link pool automatically (the reserved slot is derived on
                // demand from the live connection set).
                if self.admits_lattice_edge_over_cap_in(&cbl, loc) {
                    tracing::debug!(
                        addr = %addr,
                        peer_location = %loc,
                        max = self.max_connections,
                        "add_connection: admitting nearest-neighbor lattice edge over cap (a long link will be pruned)"
                    );
                } else {
                    // Roll back bookkeeping since we're refusing the connection.
                    drop(cbl);
                    lop.remove(&addr);
                    drop(lop);
                    tracing::warn!(
                        addr = %addr,
                        peer_location = %loc,
                        max = self.max_connections,
                        "add_connection: rejecting new connection to enforce cap"
                    );
                    return RingAddOutcome::Rejected;
                }
            }

            let mut conn = Connection::new(PeerKeyLocation::new(pub_key, addr));
            // Preserve accumulated connection age and byte baseline on an
            // idempotent re-add of the exact same (location, addr, pub_key)
            // peer (using exact `Location::cmp` to match BTreeMap / Distance),
            // while resetting age on a true ring relocation or peer key change.
            let outcome = match removed_established {
                None => RingAddOutcome::AddedNew,
                Some((prev_loc, prev_conn)) => {
                    if prev_conn.location.pub_key() == conn.location.pub_key() {
                        if prev_loc.cmp(&loc) == std::cmp::Ordering::Equal {
                            conn.connected_at = prev_conn.connected_at;
                            conn.bytes_at_connect = prev_conn.bytes_at_connect;
                        }
                        RingAddOutcome::UpdatedSamePeer
                    } else {
                        // A different peer key now owns this address; do not
                        // inherit stale readiness from the replaced peer.
                        self.ready_peers.remove(&addr);
                        RingAddOutcome::ReplacedKey
                    }
                }
            };
            cbl.entry(loc).or_default().push(conn);

            // Track connection time and initialize health while still holding
            // the `connections_by_location` write lock so a concurrent
            // `prune_connection` (which also holds `connections_by_location`
            // across `forget_pruned_peer`) cannot interleave and leave
            // orphaned `connected_since` or `peer_health` entries.
            self.connected_since.write().insert(addr, Instant::now());
            self.peer_health.lock().init_peer(addr);

            // Count AFTER the insert, still under the same write guard. Because the
            // count-check above and this insert are now atomic, the ceiling holds
            // even under concurrent adds — KEEP this assertion as the guard.
            let count_after: usize = cbl.values().map(|conns| conns.len()).sum();
            debug_assert!(
                count_after <= self.max_connections + LATTICE_OVERMAX_SLACK,
                "connection_count {count_after} exceeded the over-cap lattice ceiling \
                 (max_connections {} + LATTICE_OVERMAX_SLACK {LATTICE_OVERMAX_SLACK}); the \
                 over-cap ceiling check-then-insert is now atomic under the \
                 connections_by_location write guard, so a breach means that atomic \
                 region was bypassed (e.g. a new add site that inserts without it)",
                self.max_connections,
            );
            (count_after, outcome)
        };
        drop(lop);

        // Verify the insertion actually persisted — detect silent state corruption.
        let in_location_map = self.location_for_peer.read().contains_key(&addr);
        if !in_location_map || count_after == 0 {
            tracing::error!(
                addr = %addr,
                peer_location = %loc,
                connection_count = count_after,
                in_location_map,
                "add_connection: INVARIANT VIOLATION - connection not found after insertion"
            );
        } else {
            tracing::info!(
                addr = %addr,
                peer_location = %loc,
                connection_count = count_after,
                "add_connection: successfully added to ring"
            );
            #[cfg(any(test, feature = "testing"))]
            if let Some(own) = self.get_own_addr() {
                crate::operations::connect::native_wire_trace::record_at(
                    addr,
                    crate::operations::connect::native_wire_trace::NativeWireEvent::Ring {
                        own,
                        member: true,
                    },
                );
            }
        }

        // Remove from transient connections if present, since we're now a full ring connection.
        if let Some((_, entry)) = self.transient_connections.remove(&addr) {
            self.transient_in_use.fetch_sub(1, Ordering::SeqCst);
            self.release_transient_source(addr);
            self.note_transient_promoted(&entry);
        }

        outcome
    }

    fn prune_connection(&self, addr: SocketAddr, is_alive: bool) -> Option<Location> {
        let connection_type = if is_alive { "active" } else { "in transit" };
        if is_alive {
            tracing::info!(
                addr = %addr,
                connection_type,
                "Pruning connection from ring topology"
            );
        } else {
            tracing::debug!(
                addr = %addr,
                connection_type,
                "Pruning connection from ring topology"
            );
        }

        if is_alive && self.leaves.remove(addr).is_some() {
            self.forget_pruned_peer(addr);
            return Some(Location::from_address(&addr));
        }

        let mut locations_for_peer = self.location_for_peer.write();

        let Some(loc) = locations_for_peer.remove(&addr) else {
            if is_alive {
                // No mapping. Adds and cleanups keep the two maps in step, but
                // should an established entry exist anyway, remove it rather
                // than leave a ghost connection that blocks zero-connection
                // recovery.
                let cbl = &mut *self.connections_by_location.write();
                let ghost = cbl.iter().find_map(|(loc, conns)| {
                    conns
                        .iter()
                        .any(|c| c.location.socket_addr() == Some(addr))
                        .then_some(*loc)
                });
                if let Some(loc) = ghost {
                    tracing::warn!(
                        addr = %addr,
                        "prune_connection: removing an established connection with no location mapping"
                    );
                    if let Some(bucket) = cbl.get_mut(&loc) {
                        bucket.retain(|c| c.location.socket_addr() != Some(addr));
                        if bucket.is_empty() {
                            cbl.remove(&loc);
                        }
                    }
                    self.forget_pruned_peer(addr);
                    return Some(loc);
                }
                // Even when no ring entry existed (e.g. a transient link that
                // delivered `ReadyState` before disconnecting), clear any
                // stale per-peer readiness/health/timestamp entries.
                self.forget_pruned_peer(addr);
                tracing::debug!("no location found for peer, skip pruning");
                return None;
            } else {
                let removed = self.pending_reservations.write().remove(&addr).is_some();
                if !removed {
                    tracing::debug!(
                        addr = %addr,
                        "prune_connection: no pending reservation to release for in-transit peer"
                    );
                }
            }
            return None;
        };

        let mut removed_established = false;
        let mut removed_loc = loc;
        let cbl = &mut *self.connections_by_location.write();
        if let Some(bucket) = cbl.get_mut(&loc) {
            if let Some(pos) = bucket
                .iter()
                .position(|c| c.location.socket_addr() == Some(addr))
            {
                bucket.swap_remove(pos);
                removed_established = true;
                if bucket.is_empty() {
                    cbl.remove(&loc);
                }
            }
        }
        // Fallback when `location_for_peer` pointed to a stale bucket (e.g. a
        // pending reservation recorded after a lost mapping, #6686): scan
        // `connections_by_location` so an established ghost at another bucket
        // is actually removed rather than left behind while reporting pruned.
        if is_alive && !removed_established {
            let existing = cbl.iter().find_map(|(bucket_loc, conns)| {
                conns
                    .iter()
                    .position(|c| c.location.socket_addr() == Some(addr))
                    .map(|pos| (*bucket_loc, pos))
            });
            if let Some((found_loc, pos)) = existing {
                tracing::warn!(
                    addr = %addr,
                    mapped_location = %loc,
                    found_location = %found_loc,
                    "prune_connection: removing an established connection whose location mapping pointed to a stale bucket"
                );
                if let Some(bucket) = cbl.get_mut(&found_loc) {
                    bucket.swap_remove(pos);
                    if bucket.is_empty() {
                        cbl.remove(&found_loc);
                    }
                }
                removed_loc = found_loc;
            }
        }

        if !is_alive {
            if removed_established {
                tracing::warn!(
                    addr = %addr,
                    location = %loc,
                    "prune_connection: in-transit prune removed an established ring connection"
                );
            }
            self.pending_reservations.write().remove(&addr);
        }

        self.forget_pruned_peer(addr);

        Some(removed_loc)
    }

    /// Per-peer state cleared on prune, shared by the normal path, the
    /// no-mapping (ghost) path, and the no-ring-entry alive path (e.g. a
    /// transient connection that delivered `ReadyState` before closing) so
    /// they cannot drift apart.
    fn forget_pruned_peer(&self, addr: SocketAddr) {
        #[cfg(any(test, feature = "testing"))]
        if let Some(own) = self.get_own_addr() {
            crate::operations::connect::native_wire_trace::record_at(
                addr,
                crate::operations::connect::native_wire_trace::NativeWireEvent::Ring {
                    own,
                    member: false,
                },
            );
        }
        // Readiness state
        self.ready_peers.remove(&addr);
        // Connection timestamp for optimistic readiness
        self.connected_since.write().remove(&addr);
        // Health tracking
        self.peer_health.lock().remove_peer(addr);
        // A simulation's preseed mark belongs to the entry just pruned, not
        // to whatever is connected at this address next (#6666).
        #[cfg(any(test, feature = "testing", feature = "simulation_tests"))]
        self.preseeded.remove(&addr);
    }

    /// Test-only: push a raw [`Connection`] straight into
    /// `connections_by_location`, bypassing [`Self::add_connection`]'s
    /// addr-keyed bookkeeping.
    ///
    /// This is the ONLY way to stage an ADDRESSLESS ([`PeerAddr::Unknown`])
    /// connection, and that is precisely because production cannot: every
    /// other write to `connections_by_location` stores a known addr
    /// (`add_connection` takes a `SocketAddr`; `prune_connection` only
    /// removes), and the getter hands
    /// back a clone so no caller can mutate a stored entry back to
    /// `Unknown`. `Ring::k_closest_potentially_hosting` nonetheless carries
    /// an addressless-candidate branch, and the GET retry driver a matching
    /// `GetExhaustionReason::AddresslessCandidate`, as defence-in-depth. This
    /// helper exists so those can be tested against real behaviour rather
    /// than source text — it manufactures a state the rest of the system is
    /// supposed to make impossible, so DO NOT read its existence as evidence
    /// that the state occurs.
    ///
    /// Deliberately skips the capacity cap, `location_for_peer`, readiness
    /// and reservation bookkeeping — it is a fixture, not a substitute for
    /// `add_connection`.
    #[cfg(test)]
    pub(crate) fn insert_raw_connection_for_test(&self, loc: Location, peer: PeerKeyLocation) {
        self.connections_by_location
            .write()
            .entry(loc)
            .or_default()
            .push(Connection::new(peer));
    }

    pub(crate) fn connection_count(&self) -> usize {
        // Count only established connections tracked by location buckets.
        self.connections_by_location
            .read()
            .values()
            .map(|conns| conns.len())
            .sum()
    }

    #[allow(dead_code)]
    pub(super) fn get_open_connections(&self) -> usize {
        self.connection_count()
    }

    #[allow(dead_code)]
    pub(crate) fn get_reserved_connections(&self) -> usize {
        self.pending_reservations.read().len()
    }

    /// Remove pending reservations that have exceeded `PENDING_RESERVATION_TTL`,
    /// and clean up orphaned `location_for_peer` entries that have no corresponding
    /// established connection or valid pending reservation.
    ///
    /// Orphaned entries arise when a CONNECT operation times out: `should_accept`
    /// inserts into both `pending_reservations` and `location_for_peer`, but
    /// abort handling may only clean the reservation, leaving a phantom location
    /// entry that permanently blocks gateway retries (see #3088).
    ///
    /// Returns the number of stale entries removed (reservations + orphaned locations).
    pub(crate) fn cleanup_stale_reservations(&self) -> usize {
        // Phase 1: Clean expired pending reservations.
        // We release the pending_reservations lock before phase 2 to avoid deadlock:
        // prune_connection acquires location_for_peer(W) → pending_reservations(W),
        // so we must not hold pending_reservations while acquiring location_for_peer.
        let (stale_reservations, expired_addrs) = {
            let now = Instant::now();
            let mut pending = self.pending_reservations.write();
            let before = pending.len();
            let mut expired = HashSet::new();
            pending.retain(|addr, (_loc, created, _token)| {
                let age = now.duration_since(*created);
                if age > PENDING_RESERVATION_TTL {
                    tracing::warn!(
                        addr = %addr,
                        age_secs = age.as_secs(),
                        "Removing stale pending reservation"
                    );
                    expired.insert(*addr);
                    false
                } else {
                    true
                }
            });
            let stale = before - pending.len();
            (stale, expired)
        }; // pending_reservations lock released

        // Phase 2: Clean orphaned location_for_peer entries — addresses with no
        // established connection and no valid pending reservation. These phantoms
        // cause has_connection_or_pending() to permanently return true (#3088).
        //
        // Check the live reservations, not a copy from phase 1: one made since
        // then would look like an orphan.
        //
        // Lock ordering matches prune_connection: location_for_peer(W), then
        // connections_by_location(R), then pending_reservations(R).
        let orphaned_locations = {
            let mut locations = self.location_for_peer.write();
            let conns = self.connections_by_location.read();
            let pending = self.pending_reservations.read();
            let before = locations.len();
            locations.retain(|addr, loc| {
                // Keep if there's an established connection at this location for this address
                if conns.get(loc).is_some_and(|conn_list| {
                    conn_list
                        .iter()
                        .any(|c| c.location.socket_addr() == Some(*addr))
                }) {
                    return true;
                }
                // Keep if there's a pending reservation
                if pending.contains_key(addr) {
                    return true;
                }
                if expired_addrs.contains(addr) {
                    tracing::debug!(
                        addr = %addr,
                        location = %loc,
                        "Removing location_for_peer entry for expired reservation"
                    );
                } else {
                    tracing::warn!(
                        addr = %addr,
                        location = %loc,
                        "Removing orphaned location_for_peer entry (no connection or reservation)"
                    );
                }
                false
            });
            before - locations.len()
        };

        stale_reservations + orphaned_locations
    }

    /// Remove transient connection entries that have exceeded `transient_ttl`,
    /// except those an open connection holds (`hold_transient`).
    /// Returns the number of expired entries removed.
    ///
    /// Concurrency safety: `DashMap::retain` holds shard-level write locks during
    /// iteration. Concurrent `drop_transient`/`add_connection` calls on the same
    /// shard will block until `retain` releases the lock. If a concurrent call
    /// removes an entry before `retain` visits it, `retain` simply won't see it.
    /// If `retain` removes an entry first, the concurrent `remove()` returns `None`
    /// and skips its `fetch_sub`. Each entry is decremented exactly once.
    pub(crate) fn cleanup_expired_transients(&self) -> usize {
        let now = Instant::now();
        let ttl = self.transient_ttl;
        // A promotion noted for a TTL timer that will never ask (one that was
        // not started) is forgotten after two TTLs.
        self.transient_promoted_within_ttl
            .retain(|_, promoted_at| now.duration_since(*promoted_at) <= ttl * 2);
        let mut removed = 0;
        let mut removed_addrs = Vec::new();
        self.transient_connections.retain(|addr, entry| {
            let age = now.duration_since(entry.created_at);
            if age > ttl && !entry.held {
                tracing::debug!(
                    addr = %addr,
                    age_secs = age.as_secs(),
                    "Removing expired transient connection"
                );
                removed += 1;
                removed_addrs.push(*addr);
                false
            } else {
                true
            }
        });
        if removed > 0 {
            self.transient_in_use.fetch_sub(removed, Ordering::SeqCst);
        }
        for addr in removed_addrs {
            self.release_transient_source(addr);
        }
        removed
    }

    /// Check whether a peer address has an established connection in `connections_by_location`.
    /// Unlike `has_connection_or_pending`, this checks only fully established ring connections.
    pub fn is_in_ring(&self, addr: SocketAddr) -> bool {
        let connections = self.connections_by_location.read();
        connections
            .values()
            .any(|conns| conns.iter().any(|c| c.location.socket_addr() == Some(addr)))
    }

    /// The public key recorded on the established ring entry at exactly `addr`,
    /// if one exists. No location or /24 fallback, and does not clone the map.
    pub(crate) fn ring_key_at(&self, addr: SocketAddr) -> Option<TransportPublicKey> {
        let connections = self.connections_by_location.read();
        connections
            .values()
            .flatten()
            .find(|c| c.location.socket_addr() == Some(addr))
            .map(|c| c.location.pub_key().clone())
    }

    pub fn has_connection_or_pending(&self, addr: SocketAddr) -> bool {
        // Drop the location_for_peer read-lock before acquiring connections_by_location
        // to avoid holding two read-locks across the dependent lookup (clippy:
        // `significant_drop_in_scrutinee`). The two structures are independently
        // synchronized; nothing relies on observing them under a single lock.
        let loc = self.location_for_peer.read().get(&addr).copied();
        if let Some(loc) = loc {
            // Verify the location_for_peer entry has a backing established connection.
            // Without this check, stale entries from failed connect operations block the
            // bootstrap loop from retrying gateways (#3244).
            let has_established = self
                .connections_by_location
                .read()
                .get(&loc)
                .is_some_and(|conns| conns.iter().any(|c| c.location.socket_addr() == Some(addr)));
            if has_established {
                return true;
            }
            // No established connection — fall through to check pending reservations.
            // The location_for_peer entry is orphaned and will be cleaned up by
            // cleanup_stale_reservations().
        }
        let pending = self.pending_reservations.read();
        if let Some((_loc, created, _token)) = pending.get(&addr) {
            return Instant::now().duration_since(*created) <= PENDING_RESERVATION_TTL;
        }
        false
    }

    /// Record that a simulation injected the ring entry at `addr` with no
    /// transport (#4233). Simulation harness only.
    #[cfg(any(test, feature = "testing", feature = "simulation_tests"))]
    pub(crate) fn mark_preseeded(&self, addr: SocketAddr) {
        self.preseeded.insert(addr, ());
    }

    /// Whether [`Self::mark_preseeded`] recorded `addr`.
    #[cfg(any(test, feature = "testing", feature = "simulation_tests"))]
    pub(crate) fn is_preseeded(&self, addr: SocketAddr) -> bool {
        self.preseeded.contains_key(&addr)
    }

    /// Whether a CONNECT holds a pending reservation for exactly `addr` that
    /// is younger than `PENDING_RESERVATION_TTL`. Unlike
    /// [`Self::has_connection_or_pending`] it ignores established entries, so
    /// the ghost sweep can ask about an address that has one (#6666).
    pub(crate) fn has_fresh_pending_reservation(&self, addr: SocketAddr) -> bool {
        self.pending_reservations
            .read()
            .get(&addr)
            .is_some_and(|(_loc, created, _token)| {
                Instant::now().duration_since(*created) <= PENDING_RESERVATION_TTL
            })
    }

    pub(crate) fn inject_reservation(
        &self,
        addr: SocketAddr,
        location: Location,
        created: Instant,
    ) {
        let token = self
            .next_reservation_token
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.pending_reservations
            .write()
            .insert(addr, (location, created, token));
    }

    pub(crate) fn get_connections_by_location(&self) -> BTreeMap<Location, Vec<Connection>> {
        self.connections_by_location.read().clone()
    }

    /// Route an op to the most optimal target.
    /// Note: this applies readiness gating (`check_readiness=true`). For CONNECT
    /// operations that need to bypass readiness, use `routing_candidates` directly.
    #[cfg(test)]
    pub fn routing(
        &self,
        target: Location,
        requesting: Option<SocketAddr>,
        skip_list: impl Contains<SocketAddr>,
        router: &Router,
    ) -> Option<PeerKeyLocation> {
        let (peer, _decision) = self.routing_with_telemetry(target, requesting, skip_list, router);
        peer
    }

    /// Route an op to the most optimal target, returning telemetry about the decision.
    #[cfg(test)]
    pub fn routing_with_telemetry(
        &self,
        target: Location,
        requesting: Option<SocketAddr>,
        skip_list: impl Contains<SocketAddr>,
        router: &Router,
    ) -> (
        Option<PeerKeyLocation>,
        Option<crate::router::RoutingDecisionInfo>,
    ) {
        self.routing_with(target, requesting, skip_list, |candidates| {
            let (selected, decision) =
                router.select_k_best_peers_with_telemetry(candidates.iter(), target, 1);
            (selected.into_iter().next().cloned(), Some(decision))
        })
        .unwrap_or((None, None))
    }

    /// The readiness-gated routing candidates for `target`, handed to `select`
    /// unless there are none. The single candidate-gathering path for
    /// ring-selected routing: `Ring::closest_potentially_hosting` selects (and
    /// records the decision) inside `select`, and the routing unit tests reach
    /// the same code through `routing_with_telemetry`.
    pub fn routing_with<R>(
        &self,
        target: Location,
        requesting: Option<SocketAddr>,
        skip_list: impl Contains<SocketAddr>,
        select: impl FnOnce(&[PeerKeyLocation]) -> R,
    ) -> Option<R> {
        let candidates = self.routing_candidates(target, requesting, skip_list, true);
        if candidates.is_empty() {
            return None;
        }
        Some(select(&candidates))
    }

    /// Gather routing candidates after applying skip/transient filters: at most one
    /// per location, picked at random from the eligible peers there.
    /// When `check_readiness` is true, peers that haven't advertised readiness are filtered out.
    /// CONNECT operations pass `false` to allow routing to not-yet-ready peers.
    pub fn routing_candidates(
        &self,
        target: Location,
        requesting: Option<SocketAddr>,
        skip_list: impl Contains<SocketAddr>,
        check_readiness: bool,
    ) -> Vec<PeerKeyLocation> {
        let connections = self.connections_by_location.read();
        // Sort keys for deterministic iteration order (HashMap iteration is non-deterministic)
        // This ensures GlobalRng is called in the same order across runs
        let mut sorted_keys: Vec<_> = connections.keys().collect();
        sorted_keys.sort();
        let mut candidates: Vec<PeerKeyLocation> = Vec::new();
        let mut not_ready_fallback: Vec<PeerKeyLocation> = Vec::new();

        for loc in sorted_keys {
            let conns = match connections.get(loc) {
                Some(c) => c,
                None => continue,
            };
            // Sort connections for deterministic selection
            // (Vec ordering may vary based on async connection establishment order)
            let mut sorted_conns: Vec<_> = conns.iter().collect();
            sorted_conns.sort_by_key(|c| c.location.clone());
            let first_pick = GlobalRng::choose(&sorted_conns).map(|c| &c.location);
            // Peers in one IPv4 /24 or IPv6 /48 share a location, so check them all: an
            // ineligible first pick must not hide the others.
            let mut ready = Vec::new();
            let mut not_ready = Vec::new();
            for conn in &sorted_conns {
                let Some(addr) = conn.location.socket_addr() else {
                    continue;
                };
                if self.is_transient(addr)
                    || requesting == Some(addr)
                    || skip_list.has_element(addr)
                {
                    continue;
                }
                if check_readiness && !self.is_peer_ready(addr) {
                    not_ready.push(&conn.location);
                } else {
                    ready.push(&conn.location);
                }
            }
            // Peers that haven't advertised readiness are only a fallback, for when no
            // location has a ready peer (CONNECT bypasses the readiness check).
            let (pool, picks) = if ready.is_empty() {
                (&not_ready, &mut not_ready_fallback)
            } else {
                (&ready, &mut candidates)
            };
            // Draw again only if the first pick is unusable and another peer can replace
            // it. Every peer in the pool is equally likely, and which peers are eligible
            // does not otherwise shift the random sequence of a seeded simulation.
            let pick = first_pick
                .filter(|peer| pool.contains(peer))
                .or_else(|| GlobalRng::choose(pool).copied());
            picks.extend(pick.cloned());
        }

        // If all connected peers failed the readiness check, fall back to using them anyway.
        // Same rationale as k_closest_potentially_hosting: routing to not-ready peers is
        // better than returning empty (which causes EmptyRing / no routing target for
        // PUT, UPDATE, and other operations that use this path).
        if check_readiness && candidates.is_empty() && !not_ready_fallback.is_empty() {
            tracing::warn!(
                count = not_ready_fallback.len(),
                target_location = %target,
                "routing_candidates: no ready peers, falling back to not-yet-ready peers"
            );
            candidates = not_ready_fallback;
        }

        tracing::debug!(
            total_locations = connections.len(),
            candidates = candidates.len(),
            target_location = %target,
            self_addr = self
                .get_own_addr()
                .as_ref()
                .map(|a| a.to_string())
                .unwrap_or_else(|| "unknown".into()),
            "routing candidates for next hop (non-transient only)"
        );

        candidates
    }

    pub fn num_connections(&self) -> usize {
        let connections = self.connections_by_location.read();
        let total: usize = connections.values().map(|v| v.len()).sum();
        tracing::debug!(
            unique_locations = connections.len(),
            total_connections = total,
            "num_connections called"
        );
        total
    }

    /// Record that a transport-level connection to `addr` failed, so future
    /// CONNECT requests will mark it as visited in the bloom filter.
    /// Repeated failures increment the count, scaling the TTL exponentially.
    /// Jitter is applied once here at write time, so back-to-back reads always
    /// agree on whether the address is still blocked.
    pub fn record_failed_addr(&self, addr: SocketAddr) {
        self.recently_failed_addrs.lock().record_failure(addr);
    }

    /// Remove `addr` from the failed cache (e.g., after a successful connection).
    pub fn clear_failed_addr(&self, addr: SocketAddr) {
        self.recently_failed_addrs.lock().record_success(&addr);
    }

    /// Return addresses of all peers tracked in `location_for_peer` (established and pending).
    ///
    /// `location_for_peer` contains both fully-established ring connections and entries added
    /// during `should_accept()` for in-progress handshakes. Returning both is intentional:
    /// excluding pending peers from the bloom filter is conservative but correct — we don't
    /// want the connect state machine to route a new request to a peer whose handshake is
    /// still in flight, since that would create a duplicate connection attempt.
    pub fn connected_peer_addrs(&self) -> Vec<SocketAddr> {
        self.location_for_peer.read().keys().copied().collect()
    }

    /// Return addresses that failed NAT traversal within their adaptive TTL.
    /// Addresses with more repeated failures have longer TTLs (up to 1 hour).
    /// Jitter was applied once at record time, so the result is stable across
    /// consecutive calls within the same millisecond.
    pub fn recently_failed_addrs(&self) -> Vec<SocketAddr> {
        self.recently_failed_addrs.lock().keys_in_backoff()
    }

    /// Remove entries whose adaptive TTL has expired. Returns the number removed.
    pub fn cleanup_stale_failed_addrs(&self) -> usize {
        self.recently_failed_addrs.lock().remove_expired_entries()
    }

    /// Clear all recently-failed addresses. Used after suspend/resume when
    /// previously-unreachable peers may be reachable again.
    pub fn cleanup_all_failed_addrs(&self) {
        self.recently_failed_addrs.lock().clear();
    }

    // ==================== CONNECT Jitter ====================

    /// How long between automatic decay steps for the jitter failure counter.
    ///
    /// If this much time has elapsed since the last failure, the counter is reduced
    /// by one step per elapsed interval before the new failure is recorded.  This
    /// prevents failure counts accumulated during one burst of connection attempts
    /// from artificially inflating jitter on a reconnection attempt that happens
    /// much later.
    const JITTER_DECAY_INTERVAL: Duration = Duration::from_secs(5 * 60);

    /// Increment consecutive connect failure counter and return the new count.
    ///
    /// Before incrementing, applies time-based decay: for every full
    /// `JITTER_DECAY_INTERVAL` that has elapsed since the last failure, the
    /// counter is decremented by one (down to 0).
    ///
    /// `now` should be captured once by the caller and shared with other time-sensitive
    /// calls in the same context for a consistent timestamp.
    pub fn increment_connect_jitter_failures(&self, now: Instant) -> u32 {
        let mut guard = self.connect_jitter_failures.lock();
        let (count, last_failure) = &mut *guard;
        // Apply decay proportional to elapsed idle time before recording the new failure.
        // Integer division is intentional: decay only triggers after a complete 5-minute
        // interval (floor rounding). Sub-interval gaps accumulate no decay steps.
        if let Some(ts) = *last_failure {
            let elapsed = now.duration_since(ts);
            // JITTER_DECAY_INTERVAL is a non-zero Duration::from_secs constant, so
            // as_secs() is always > 0 and division is safe without a .max(1) guard.
            let decay_steps = (elapsed.as_secs() / Self::JITTER_DECAY_INTERVAL.as_secs()) as u32;
            *count = count.saturating_sub(decay_steps);
        }
        *count += 1;
        *last_failure = Some(now);
        *count
    }

    /// The consecutive connect failure count as of `now`, with the same decay
    /// as [`Self::increment_connect_jitter_failures`] but nothing recorded.
    pub fn connect_jitter_failures_at(&self, now: Instant) -> u32 {
        let (count, last_failure) = *self.connect_jitter_failures.lock();
        let decay_steps = last_failure.map_or(0, |ts| {
            (now.duration_since(ts).as_secs() / Self::JITTER_DECAY_INTERVAL.as_secs()) as u32
        });
        count.saturating_sub(decay_steps)
    }

    /// Reset consecutive connect failure counter (called on successful connect).
    pub fn reset_connect_jitter_failures(&self) {
        let mut guard = self.connect_jitter_failures.lock();
        *guard = (0, None);
    }

    /// Current consecutive connect failure count (without applying decay).
    #[cfg(test)]
    pub fn connect_jitter_failure_count(&self) -> u32 {
        self.connect_jitter_failures.lock().0
    }

    // ==================== CONNECT Acceptor Reliability ====================

    /// How long acceptor reliability stats are retained before expiring.
    /// After this period the peer reverts to the unknown-reliability prior (0.5).
    const ACCEPTOR_STATS_TTL: Duration = Duration::from_secs(30 * 60);

    /// Upper bound on tracked acceptor reliability entries between periodic sweeps.
    const ACCEPTOR_STATS_MAX_ENTRIES: usize = 1024;

    /// Record the outcome of a CONNECT attempt where `addr` was the acceptor.
    /// Increments the attempt count and, if `success`, the success count.
    pub fn record_acceptor_outcome(&self, addr: SocketAddr, success: bool, now: Instant) {
        let mut map = self.acceptor_reliability.write();
        if !map.contains_key(&addr) && map.len() >= Self::ACCEPTOR_STATS_MAX_ENTRIES {
            map.retain(|_, stats| {
                now.duration_since(stats.last_updated) < Self::ACCEPTOR_STATS_TTL
            });
            if map.len() >= Self::ACCEPTOR_STATS_MAX_ENTRIES {
                if let Some(oldest) = map
                    .iter()
                    .min_by_key(|(_, stats)| stats.last_updated)
                    .map(|(a, _)| *a)
                {
                    map.remove(&oldest);
                }
            }
        }
        let entry = map.entry(addr).or_insert(AcceptorStats {
            successes: 0,
            attempts: 0,
            last_updated: now,
        });
        if now.duration_since(entry.last_updated) >= Self::ACCEPTOR_STATS_TTL {
            entry.successes = 0;
            entry.attempts = 0;
        }
        entry.attempts = entry.attempts.saturating_add(1);
        if success {
            entry.successes = entry.successes.saturating_add(1);
        }
        entry.last_updated = entry.last_updated.max(now);
    }

    /// Return the estimated reliability of `addr` as a CONNECT acceptor.
    ///
    /// Returns a value in `[0.0, 1.0]`:
    /// - Peers with no history (or expired history): **0.5** (unknown prior)
    /// - Peers with history: Bayesian estimate via Laplace smoothing
    ///   `(successes + 1) / (attempts + 2)`, starting at 0.5 for zero
    ///   observations and converging to the true rate.
    pub fn peer_acceptor_reliability(&self, addr: SocketAddr, now: Instant) -> f64 {
        let map = self.acceptor_reliability.read();
        match map.get(&addr) {
            Some(stats) if now.duration_since(stats.last_updated) < Self::ACCEPTOR_STATS_TTL => {
                (stats.successes as f64 + 1.0) / (stats.attempts as f64 + 2.0)
            }
            _ => 0.5, // unknown prior
        }
    }

    /// Remove acceptor reliability entries older than `ACCEPTOR_STATS_TTL`.
    /// Called from `connection_maintenance` on each tick.
    pub fn cleanup_expired_acceptor_stats(&self, now: Instant) {
        self.acceptor_reliability
            .write()
            .retain(|_, stats| now.duration_since(stats.last_updated) < Self::ACCEPTOR_STATS_TTL);
    }

    #[allow(dead_code)]
    pub(super) fn connected_peers(&self) -> impl Iterator<Item = SocketAddr> {
        let read = self.location_for_peer.read();
        read.keys().copied().collect::<Vec<_>>().into_iter()
    }

    // ==================== Peer Readiness ====================

    /// Mark a peer as ready to accept non-CONNECT operations.
    pub fn mark_peer_ready(&self, addr: SocketAddr) {
        self.ready_peers.insert(addr);
    }

    /// Mark a peer as not ready (e.g., dropped below threshold).
    pub fn mark_peer_not_ready(&self, addr: SocketAddr) {
        self.ready_peers.remove(&addr);
    }

    /// Whether the peer at `addr` sent a ReadyState (not the optimistic
    /// timeout `is_peer_ready` also applies).
    #[cfg(test)]
    pub(crate) fn is_marked_ready(&self, addr: SocketAddr) -> bool {
        self.ready_peers.contains(&addr)
    }

    /// When the connection to `addr` was added to the ring, if it is there.
    #[cfg(test)]
    pub(crate) fn connected_since(&self, addr: SocketAddr) -> Option<Instant> {
        self.connected_since.read().get(&addr).copied()
    }

    /// Duration after which a connected peer is optimistically treated as ready,
    /// even if no ReadyState message was received (handles lost messages).
    const OPTIMISTIC_READY_TIMEOUT: Duration = Duration::from_secs(60);

    /// Check if a peer has advertised readiness.
    /// When `min_ready_connections == 0`, all peers are treated as ready.
    /// Falls back to optimistic readiness if peer has been connected longer than
    /// `OPTIMISTIC_READY_TIMEOUT` (handles lost ReadyState messages).
    pub fn is_peer_ready(&self, addr: SocketAddr) -> bool {
        if self.min_ready_connections == 0 {
            return true;
        }
        if self.ready_peers.contains(&addr) {
            return true;
        }
        // Optimistic timeout: treat long-connected peers as ready even without
        // an explicit ReadyState message (covers lost/delayed messages).
        if let Some(since) = self.connected_since.read().get(&addr) {
            if since.elapsed() >= Self::OPTIMISTIC_READY_TIMEOUT {
                return true;
            }
        }
        false
    }

    /// Divisor of the connectivity target (`min(min_connections,
    /// max_connections)`) below which a PUT relay is under-connected.
    ///
    /// Measured at the default `min_connections` (25): weather-harness PUTs
    /// (n=124, 2026-12-01..02) were found by later GETs 86.7% of the time when
    /// they ended at a peer with <= 8 connections, 97.9% at 9-24 and 98.2% at
    /// 25+. `ceil(25 / 3)` = 9 puts the floor at that boundary. Scaling it as a
    /// third of the target for any other configuration is an ASSUMPTION,
    /// not a measurement.
    pub(crate) const PUT_TERMINUS_MIN_CONNECTIONS_DIVISOR: usize = 3;

    /// True when this relay has too few ESTABLISHED ring connections (pending
    /// reservations and transient connections do not count) for "no connected
    /// peer is strictly closer" to say anything about the network, or has not
    /// yet reached its readiness threshold (still joining). Such a relay never
    /// claims PUT terminus via the stop rule; it forwards to the router's pick.
    ///
    /// At the production defaults the joining half is subsumed by the derived
    /// floor (`relay_ready_connections` is 3, the floor is 9). It only adds
    /// something when `min_ready_connections` exceeds the floor.
    pub(crate) fn is_underconnected_for_put_terminus(&self) -> bool {
        put_is_underconnected(
            self.connection_count(),
            self.min_connections,
            self.max_connections,
            self.min_ready_connections,
        )
    }

    /// Check if *this* node has crossed the readiness threshold.
    pub fn is_self_ready(&self) -> bool {
        self.min_ready_connections == 0 || self.connection_count() >= self.min_ready_connections
    }

    /// Create a minimal ConnectionManager for unit tests.
    #[cfg(test)]
    pub(crate) fn test_default() -> Self {
        use crate::topology::rate::Rate;
        let keypair = crate::transport::TransportKeypair::new();
        let own_location = AtomicU64::new(u64::from_le_bytes((-1f64).to_le_bytes()));
        Self::init(
            Rate::new_per_second(1_000_000.0),
            Rate::new_per_second(1_000_000.0),
            4,
            10,
            7,
            (keypair.public().clone(), None, own_location),
            false,
            10,
            Duration::from_secs(60),
            0,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::router::Router;
    use crate::topology::rate::Rate;
    use crate::transport::TransportKeypair;
    use std::collections::HashSet;
    use std::net::SocketAddr;
    use std::sync::atomic::AtomicU64;
    use std::time::Duration;

    fn make_connection_manager(
        own_addr: Option<SocketAddr>,
        min_conn: usize,
        max_conn: usize,
        is_gateway: bool,
    ) -> ConnectionManager {
        let keypair = TransportKeypair::new();
        let own_location = if let Some(addr) = own_addr {
            AtomicU64::new(u64::from_le_bytes(
                Location::from_address(&addr).as_f64().to_le_bytes(),
            ))
        } else {
            AtomicU64::new(u64::from_le_bytes((-1f64).to_le_bytes()))
        };

        ConnectionManager::init(
            Rate::new_per_second(1_000_000.0),
            Rate::new_per_second(1_000_000.0),
            min_conn,
            max_conn,
            7,
            (keypair.public().clone(), own_addr, own_location),
            is_gateway,
            10,
            Duration::from_secs(60),
            0, // readiness gating disabled in tests
        )
    }

    fn make_addr(port: u16) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], port))
    }

    /// Applies an observation under `TEST_GLOBAL_STATE_LOCK`:
    /// `apply_observed_address` writes the process-global
    /// `network_status::external_address` mirror, which races
    /// `test_set_own_addr_atomic_with_network_status` under plain `cargo test`
    /// (#4918).
    fn observe(cm: &ConnectionManager, addr: SocketAddr) -> ObservedAddrOutcome {
        let _global = crate::node::network_status::TEST_GLOBAL_STATE_LOCK
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        // GLOBAL-ADDR-WRITE-OK: test helper, holds TEST_GLOBAL_STATE_LOCK (#4918).
        cm.apply_observed_address(addr)
    }

    fn v4(a: u8, b: u8, c: u8, d: u8) -> SocketAddr {
        SocketAddr::from(([a, b, c, d], 60454))
    }

    fn loc(a: &SocketAddr) -> Option<Location> {
        Some(Location::from_address(a))
    }

    const APPLIED_MOVED: ObservedAddrOutcome = ObservedAddrOutcome::Applied {
        location_changed: true,
    };

    /// #6378: a joiner behind the same NAT as a gateway is told its LAN-side
    /// address by that gateway and its public address by the others. The
    /// private answer must not replace the public one or move the location,
    /// whichever order they arrive in. Fails without the guard.
    #[test]
    fn private_observed_address_never_displaces_a_public_one() {
        let (public, private) = (v4(136, 62, 52, 28), v4(192, 168, 1, 1));
        assert_ne!(loc(&public), loc(&private));

        // Public first, private later (and repeatedly, a flapping gateway).
        let cm = ConnectionManager::test_default();
        assert_eq!(observe(&cm, public), APPLIED_MOVED);
        for _ in 1..4 {
            let out = observe(&cm, private);
            assert_eq!(out, ObservedAddrOutcome::Ignored);
            assert_eq!(cm.get_own_addr(), Some(public));
            assert_eq!(cm.get_stored_location(), loc(&public));
        }

        // Private first, public later: public wins and the location follows it.
        let cm = ConnectionManager::test_default();
        assert_eq!(observe(&cm, private), APPLIED_MOVED);
        assert_eq!(cm.get_own_addr(), Some(private));
        assert_eq!(observe(&cm, public), APPLIED_MOVED);
        assert_eq!(cm.get_own_addr(), Some(public));
        assert_eq!(cm.get_stored_location(), loc(&public));
        assert_eq!(observe(&cm, private), ObservedAddrOutcome::Ignored);
        assert_eq!(cm.get_own_addr(), Some(public));
    }

    /// All-LAN and loopback networks never see a public address, so a private
    /// observation must still be adopted there. NOTE: this passes without the
    /// guard; it pins the "no public address known" half of the contract, it
    /// is not the regression test.
    #[test]
    fn private_observed_address_is_adopted_when_no_public_one_exists() {
        let v6 = |s: &str| SocketAddr::new(s.parse().unwrap(), 60454);
        for addr in [
            v4(192, 168, 1, 1),
            v4(127, 0, 0, 1),
            v4(10, 0, 0, 7),
            v4(169, 254, 3, 4),
            v6("fd12:3456::1"),
            v6("fe80::1"),
            v6("::1"),
        ] {
            let cm = ConnectionManager::test_default();
            assert_eq!(observe(&cm, addr), APPLIED_MOVED);
            assert_eq!(cm.get_own_addr(), Some(addr));
            assert_eq!(cm.get_stored_location(), loc(&addr));
        }
    }

    /// IPv6 private ranges are guarded like IPv4 ones. Fails without the guard.
    #[test]
    fn private_ipv6_observed_address_never_displaces_a_public_one() {
        let v6 = |s: &str| SocketAddr::new(s.parse().unwrap(), 60454);
        let public = v6("2001:db8::7");
        for private in [v6("fd12:3456::1"), v6("fe80::1"), v6("::1")] {
            let cm = ConnectionManager::test_default();
            observe(&cm, public);
            assert_eq!(observe(&cm, private), ObservedAddrOutcome::Ignored);
            assert_eq!(cm.get_own_addr(), Some(public));
        }
    }

    /// A flapping gateway that keeps reporting the private address never
    /// displaces a public `own_addr`, however many times it does so. There is
    /// deliberately no time-based switch (see `apply_observed_address`).
    /// Fails without the guard.
    #[test]
    fn repeated_private_observations_never_displace_a_public_one() {
        let (public, private) = (v4(136, 62, 52, 28), v4(192, 168, 1, 1));
        let cm = ConnectionManager::test_default();
        observe(&cm, public);
        for _ in 0..1000 {
            assert_eq!(observe(&cm, private), ObservedAddrOutcome::Ignored);
        }
        assert_eq!(cm.get_own_addr(), Some(public));
        assert_eq!(cm.get_stored_location(), loc(&public));
    }

    /// A configured public `own_addr` (never observed) is not replaced by
    /// private observations, however late they arrive.
    #[test]
    fn configured_public_address_is_kept_against_private_observations() {
        let (public, private) = (v4(136, 62, 52, 28), v4(192, 168, 1, 1));
        let cm = make_connection_manager(Some(public), 1, 10, false);
        assert_eq!(observe(&cm, private), ObservedAddrOutcome::Ignored);
        assert_eq!(cm.get_own_addr(), Some(public));
    }

    /// A configured location is never overwritten, including when a public
    /// observation replaces a private `own_addr`. Once the configured node has
    /// a public address, a differing public observation is ignored even at 0
    /// connections so `own_addr` does not drift away from the configured state.
    #[test]
    fn observed_addresses_keep_a_configured_or_existing_location() {
        let (public, private) = (v4(136, 62, 52, 28), v4(192, 168, 1, 1));
        let other_public = v4(8, 8, 8, 8);
        let configured = Location::new(0.123);

        let cm = ConnectionManager::test_default();
        cm.update_location(Some(configured));
        assert_eq!(
            observe(&cm, private),
            ObservedAddrOutcome::Applied {
                location_changed: false
            }
        );
        assert_eq!(
            observe(&cm, public),
            ObservedAddrOutcome::Applied {
                location_changed: false
            }
        );
        assert_eq!(cm.get_own_addr(), Some(public));
        assert_eq!(cm.get_stored_location(), Some(configured));
        // Configured node ignores a second differing public observation.
        assert_eq!(observe(&cm, other_public), ObservedAddrOutcome::Ignored);
        assert_eq!(cm.get_own_addr(), Some(public));
        assert_eq!(cm.get_stored_location(), Some(configured));

        // Non-configured node at 0 connections: public -> different public
        // updates both `own_addr` and `own_location` atomically (#6515).
        let cm = ConnectionManager::test_default();
        observe(&cm, public);
        assert_eq!(
            observe(&cm, other_public),
            ObservedAddrOutcome::Applied {
                location_changed: true
            }
        );
        assert_eq!(cm.get_own_addr(), Some(other_public));
        assert_eq!(cm.get_stored_location(), loc(&other_public));
        assert_eq!(cm.own_location().location(), loc(&other_public));
    }

    /// #6515: CGNAT (`100.64.0.0/10`) is treated as non-global and never
    /// displaces a real public address, while dual-stack IPv4 vs IPv6 roams
    /// atomically at 0 connections.
    #[test]
    fn public_vs_cgnat_and_v6_observations_respect_tier_and_roam() {
        let cgnat = v4(100, 64, 1, 2);
        let public = v4(136, 62, 52, 28);
        let public_v6 = SocketAddr::new("2001:db8::7".parse().unwrap(), 60454);
        let cm = ConnectionManager::test_default();
        assert_eq!(observe(&cm, public), APPLIED_MOVED);
        assert_eq!(observe(&cm, cgnat), ObservedAddrOutcome::Ignored);
        assert_eq!(cm.get_own_addr(), Some(public));
        // At 0 connections, v6 roam moves own_addr and own_location together.
        assert_eq!(observe(&cm, public_v6), APPLIED_MOVED);
        assert_eq!(cm.get_own_addr(), Some(public_v6));
        assert_eq!(cm.get_stored_location(), loc(&public_v6));
        assert_eq!(observe(&cm, cgnat), ObservedAddrOutcome::Ignored);
        assert_eq!(observe(&cm, public), APPLIED_MOVED);
        assert_eq!(cm.get_own_addr(), Some(public));
        assert_eq!(cm.get_stored_location(), loc(&public));
    }

    /// #6515: statically configured `own_addr` keeps its IP and location pinned
    /// (gateways ignore all observations including port rebinds; non-gateway
    /// configured nodes still adopt same-IP NAT port rebinds without drifting
    /// IP/location), while startup's local fallback (`try_set_own_addr`) is
    /// replaced by the first compatible `ObservedAddress` even with active
    /// connections or a statically configured `--location`.
    #[test]
    fn configured_addrs_stay_pinned_and_startup_fallback_adopts_observation() {
        let public = v4(136, 62, 52, 28);
        let public_rebind = SocketAddr::from(([136, 62, 52, 28], 61000));
        let same_prefix_other_host = SocketAddr::from(([136, 62, 52, 99], 61000));
        let other_public = v4(8, 8, 8, 8);

        // Statically configured gateway ignores all observations, including
        // same-IP port rebinds.
        let gw = make_connection_manager(Some(public), 1, 10, true);
        assert_eq!(observe(&gw, other_public), ObservedAddrOutcome::Ignored);
        assert_eq!(observe(&gw, public_rebind), ObservedAddrOutcome::Ignored);
        assert_eq!(gw.get_own_addr(), Some(public));
        assert_eq!(gw.get_stored_location(), loc(&public));

        // Statically configured non-gateway peer ignores differing IPs (even
        // same-/24) and adopts same-IP NAT port rebinds while keeping its IP
        // permanently pinned as `Configured`.
        let cm = make_connection_manager(Some(public), 1, 10, false);
        assert_eq!(observe(&cm, other_public), ObservedAddrOutcome::Ignored);
        assert_eq!(
            observe(&cm, same_prefix_other_host),
            ObservedAddrOutcome::Ignored
        );
        assert_eq!(
            observe(&cm, public_rebind),
            ObservedAddrOutcome::Applied {
                location_changed: false,
            }
        );
        assert_eq!(cm.get_own_addr(), Some(public_rebind));
        assert_eq!(cm.get_stored_location(), loc(&public));
        assert_eq!(observe(&cm, other_public), ObservedAddrOutcome::Ignored);
        assert_eq!(cm.get_own_addr(), Some(public_rebind));

        // Statically configured private or CGNAT `own_addr` (gateway or peer)
        // must never be overwritten by a public observation either.
        for is_gw in [true, false] {
            for static_non_global in [v4(10, 0, 0, 5), v4(100, 64, 1, 5)] {
                let cm = make_connection_manager(Some(static_non_global), 1, 10, is_gw);
                assert_eq!(observe(&cm, public), ObservedAddrOutcome::Ignored);
                assert_eq!(cm.get_own_addr(), Some(static_non_global));
                assert_eq!(cm.get_stored_location(), loc(&static_non_global));
            }
        }

        // Startup fallback (`try_set_own_addr(127.0.0.1:...)` before any
        // location is stored): first observed LAN address still applies even
        // when a ring connection is already open.
        let cm = ConnectionManager::test_default();
        let fallback = SocketAddr::from(([127, 0, 0, 1], 60454));
        let lan_obs = v4(192, 168, 1, 50);
        {
            let _global = crate::node::network_status::TEST_GLOBAL_STATE_LOCK
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            cm.try_set_own_addr(fallback);
        }
        assert_eq!(cm.get_stored_location(), None);
        let kp = crate::transport::TransportKeypair::new();
        assert!(cm.add_connection(
            Location::new(0.25),
            v4(198, 51, 100, 12),
            kp.public().clone(),
            false,
        ));
        assert_eq!(observe(&cm, lan_obs), APPLIED_MOVED);
        assert_eq!(cm.get_own_addr(), Some(lan_obs));
        assert_eq!(cm.get_stored_location(), loc(&lan_obs));

        // `--location X` with `own_addr = None` plus startup `try_set_own_addr`:
        // first LAN observation replaces loopback fallback while keeping the
        // configured location pinned.
        let cm = ConnectionManager::test_default();
        let configured_loc = Location::new(0.321);
        cm.update_location(Some(configured_loc));
        {
            let _global = crate::node::network_status::TEST_GLOBAL_STATE_LOCK
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            cm.try_set_own_addr(fallback);
        }
        assert_eq!(
            observe(&cm, lan_obs),
            ObservedAddrOutcome::Applied {
                location_changed: false,
            }
        );
        assert_eq!(cm.get_own_addr(), Some(lan_obs));
        assert_eq!(cm.get_stored_location(), Some(configured_loc));

        // Public startup fallback (e.g. `--public-network-address` without a
        // fixed port or binding directly to a public NIC) must not be
        // downgraded to a private or CGNAT observation (#6378).
        let cm = ConnectionManager::test_default();
        {
            let _global = crate::node::network_status::TEST_GLOBAL_STATE_LOCK
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            cm.try_set_own_addr(public);
        }
        assert_eq!(observe(&cm, lan_obs), ObservedAddrOutcome::Ignored);
        assert_eq!(
            observe(&cm, v4(100, 64, 1, 2)),
            ObservedAddrOutcome::Ignored
        );
        assert_eq!(cm.get_own_addr(), Some(public));
        assert_eq!(observe(&cm, public_rebind), APPLIED_MOVED);
        assert_eq!(cm.get_own_addr(), Some(public_rebind));
        assert_eq!(cm.get_stored_location(), loc(&public_rebind));
    }

    /// #6515: RFC 6598 CGNAT (`100.64.0.0/10`) boundary addresses (including
    /// IPv4-mapped IPv6) are classified as non-global and never displace a real
    /// public `own_addr`, while adjacent public ranges (`100.63.255.255`,
    /// `100.128.0.0`) remain public.
    #[test]
    fn cgnat_observed_address_boundaries_and_upgrades() {
        let public = v4(136, 62, 52, 28);
        assert!(!is_ipv4_cgnat(&v4(100, 63, 255, 255).ip()));
        assert!(is_ipv4_cgnat(&v4(100, 64, 0, 0).ip()));
        assert!(is_ipv4_cgnat(&v4(100, 127, 255, 255).ip()));
        assert!(!is_ipv4_cgnat(&v4(100, 128, 0, 0).ip()));
        let mapped_cgnat: SocketAddr = "[::ffff:100.64.1.2]:60454".parse().unwrap();
        assert!(is_ipv4_cgnat(&mapped_cgnat.ip()));

        for cgnat in [
            v4(100, 64, 0, 0),
            v4(100, 64, 0, 1),
            v4(100, 100, 50, 1),
            v4(100, 127, 255, 254),
            v4(100, 127, 255, 255),
            mapped_cgnat,
        ] {
            let cm = ConnectionManager::test_default();
            assert_eq!(observe(&cm, public), APPLIED_MOVED);
            assert_eq!(observe(&cm, cgnat), ObservedAddrOutcome::Ignored);
            assert_eq!(cm.get_own_addr(), Some(public));
            assert_eq!(cm.get_stored_location(), loc(&public));
            assert_eq!(cm.own_location().location(), loc(&public));

            // CGNAT first, then public upgrades both addr and stored location.
            let cm = ConnectionManager::test_default();
            assert_eq!(observe(&cm, cgnat), APPLIED_MOVED);
            assert_eq!(
                cm.get_own_addr(),
                Some(crate::transport::normalize_mapped_addr(cgnat))
            );
            assert_eq!(observe(&cm, public), APPLIED_MOVED);
            assert_eq!(cm.get_own_addr(), Some(public));
            assert_eq!(cm.get_stored_location(), loc(&public));
            assert_eq!(cm.own_location().location(), loc(&public));
        }

        // Adjacent non-CGNAT public addresses can still upgrade a private addr.
        for adjacent_public in [v4(100, 63, 255, 255), v4(100, 128, 0, 0)] {
            let cm = ConnectionManager::test_default();
            assert_eq!(observe(&cm, v4(100, 64, 1, 2)), APPLIED_MOVED);
            assert_eq!(observe(&cm, adjacent_public), APPLIED_MOVED);
            assert_eq!(cm.get_own_addr(), Some(adjacent_public));
        }
    }

    /// #6515: an established peer with active ring connections must ignore
    /// differing public (IPv4 or IPv6), different-host same-/24, and differing
    /// private `ObservedAddress` reports so it cannot drift while neighbors
    /// route to its existing address. Same-IP port rebinds remain allowed.
    #[test]
    fn connected_peer_ignores_differing_ips_and_allows_same_ip_port_rebind() {
        let public = v4(136, 62, 52, 28);
        let same_ip_rebind = SocketAddr::from(([136, 62, 52, 28], 61000));
        let same_prefix_other_host = SocketAddr::from(([136, 62, 52, 99], 61000));
        let other_public = v4(8, 8, 8, 8);
        let public_v6 = SocketAddr::new("2001:db8::7".parse().unwrap(), 60454);

        let cm = ConnectionManager::test_default();
        assert_eq!(observe(&cm, public), APPLIED_MOVED);

        // Add an active ring neighbor.
        let kp = crate::transport::TransportKeypair::new();
        let peer_addr = v4(198, 51, 100, 10);
        assert!(cm.add_connection(Location::new(0.25), peer_addr, kp.public().clone(), false));
        assert_eq!(cm.connection_count(), 1);

        // Differing public IPv4, same-/24 different host, and IPv6 are ignored while connected.
        assert_eq!(observe(&cm, other_public), ObservedAddrOutcome::Ignored);
        assert_eq!(observe(&cm, public_v6), ObservedAddrOutcome::Ignored);
        assert_eq!(
            Location::from_address(&public),
            Location::from_address(&same_prefix_other_host)
        );
        assert_eq!(
            observe(&cm, same_prefix_other_host),
            ObservedAddrOutcome::Ignored,
            "a different host in the same /24 must not hijack own_addr while connected"
        );
        assert_eq!(cm.get_own_addr(), Some(public));
        assert_eq!(cm.get_stored_location(), loc(&public));
        assert_eq!(cm.own_location().location(), loc(&public));

        // Same-IP NAT port rebind (identical IP and ring location) is still applied.
        assert_eq!(
            observe(&cm, same_ip_rebind),
            ObservedAddrOutcome::Applied {
                location_changed: false,
            }
        );
        assert_eq!(cm.get_own_addr(), Some(same_ip_rebind));
        assert_eq!(cm.get_stored_location(), loc(&public));

        // Once the last ring connection is pruned (0 connections), a genuine
        // roam updates both `own_addr` and `own_location` atomically.
        assert!(cm.prune_alive_connection(peer_addr).is_some());
        assert_eq!(cm.connection_count(), 0);
        assert_eq!(observe(&cm, other_public), APPLIED_MOVED);
        assert_eq!(cm.get_own_addr(), Some(other_public));
        assert_eq!(cm.get_stored_location(), loc(&other_public));
        assert_eq!(cm.own_location().location(), loc(&other_public));

        // Private-to-different-private is also anchored while connected and
        // roams atomically after dropping to 0 connections.
        let cm_lan = ConnectionManager::test_default();
        let lan_a = v4(192, 168, 1, 10);
        let lan_b = v4(10, 0, 0, 10);
        assert_eq!(observe(&cm_lan, lan_a), APPLIED_MOVED);
        assert!(cm_lan.add_connection(Location::new(0.4), peer_addr, kp.public().clone(), false));
        assert_eq!(observe(&cm_lan, lan_b), ObservedAddrOutcome::Ignored);
        assert_eq!(cm_lan.get_own_addr(), Some(lan_a));
        assert!(cm_lan.prune_alive_connection(peer_addr).is_some());
        assert_eq!(observe(&cm_lan, lan_b), APPLIED_MOVED);
        assert_eq!(cm_lan.get_own_addr(), Some(lan_b));
        assert_eq!(cm_lan.get_stored_location(), loc(&lan_b));

        // Loopback hashes the port into its ring location (`Location::deterministic_loc`),
        // so a port change on `127.0.0.1` changes location and must be ignored
        // while connected, then roam atomically at 0 connections.
        let cm_lo = ConnectionManager::test_default();
        let lo_a = SocketAddr::from(([127, 0, 0, 1], 60454));
        let lo_b = SocketAddr::from(([127, 0, 0, 1], 60455));
        assert_ne!(Location::from_address(&lo_a), Location::from_address(&lo_b));
        assert_eq!(observe(&cm_lo, lo_a), APPLIED_MOVED);
        assert!(cm_lo.add_connection(Location::new(0.5), peer_addr, kp.public().clone(), false));
        assert_eq!(observe(&cm_lo, lo_b), ObservedAddrOutcome::Ignored);
        assert_eq!(cm_lo.get_own_addr(), Some(lo_a));
        assert!(cm_lo.prune_alive_connection(peer_addr).is_some());
        assert_eq!(observe(&cm_lo, lo_b), APPLIED_MOVED);
        assert_eq!(cm_lo.get_own_addr(), Some(lo_b));
        assert_eq!(cm_lo.get_stored_location(), loc(&lo_b));
    }

    /// #6515: boundary tests for `is_invalid_observed_addr` covering both
    /// sides of every rejected IPv4 and IPv6 range (including `::1` allowed).
    #[test]
    fn is_invalid_observed_addr_boundaries() {
        let parse = |s: &str| s.parse::<SocketAddr>().unwrap();
        for rejected in [
            "203.0.113.5:0",
            "0.0.0.0:31337",
            "0.255.255.255:31337",
            "192.0.0.0:31337",
            "192.0.0.255:31337",
            "198.18.0.0:31337",
            "198.19.255.255:31337",
            "224.0.0.0:31337",
            "239.255.255.255:31337",
            "240.0.0.0:31337",
            "255.255.255.255:31337",
            "[::]:31337",
            "[::2]:31337",
            "[0:0:0:ffff::1]:31337",
            "[100::]:31337",
            "[100::ffff:ffff:ffff:ffff]:31337",
            "[fec0::1]:31337",
            "[feff::1]:31337",
            "[ff00::1]:31337",
        ] {
            assert!(
                is_invalid_observed_addr(&parse(rejected)),
                "expected {rejected} to be rejected"
            );
        }
        for allowed in [
            "1.0.0.0:31337",
            "192.0.1.1:31337",
            "198.17.255.255:31337",
            "198.20.0.0:31337",
            "223.255.255.255:31337",
            "[::1]:31337",
            "[0:0:1::1]:31337",
            "[100:0:0:1::1]:31337",
            "[febf::1]:31337",
            "[2001:db8::1]:31337",
        ] {
            assert!(
                !is_invalid_observed_addr(&parse(allowed)),
                "expected {allowed} to be allowed"
            );
        }
    }

    /// #6515: concurrent `add_connection` / `prune_alive_connection` racing
    /// `apply_observed_address` must be deadlock-free under the
    /// `connections_by_location` -> `own_addr` lock order and preserve
    /// atomicity between `own_addr` and `own_location`.
    #[test]
    fn concurrent_add_connection_and_apply_observed_address_is_atomic_and_deadlock_free() {
        let _global = crate::node::network_status::TEST_GLOBAL_STATE_LOCK
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let initial_public = v4(136, 62, 52, 28);
        let other_public = v4(8, 8, 8, 8);
        let third_public = v4(9, 9, 9, 9);
        let peer_addr = v4(198, 51, 100, 40);

        for _ in 0..64 {
            let cm = ConnectionManager::test_default();
            // GLOBAL-ADDR-WRITE-OK: main thread holds TEST_GLOBAL_STATE_LOCK (#4918).
            assert_eq!(cm.apply_observed_address(initial_public), APPLIED_MOVED);
            let kp = TransportKeypair::new();
            let barrier = std::sync::Barrier::new(2);

            let (added, race_outcome, post_connect_outcome) = std::thread::scope(|s| {
                let h_conn = s.spawn(|| {
                    barrier.wait();
                    let added = cm.add_connection(
                        Location::new(0.25),
                        peer_addr,
                        kp.public().clone(),
                        false,
                    );
                    // Once connected, any differing public observation must be ignored.
                    // GLOBAL-ADDR-WRITE-OK: main thread holds TEST_GLOBAL_STATE_LOCK (#4918).
                    let post = cm.apply_observed_address(third_public);
                    (added, post)
                });
                let h_obs = s.spawn(|| {
                    barrier.wait();
                    // GLOBAL-ADDR-WRITE-OK: main thread holds TEST_GLOBAL_STATE_LOCK (#4918).
                    cm.apply_observed_address(other_public)
                });
                let (added, post) = h_conn.join().expect("conn thread panicked");
                let race_outcome = h_obs.join().expect("obs thread panicked");
                (added, race_outcome, post)
            });

            assert!(added);
            assert_eq!(post_connect_outcome, ObservedAddrOutcome::Ignored);
            match race_outcome {
                ObservedAddrOutcome::Applied {
                    location_changed: true,
                } => {
                    assert_eq!(cm.get_own_addr(), Some(other_public));
                    assert_eq!(cm.get_stored_location(), loc(&other_public));
                }
                ObservedAddrOutcome::Ignored => {
                    assert_eq!(cm.get_own_addr(), Some(initial_public));
                    assert_eq!(cm.get_stored_location(), loc(&initial_public));
                }
                other => panic!("unexpected race outcome: {other:?}"),
            }
            assert_eq!(cm.own_location().location(), cm.get_stored_location());
        }

        // Sustained add/prune churn racing observed-address updates must never
        // deadlock or split-brain `own_location()` vs `get_stored_location()`.
        // Candidates stay disjoint from `peer_addr` so a 0-connection roam
        // between prune and re-add cannot legitimately adopt `peer_addr` and
        // make the subsequent `add_connection` self-reject.
        let cm = ConnectionManager::test_default();
        // GLOBAL-ADDR-WRITE-OK: main thread holds TEST_GLOBAL_STATE_LOCK (#4918).
        assert_eq!(cm.apply_observed_address(initial_public), APPLIED_MOVED);
        let kp = TransportKeypair::new();
        std::thread::scope(|s| {
            let h_churn = s.spawn(|| {
                for _ in 0..200 {
                    assert!(cm.add_connection(
                        Location::new(0.35),
                        peer_addr,
                        kp.public().clone(),
                        false,
                    ));
                    assert!(cm.prune_alive_connection(peer_addr).is_some());
                }
            });
            let h_obs = s.spawn(|| {
                for i in 0..200u8 {
                    let candidate = match i % 3 {
                        0 => third_public,
                        1 => other_public,
                        _ => initial_public,
                    };
                    // GLOBAL-ADDR-WRITE-OK: main thread holds TEST_GLOBAL_STATE_LOCK (#4918).
                    let _ = cm.apply_observed_address(candidate);
                }
            });
            h_churn.join().expect("churn thread panicked");
            h_obs.join().expect("obs thread panicked");
        });
        assert!(matches!(
            cm.get_own_addr(),
            Some(a) if a == initial_public || a == other_public || a == third_public
        ));
        assert_eq!(cm.own_location().location(), cm.get_stored_location());
    }

    /// #6515: when a non-configured peer has 0 ring connections (genuine
    /// network roam), a differing public observation must update BOTH `own_addr`
    /// and `own_location` atomically so `own_location().location()` and
    /// `get_stored_location()` never split-brain.
    #[test]
    fn disconnected_peer_roam_updates_own_addr_and_stored_location_together() {
        let public = v4(136, 62, 52, 28);
        let other_public = v4(8, 8, 8, 8);
        let public_v6 = SocketAddr::new("2001:db8::7".parse().unwrap(), 60454);

        let cm = ConnectionManager::test_default();
        assert_eq!(observe(&cm, public), APPLIED_MOVED);
        assert_eq!(cm.connection_count(), 0);

        assert_eq!(observe(&cm, other_public), APPLIED_MOVED);
        assert_eq!(cm.get_own_addr(), Some(other_public));
        assert_eq!(cm.get_stored_location(), loc(&other_public));
        assert_eq!(cm.own_location().location(), loc(&other_public));

        assert_eq!(observe(&cm, public_v6), APPLIED_MOVED);
        assert_eq!(cm.get_own_addr(), Some(public_v6));
        assert_eq!(cm.get_stored_location(), loc(&public_v6));
        assert_eq!(cm.own_location().location(), loc(&public_v6));
    }

    /// #6515 + #6378: even with an active connection (e.g. same-NAT gateway),
    /// upgrading from private or CGNAT to a real public address must succeed
    /// and move `own_location` to the public address.
    #[test]
    fn connected_peer_still_upgrades_private_or_cgnat_to_public() {
        let public = v4(136, 62, 52, 28);
        for initial in [v4(192, 168, 1, 1), v4(100, 64, 1, 2)] {
            let cm = ConnectionManager::test_default();
            assert_eq!(observe(&cm, initial), APPLIED_MOVED);
            let kp = crate::transport::TransportKeypair::new();
            assert!(cm.add_connection(
                Location::new(0.25),
                v4(198, 51, 100, 11),
                kp.public().clone(),
                false,
            ));
            assert_eq!(observe(&cm, public), APPLIED_MOVED);
            assert_eq!(cm.get_own_addr(), Some(public));
            assert_eq!(cm.get_stored_location(), loc(&public));
            assert_eq!(cm.own_location().location(), loc(&public));
        }
    }

    /// `apply_observed_address` must ignore any address that matches a
    /// connected ring peer, a transient connection, or an open transport even
    /// while `own_addr` is still unset (so the connected-peer drift guard does
    /// not shadow the `is_known_remote` check).
    #[test]
    fn observed_address_matching_peer_transient_or_open_transport_is_ignored() {
        let peer_addr = v4(198, 51, 100, 10);
        let transient_addr = v4(198, 51, 100, 11);
        let open_transport_addr = v4(198, 51, 100, 12);

        let cm = ConnectionManager::test_default();
        assert_eq!(cm.get_own_addr(), None);

        let kp1 = TransportKeypair::new();
        assert!(cm.add_connection(Location::new(0.4), peer_addr, kp1.public().clone(), false));
        assert!(cm.register_transient(transient_addr, None).is_ok());
        cm.note_transport_open(open_transport_addr);

        assert_eq!(observe(&cm, peer_addr), ObservedAddrOutcome::Ignored);
        assert_eq!(observe(&cm, transient_addr), ObservedAddrOutcome::Ignored);
        assert_eq!(
            observe(&cm, open_transport_addr),
            ObservedAddrOutcome::Ignored
        );
        assert_eq!(
            cm.get_own_addr(),
            None,
            "own_addr must remain unset after ignoring remote peer addresses"
        );
    }

    /// `ConnectionManager::new` records configured remote gateway addresses
    /// (excluding gateways matching our own public key) so
    /// `apply_observed_address` ignores a remote gateway's socket address even
    /// before/after it is in the active connection table, while a gateway node
    /// may still observe its own configured public address.
    #[tokio::test]
    async fn observed_address_matching_remote_gateway_is_ignored_but_own_gateway_is_allowed() {
        let remote_gw_addr = v4(198, 51, 100, 20);
        let own_gw_addr = v4(198, 51, 100, 21);
        let other_remote_gw_addr = v4(198, 51, 100, 22);

        let config_args = crate::config::ConfigArgs {
            id: Some("cm-remote-gw-observed-addr".to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let mut node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");

        let own_pub = node_config.key_pair.public().clone();
        let remote_kp = TransportKeypair::new();
        node_config.gateways = vec![
            crate::node::InitPeerNode::new(
                PeerKeyLocation::new(remote_kp.public().clone(), remote_gw_addr),
                Location::new(0.2),
            )
            .with_other_addresses(vec![other_remote_gw_addr]),
            crate::node::InitPeerNode::new(
                PeerKeyLocation::new(own_pub, own_gw_addr),
                Location::new(0.6),
            ),
        ];

        let cm = ConnectionManager::new(&node_config);
        assert_eq!(
            observe(&cm, remote_gw_addr),
            ObservedAddrOutcome::Ignored,
            "a configured remote gateway's socket address must never be accepted as own_addr"
        );
        assert_eq!(
            observe(&cm, other_remote_gw_addr),
            ObservedAddrOutcome::Ignored,
            "nor any other address of that gateway (#3666)"
        );
        assert_eq!(cm.get_own_addr(), None);

        assert_eq!(
            observe(&cm, own_gw_addr),
            APPLIED_MOVED,
            "a gateway's own configured address (matching own pubkey) must still be accepted"
        );
        assert_eq!(cm.get_own_addr(), Some(own_gw_addr));

        // IPv4-mapped IPv6 form of a remote gateway must also be ignored.
        let mapped_remote_gw: SocketAddr =
            format!("[::ffff:{}]:{}", remote_gw_addr.ip(), remote_gw_addr.port())
                .parse()
                .unwrap();
        assert_eq!(
            observe(&cm, mapped_remote_gw),
            ObservedAddrOutcome::Ignored,
            "IPv4-mapped IPv6 representation of a remote gateway must be ignored"
        );
        assert_eq!(cm.get_own_addr(), Some(own_gw_addr));
    }

    /// `apply_observed_address` must canonicalize IPv4-mapped IPv6 addresses,
    /// ignore pending reservations / pending locations, and reject invalid
    /// non-unicast addresses (port 0, unspecified, multicast, broadcast).
    #[test]
    fn observed_address_rejects_mapped_peer_pending_and_invalid_addrs() {
        let initial_public = v4(136, 62, 52, 28);
        let peer_addr = v4(198, 51, 100, 30);
        let reserved_addr = v4(198, 51, 100, 31);
        let pending_loc_addr = v4(198, 51, 100, 32);

        let cm = ConnectionManager::test_default();

        // Even while own_addr is unset, invalid and reserved/unroutable
        // addresses must be ignored.
        let invalid_addrs: [SocketAddr; 13] = [
            SocketAddr::new("203.0.113.5".parse().unwrap(), 0),
            "0.0.0.0:31337".parse().unwrap(),
            "0.1.2.3:31337".parse().unwrap(),
            "[::]:31337".parse().unwrap(),
            "[::2]:31337".parse().unwrap(),
            "[100::1]:31337".parse().unwrap(),
            "[fec0::1]:31337".parse().unwrap(),
            "192.0.0.1:31337".parse().unwrap(),
            "198.18.0.1:31337".parse().unwrap(),
            "224.0.0.1:31337".parse().unwrap(),
            "[ff02::1]:31337".parse().unwrap(),
            "240.0.0.1:31337".parse().unwrap(),
            "255.255.255.255:31337".parse().unwrap(),
        ];
        for bad in invalid_addrs {
            assert_eq!(
                observe(&cm, bad),
                ObservedAddrOutcome::Ignored,
                "invalid address {bad} must be ignored when own_addr is unset"
            );
        }
        assert_eq!(cm.get_own_addr(), None);

        // Connected peer (via IPv4-mapped IPv6), pending reservation, and
        // pending location must all be ignored even while own_addr is unset
        // (ensuring the connected-peer drift guard cannot shadow `is_known_remote`).
        let kp = TransportKeypair::new();
        assert!(cm.add_connection(Location::new(0.4), peer_addr, kp.public().clone(), false));
        cm.inject_reservation(reserved_addr, Location::new(0.5), Instant::now());
        cm.record_pending_location(pending_loc_addr, Location::new(0.6));

        let mapped_peer: SocketAddr = "[::ffff:198.51.100.30]:60454".parse().unwrap();
        assert_eq!(observe(&cm, mapped_peer), ObservedAddrOutcome::Ignored);
        assert_eq!(observe(&cm, reserved_addr), ObservedAddrOutcome::Ignored);
        assert_eq!(observe(&cm, pending_loc_addr), ObservedAddrOutcome::Ignored);
        assert_eq!(cm.get_own_addr(), None);

        // A valid IPv4-mapped IPv6 observation is canonicalized to plain IPv4.
        let mapped_initial: SocketAddr = "[::ffff:136.62.52.28]:60454".parse().unwrap();
        assert_eq!(observe(&cm, mapped_initial), APPLIED_MOVED);
        assert_eq!(cm.get_own_addr(), Some(initial_public));

        // Invalid addresses (including multicast/broadcast/reserved/port 0) must not
        // overwrite an established public own_addr either.
        for bad in invalid_addrs {
            assert_eq!(
                observe(&cm, bad),
                ObservedAddrOutcome::Ignored,
                "invalid address {bad} must not overwrite public own_addr"
            );
        }
        assert_eq!(cm.get_own_addr(), Some(initial_public));

        // `add_connection` matching `own_addr` must fail cleanly without
        // panicking and must clear any pending reservation.
        cm.inject_reservation(initial_public, Location::new(0.7), Instant::now());
        assert!(
            !cm.add_connection(
                Location::new(0.7),
                initial_public,
                kp.public().clone(),
                true
            ),
            "add_connection matching own_addr must return false instead of panicking"
        );
        assert!(
            !cm.pending_reservations.read().contains_key(&initial_public),
            "rejected self-connection must clear its pending reservation"
        );
    }

    fn make_connection_manager_with_transient_budget(budget: usize) -> ConnectionManager {
        let keypair = TransportKeypair::new();
        ConnectionManager::init(
            Rate::new_per_second(1_000_000.0),
            Rate::new_per_second(1_000_000.0),
            1,
            10,
            7,
            (
                keypair.public().clone(),
                None,
                AtomicU64::new(u64::from_le_bytes((-1f64).to_le_bytes())),
            ),
            true,
            budget,
            Duration::from_secs(60),
            0,
        )
    }

    /// #7074: a node uses the IPv6 address of a gateway that also has IPv4 only
    /// once IPv4 has failed, is a leaf while it has no other connection, and
    /// goes back to IPv4 when it can. A gateway never becomes a leaf.
    #[test]
    fn a_node_is_a_leaf_only_while_ipv4_fails() {
        use crate::operations::bootstrap::GatewayDials;
        let v4: SocketAddr = "203.0.113.1:31337".parse().unwrap();
        let v6: SocketAddr = "[2001:db8:1::1]:31337".parse().unwrap();
        let peer: SocketAddr = "198.51.100.7:4000".parse().unwrap();
        let own_v4: SocketAddr = "192.0.2.99:4001".parse().unwrap();
        let own_v6: SocketAddr = "[2001:db8:2::1]:4001".parse().unwrap();
        let key = || TransportKeypair::new().public().clone();
        let gw_key = key();
        let gateways = [v4, v6].map(|addr| PeerKeyLocation::new(gw_key.clone(), addr));
        let add = |cm: &ConnectionManager, addr: SocketAddr, key: TransportPublicKey| {
            cm.add_connection(Location::from_address(&addr), addr, key, false);
        };
        let next = |dials: &GatewayDials, cm: &ConnectionManager| {
            let gateways = dials.to_dial(cm, &gateways, |_| false);
            assert_eq!(gateways.len(), 1);
            gateways[0].socket_addr().unwrap()
        };

        let mut cm = make_connection_manager(None, 1, 10, false);
        cm.leaf_gateway_addrs = Arc::new([v6].into_iter().collect());
        let dials = GatewayDials::new(&gateways, &key());
        assert_eq!(cm.ring_links(), RingLinks::None);
        assert_eq!(next(&dials, &cm), v4);
        dials.try_others_first(v4);
        assert_eq!(next(&dials, &cm), v4, "refused locally, not failed");
        dials.record_failure(v4);
        assert_eq!(next(&dials, &cm), v6, "IPv4 failed");

        add(&cm, v6, gw_key.clone());
        dials.record_connected(v6);
        observe(&cm, own_v6);
        assert!(cm.is_leaf_node());
        assert_eq!(next(&dials, &cm), v6);
        let time = crate::util::time_source::InstantTimeSrc::new();
        let cached = |cm: &ConnectionManager| {
            crate::ring::peer_cache::PeerCache::snapshot_from(cm, &time)
                .peers
                .len()
        };
        assert_eq!(cached(&cm), 0, "it tries IPv4 first after a restart");

        add(&cm, peer, key());
        assert_eq!(cm.ring_links(), RingLinks::Ring);
        assert_eq!(next(&dials, &cm), v4, "no IPv6 while in the ring");
        assert_eq!(cm.leaf_gateway_connections(), [v6]);
        assert_eq!(cached(&cm), 1);
        observe(&cm, own_v4);
        assert_eq!(cm.get_own_addr(), Some(own_v4), "known by IPv4 from now on");
        observe(&cm, own_v6);
        assert_eq!(cm.get_own_addr(), Some(own_v4));

        for addr in [v6, peer] {
            cm.prune_alive_connection(addr);
        }
        dials.record_connected(v4);
        assert_eq!(next(&dials, &cm), v4, "IPv4 works again");

        let mut gateway = make_connection_manager(Some(own_v4), 1, 10, true);
        gateway.leaf_gateway_addrs = cm.leaf_gateway_addrs.clone();
        let dials = GatewayDials::new(&gateways, &key());
        dials.record_failure(v4);
        assert_eq!(next(&dials, &gateway), v4);
    }

    /// `transient_gateway_count` counts only transients at configured remote
    /// gateway addresses, including a gateway registered in its IPv4-mapped
    /// IPv6 form (#6813).
    #[test]
    fn transient_gateway_count_counts_only_gateway_addrs() {
        let mut cm = make_connection_manager_with_transient_budget(64);
        let gw1 = SocketAddr::from(([203, 0, 113, 1], 31337));
        let gw2 = SocketAddr::from(([203, 0, 113, 2], 31337));
        let gw2_mapped = SocketAddr::new(
            std::net::IpAddr::V6(std::net::Ipv4Addr::new(203, 0, 113, 2).to_ipv6_mapped()),
            31337,
        );
        let other = SocketAddr::from(([198, 51, 100, 7], 4000));
        let own = SocketAddr::from(([192, 0, 2, 99], 4001));
        cm.remote_gateway_addrs = Arc::new([gw1, gw2].into_iter().collect());
        assert_eq!(cm.transient_gateway_count(), 0);
        for a in [gw1, gw2_mapped, other, own] {
            assert!(cm.try_register_transient(a, None));
        }
        assert_eq!(cm.transient_count(), 4);
        assert_eq!(cm.transient_gateway_count(), 2);
        let _dropped = cm.drop_transient(gw1);
        assert_eq!(cm.transient_gateway_count(), 1);
    }

    /// Concurrent registrations, many of them of the same addresses, take
    /// exactly the budget, count each source's entries exactly, and give
    /// every slot back when dropped.
    #[test]
    fn concurrent_transient_registrations_count_exactly() {
        let cm = make_connection_manager_with_transient_budget(64);
        let addrs: Vec<SocketAddr> = (0..256u16)
            .map(|n| SocketAddr::from(([10, 77, (n % 8) as u8, (n / 8) as u8], 9000)))
            .collect();
        std::thread::scope(|scope| {
            for t in 0..8 {
                let (cm, addrs) = (&cm, &addrs);
                scope.spawn(move || {
                    // Every thread walks every address, from its own start.
                    for i in 0..addrs.len() {
                        let _outcome =
                            cm.register_transient(addrs[(i + t * 31) % addrs.len()], None);
                    }
                });
            }
        });
        let tracked = cm.transient_connections.len();
        assert_eq!(tracked, 64, "exactly the budget is taken");
        assert_eq!(cm.transient_count(), tracked);
        let per_source: usize = cm.transient_per_source.iter().map(|e| *e.value()).sum();
        assert_eq!(
            per_source, tracked,
            "each entry counted once for its source"
        );
        for addr in &addrs {
            let _dropped = cm.drop_transient(*addr);
        }
        assert_eq!(cm.transient_count(), 0);
        assert!(cm.transient_per_source.is_empty());
    }

    /// The oldest entry an open connection holds is the eviction candidate;
    /// entries nothing holds, and removed or replaced ones, are passed over.
    #[test]
    fn the_oldest_held_transient_is_the_eviction_candidate() {
        let cm = make_connection_manager_with_transient_budget(64);
        let a = |n: u8| SocketAddr::from(([10, 78, 0, n], 1));
        assert_eq!(cm.oldest_held_transient(|_| false), None);
        for n in 1..=4 {
            assert_eq!(cm.register_transient(a(n), None), Ok(()));
        }
        assert_eq!(cm.oldest_held_transient(|_| false), None, "nothing is held");
        cm.hold_transient(a(2));
        cm.hold_transient(a(3));
        assert_eq!(cm.oldest_held_transient(|_| false), Some(a(2)));
        assert!(cm.drop_transient(a(2)).is_some());
        assert_eq!(cm.oldest_held_transient(|_| false), Some(a(3)));
        // A later entry at a dropped address is new, not the old one.
        assert!(cm.drop_transient(a(3)).is_some());
        assert_eq!(cm.register_transient(a(3), None), Ok(()));
        cm.hold_transient(a(3));
        cm.hold_transient(a(4));
        assert_eq!(cm.oldest_held_transient(|_| false), Some(a(4)));
    }

    /// A TTL timer started for one entry does not count a later entry at the
    /// same address as its own.
    #[test]
    fn a_ttl_timer_recognises_only_its_own_entry() {
        let cm = make_connection_manager_with_transient_budget(64);
        let addr = SocketAddr::from(([10, 79, 0, 1], 1));
        assert_eq!(cm.register_transient(addr, None), Ok(()));
        let first = cm.transient_generation(addr);
        assert!(cm.still_the_transient(addr, first));
        // Re-registering the tracked address keeps the entry.
        assert_eq!(cm.register_transient(addr, None), Ok(()));
        assert!(cm.still_the_transient(addr, first));
        assert!(cm.drop_transient(addr).is_some());
        assert!(!cm.still_the_transient(addr, first), "gone");
        assert_eq!(cm.register_transient(addr, None), Ok(()));
        assert!(!cm.still_the_transient(addr, first), "a later entry");
        assert!(cm.still_the_transient(addr, cm.transient_generation(addr)));
        assert!(!cm.still_the_transient(addr, None));
    }

    /// The #4787 expired series counts a registration whose TTL elapsed
    /// before promotion, whether its connection is still open or closed, as
    /// it did before slots were held; a promotion before the TTL is not
    /// counted, and is asked for only once.
    #[test]
    fn a_ttl_outcome_tells_promoted_from_held_from_closed() {
        let cm = make_connection_manager_with_transient_budget(64);
        let a = |n: u8| SocketAddr::from(([10, 80, 0, n], 1));
        for n in 1..=3 {
            assert_eq!(cm.register_transient(a(n), None), Ok(()));
            cm.hold_transient(a(n));
        }
        let generation = |n: u8| cm.transient_generation(a(n));
        let (promoted, held, closed) = (generation(1), generation(2), generation(3));
        assert!(cm.add_connection(
            Location::from_address(&a(1)),
            a(1),
            TransportKeypair::new().public().clone(),
            false
        ));
        assert!(cm.drop_transient(a(3)).is_some());

        assert_eq!(
            cm.transient_ttl_outcome(a(1), promoted),
            TransientTtlOutcome::Promoted
        );
        assert_eq!(
            cm.transient_ttl_outcome(a(1), promoted),
            TransientTtlOutcome::Closed,
            "asked once: the note is taken"
        );
        assert_eq!(
            cm.transient_ttl_outcome(a(2), held),
            TransientTtlOutcome::StillHeld
        );
        assert_eq!(
            cm.transient_ttl_outcome(a(3), closed),
            TransientTtlOutcome::Closed
        );
        assert!(cm.transient_promoted_within_ttl.is_empty());
    }

    #[test]
    fn transient_source_share_is_a_sixteenth_of_the_budget_and_at_least_16() {
        assert_eq!(transient_source_share(2048), 128);
        assert_eq!(transient_source_share(256), 16);
        assert_eq!(transient_source_share(64), 16);
        assert_eq!(transient_source_share(0), 16);
    }

    /// One source (an IPv4 address, or an IPv6 /64 with v4-mapped addresses
    /// counted as IPv4) holds at most its share of the transient budget, on
    /// as many ports or addresses as it likes; another source is still
    /// admitted, and a slot the source gives back is its own again.
    #[test]
    fn one_source_holds_at_most_its_share_of_the_transient_budget() {
        let cm = make_connection_manager_with_transient_budget(64);
        let share = cm.transient_source_share();
        assert_eq!(share, 16);
        let a = |port: u16| SocketAddr::from(([203, 0, 113, 7], port));
        for port in 0..share as u16 {
            assert_eq!(cm.register_transient(a(port), None), Ok(()));
        }
        assert_eq!(
            cm.register_transient(a(999), None),
            Err(TransientRefusal::SourceShare)
        );
        // The v4-mapped form of the same address is the same source.
        let mapped: SocketAddr = "[::ffff:203.0.113.7]:1000".parse().unwrap();
        assert_eq!(
            cm.register_transient(mapped, None),
            Err(TransientRefusal::SourceShare)
        );
        assert_eq!(cm.transient_source_refusals(), 2);
        assert_eq!(cm.transient_count(), share, "refusals take no slot");
        assert_eq!(cm.transient_largest_source(), share, "the gauge");

        // Another address is admitted.
        let b = SocketAddr::from(([203, 0, 113, 8], 1));
        assert_eq!(cm.register_transient(b, None), Ok(()));

        // An IPv6 /64 is one source, whatever its lower bits.
        for n in 0..share as u16 {
            let v6 = SocketAddr::new(
                std::net::Ipv6Addr::new(0x2001, 0xdb8, 0, 1, n, 0, 0, 1).into(),
                1,
            );
            assert_eq!(cm.register_transient(v6, None), Ok(()));
        }
        let v6_more = SocketAddr::new(
            std::net::Ipv6Addr::new(0x2001, 0xdb8, 0, 1, 0xffff, 1, 2, 3).into(),
            1,
        );
        assert_eq!(
            cm.register_transient(v6_more, None),
            Err(TransientRefusal::SourceShare)
        );

        // Dropping one gives the source its slot back; so do promotion into
        // the ring and expiry.
        assert!(cm.drop_transient(a(0)).is_some());
        assert_eq!(cm.register_transient(a(999), None), Ok(()));
        assert!(cm.add_connection(
            Location::from_address(&a(2)),
            a(2),
            TransportKeypair::new().public().clone(),
            false
        ));
        assert!(
            !cm.is_transient(a(2)),
            "premise: promotion removed the entry"
        );
        assert_eq!(cm.register_transient(a(998), None), Ok(()));
        age_transient(&cm, a(1), Duration::from_secs(61));
        assert_eq!(cm.cleanup_expired_transients(), 1);
        assert_eq!(cm.register_transient(a(1000), None), Ok(()));
        assert_eq!(
            cm.register_transient(a(1001), None),
            Err(TransientRefusal::SourceShare)
        );
    }

    /// A reservation promoted to an established connection between the two
    /// phases of a reservation cleanup keeps its mapping (Codex P1): otherwise
    /// a later prune finds no location and leaves a ghost connection.
    #[test]
    fn reservation_cleanup_keeps_the_mapping_of_a_promoted_connection() {
        let cm = make_connection_manager(Some(make_addr(7200)), 2, 50, false);
        let addr = make_addr(7201);
        let loc = Location::new(0.3);
        cm.inject_reservation(addr, loc, Instant::now());
        // Promoted while the reservation is still recorded (the cleanup's
        // first phase then removes it).
        assert!(cm.add_connection(loc, addr, TransportKeypair::new().public().clone(), false));
        cm.pending_reservations
            .write()
            .insert(addr, (loc, Instant::now(), 999_999));
        cm.clear_pending_reservations_for(&[addr]);
        assert!(cm.is_in_ring(addr));
        assert!(
            cm.location_for_peer.read().contains_key(&addr),
            "an established connection's mapping is actual state"
        );
        assert!(cm.prune_alive_connection(addr).is_some());
        assert_eq!(cm.connection_count(), 0, "no ghost connection left behind");
    }

    /// An established connection that somehow lost its mapping is still pruned.
    #[test]
    fn pruning_removes_an_established_connection_without_a_mapping() {
        let cm = make_connection_manager(Some(make_addr(7300)), 2, 50, false);
        let addr = make_addr(7301);
        assert!(cm.add_connection(
            Location::new(0.4),
            addr,
            TransportKeypair::new().public().clone(),
            false
        ));
        cm.location_for_peer.write().remove(&addr);
        assert!(cm.connected_since.read().contains_key(&addr));
        assert!(cm.prune_alive_connection(addr).is_some());
        assert_eq!(cm.connection_count(), 0);
        assert!(!cm.is_in_ring(addr));
        assert!(
            !cm.connected_since.read().contains_key(&addr),
            "a ghost prune clears the same per-peer state as a normal one"
        );
    }

    /// A bootstrap round clears only the reservation its own CONNECT made: one
    /// made later at the same gateway by another attempt stays (#5858).
    #[test]
    fn owned_reservations_clear_only_the_rounds_own() {
        let cm = make_connection_manager(Some(make_addr(7100)), 2, 50, false);
        let (ours, later) = (make_addr(7101), make_addr(7102));
        let sent = Instant::now();
        cm.inject_reservation(ours, Location::new(0.1), sent + Duration::from_millis(5));
        cm.inject_reservation(later, Location::new(0.2), sent + Duration::from_secs(60));
        cm.clear_owned_reservations(&[(ours, sent), (later, sent)]);
        assert!(
            !cm.has_connection_or_pending(ours),
            "the round's own reservation is cleared"
        );
        assert!(
            cm.pending_reservations.read().contains_key(&later),
            "a later attempt's reservation at the same gateway is left alone"
        );
    }

    fn age_reservation(cm: &ConnectionManager, addr: SocketAddr, age: Duration) {
        let mut pending = cm.pending_reservations.write();
        if let Some(entry) = pending.get_mut(&addr) {
            entry.1 = Instant::now() - age;
        }
    }

    fn age_transient(cm: &ConnectionManager, addr: SocketAddr, age: Duration) {
        if let Some(mut entry) = cm.transient_connections.get_mut(&addr) {
            entry.created_at = Instant::now() - age;
        }
    }

    /// Restores the per-thread nearest-neighbor lattice overrides to their
    /// production defaults (flag ON, floor-bypass OFF) on drop — even on panic —
    /// so a test that toggles them via `set_nn_lattice_enabled` cannot leak the
    /// floor-bypass to a later test on the SAME thread under plain `cargo test`
    /// (nextest is process-isolated, but `cargo test` reuses threads, and a sparse
    /// test running after a leaked force-active sees the lattice forced ON below
    /// the minimum-degree floor — an order-dependent failure).
    /// `set_nn_lattice_enabled(true)` also force-activates (bypasses the floor),
    /// so a naive `set_nn_lattice_enabled(true)` cleanup would itself leak
    /// force-active ON; the guard clears it explicitly. Mirrors `NnLatticeTestGuard`
    /// in `tests/simulation_integration.rs`.
    struct NnLatticeOverrideGuard;
    impl Drop for NnLatticeOverrideGuard {
        fn drop(&mut self) {
            set_nn_lattice_enabled(true);
            set_nn_lattice_force_active(false);
        }
    }

    // ============ summary-first PUT version-gate tests (#4642 step 3-bis) ============

    /// `record_remote_version` / `remote_version` round-trip: an address
    /// with no recorded connection returns `None`, and a recorded version
    /// is returned verbatim.
    #[test]
    fn record_remote_version_then_lookup_roundtrips() {
        let cm = make_connection_manager(Some(make_addr(9000)), 1, 10, false);
        let addr = make_addr(9001);
        assert_eq!(cm.remote_version(addr), None);
        cm.record_remote_version(addr, Some((0, 2, 94)));
        assert_eq!(cm.remote_version(addr), Some((0, 2, 94)));
    }

    /// **The address-reuse-with-downgrade case (#5161).** A `None` MUST clear a
    /// previously recorded version rather than preserve it.
    ///
    /// A recorded version is keyed by socket address, and addresses are reused:
    /// a peer restarts on an older binary, or a NAT reassigns the port. If the
    /// new connection reports no version and we kept the old one, we would keep
    /// believing a downgraded peer is current and send it a wire variant it
    /// cannot deserialize — which closes the connection
    /// (`ConnectionError::Serialization`) and reads as a transport fault. That
    /// is the failure the write-through exists to prevent, and #5161 removed
    /// its most common trigger (the version-less gateway ack) rather than the
    /// protection itself.
    ///
    /// The trailing assertions are the point: a cleared entry must fail closed
    /// at the gates, so clearing is conservative in the same direction as a
    /// genuinely below-floor version would be.
    #[test]
    fn record_remote_version_none_clears_a_stale_entry() {
        let cm = make_connection_manager(Some(make_addr(9000)), 1, 10, false);
        let addr = make_addr(9002);

        cm.record_remote_version(addr, Some((0, 2, 118)));
        assert_eq!(cm.remote_version(addr), Some((0, 2, 118)));

        // Reconnect at the same address whose handshake yielded no version.
        cm.record_remote_version(addr, None);
        assert_eq!(
            cm.remote_version(addr),
            None,
            "a reconnect that reports no version must not leave the previous \
             version in place — the peer may have restarted on an older build \
             at this address, and we would then send it an undecodable variant"
        );
        assert!(!cm.supports_summary_first_put(addr));
        assert!(!cm.supports_hash_first_summaries(addr));
    }

    /// `join_versions` reads live connections only: a version recorded for an
    /// address with no ring connection is not a neighbour.
    #[test]
    fn live_neighbour_versions_counts_live_connections_only() {
        let cm = make_connection_manager(Some(make_addr(9000)), 1, 10, false);
        let live = make_addr(9011);
        let unknown = make_addr(9012);
        let gone = make_addr(9013);
        for (port, addr) in [(1, live), (2, unknown)] {
            let peer = PeerKeyLocation::new(TransportKeypair::new().public().clone(), addr);
            cm.insert_raw_connection_for_test(Location::new(0.1 * port as f64), peer);
        }
        cm.record_remote_version(live, Some((0, 2, 150)));
        cm.record_remote_version(gone, Some((0, 2, 140)));
        let mut versions = cm.live_neighbour_versions();
        versions.sort();
        assert_eq!(versions, vec![None, Some((0, 2, 150))]);
    }

    /// The other half of the same rule: a `Some` at a reused address overwrites
    /// unconditionally, INCLUDING downwards. A "keep the highest version seen"
    /// policy would be the same downgrade bug in a different shape.
    #[test]
    fn record_remote_version_overwrites_downwards_at_a_reused_address() {
        let cm = make_connection_manager(Some(make_addr(9000)), 1, 10, false);
        let addr = make_addr(9003);

        cm.record_remote_version(addr, Some((0, 2, 120)));
        cm.record_remote_version(addr, Some((0, 2, 100)));
        assert_eq!(
            cm.remote_version(addr),
            Some((0, 2, 100)),
            "the most recent connection's version wins, even when it is lower"
        );
    }

    /// Emission gate, fail-closed case: a peer with no recorded version
    /// (e.g. never connected, or connected pre-handshake) must not be
    /// treated as summary-first-capable — mirrors the mixed-version
    /// interop guarantee the gate's own unit tests assert in isolation
    /// (`p2p_protoc::tests::summary_first_unknown_remote_version_fails_closed`),
    /// exercised here through the driver-reachable `ConnectionManager`
    /// wrapper instead of the pure predicate directly.
    #[test]
    fn supports_summary_first_put_fails_closed_for_unknown_peer() {
        let cm = make_connection_manager(Some(make_addr(9000)), 1, 10, false);
        let addr = make_addr(9002);
        assert!(!cm.supports_summary_first_put(addr));
    }

    /// Emission gate, known-version case against the real production floor
    /// (no test override set): a pre-floor peer is rejected, an
    /// at-or-above-floor peer is accepted. This is the decision
    /// `try_summary_first_put` consults before ever emitting a
    /// `PutMsg::ProbeRequest` — a pre-floor peer must never receive one
    /// (it cannot bincode-deserialize the appended tag).
    #[test]
    fn supports_summary_first_put_respects_recorded_version_against_production_floor() {
        let cm = make_connection_manager(Some(make_addr(9000)), 1, 10, false);

        let pre_floor_addr = make_addr(9003);
        cm.record_remote_version(pre_floor_addr, Some((0, 2, 80)));
        assert!(!cm.supports_summary_first_put(pre_floor_addr));

        // The exact staggered-rollout boundary (#4642 step 3-bis): the probe
        // wire variants (PutMsg tags 6/7/8) first ship in 0.2.95 (this PR).
        // 0.2.94 is the HIGHEST already-released version and carries NONE of
        // them, so a 0.2.94 peer cannot even decode a probe — the decode
        // failure would drop the connection. A summary-first-capable emitter
        // must therefore fall back to a full-state PUT and NEVER send it a
        // probe. The floor being strictly greater than 0.2.94 enforces this.
        let pre_variant_peer = make_addr(9005);
        cm.record_remote_version(pre_variant_peer, Some((0, 2, 94)));
        assert!(
            !cm.supports_summary_first_put(pre_variant_peer),
            "a 0.2.94 peer has no probe variants; a probe would fail to decode \
             and drop the connection, so the emitter must fall back to a \
             full-state PUT"
        );

        // A peer at the floor (0.2.95, the first release carrying the probe
        // variants + handler) is accepted.
        let at_floor_addr = make_addr(9004);
        cm.record_remote_version(
            at_floor_addr,
            Some(crate::node::SUMMARY_FIRST_PUT_MIN_VERSION),
        );
        assert!(cm.supports_summary_first_put(at_floor_addr));
    }

    // ============ hash-first summary version-gate tests (#4965) ============

    /// The send gate for `InterestMessage::SummaryDigests` / `SummaryRequest`.
    ///
    /// Mirrors the summary-first PUT gate above and matters for the same
    /// reason: a peer that predates the variants cannot bincode-deserialize
    /// them and DROPS THE CONNECTION on the decode failure. During the 0-4h
    /// staggered rollout most peers are pre-floor, so getting this wrong
    /// churns live connections network-wide.
    ///
    /// Asserts the gate DISCRIMINATES rather than merely always-rejecting: an
    /// unknown peer and the last pre-floor release are refused, the floor
    /// release and anything newer are accepted.
    #[test]
    fn supports_hash_first_summaries_gate_discriminates_by_version() {
        let cm = make_connection_manager(Some(make_addr(9100)), 1, 10, false);

        let unknown = make_addr(9101);
        assert!(
            !cm.supports_hash_first_summaries(unknown),
            "an unrecorded peer version must fail CLOSED — sending an \
             undecodable variant to a pre-floor peer drops the connection, \
             while the fallback merely costs the bytes we send today"
        );

        // 0.2.115 is the highest already-released version at the time this
        // shipped and carries neither variant.
        let pre_floor = make_addr(9102);
        cm.record_remote_version(pre_floor, Some((0, 2, 115)));
        assert!(
            !cm.supports_hash_first_summaries(pre_floor),
            "a peer one release below the floor has no SummaryDigests variant \
             index; it must keep receiving full-bytes Summaries"
        );

        let at_floor = make_addr(9103);
        cm.record_remote_version(
            at_floor,
            Some(crate::node::HASH_FIRST_SUMMARIES_MIN_VERSION),
        );
        assert!(
            cm.supports_hash_first_summaries(at_floor),
            "the floor release itself carries the variants and their handlers, \
             so it must be accepted — otherwise the feature never activates"
        );

        let newer = make_addr(9104);
        cm.record_remote_version(newer, Some((0, 3, 0)));
        assert!(
            cm.supports_hash_first_summaries(newer),
            "a peer above the floor must stay supported (the floor is a \
             minimum, never an equality test)"
        );
    }

    // ============ version-gate refusal counters (#5156) ============

    /// Each refusal counter increments ONLY for its own cause: an unknown
    /// remote version bumps `*_declined_unknown_version`, a known-but-
    /// below-floor version bumps `*_declined_pre_floor` — never both at once,
    /// and a call to one gate never touches the other gate's counters.
    /// Exercises both `supports_hash_first_summaries` and
    /// `supports_summary_first_put` since they share the same shape.
    #[test]
    fn version_gate_refusal_counters_increment_for_their_own_cause_only() {
        let cm = make_connection_manager(Some(make_addr(9200)), 1, 10, false);
        assert_eq!(
            cm.version_gate_refusal_stats(),
            VersionGateRefusalStats::default(),
            "counters must start at zero"
        );

        // Hash-first: unknown version.
        let unknown_hf = make_addr(9201);
        assert!(!cm.supports_hash_first_summaries(unknown_hf));
        let s = cm.version_gate_refusal_stats();
        assert_eq!(
            s.hash_first_declined_unknown_version, 1,
            "unknown-version cause"
        );
        assert_eq!(
            s.hash_first_declined_pre_floor, 0,
            "must not also count as pre-floor"
        );
        assert_eq!(
            s.summary_first_put_declined_unknown_version, 0,
            "must not leak into the PUT gate's counters"
        );
        assert_eq!(s.summary_first_put_declined_pre_floor, 0);

        // Hash-first: known but below the floor.
        let pre_floor_hf = make_addr(9202);
        cm.record_remote_version(pre_floor_hf, Some((0, 2, 115)));
        assert!(!cm.supports_hash_first_summaries(pre_floor_hf));
        let s = cm.version_gate_refusal_stats();
        assert_eq!(
            s.hash_first_declined_unknown_version, 1,
            "must not also double-count as unknown-version"
        );
        assert_eq!(s.hash_first_declined_pre_floor, 1, "pre-floor cause");

        // Hash-first: at/above the floor never refuses; counters unchanged.
        let at_floor_hf = make_addr(9203);
        cm.record_remote_version(
            at_floor_hf,
            Some(crate::node::HASH_FIRST_SUMMARIES_MIN_VERSION),
        );
        assert!(cm.supports_hash_first_summaries(at_floor_hf));
        let s = cm.version_gate_refusal_stats();
        assert_eq!(s.hash_first_declined_unknown_version, 1);
        assert_eq!(s.hash_first_declined_pre_floor, 1);

        // Summary-first PUT: unknown version.
        let unknown_sf = make_addr(9204);
        assert!(!cm.supports_summary_first_put(unknown_sf));
        let s = cm.version_gate_refusal_stats();
        assert_eq!(
            s.summary_first_put_declined_unknown_version, 1,
            "unknown-version cause"
        );
        assert_eq!(
            s.summary_first_put_declined_pre_floor, 0,
            "must not also count as pre-floor"
        );
        // The hash-first counters from above must be untouched by the PUT gate.
        assert_eq!(s.hash_first_declined_unknown_version, 1);
        assert_eq!(s.hash_first_declined_pre_floor, 1);

        // Summary-first PUT: known but below the floor.
        let pre_floor_sf = make_addr(9205);
        cm.record_remote_version(pre_floor_sf, Some((0, 2, 80)));
        assert!(!cm.supports_summary_first_put(pre_floor_sf));
        let s = cm.version_gate_refusal_stats();
        assert_eq!(s.summary_first_put_declined_unknown_version, 1);
        assert_eq!(s.summary_first_put_declined_pre_floor, 1, "pre-floor cause");
    }

    /// Mutation check prescribed by `.claude/rules/bug-prevention-patterns.md`
    /// ("Metric describing a filtering decision, re-derived at the call
    /// site"): a refusal counter must be driven by the ACTUAL gate decision,
    /// not by a fact independent of it. This simulates deleting the floor
    /// filter by overriding it to the lowest possible version `(0, 0, 0)` —
    /// every known remote version then satisfies it, so the pre-floor cause
    /// can never fire — using the EXACT same remote versions that
    /// `supports_hash_first_summaries_gate_discriminates_by_version` and
    /// `supports_summary_first_put_respects_recorded_version_against_production_floor`
    /// prove get refused under the real production floor. If the counter were
    /// re-derived (e.g. from total refusals minus some other tally) rather
    /// than incremented by the gate's own floor comparison, it could stay
    /// non-zero here even though this specific cause can no longer occur.
    #[test]
    fn pre_floor_counters_go_to_zero_when_the_floor_filter_is_disabled() {
        let mut cm = make_connection_manager(Some(make_addr(9300)), 1, 10, false);
        cm.hash_first_summaries_floor_override = Some((0, 0, 0));
        cm.summary_first_put_floor_override = Some((0, 0, 0));

        let hf_addr = make_addr(9301);
        cm.record_remote_version(hf_addr, Some((0, 2, 115)));
        assert!(
            cm.supports_hash_first_summaries(hf_addr),
            "with the floor overridden to (0,0,0) every known version must pass"
        );

        let sf_addr = make_addr(9302);
        cm.record_remote_version(sf_addr, Some((0, 2, 80)));
        assert!(
            cm.supports_summary_first_put(sf_addr),
            "with the floor overridden to (0,0,0) every known version must pass"
        );

        let s = cm.version_gate_refusal_stats();
        assert_eq!(
            s.hash_first_declined_pre_floor, 0,
            "the pre-floor cause can never fire once the floor filter is disabled"
        );
        assert_eq!(
            s.summary_first_put_declined_pre_floor, 0,
            "the pre-floor cause can never fire once the floor filter is disabled"
        );

        // The unknown-version cause is a SEPARATE filter (`remote.is_some_and`)
        // that the floor override does not touch, so it must still fire
        // normally — proving the zero above reflects "this cause is
        // unreachable", not "the counters are wired to do nothing".
        let unknown_hf = make_addr(9303);
        assert!(!cm.supports_hash_first_summaries(unknown_hf));
        let unknown_sf = make_addr(9304);
        assert!(!cm.supports_summary_first_put(unknown_sf));
        let s = cm.version_gate_refusal_stats();
        assert_eq!(s.hash_first_declined_unknown_version, 1);
        assert_eq!(s.summary_first_put_declined_unknown_version, 1);
        assert_eq!(s.hash_first_declined_pre_floor, 0);
        assert_eq!(s.summary_first_put_declined_pre_floor, 0);
    }

    /// A reconnection whose version is UNKNOWN must CLEAR the mirror, not
    /// leave the previous connection's version standing.
    ///
    /// The failure this guards is not hypothetical arithmetic. A peer
    /// reconnects on an older build; the joiner->gateway handshake yields
    /// `None` (the gateway's `AckConnection` carries no version); under the
    /// old `if let Some(version)` write the stale entry survived; we kept
    /// believing the peer was current and sent it `SummaryDigests`; it could
    /// not decode the variant and the connection was CLOSED. The visible
    /// symptom is connection flap that looks like a transport fault.
    ///
    /// Pre-existing exposure (summary-first PUT had it too), but hash-first
    /// consults this mirror on every interest-sync exchange rather than only
    /// when PUTting to that peer, which turns rare into persistent.
    #[test]
    fn unknown_version_on_reconnect_clears_the_mirror() {
        let cm = make_connection_manager(Some(make_addr(9200)), 1, 10, false);
        let addr = make_addr(9201);

        // First connection: a current peer.
        cm.record_remote_version(addr, Some(crate::node::HASH_FIRST_SUMMARIES_MIN_VERSION));
        assert_eq!(
            cm.remote_version(addr),
            Some(crate::node::HASH_FIRST_SUMMARIES_MIN_VERSION)
        );
        assert!(
            cm.supports_hash_first_summaries(addr),
            "precondition: the peer is believed capable"
        );

        // Reconnection at the same address with an UNKNOWN version.
        cm.record_remote_version(addr, None);

        assert_eq!(
            cm.remote_version(addr),
            None,
            "an unknown-version reconnection must REMOVE the stale entry - leaving it makes us send a wire variant the peer may not be able to decode, which closes the connection"
        );
        assert!(
            !cm.supports_hash_first_summaries(addr),
            "with the version cleared the gate must fail closed again, so the peer goes back to receiving full-bytes Summaries"
        );
    }

    /// The hash-first floor must track the release that actually ships it.
    ///
    /// Two failure directions, both fleet-wide and both silent under the
    /// previous frozen-literal guard:
    ///
    /// - **Floor too LOW** (a release ships at or above the floor WITHOUT the
    ///   feature): peers on that real release read as at-floor, receive a
    ///   `SummaryDigests` they have no variant index for, fail to
    ///   bincode-decode, and the connection is CLOSED.
    /// - **Floor too HIGH** (the feature ships below its own floor): the gate
    ///   never opens and the feature is inert against fully-capable peers.
    ///
    /// The previous guard compared the floor against a frozen
    /// `LAST_RELEASE_WITHOUT_VARIANTS = (0,2,115)` literal, which can only
    /// catch the floor moving DOWN. It cannot notice the RELEASE moving up
    /// past a floor that stayed put — the actual risk at this project's
    /// cadence (five releases in the four days before this was written).
    ///
    /// This version couples the floor to `CARGO_PKG_VERSION` through
    /// [`crate::node::HASH_FIRST_SHIPPED_IN`], so a release bump forces a
    /// conscious decision instead of a silent drift.
    #[test]
    fn hash_first_floor_tracks_the_shipping_release() {
        /// `CARGO_PKG_VERSION` of the `freenet` crate as a comparable triple.
        /// Pre-release suffixes (`-rc1`) are dropped: they order below the
        /// release proper, so ignoring them is the conservative direction.
        fn crate_version() -> (u8, u8, u16) {
            let v = env!("CARGO_PKG_VERSION");
            let mut it = v.split('.');
            let major = it.next().unwrap().parse().expect("major");
            let minor = it.next().unwrap().parse().expect("minor");
            let patch = it
                .next()
                .unwrap()
                .split(['-', '+'])
                .next()
                .unwrap()
                .parse()
                .expect("patch");
            (major, minor, patch)
        }

        let floor = crate::node::HASH_FIRST_SUMMARIES_MIN_VERSION;
        let current = crate_version();

        match crate::node::HASH_FIRST_SHIPPED_IN {
            None => {
                // Not shipped yet: the floor is a PREDICTION about a future
                // release, so it must still be ahead of the crate version.
                // This is the assertion that fires on the release bump PR.
                assert!(
                    floor > current,
                    "HASH_FIRST_SUMMARIES_MIN_VERSION is {floor:?} but the crate \
                     is already at {current:?}, and HASH_FIRST_SHIPPED_IN is \
                     None.\n\n\
                     The release has caught up with the floor. Decide which is \
                     true and encode it:\n\
                     - This release DOES carry hash-first -> set \
                     HASH_FIRST_SHIPPED_IN = Some({floor:?}) and freeze both.\n\
                     - It does NOT -> raise HASH_FIRST_SUMMARIES_MIN_VERSION to \
                     the release that will.\n\n\
                     Leaving it as-is ships a floor that peers on the real \
                     {current:?} satisfy without carrying the SummaryDigests \
                     variant: they cannot decode it, and the connection is \
                     closed. See HASH_FIRST_SHIPPED_IN."
                );
            }
            Some(shipped) => {
                assert_eq!(
                    shipped, floor,
                    "HASH_FIRST_SHIPPED_IN ({shipped:?}) must EQUAL \
                     HASH_FIRST_SUMMARIES_MIN_VERSION ({floor:?}). The gate opens \
                     at the floor, so a mismatch means peers on the shipping \
                     release either receive a variant they lack, or never \
                     receive one they have."
                );
                assert!(
                    floor <= current,
                    "HASH_FIRST_SHIPPED_IN says the feature shipped in \
                     {shipped:?}, but the crate is only at {current:?} — a \
                     release cannot have shipped in the future. One of the two \
                     is wrong."
                );
            }
        }
    }

    /// The send gate for `UpdateMsg::BroadcastToV2` / `BroadcastToStreamingV2`
    /// (#5147).
    ///
    /// Same stakes as the hash-first gate above: a pre-floor peer has no
    /// variant index for these, cannot bincode-deserialize them, and DROPS THE
    /// CONNECTION. During a staggered rollout most peers are pre-floor.
    ///
    /// Asserts the gate DISCRIMINATES rather than always-rejecting — an
    /// always-false gate would pass a test that only checked the unknown case,
    /// and the feature would be silently inert.
    #[test]
    fn supports_broadcast_target_list_gate_discriminates_by_version() {
        let cm = make_connection_manager(Some(make_addr(9200)), 1, 10, false);

        let unknown = make_addr(9201);
        assert!(
            !cm.supports_broadcast_target_list(unknown),
            "an unrecorded peer version must fail CLOSED. Note this is not \
             hypothetical during rollout: until #5161/#5167 deploys, a node \
             never learns its GATEWAY's version at all, so every gateway link \
             takes this branch"
        );

        // 0.2.119 is the highest already-released version at the time this
        // shipped and carries neither V2 variant.
        let pre_floor = make_addr(9202);
        cm.record_remote_version(pre_floor, Some((0, 2, 119)));
        assert!(
            !cm.supports_broadcast_target_list(pre_floor),
            "a peer one release below the floor must keep receiving the legacy \
             BroadcastTo, byte-identical to today"
        );

        let at_floor = make_addr(9203);
        cm.record_remote_version(
            at_floor,
            Some(crate::node::BROADCAST_TARGET_LIST_MIN_VERSION),
        );
        assert!(
            cm.supports_broadcast_target_list(at_floor),
            "the floor release carries the variants, so it must be accepted — \
             otherwise the feature never activates at all"
        );

        let newer = make_addr(9204);
        cm.record_remote_version(newer, Some((0, 3, 0)));
        assert!(
            cm.supports_broadcast_target_list(newer),
            "the floor is a minimum, never an equality test"
        );
    }

    /// #5147's copy of the release-timing guard. See
    /// `hash_first_floor_tracks_the_shipping_release` for the full rationale;
    /// the failure it prevents is identical — a floor left behind by a release
    /// bump means peers on the real 0.2.120 read as at-floor, receive a
    /// `BroadcastToV2` they have no variant index for, fail to decode, and the
    /// connection is closed.
    #[test]
    fn broadcast_target_list_floor_tracks_the_shipping_release() {
        fn crate_version() -> (u8, u8, u16) {
            let v = env!("CARGO_PKG_VERSION");
            let mut it = v.split('.');
            let major = it.next().unwrap().parse().expect("major");
            let minor = it.next().unwrap().parse().expect("minor");
            let patch = it
                .next()
                .unwrap()
                .split(['-', '+'])
                .next()
                .unwrap()
                .parse()
                .expect("patch");
            (major, minor, patch)
        }

        let floor = crate::node::BROADCAST_TARGET_LIST_MIN_VERSION;
        let current = crate_version();

        match crate::node::BROADCAST_TARGET_LIST_SHIPPED_IN {
            None => assert!(
                floor > current,
                "BROADCAST_TARGET_LIST_MIN_VERSION is {floor:?} but the crate \
                 is already at {current:?}, and BROADCAST_TARGET_LIST_SHIPPED_IN \
                 is None.\n\n\
                 The release has caught up with the floor. Decide which is true \
                 and encode it:\n\
                 - This release DOES carry the target list -> set \
                 BROADCAST_TARGET_LIST_SHIPPED_IN = Some({floor:?}) and freeze \
                 both.\n\
                 - It does NOT -> raise BROADCAST_TARGET_LIST_MIN_VERSION to the \
                 release that will.\n\n\
                 Leaving it ships a floor that peers on the real {current:?} \
                 satisfy without carrying the BroadcastToV2 variant: they cannot \
                 decode it, and the connection is closed."
            ),
            Some(shipped) => {
                assert_eq!(
                    shipped, floor,
                    "BROADCAST_TARGET_LIST_SHIPPED_IN ({shipped:?}) must EQUAL \
                     BROADCAST_TARGET_LIST_MIN_VERSION ({floor:?})"
                );
                assert!(
                    floor <= current,
                    "shipped in {shipped:?} but the crate is only at {current:?} \
                     — a release cannot have shipped in the future"
                );
            }
        }
    }

    /// Catches the floor being LOWERED, which the marker test above cannot see.
    #[test]
    fn broadcast_target_list_floor_stays_above_every_release_without_the_variants() {
        /// Last release that does NOT carry the V2 broadcast variants.
        const LAST_RELEASE_WITHOUT_VARIANTS: (u8, u8, u16) = (0, 2, 119);
        assert!(
            crate::node::BROADCAST_TARGET_LIST_MIN_VERSION > LAST_RELEASE_WITHOUT_VARIANTS,
            "BROADCAST_TARGET_LIST_MIN_VERSION ({:?}) dropped to or below \
             {LAST_RELEASE_WITHOUT_VARIANTS:?}, a release with no BroadcastToV2 \
             variant index. Emitting to those peers fails to decode and drops \
             the connection.",
            crate::node::BROADCAST_TARGET_LIST_MIN_VERSION,
        );
    }

    #[test]
    fn supports_anti_entropy_digests_gate_discriminates_by_version() {
        let cm = make_connection_manager(Some(make_addr(9300)), 1, 10, false);

        let unknown = make_addr(9301);
        assert!(
            !cm.supports_anti_entropy_digests(unknown),
            "unknown peer version must fail closed"
        );

        let pre_floor = make_addr(9302);
        cm.record_remote_version(pre_floor, Some((0, 2, 167)));
        assert!(
            !cm.supports_anti_entropy_digests(pre_floor),
            "0.2.167 does not carry anti-entropy digest variants and must fail closed"
        );

        let at_floor = make_addr(9303);
        cm.record_remote_version(at_floor, Some(crate::node::ANTI_ENTROPY_DIGEST_MIN_VERSION));
        assert!(
            cm.supports_anti_entropy_digests(at_floor),
            "floor release must be accepted"
        );

        let newer = make_addr(9304);
        cm.record_remote_version(newer, Some((0, 3, 0)));
        assert!(
            cm.supports_anti_entropy_digests(newer),
            "versions above floor must be accepted"
        );

        // Floor override raises/lowers the effective cutoff per node config.
        let mut cm_override = make_connection_manager(Some(make_addr(9310)), 1, 10, false);
        cm_override.anti_entropy_digest_floor_override = Some((0, 2, 170));
        let below_override = make_addr(9311);
        cm_override.record_remote_version(below_override, Some((0, 2, 169)));
        assert!(
            !cm_override.supports_anti_entropy_digests(below_override),
            "version below floor override must fail closed"
        );
        let at_override = make_addr(9312);
        cm_override.record_remote_version(at_override, Some((0, 2, 170)));
        assert!(
            cm_override.supports_anti_entropy_digests(at_override),
            "version at floor override must be accepted"
        );
    }

    #[test]
    fn anti_entropy_digest_floor_tracks_the_shipping_release() {
        fn crate_version() -> (u8, u8, u16) {
            let v = env!("CARGO_PKG_VERSION");
            let mut it = v.split('.');
            let major = it.next().unwrap().parse().expect("major");
            let minor = it.next().unwrap().parse().expect("minor");
            let patch = it
                .next()
                .unwrap()
                .split(['-', '+'])
                .next()
                .unwrap()
                .parse()
                .expect("patch");
            (major, minor, patch)
        }

        let floor = crate::node::ANTI_ENTROPY_DIGEST_MIN_VERSION;
        let current = crate_version();

        match crate::node::ANTI_ENTROPY_DIGEST_SHIPPED_IN {
            None => assert!(
                floor > current,
                "ANTI_ENTROPY_DIGEST_MIN_VERSION is {floor:?} but crate is at {current:?} \
                 and ANTI_ENTROPY_DIGEST_SHIPPED_IN is None. Set ANTI_ENTROPY_DIGEST_SHIPPED_IN \
                 = Some({floor:?}) if shipping in this release, or raise the floor."
            ),
            Some(shipped) => {
                assert_eq!(
                    shipped, floor,
                    "ANTI_ENTROPY_DIGEST_SHIPPED_IN ({shipped:?}) must EQUAL \
                     ANTI_ENTROPY_DIGEST_MIN_VERSION ({floor:?})"
                );
                let next = (current.0, current.1, current.2 + 1);
                assert!(
                    shipped <= next,
                    "ANTI_ENTROPY_DIGEST_SHIPPED_IN {shipped:?} is beyond the next release {next:?}"
                );
            }
        }
    }

    #[test]
    fn anti_entropy_digest_floor_stays_above_every_release_without_the_variants() {
        const LAST_RELEASE_WITHOUT_VARIANTS: (u8, u8, u16) = (0, 2, 167);
        assert!(
            crate::node::ANTI_ENTROPY_DIGEST_MIN_VERSION > LAST_RELEASE_WITHOUT_VARIANTS,
            "ANTI_ENTROPY_DIGEST_MIN_VERSION ({:?}) must stay strictly above {LAST_RELEASE_WITHOUT_VARIANTS:?}",
            crate::node::ANTI_ENTROPY_DIGEST_MIN_VERSION,
        );
    }

    #[test]
    fn supports_hash_before_stream_gate_discriminates_by_version() {
        let cm = make_connection_manager(Some(make_addr(9400)), 1, 10, false);

        let unknown = make_addr(9401);
        assert!(
            !cm.supports_hash_before_stream(unknown),
            "unknown peer version must fail closed"
        );

        let pre_floor = make_addr(9402);
        cm.record_remote_version(pre_floor, Some((0, 2, 167)));
        assert!(
            !cm.supports_hash_before_stream(pre_floor),
            "0.2.167 does not carry OfferState/OfferResponse and must fail closed"
        );

        let at_floor = make_addr(9403);
        cm.record_remote_version(at_floor, Some(crate::node::HASH_BEFORE_STREAM_MIN_VERSION));
        assert!(
            cm.supports_hash_before_stream(at_floor),
            "floor release must be accepted"
        );

        let newer = make_addr(9404);
        cm.record_remote_version(newer, Some((0, 3, 0)));
        assert!(
            cm.supports_hash_before_stream(newer),
            "versions above floor must be accepted"
        );

        let mut cm_override = make_connection_manager(Some(make_addr(9410)), 1, 10, false);
        cm_override.hash_before_stream_floor_override = Some((0, 2, 170));
        let below_override = make_addr(9411);
        cm_override.record_remote_version(below_override, Some((0, 2, 169)));
        assert!(
            !cm_override.supports_hash_before_stream(below_override),
            "version below floor override must fail closed"
        );
        let at_override = make_addr(9412);
        cm_override.record_remote_version(at_override, Some((0, 2, 170)));
        assert!(
            cm_override.supports_hash_before_stream(at_override),
            "version at floor override must be accepted"
        );
    }

    #[test]
    fn hash_before_stream_floor_tracks_the_shipping_release() {
        fn crate_version() -> (u8, u8, u16) {
            let v = env!("CARGO_PKG_VERSION");
            let mut it = v.split('.');
            let major = it.next().unwrap().parse().expect("major");
            let minor = it.next().unwrap().parse().expect("minor");
            let patch = it
                .next()
                .unwrap()
                .split(['-', '+'])
                .next()
                .unwrap()
                .parse()
                .expect("patch");
            (major, minor, patch)
        }

        let floor = crate::node::HASH_BEFORE_STREAM_MIN_VERSION;
        let current = crate_version();

        match crate::node::HASH_BEFORE_STREAM_SHIPPED_IN {
            None => assert!(
                floor > current,
                "HASH_BEFORE_STREAM_MIN_VERSION is {floor:?} but crate is at {current:?} \
                 and HASH_BEFORE_STREAM_SHIPPED_IN is None. Set HASH_BEFORE_STREAM_SHIPPED_IN \
                 = Some({floor:?}) if shipping in this release, or raise the floor."
            ),
            Some(shipped) => {
                assert_eq!(
                    shipped, floor,
                    "HASH_BEFORE_STREAM_SHIPPED_IN ({shipped:?}) must EQUAL \
                     HASH_BEFORE_STREAM_MIN_VERSION ({floor:?})"
                );
                let next = (current.0, current.1, current.2 + 1);
                assert!(
                    shipped <= next,
                    "HASH_BEFORE_STREAM_SHIPPED_IN {shipped:?} is beyond the next release {next:?}"
                );
            }
        }
    }

    #[test]
    fn hash_before_stream_floor_stays_above_every_release_without_the_variants() {
        const LAST_RELEASE_WITHOUT_VARIANTS: (u8, u8, u16) = (0, 2, 167);
        assert!(
            crate::node::HASH_BEFORE_STREAM_MIN_VERSION > LAST_RELEASE_WITHOUT_VARIANTS,
            "HASH_BEFORE_STREAM_MIN_VERSION ({:?}) must stay strictly above {LAST_RELEASE_WITHOUT_VARIANTS:?}",
            crate::node::HASH_BEFORE_STREAM_MIN_VERSION,
        );
    }

    #[test]
    fn supports_code_hash_first_gate_discriminates_by_version() {
        let cm = make_connection_manager(Some(make_addr(9410)), 1, 10, false);
        let unknown = make_addr(9411);
        let pre_floor = make_addr(9412);
        let at_floor = make_addr(9413);
        let newer = make_addr(9414);

        assert!(
            !cm.supports_code_hash_first(unknown),
            "unknown version must fail closed"
        );
        let floor = crate::node::CODE_HASH_FIRST_MIN_VERSION;
        cm.record_remote_version(pre_floor, Some((floor.0, floor.1, floor.2 - 1)));
        assert!(
            !cm.supports_code_hash_first(pre_floor),
            "pre-floor peer must stay on legacy full-contract variants"
        );
        cm.record_remote_version(at_floor, Some(floor));
        assert!(
            cm.supports_code_hash_first(at_floor),
            "peer at floor must be eligible for code-hash-first"
        );
        cm.record_remote_version(newer, Some((floor.0, floor.1, floor.2 + 1)));
        assert!(
            cm.supports_code_hash_first(newer),
            "peer above floor must be eligible for code-hash-first"
        );

        let mut cm_override = make_connection_manager(Some(make_addr(9415)), 1, 10, false);
        cm_override.code_hash_first_floor_override = Some((0, 0, 0));
        cm_override.record_remote_version(pre_floor, Some((0, 2, 168)));
        assert!(
            cm_override.supports_code_hash_first(pre_floor),
            "override must allow tests to enable code-hash-first before Cargo.toml reaches the floor"
        );
    }

    #[test]
    fn code_hash_first_floor_tracks_the_shipping_release() {
        fn crate_version() -> (u8, u8, u16) {
            let mut parts = env!("CARGO_PKG_VERSION").split('.');
            let major: u8 = parts.next().unwrap().parse().expect("major");
            let minor: u8 = parts.next().unwrap().parse().expect("minor");
            let patch: u16 = parts
                .next()
                .unwrap()
                .split(['-', '+'])
                .next()
                .unwrap()
                .parse()
                .expect("patch");
            (major, minor, patch)
        }

        let floor = crate::node::CODE_HASH_FIRST_MIN_VERSION;
        let current = crate_version();

        match crate::node::CODE_HASH_FIRST_SHIPPED_IN {
            None => assert!(
                floor > current,
                "CODE_HASH_FIRST_MIN_VERSION is {floor:?} but crate is at {current:?} \
                 and CODE_HASH_FIRST_SHIPPED_IN is None. Set CODE_HASH_FIRST_SHIPPED_IN \
                 = Some({floor:?}) if shipping in this release, or raise the floor."
            ),
            Some(shipped) => {
                assert_eq!(
                    shipped, floor,
                    "CODE_HASH_FIRST_SHIPPED_IN ({shipped:?}) must EQUAL \
                     CODE_HASH_FIRST_MIN_VERSION ({floor:?})"
                );
                let next = (current.0, current.1, current.2 + 1);
                assert!(
                    shipped <= next,
                    "CODE_HASH_FIRST_SHIPPED_IN {shipped:?} is beyond the next release {next:?}"
                );
            }
        }
    }

    #[test]
    fn code_hash_first_floor_stays_above_every_release_without_the_variants() {
        const LAST_RELEASE_WITHOUT_VARIANTS: (u8, u8, u16) = (0, 2, 169);
        assert!(
            crate::node::CODE_HASH_FIRST_MIN_VERSION > LAST_RELEASE_WITHOUT_VARIANTS,
            "CODE_HASH_FIRST_MIN_VERSION ({:?}) must stay strictly above {LAST_RELEASE_WITHOUT_VARIANTS:?}",
            crate::node::CODE_HASH_FIRST_MIN_VERSION,
        );
    }

    #[test]
    fn supports_plumtree_gate_discriminates_by_version() {
        let cm = make_connection_manager(Some(make_addr(9420)), 1, 10, false);

        let unknown = make_addr(9421);
        assert!(
            !cm.supports_plumtree(unknown),
            "unknown peer version must fail closed"
        );

        let pre_floor = make_addr(9422);
        cm.record_remote_version(pre_floor, Some((0, 2, 169)));
        assert!(
            !cm.supports_plumtree(pre_floor),
            "0.2.169 does not carry BroadcastPrune/BroadcastGraft and must fail closed"
        );

        let at_floor = make_addr(9423);
        cm.record_remote_version(at_floor, Some(crate::node::PLUMTREE_MIN_VERSION));
        assert!(
            cm.supports_plumtree(at_floor),
            "floor release must be accepted"
        );

        let newer = make_addr(9424);
        cm.record_remote_version(newer, Some((0, 3, 0)));
        assert!(
            cm.supports_plumtree(newer),
            "versions above floor must be accepted"
        );

        let floor = crate::node::PLUMTREE_MIN_VERSION;
        let override_floor = (floor.0, floor.1, floor.2 + 1);
        let mut cm_override = make_connection_manager(Some(make_addr(9430)), 1, 10, false);
        cm_override.plumtree_floor_override = Some(override_floor);
        let below_override = make_addr(9431);
        cm_override.record_remote_version(below_override, Some(floor));
        assert!(
            !cm_override.supports_plumtree(below_override),
            "version below floor override must fail closed"
        );
        let at_override = make_addr(9432);
        cm_override.record_remote_version(at_override, Some(override_floor));
        assert!(
            cm_override.supports_plumtree(at_override),
            "version at floor override must be accepted"
        );

        // Even if plumtree_floor_override is lowered, supports_plumtree must still
        // require supports_hash_before_stream so lazy OfferState is never sent to
        // a peer that cannot decode OfferState.
        let mut cm_low_override = make_connection_manager(Some(make_addr(9435)), 1, 10, false);
        cm_low_override.plumtree_floor_override = Some((0, 2, 165));
        let pre_offer = make_addr(9436);
        cm_low_override.record_remote_version(pre_offer, Some((0, 2, 167)));
        assert!(
            !cm_low_override.supports_plumtree(pre_offer),
            "peer below HASH_BEFORE_STREAM_MIN_VERSION must fail closed even with low plumtree override"
        );
    }

    #[test]
    fn plumtree_floor_tracks_the_shipping_release() {
        fn crate_version() -> (u8, u8, u16) {
            let v = env!("CARGO_PKG_VERSION");
            let mut it = v.split('.');
            let major = it.next().unwrap().parse().expect("major");
            let minor = it.next().unwrap().parse().expect("minor");
            let patch = it
                .next()
                .unwrap()
                .split(['-', '+'])
                .next()
                .unwrap()
                .parse()
                .expect("patch");
            (major, minor, patch)
        }

        let floor = crate::node::PLUMTREE_MIN_VERSION;
        let current = crate_version();

        match crate::node::PLUMTREE_SHIPPED_IN {
            None => assert!(
                floor > current,
                "PLUMTREE_MIN_VERSION is {floor:?} but crate is at {current:?} \
                 and PLUMTREE_SHIPPED_IN is None. Set PLUMTREE_SHIPPED_IN \
                 = Some({floor:?}) if shipping in this release, or raise the floor."
            ),
            Some(shipped) => {
                assert_eq!(
                    shipped, floor,
                    "PLUMTREE_SHIPPED_IN ({shipped:?}) must EQUAL \
                     PLUMTREE_MIN_VERSION ({floor:?})"
                );
                let next = (current.0, current.1, current.2 + 1);
                assert!(
                    shipped <= next,
                    "PLUMTREE_SHIPPED_IN {shipped:?} is beyond the next release {next:?}"
                );
            }
        }
    }

    #[test]
    fn plumtree_floor_stays_above_every_release_without_the_variants() {
        const LAST_RELEASE_WITHOUT_VARIANTS: (u8, u8, u16) = (0, 2, 169);
        assert!(
            crate::node::PLUMTREE_MIN_VERSION > LAST_RELEASE_WITHOUT_VARIANTS,
            "PLUMTREE_MIN_VERSION ({:?}) must stay strictly above {LAST_RELEASE_WITHOUT_VARIANTS:?}",
            crate::node::PLUMTREE_MIN_VERSION,
        );
    }

    #[test]
    fn supports_stream_delta_is_fail_closed_and_respects_floor_override() {
        let cm = make_connection_manager(Some(make_addr(9440)), 1, 10, false);

        let unknown = make_addr(9441);
        assert!(
            !cm.supports_stream_delta(unknown),
            "unknown peer version must fail closed"
        );

        let pre_floor = make_addr(9442);
        cm.record_remote_version(pre_floor, Some((0, 2, 170)));
        assert!(
            !cm.supports_stream_delta(pre_floor),
            "0.2.170 does not carry BroadcastToDeltaStreaming and must fail closed"
        );

        let at_floor = make_addr(9443);
        cm.record_remote_version(at_floor, Some(crate::node::STREAM_DELTA_MIN_VERSION));
        assert!(
            cm.supports_stream_delta(at_floor),
            "floor release must be accepted"
        );

        let newer = make_addr(9444);
        cm.record_remote_version(newer, Some((0, 3, 0)));
        assert!(
            cm.supports_stream_delta(newer),
            "versions above floor must be accepted"
        );

        let floor = crate::node::STREAM_DELTA_MIN_VERSION;
        let override_floor = (floor.0, floor.1, floor.2 + 1);
        let mut cm_override = make_connection_manager(Some(make_addr(9450)), 1, 10, false);
        cm_override.stream_delta_floor_override = Some(override_floor);
        let below_override = make_addr(9451);
        cm_override.record_remote_version(below_override, Some(floor));
        assert!(
            !cm_override.supports_stream_delta(below_override),
            "version below floor override must fail closed"
        );
        let at_override = make_addr(9452);
        cm_override.record_remote_version(at_override, Some(override_floor));
        assert!(
            cm_override.supports_stream_delta(at_override),
            "version at floor override must be accepted"
        );
    }

    #[test]
    fn stream_delta_floor_tracks_the_shipping_release() {
        fn crate_version() -> (u8, u8, u16) {
            let v = env!("CARGO_PKG_VERSION");
            let mut it = v.split('.');
            let major = it.next().unwrap().parse().expect("major");
            let minor = it.next().unwrap().parse().expect("minor");
            let patch = it
                .next()
                .unwrap()
                .split(['-', '+'])
                .next()
                .unwrap()
                .parse()
                .expect("patch");
            (major, minor, patch)
        }

        let floor = crate::node::STREAM_DELTA_MIN_VERSION;
        let current = crate_version();

        match crate::node::STREAM_DELTA_SHIPPED_IN {
            None => assert!(
                floor > current,
                "STREAM_DELTA_MIN_VERSION is {floor:?} but crate is at {current:?} \
                 and STREAM_DELTA_SHIPPED_IN is None. Set STREAM_DELTA_SHIPPED_IN \
                 = Some({floor:?}) if shipping in this release, or raise the floor."
            ),
            Some(shipped) => {
                assert_eq!(
                    shipped, floor,
                    "STREAM_DELTA_SHIPPED_IN ({shipped:?}) must EQUAL \
                     STREAM_DELTA_MIN_VERSION ({floor:?})"
                );
                let next = (current.0, current.1, current.2 + 1);
                assert!(
                    shipped <= next,
                    "STREAM_DELTA_SHIPPED_IN {shipped:?} is beyond the next release {next:?}"
                );
            }
        }
    }

    #[test]
    fn stream_delta_floor_stays_above_every_release_without_the_variants() {
        const LAST_RELEASE_WITHOUT_VARIANTS: (u8, u8, u16) = (0, 2, 170);
        assert!(
            crate::node::STREAM_DELTA_MIN_VERSION > LAST_RELEASE_WITHOUT_VARIANTS,
            "STREAM_DELTA_MIN_VERSION ({:?}) must stay strictly above {LAST_RELEASE_WITHOUT_VARIANTS:?}",
            crate::node::STREAM_DELTA_MIN_VERSION,
        );
    }

    #[test]
    fn supports_delta_summary_digest_is_fail_closed_and_respects_floor_override() {
        let floor = crate::node::DELTA_SUMMARY_DIGEST_MIN_VERSION;
        let mut cm = make_connection_manager(Some(make_addr(9460)), 1, 10, false);
        let peer = make_addr(9461);
        assert!(!cm.supports_delta_summary_digest(peer), "unknown version");
        cm.record_remote_version(peer, Some((1, 0, 3)));
        assert!(!cm.supports_delta_summary_digest(peer), "1.0.3 lacks it");
        cm.record_remote_version(peer, Some(floor));
        assert!(cm.supports_delta_summary_digest(peer), "at the floor");

        cm.delta_summary_digest_floor_override = Some((floor.0, floor.1, floor.2 + 1));
        assert!(
            !cm.supports_delta_summary_digest(peer),
            "below the override"
        );
    }

    #[test]
    fn delta_summary_digest_floor_tracks_the_shipping_release() {
        let current = crate::node::parse_crate_version(env!("CARGO_PKG_VERSION"));
        let floor = crate::node::DELTA_SUMMARY_DIGEST_MIN_VERSION;
        match crate::node::DELTA_SUMMARY_DIGEST_SHIPPED_IN {
            None => assert!(
                floor > current,
                "DELTA_SUMMARY_DIGEST_MIN_VERSION is {floor:?} but crate is at {current:?} \
                 and DELTA_SUMMARY_DIGEST_SHIPPED_IN is None. Set it to Some({floor:?}) if \
                 shipping in this release, or raise the floor."
            ),
            Some(shipped) => {
                assert_eq!(shipped, floor, "marker and floor must be equal");
                assert!(shipped <= (current.0, current.1, current.2 + 1));
            }
        }
    }

    #[test]
    fn delta_summary_digest_floor_stays_above_every_release_without_the_variant() {
        const LAST_RELEASE_WITHOUT_VARIANT: (u8, u8, u16) = (1, 0, 3);
        assert!(crate::node::DELTA_SUMMARY_DIGEST_MIN_VERSION > LAST_RELEASE_WITHOUT_VARIANT);
    }

    /// Companion to the marker guard: the floor must never drop to or below a
    /// release known NOT to carry the variants.
    ///
    /// Kept alongside the marker test rather than replaced by it, because the
    /// two catch different mistakes: this one catches the floor being LOWERED
    /// (e.g. someone "fixing" a gate that seems not to fire), the marker one
    /// catches the RELEASE advancing past a stationary floor.
    #[test]
    fn hash_first_floor_stays_above_every_release_without_the_variants() {
        /// Last release that does NOT carry the hash-first wire variants.
        const LAST_RELEASE_WITHOUT_VARIANTS: (u8, u8, u16) = (0, 2, 115);
        assert!(
            crate::node::HASH_FIRST_SUMMARIES_MIN_VERSION > LAST_RELEASE_WITHOUT_VARIANTS,
            "HASH_FIRST_SUMMARIES_MIN_VERSION ({:?}) dropped to or below \
             {LAST_RELEASE_WITHOUT_VARIANTS:?}, a release with no \
             SummaryDigests variant index. Emitting to those peers fails to \
             decode and drops the connection.",
            crate::node::HASH_FIRST_SUMMARIES_MIN_VERSION,
        );
    }

    // ============ cleanup_expired_transients tests ============

    #[test]
    fn test_cleanup_expired_transients_spares_fresh() {
        let cm = make_connection_manager(Some(make_addr(8000)), 1, 10, true);
        assert!(cm.try_register_transient(make_addr(8001), None));
        assert_eq!(cm.cleanup_expired_transients(), 0);
        assert_eq!(cm.transient_count(), 1);
    }

    #[test]
    fn test_cleanup_expired_transients_removes_old() {
        let cm = make_connection_manager(Some(make_addr(8000)), 1, 10, true);
        assert!(cm.try_register_transient(make_addr(8001), None));
        // Age past the 60s TTL used in tests
        age_transient(&cm, make_addr(8001), Duration::from_secs(61));
        assert_eq!(cm.cleanup_expired_transients(), 1);
        assert_eq!(cm.transient_count(), 0);
    }

    #[test]
    fn test_cleanup_expired_transients_mixed() {
        let cm = make_connection_manager(Some(make_addr(8000)), 1, 10, true);
        assert!(cm.try_register_transient(make_addr(8001), None));
        assert!(cm.try_register_transient(make_addr(8002), None));
        // Only age the first one
        age_transient(&cm, make_addr(8001), Duration::from_secs(61));
        assert_eq!(cm.cleanup_expired_transients(), 1);
        assert_eq!(cm.transient_count(), 1);
        assert!(cm.is_transient(make_addr(8002)));
        assert!(!cm.is_transient(make_addr(8001)));
    }

    /// An entry an open connection holds keeps its budget slot past the TTL
    /// until it is dropped; an entry nothing holds still expires beside it.
    #[test]
    fn test_cleanup_expired_transients_spares_held() {
        let cm = make_connection_manager(Some(make_addr(8000)), 1, 10, true);
        assert!(cm.try_register_transient(make_addr(8001), None));
        assert!(cm.try_register_transient(make_addr(8002), None));
        cm.hold_transient(make_addr(8001));
        // Holding an address that is not tracked registers nothing.
        cm.hold_transient(make_addr(8003));
        assert_eq!(cm.transient_count(), 2);
        age_transient(&cm, make_addr(8001), Duration::from_secs(61));
        age_transient(&cm, make_addr(8002), Duration::from_secs(61));
        assert_eq!(cm.cleanup_expired_transients(), 1);
        assert_eq!(cm.transient_count(), 1);
        assert!(cm.is_transient(make_addr(8001)));
        // Registering the address again keeps the hold.
        assert!(cm.try_register_transient(make_addr(8001), None));
        assert_eq!(cm.cleanup_expired_transients(), 0);
        assert!(cm.drop_transient(make_addr(8001)).is_some());
        assert_eq!(cm.transient_count(), 0);
    }

    // ============ Silence-close record (#6637) ============

    /// A silence close is read back within `SILENT_CLOSE_FRESH`, inclusive,
    /// and not a moment after.
    #[tokio::test(start_paused = true)]
    async fn a_silence_close_is_fresh_for_exactly_its_window() {
        let cm = make_connection_manager(Some(make_addr(8000)), 5, 20, false);
        let addr = make_addr(9001);
        cm.record_close(addr, true);
        tokio::time::advance(SILENT_CLOSE_FRESH).await;
        assert!(cm.closed_for_silence(addr), "fresh at the window's end");
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(!cm.closed_for_silence(addr), "stale past the window");
        assert!(!cm.closed_for_silence(make_addr(9002)), "never closed");
    }

    /// A close for another reason clears an earlier silence record at the
    /// same address, and a repeated record replaces the earlier entry.
    #[tokio::test(start_paused = true)]
    async fn a_later_close_replaces_the_silence_record_at_its_address() {
        let cm = make_connection_manager(Some(make_addr(8000)), 5, 20, false);
        let addr = make_addr(9001);
        cm.record_close(addr, true);
        cm.record_close(addr, false);
        assert!(
            !cm.closed_for_silence(addr),
            "a later non-silence close wins"
        );
        cm.record_close(addr, true);
        tokio::time::advance(SILENT_CLOSE_FRESH).await;
        cm.record_close(addr, true);
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(
            cm.closed_for_silence(addr),
            "re-recording restarts the window"
        );
        assert_eq!(cm.silent_closes.lock().len(), 1, "one entry per address");
    }

    /// The record holds at most `SILENT_CLOSES_MAX` entries, dropping the
    /// oldest first.
    #[tokio::test(start_paused = true)]
    async fn the_silence_record_is_bounded_oldest_out_first() {
        let cm = make_connection_manager(Some(make_addr(8000)), 5, 20, false);
        let addrs: Vec<_> = (0..=SILENT_CLOSES_MAX)
            .map(|i| make_addr(10_000 + i as u16))
            .collect();
        for addr in &addrs {
            cm.record_close(*addr, true);
        }
        assert_eq!(cm.silent_closes.lock().len(), SILENT_CLOSES_MAX);
        assert!(!cm.closed_for_silence(addrs[0]), "the oldest is dropped");
        assert!(cm.closed_for_silence(addrs[1]));
        assert!(cm.closed_for_silence(addrs[SILENT_CLOSES_MAX]));
    }

    // ============ Basic ConnectionManager tests ============

    #[test]
    fn test_connection_manager_initial_state() {
        let cm = make_connection_manager(Some(make_addr(8000)), 5, 20, false);

        assert_eq!(cm.connection_count(), 0);
        assert_eq!(cm.get_own_addr(), Some(make_addr(8000)));
        assert!(!cm.is_gateway());
        assert_eq!(cm.min_connections, 5);
        assert_eq!(cm.max_connections, 20);
    }

    #[test]
    fn test_connection_manager_gateway_mode() {
        let cm = make_connection_manager(Some(make_addr(8000)), 5, 20, true);
        assert!(cm.is_gateway());
    }

    #[tokio::test]
    async fn connection_manager_default_max_connections_splits_peer_and_gateway() {
        let config_args = crate::config::ConfigArgs {
            id: Some("cm-default-max-conns-split".to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let cfg = config_args.build().await.expect("build Config");
        let mut peer_nc = crate::node::NodeConfig::new(cfg.clone())
            .await
            .expect("build peer NodeConfig");
        peer_nc.max_number_conn = None;
        peer_nc.is_gateway = false;
        let peer_cm = ConnectionManager::new(&peer_nc);
        assert_eq!(peer_cm.max_connections, Ring::DEFAULT_MAX_CONNECTIONS);
        assert_eq!(peer_cm.max_connections, 64);

        let mut gw_nc = crate::node::NodeConfig::new(cfg)
            .await
            .expect("build gateway NodeConfig");
        gw_nc.max_number_conn = None;
        gw_nc.is_gateway = true;
        let gw_cm = ConnectionManager::new(&gw_nc);
        assert_eq!(gw_cm.max_connections, Ring::DEFAULT_GATEWAY_MAX_CONNECTIONS);
        assert_eq!(gw_cm.max_connections, 200);
    }

    /// Test that should_accept rejects connections from own address
    ///
    /// **Bug scenario prevented (#1806, #1786, #1781, #1827):**
    /// A node must never accept a connection from itself. This can happen when:
    /// - A node's external address is incorrectly resolved to itself
    /// - NAT reflection causes packets to loop back
    /// - Gateway advertises its own address to peers
    ///
    /// Self-connections cause infinite routing loops and state corruption.
    /// This is the PRIMARY defense layer (runs in both debug and release).
    #[test]
    fn rejects_self_connection() {
        let keypair = TransportKeypair::new();
        let addr: SocketAddr = "127.0.0.1:8000".parse().unwrap();

        let cm = ConnectionManager::init(
            Rate::new_per_second(1_000_000.0),
            Rate::new_per_second(1_000_000.0),
            1,
            10,
            7,
            (
                keypair.public().clone(),
                Some(addr),
                AtomicU64::new(u64::from_le_bytes(0.5f64.to_le_bytes())),
            ),
            false,
            10,
            Duration::from_secs(60),
            0,
        );

        assert_eq!(cm.get_own_addr(), Some(addr));
        let location = Location::new(0.5);
        let accepted = cm.should_accept(location, addr);
        assert!(!accepted, "should_accept must reject self-connection");
    }

    #[test]
    fn accepts_connection_from_different_peer() {
        let own_keypair = TransportKeypair::new();
        let own_addr: SocketAddr = "127.0.0.1:8000".parse().unwrap();

        let cm = ConnectionManager::init(
            Rate::new_per_second(1_000_000.0),
            Rate::new_per_second(1_000_000.0),
            1,
            10,
            7,
            (
                own_keypair.public().clone(),
                Some(own_addr),
                AtomicU64::new(u64::from_le_bytes(0.5f64.to_le_bytes())),
            ),
            false,
            10,
            Duration::from_secs(60),
            0,
        );

        let other_addr: SocketAddr = "127.0.0.2:8001".parse().unwrap();
        let location = Location::new(0.6);
        let accepted = cm.should_accept(location, other_addr);
        assert!(
            accepted,
            "should_accept must accept connection from different peer"
        );
    }

    // ============ should_accept tests ============

    #[test]
    fn test_should_accept_below_min_connections() {
        let cm = make_connection_manager(Some(make_addr(8000)), 5, 20, false);

        // First connection should always be accepted
        let addr1 = make_addr(8001);
        let loc1 = Location::new(0.1);
        assert!(cm.should_accept(loc1, addr1));

        // Below min connections, should accept more
        let addr2 = make_addr(8002);
        let loc2 = Location::new(0.2);
        assert!(cm.should_accept(loc2, addr2));
    }

    /// Test the sliding admission floor: at low connection counts the floor is ~0.9
    /// (accept almost anything), and as open approaches min_connections the floor
    /// drops to ~0.3 (be selective). Uses seeded RNG for deterministic behavior.
    #[test]
    fn test_sliding_admission_floor() {
        // min_connections=10, max=20, so range = 10 - 3 = 7
        let cm = make_connection_manager(Some(make_addr(8000)), 10, 20, false);
        let keypair = TransportKeypair::new();

        // Add KLEINBERG_FILTER_MIN_CONNECTIONS (3) connections to enter the sliding floor zone
        for i in 0..KLEINBERG_FILTER_MIN_CONNECTIONS {
            let addr = make_addr(8001 + i as u16);
            let loc = Location::new(0.05 * (i + 1) as f64);
            cm.add_connection(loc, addr, keypair.public().clone(), true);
        }
        assert_eq!(cm.connection_count(), 3);

        // At open=3, progress=0.0, floor=0.9 — should accept almost all candidates
        // Test with 100 trials using a seed that produces values in [0, 1)
        let _guard = GlobalRng::seed_guard(42);
        let mut accepted_at_3 = 0;
        for i in 0..100u16 {
            let addr = make_addr(9000 + i);
            // Location far from existing peers → low gap score
            let loc = Location::new(0.99);
            if cm.should_accept(loc, addr) {
                accepted_at_3 += 1;
                // Clean up the pending reservation so it doesn't affect the next trial
                cm.pending_reservations.write().remove(&addr);
            }
        }

        // Now add more connections to get open=9 (close to min_connections=10)
        for i in 3..9 {
            let addr = make_addr(8001 + i as u16);
            let loc = Location::new(0.05 * (i + 1) as f64);
            cm.add_connection(loc, addr, keypair.public().clone(), true);
        }
        assert_eq!(cm.connection_count(), 9);

        // At open=9, progress=6/7≈0.857, floor≈0.386 — should be much more selective
        let _guard2 = GlobalRng::seed_guard(42); // same seed for fair comparison
        let mut accepted_at_9 = 0;
        for i in 0..100u16 {
            let addr = make_addr(10000 + i);
            let loc = Location::new(0.99);
            if cm.should_accept(loc, addr) {
                accepted_at_9 += 1;
                cm.pending_reservations.write().remove(&addr);
            }
        }

        // With floor=0.9, acceptance rate should be ~90%
        // With floor≈0.386, acceptance rate should be ~39%
        // Allow generous margins since gap_score adds some, but the trend must be clear
        assert!(
            accepted_at_3 > accepted_at_9,
            "acceptance rate should decrease as connections approach min_connections: \
             accepted_at_3={accepted_at_3} should be > accepted_at_9={accepted_at_9}"
        );
        assert!(
            accepted_at_3 >= 70,
            "at open=3 (floor=0.9), acceptance rate should be high: got {accepted_at_3}/100"
        );
        assert!(
            accepted_at_9 <= 70,
            "at open=9 (floor≈0.39), acceptance rate should be lower: got {accepted_at_9}/100"
        );
    }

    /// Edge case: min_connections == KLEINBERG_FILTER_MIN_CONNECTIONS (range=0).
    /// Should not panic and should use floor=0.3 (most selective).
    #[test]
    fn test_sliding_floor_degenerate_range() {
        // min_connections=3 == KLEINBERG_FILTER_MIN_CONNECTIONS, range=0
        let cm = make_connection_manager(Some(make_addr(8000)), 3, 10, false);
        let keypair = TransportKeypair::new();

        // Add 3 connections to reach min_connections — but should_accept's outer guard
        // checks open < min_connections, so at open=3 we hit the ConnectionEvaluator
        // path instead. Test that we don't panic with 2 connections (open < min=3,
        // but open < KLEINBERG_FILTER_MIN_CONNECTIONS=3 so unconditional accept).
        for i in 0..2 {
            let addr = make_addr(8001 + i as u16);
            let loc = Location::new(0.1 * (i + 1) as f64);
            cm.add_connection(loc, addr, keypair.public().clone(), true);
        }

        // With open=2 < KLEINBERG_FILTER_MIN_CONNECTIONS=3, should unconditionally accept
        let test_addr = make_addr(9001);
        assert!(cm.should_accept(Location::new(0.5), test_addr));
    }

    #[test]
    fn test_should_accept_at_max_connections() {
        // The should_accept logic calculates total_conn = reserved_before + 1 + open
        // It rejects when total_conn >= max_connections
        // So with max=4 and 3 open connections: total_conn = 0 + 1 + 3 = 4 >= 4, rejected
        // Therefore we can only have max_connections - 1 open before the next is rejected
        //
        // Mechanism 3 (nearest-neighbor lattice) force-accepts a strictly-closer
        // per-side nearest even over max (here the 4th candidate is a new per-side
        // nearest given the derived own location), so disable the lattice to
        // isolate the pure cap arithmetic. The over-max lattice admission is
        // exercised by add_connection_admits_lattice_edge_over_max,
        // admits_lattice_edge_over_cap_predicate, and
        // lifecycle_gates_apply_lattice_over_cap_predicate.
        let _nn_guard = NnLatticeOverrideGuard;
        set_nn_lattice_enabled(false);
        let cm = make_connection_manager(Some(make_addr(8000)), 1, 4, false);
        let keypair = TransportKeypair::new();

        // Accept and add first connection (open=1, next attempt: 0+1+1=2 < 4)
        let addr1 = make_addr(8001);
        let loc1 = Location::new(0.1);
        assert!(cm.should_accept(loc1, addr1));
        cm.add_connection(loc1, addr1, keypair.public().clone(), true);

        // Accept and add second connection (open=2, next attempt: 0+1+2=3 < 4)
        let addr2 = make_addr(8002);
        let loc2 = Location::new(0.2);
        assert!(cm.should_accept(loc2, addr2));
        cm.add_connection(loc2, addr2, keypair.public().clone(), true);

        // Accept and add third connection (open=3, next attempt: 0+1+3=4 >= 4)
        let addr3 = make_addr(8003);
        let loc3 = Location::new(0.3);
        assert!(cm.should_accept(loc3, addr3));
        cm.add_connection(loc3, addr3, keypair.public().clone(), true);

        // Fourth connection should be rejected (open=3, total_conn=4 >= max=4)
        let addr4 = make_addr(8004);
        let loc4 = Location::new(0.4);
        assert!(!cm.should_accept(loc4, addr4));
        // `_nn_guard` restores the production default (flag ON, floor RE-ARMED) on
        // drop — even on panic — so this test's `set_nn_lattice_enabled(false)`
        // cannot leak to a later same-thread test.
    }

    /// `should_accept` must name the candidate to the evaluator. With a
    /// constant (or no) address every candidate would share one entry, and
    /// the window would stop rate-limiting arrivals; with no identity at all,
    /// a candidate's retry competes with its own earlier score and is refused
    /// for as long as it keeps retrying (the stranded-holder simulation).
    #[test]
    fn should_accept_names_the_candidate_to_the_evaluator() {
        let source = include_str!("connection_manager.rs");
        let production = &source[..source
            .find("#[cfg(test)]\nmod tests {")
            .expect("the test module")];
        let wrapper_start = production
            .find("pub fn should_accept(&self, location: Location, addr: SocketAddr)")
            .expect("should_accept");
        let wrapper_end = wrapper_start
            + production[wrapper_start..]
                .find("\n    }\n")
                .expect("the end of should_accept");
        let wrapper_code: String = production[wrapper_start..wrapper_end]
            .lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n")
            .split_whitespace()
            .collect();
        assert!(
            wrapper_code.contains("self.should_accept_with_token(location,addr).is_some()"),
            "should_accept must delegate directly to should_accept_with_token"
        );
        let start = production
            .find("pub fn should_accept_with_token(&self, location: Location, addr: SocketAddr)")
            .expect("should_accept_with_token");
        let end = start
            + production[start..]
                .find("\n    }\n")
                .expect("the end of should_accept_with_token");
        let code: String = production[start..end]
            .lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n")
            .split_whitespace()
            .collect();
        assert!(
            code.contains(".evaluate_new_connection_with_score(addr,score,"),
            "should_accept_with_token passes the candidate's address to the evaluator"
        );
    }

    #[test]
    fn test_should_accept_already_connected_peer() {
        let cm = make_connection_manager(Some(make_addr(8000)), 1, 10, false);
        let keypair = TransportKeypair::new();

        let addr = make_addr(8001);
        let loc = Location::new(0.1);

        // Accept and add connection
        assert!(cm.should_accept(loc, addr));
        cm.add_connection(loc, addr, keypair.public().clone(), true);

        // Same peer should return false — reject to route uphill for diversity
        assert!(!cm.should_accept(loc, addr));
    }

    // ============ add_connection / prune_connection tests ============

    #[test]
    fn test_add_connection() {
        let cm = make_connection_manager(Some(make_addr(8000)), 1, 10, false);
        let keypair = TransportKeypair::new();

        let addr = make_addr(8001);
        let loc = Location::new(0.5);

        assert_eq!(cm.connection_count(), 0);
        cm.add_connection(loc, addr, keypair.public().clone(), false);
        assert_eq!(cm.connection_count(), 1);
    }

    #[test]
    fn test_prune_alive_connection() {
        let cm = make_connection_manager(Some(make_addr(8000)), 1, 10, false);
        let keypair = TransportKeypair::new();

        let addr = make_addr(8001);
        let loc = Location::new(0.5);

        cm.add_connection(loc, addr, keypair.public().clone(), false);
        assert_eq!(cm.connection_count(), 1);

        let pruned_loc = cm.prune_alive_connection(addr);
        assert_eq!(pruned_loc, Some(loc));
        assert_eq!(cm.connection_count(), 0);
    }

    /// Mechanism 4 liveness bound: the retention exemption lives ONLY in the
    /// score-based topology paths (topology.rs). The liveness prune STILL evicts
    /// a lattice edge — the exemption is never a permanent pin to a dead neighbor.
    #[test]
    fn prune_evicts_lattice_edge_liveness_not_gated() {
        let _nn_guard = NnLatticeOverrideGuard;
        set_nn_lattice_enabled(true);
        // own_addr None so the location starts unset; update_location then pins
        // it to 0.5 (update_location is a no-op once a location is already set).
        let cm = make_connection_manager(None, 2, 10, false);
        cm.update_location(Some(Location::new(0.5)));
        assert_eq!(cm.get_stored_location(), Some(Location::new(0.5)));
        let keypair = TransportKeypair::new();
        let addr = make_addr(8101);
        // A nearest-successor lattice edge.
        cm.add_connection(Location::new(0.52), addr, keypair.public().clone(), false);
        assert!(
            cm.nearest_lattice_neighbor_dist(true).is_some(),
            "the added edge is the current nearest successor (a lattice edge)"
        );
        // Liveness prune removes it despite being a lattice edge.
        let pruned = cm.prune_alive_connection(addr);
        assert!(
            pruned.is_some(),
            "liveness prune must evict even a lattice edge"
        );
        assert_eq!(cm.connection_count(), 0);
        assert!(
            cm.nearest_lattice_neighbor_dist(true).is_none(),
            "the successor slot is now empty (re-discovery will re-fill it)"
        );
    }

    /// Mechanism 3, TIGHTENING-AT-CAPACITY (the core guard): a peer AT capacity
    /// ACQUIRES a strictly-closer per-side nearest by admitting it over the cap.
    /// The former nearest is demoted automatically (the reserved slot is derived
    /// on demand, so `nearest_lattice_neighbor_dist` immediately reports the closer
    /// arrival and the superseded peer becomes an ordinary long link — pruned by
    /// the over-max prune in topology.rs, tested there). The absolute ceiling
    /// (`max_connections + LATTICE_OVERMAX_SLACK`) hard-bounds the transient
    /// excess even against an ever-closer stream. Reverses the earlier fill-only
    /// restriction: the lattice must continuously pull toward the TRUE nearest.
    #[test]
    fn add_connection_admits_lattice_tighten_over_max_bounded_by_ceiling() {
        let _nn_guard = NnLatticeOverrideGuard;
        set_nn_lattice_enabled(true);
        let max = 3usize;
        let cm = make_connection_manager(None, 2, max, false);
        cm.update_location(Some(Location::new(0.5)));
        assert_eq!(cm.get_stored_location(), Some(Location::new(0.5)));
        let kp = TransportKeypair::new();
        let approx = |a: Option<f64>, b: f64| (a.unwrap() - b).abs() < 1e-9;
        // Fill the SUCCESSOR side to max (nearest successor is 0.60, dist 0.10).
        for (i, l) in [0.60_f64, 0.70, 0.80].into_iter().enumerate() {
            cm.add_connection(
                Location::new(l),
                make_addr(8210 + i as u16),
                kp.public().clone(),
                false,
            );
        }
        assert_eq!(
            cm.connection_count(),
            max,
            "filled to max on the successor side"
        );
        assert!(
            approx(cm.nearest_lattice_neighbor_dist(true), 0.10),
            "nearest successor starts at dist 0.10 (loc 0.60)"
        );
        // A strictly-closer SUCCESSOR (0.55, dist 0.05) is a TIGHTEN of an
        // already-filled side -> now ACQUIRED over max (was rejected as fill-only).
        let tighten = cm.add_connection(
            Location::new(0.55),
            make_addr(8220),
            kp.public().clone(),
            false,
        );
        assert!(
            tighten,
            "a strictly-closer tighten must be acquired over max"
        );
        assert_eq!(
            cm.connection_count(),
            max + 1,
            "over max by 1 until the over-max prune tick restores it"
        );
        assert!(
            approx(cm.nearest_lattice_neighbor_dist(true), 0.05),
            "the closer 0.55 is now the nearest successor (former 0.60 demoted, still connected)"
        );
        // An even-closer successor (0.53, dist 0.03) tightens again -> reaches the
        // over-max ceiling (max + LATTICE_OVERMAX_SLACK).
        let tighten2 = cm.add_connection(
            Location::new(0.53),
            make_addr(8221),
            kp.public().clone(),
            false,
        );
        assert!(
            tighten2,
            "a second strictly-closer tighten is acquired within the slack"
        );
        assert_eq!(
            cm.connection_count(),
            max + LATTICE_OVERMAX_SLACK,
            "at the over-max ceiling"
        );
        assert!(
            approx(cm.nearest_lattice_neighbor_dist(true), 0.03),
            "0.53 is now the nearest successor"
        );
        // The ceiling HARD-bounds further admits: an even-closer 0.52 is strictly
        // closer STILL but REFUSED because the count is already at the ceiling.
        let over_ceiling = cm.add_connection(
            Location::new(0.52),
            make_addr(8222),
            kp.public().clone(),
            false,
        );
        assert!(
            !over_ceiling,
            "an admit past the ceiling is refused even if strictly closer"
        );
        assert_eq!(
            cm.connection_count(),
            max + LATTICE_OVERMAX_SLACK,
            "ceiling held: count never exceeds max + LATTICE_OVERMAX_SLACK"
        );
        // A FILL of the still-empty predecessor side is only refused here because
        // the ceiling is saturated — subsumption of fill by strict-closer is
        // covered by `admits_lattice_edge_over_cap_predicate`.
        let pred_fill = cm.add_connection(
            Location::new(0.45),
            make_addr(8223),
            kp.public().clone(),
            false,
        );
        assert!(
            !pred_fill,
            "even a fill is refused once the ceiling is saturated"
        );
    }

    /// The SINGLE over-cap admission predicate `admits_lattice_edge_over_cap`
    /// admits any strictly-closer per-side nearest — a TIGHTEN of a filled side OR
    /// a FILL of an empty one — within the over-max ceiling. A candidate no closer
    /// than the current per-side nearest (a farther non-lattice peer) is never
    /// admissible. It is the exact decision the connection-lifecycle cap gates
    /// apply on the real CONNECT path (see the source-scrape pin below).
    #[test]
    fn admits_lattice_edge_over_cap_predicate() {
        let _nn_guard = NnLatticeOverrideGuard;
        set_nn_lattice_enabled(true);
        let max = 3usize;
        let cm = make_connection_manager(None, 2, max, false);
        cm.update_location(Some(Location::new(0.5)));
        let kp = TransportKeypair::new();
        // Successor side filled to the cap; predecessor side empty. Nearest
        // successor is 0.60 (dist 0.10).
        for (i, l) in [0.60_f64, 0.70, 0.80].into_iter().enumerate() {
            cm.add_connection(
                Location::new(l),
                make_addr(8310 + i as u16),
                kp.public().clone(),
                false,
            );
        }
        assert_eq!(cm.connection_count(), max, "at the cap");
        // FILLING the EMPTY predecessor side is admissible over the cap (the
        // degenerate strict-closer case: current nearest = +inf).
        assert!(
            cm.admits_lattice_edge_over_cap(Location::new(0.45)),
            "filling an empty lattice side is admissible over the cap"
        );
        // TIGHTENING the already-filled successor side (0.55, dist 0.05, strictly
        // closer than the current nearest 0.60/dist 0.10) is NOW admissible over
        // the cap — the lattice continuously pulls toward the true nearest.
        assert!(
            cm.admits_lattice_edge_over_cap(Location::new(0.55)),
            "a strictly-closer tighten of a filled side is admissible over the cap"
        );
        // A successor NO closer than the current nearest is a farther non-lattice
        // peer — never admissible over the cap.
        assert!(
            !cm.admits_lattice_edge_over_cap(Location::new(0.65)),
            "a successor farther than the current nearest (0.60) is not admissible"
        );
        assert!(
            !cm.admits_lattice_edge_over_cap(Location::new(0.95)),
            "a far non-lattice peer is not admissible over the cap"
        );
        // Disabling the lattice makes the predicate a no-op.
        set_nn_lattice_enabled(false);
        assert!(!cm.admits_lattice_edge_over_cap(Location::new(0.45)));
        // `_nn_guard` restores the production default (flag ON, floor RE-ARMED) on
        // drop — even on panic — instead of a bare `set_nn_lattice_enabled(true)`
        // that would leak force-active ON to a later same-thread test.
    }

    /// The lattice probe's hit/miss test (#5814). With both sides filled, a
    /// peer farther than the per-side nearest is NOT a lattice edge (a miss,
    /// which lets discovery sleep); a strictly-closer peer (tighten), a peer on
    /// an empty side (fill), and a peer that becomes the nearest after the
    /// lattice edge on its side is lost are all edges. The answer must not
    /// change once the peer itself is connected, because the CONNECT driver may
    /// ask either before or after ring promotion.
    #[test]
    fn is_per_side_nearest_identifies_lattice_edges() {
        let cm = make_connection_manager(None, 2, 200, false);
        cm.update_location(Some(Location::new(0.5)));
        let kp = TransportKeypair::new();
        let add = |l: f64, port: u16| {
            assert!(cm.add_connection(
                Location::new(l),
                make_addr(port),
                kp.public().clone(),
                false
            ));
        };
        add(0.70, 8403);
        // Both sides filled: successor nearest 0.55, predecessor nearest 0.45,
        // plus two long links.
        add(0.55, 8401);
        add(0.45, 8402);
        add(0.20, 8404);

        // Converged: anything farther than the per-side nearest is not an edge.
        for far in [0.60, 0.40, 0.90, 0.10] {
            assert!(
                !cm.is_per_side_nearest(Location::new(far), make_addr(9999)),
                "{far} is farther than the nearest on its side: a probe miss, not an edge"
            );
        }
        // Held long links are not lattice edges either.
        assert!(!cm.is_per_side_nearest(Location::new(0.70), make_addr(8403)));
        assert!(!cm.is_per_side_nearest(Location::new(0.20), make_addr(8404)));
        // Own location is on neither side.
        assert!(!cm.is_per_side_nearest(Location::new(0.5), make_addr(9999)));

        // Tighten: strictly closer on its side is an edge, on either side.
        assert!(cm.is_per_side_nearest(Location::new(0.52), make_addr(8405)));
        assert!(cm.is_per_side_nearest(Location::new(0.48), make_addr(9999)));
        // Asked after it connected, the tighten is still an edge (its own entry
        // is ignored), and the former nearest it displaced is no longer one.
        add(0.52, 8405);
        assert!(cm.is_per_side_nearest(Location::new(0.52), make_addr(8405)));
        assert!(!cm.is_per_side_nearest(Location::new(0.55), make_addr(8401)));
        // The held nearest predecessor is an edge too.
        assert!(cm.is_per_side_nearest(Location::new(0.45), make_addr(8402)));

        // Losing the predecessor lattice edge: the next one out on that side
        // becomes the nearest again, so a peer between them is an edge.
        cm.prune_alive_connection(make_addr(8402));
        assert!(cm.is_per_side_nearest(Location::new(0.40), make_addr(9999)));
        assert!(cm.is_per_side_nearest(Location::new(0.20), make_addr(8404)));

        // Two peers at one (masked) location: only the asking peer's own
        // connection is ignored, so the other still counts and neither is
        // closer than it.
        add(0.47, 8406);
        add(0.47, 8407);
        assert!(!cm.is_per_side_nearest(Location::new(0.47), make_addr(8406)));
        assert!(!cm.is_per_side_nearest(Location::new(0.47), make_addr(8407)));
        cm.prune_alive_connection(make_addr(8406));
        cm.prune_alive_connection(make_addr(8407));

        // Empty side: any peer on it is a fill.
        cm.prune_alive_connection(make_addr(8404));
        assert!(cm.is_per_side_nearest(Location::new(0.10), make_addr(9999)));
        assert!(cm.is_per_side_nearest(Location::new(0.49), make_addr(9999)));
    }

    /// `record_lattice_probe_result` records a miss exactly when the acceptor
    /// is not a lattice edge, on the acceptor's side (wrapping around the
    /// ring), and on the other side too when the acceptor lies farther out than
    /// that side's held nearest. It keeps the latest generation per side.
    #[test]
    fn record_lattice_probe_result_records_misses_per_side() {
        let kp = TransportKeypair::new();
        let cm_with = |me: f64, conns: &[(f64, u16)]| {
            let cm = make_connection_manager(None, 2, 200, false);
            cm.update_location(Some(Location::new(me)));
            for (l, port) in conns {
                cm.add_connection(
                    Location::new(*l),
                    make_addr(*port),
                    kp.public().clone(),
                    false,
                );
            }
            cm
        };
        let misses = |succ, pred| LatticeProbeMisses {
            succ,
            pred,
            failed_hit: 0,
        };

        // Nearest 0.55 (succ, 0.05) and 0.45 (pred, 0.05).
        let cm = cm_with(0.5, &[(0.55, 8501), (0.45, 8502)]);
        assert!(
            !cm.record_lattice_probe_result(Location::new(0.52), make_addr(9001), 5, true, false),
            "a tighten is a hit"
        );
        assert!(!cm.record_lattice_probe_result(
            Location::new(0.5),
            make_addr(9002),
            5,
            true,
            false
        ));
        assert_eq!(cm.lattice_probe_misses(), misses(0, 0));
        // A predecessor at distance 0.10 is farther than both held nearest:
        // both sides.
        assert!(cm.record_lattice_probe_result(
            Location::new(0.40),
            make_addr(9003),
            5,
            true,
            false
        ));
        assert_eq!(cm.lattice_probe_misses(), misses(5, 5));
        // Latest generation wins.
        assert!(cm.record_lattice_probe_result(
            Location::new(0.40),
            make_addr(9003),
            3,
            true,
            false
        ));
        assert_eq!(cm.lattice_probe_misses(), misses(5, 5));
        assert_eq!(cm.lattice_probe_miss_total(), 2);
        // Another peer at the nearest's own (masked) location is not closer, so
        // it is a miss, not an edge.
        assert!(cm.record_lattice_probe_result(
            Location::new(0.55),
            make_addr(9004),
            7,
            true,
            false
        ));
        assert_eq!(cm.lattice_probe_misses().succ, 7);

        // Exactly as far as the other side's nearest is not evidence for it.
        let cm = cm_with(0.5, &[(0.55, 8551), (0.40, 8552)]);
        assert!(cm.record_lattice_probe_result(
            Location::new(0.60),
            make_addr(9051),
            8,
            true,
            false
        ));
        assert_eq!(cm.lattice_probe_misses(), misses(8, 0));

        // Successor nearest 0.01, predecessor nearest 0.2: a successor miss at
        // 0.1 says nothing about the predecessor side.
        let cm = cm_with(0.5, &[(0.51, 8511), (0.30, 8512)]);
        assert!(cm.record_lattice_probe_result(
            Location::new(0.60),
            make_addr(9011),
            4,
            true,
            false
        ));
        assert_eq!(cm.lattice_probe_misses(), misses(4, 0));

        // A failed acceptor is not a miss; a lattice edge that could not be
        // connected is a failed hit.
        let cm = cm_with(0.5, &[(0.55, 8531), (0.45, 8532)]);
        assert!(!cm.record_lattice_probe_result(
            Location::new(0.40),
            make_addr(9031),
            2,
            false,
            false
        ));
        assert!(!cm.record_lattice_probe_result(
            Location::new(0.52),
            make_addr(9032),
            3,
            false,
            false
        ));
        assert_eq!(
            cm.lattice_probe_misses(),
            LatticeProbeMisses {
                succ: 0,
                pred: 0,
                failed_hit: 3
            }
        );

        // At the cap, an acceptor that could not be connected counts as landed
        // (our own cap refuses non-lattice peers), but a lattice edge that
        // failed is still a failed hit.
        let cm = cm_with(0.5, &[(0.55, 8541), (0.45, 8542)]);
        assert!(cm.record_lattice_probe_result(
            Location::new(0.60),
            make_addr(9041),
            6,
            false,
            true
        ));
        assert!(!cm.record_lattice_probe_result(
            Location::new(0.52),
            make_addr(9042),
            6,
            false,
            true
        ));
        assert_eq!(
            cm.lattice_probe_misses(),
            LatticeProbeMisses {
                succ: 6,
                pred: 6,
                failed_hit: 6
            }
        );

        // Across the wrap: from 0.95, 0.05 is a successor.
        let cm = cm_with(0.95, &[(0.97, 8521)]);
        assert!(cm.record_lattice_probe_result(
            Location::new(0.05),
            make_addr(9021),
            1,
            true,
            false
        ));
        assert_eq!(cm.lattice_probe_misses(), misses(1, 0));
    }

    /// A peer at max_connections can put lattice discovery to sleep: the
    /// non-lattice acceptors our own cap refuses still count as misses, and
    /// the scheduler then stops probing (#5814).
    #[tokio::test(start_paused = true)]
    async fn lattice_discovery_sleeps_at_max_connections() {
        use crate::ring::{LatticeProbeScheduler, lattice_probe_timing as t};
        let cm = make_connection_manager(None, 1, 4, false);
        cm.update_location(Some(Location::new(0.5)));
        let kp = TransportKeypair::new();
        for (l, port) in [(0.55, 8601), (0.45, 8602), (0.7, 8603), (0.3, 8604)] {
            cm.add_connection(
                Location::new(l),
                make_addr(port),
                kp.public().clone(),
                false,
            );
        }
        assert!(cm.at_max_connections());
        let mut s =
            LatticeProbeScheduler::new(Instant::now(), cm.lattice_probe_misses(), t::production());
        assert!(s.tick_for(&cm, Instant::now(), || 1.0).fired.is_some());
        // The probe lands on two non-lattice peers our cap refused.
        let g = s.generation();
        let at_cap = cm.at_max_connections();
        assert!(cm.record_lattice_probe_result(
            Location::new(0.62),
            make_addr(9601),
            g,
            false,
            at_cap
        ));
        assert!(cm.record_lattice_probe_result(
            Location::new(0.38),
            make_addr(9602),
            g,
            false,
            at_cap
        ));
        // Hours of ticks: no probe; the first re-check is 2h out.
        for _ in 0..90 {
            tokio::time::advance(std::time::Duration::from_secs(60)).await;
            assert!(
                s.tick_for(&cm, Instant::now(), || 1.0).fired.is_none(),
                "a tight lattice at max must not keep probing"
            );
        }
    }

    /// The re-check intervals outlast the recently-failed-address exclusion
    /// they are meant to wait out, even at the low end of the +/-20% jitter.
    #[test]
    fn lattice_recheck_intervals_outlast_failed_addr_exclusion() {
        use crate::ring::lattice_probe_timing as t;
        assert!(t::RECHECK_MIN.mul_f64(t::JITTER_LOW) > FAILED_ADDR_MAX_TTL);
        assert!(t::RETRY_MIN.mul_f64(t::JITTER_LOW) > FAILED_ADDR_BASE_TTL);
    }

    /// Regression for the speculative-state over-cap ceiling: non-stale pending
    /// reservations count toward `max_connections + LATTICE_OVERMAX_SLACK`, so a
    /// full node fed a burst of strictly-closer fresh-address requests stops
    /// re-firing the over-cap accept (+ NAT-traversal) after SLACK concurrent
    /// pending acceptances, instead of once per request. Stale reservations do NOT
    /// count (they expire via `PENDING_RESERVATION_TTL`), and a genuine single
    /// tightening candidate still has room. Without the reservation term this
    /// would be an unbounded per-request accept/NAT amplification vector.
    #[test]
    fn over_cap_ceiling_counts_non_stale_pending_reservations() {
        let _nn_guard = NnLatticeOverrideGuard;
        set_nn_lattice_enabled(true);
        let max = 3usize;
        let cm = make_connection_manager(None, 2, max, false);
        cm.update_location(Some(Location::new(0.5)));
        let kp = TransportKeypair::new();
        // Successor side filled to the cap; nearest successor is 0.60 (dist 0.10).
        for (i, l) in [0.60_f64, 0.70, 0.80].into_iter().enumerate() {
            cm.add_connection(
                Location::new(l),
                make_addr(8410 + i as u16),
                kp.public().clone(),
                false,
            );
        }
        assert_eq!(cm.connection_count(), max, "at the cap");

        // Baseline: a strictly-closer tighten (0.55) is admissible with no pending.
        let tighten = Location::new(0.55);
        assert!(
            cm.admits_lattice_edge_over_cap(tighten),
            "strictly-closer tighten admissible with zero pending reservations"
        );

        // One non-stale pending reservation: established(3) + pending(1) = 4 <
        // max(3) + SLACK(2) = 5. Still admissible — single-candidate tightening
        // keeps its headroom.
        {
            let mut pending = cm.pending_reservations.write();
            pending.insert(make_addr(8420), (Location::new(0.10), Instant::now(), 101));
        }
        assert!(
            cm.admits_lattice_edge_over_cap(tighten),
            "one pending reservation leaves room for a single tighten"
        );

        // A SECOND non-stale pending reservation reaches the ceiling:
        // established(3) + pending(2) = 5, NOT < 5 → refused. This is the bound:
        // concurrent over-cap acceptances are capped at LATTICE_OVERMAX_SLACK per
        // reservation-TTL window rather than firing once per fresh-address request.
        {
            let mut pending = cm.pending_reservations.write();
            pending.insert(make_addr(8421), (Location::new(0.15), Instant::now(), 102));
        }
        assert_eq!(LATTICE_OVERMAX_SLACK, 2, "test assumes SLACK == 2");
        assert!(
            !cm.admits_lattice_edge_over_cap(tighten),
            "SLACK non-stale pending reservations exhaust the over-cap ceiling"
        );

        // Backdate both reservations past the TTL: stale reservations do NOT count,
        // so the ceiling frees up and the tighten is admissible again.
        {
            let mut pending = cm.pending_reservations.write();
            for addr in [make_addr(8420), make_addr(8421)] {
                if let Some(entry) = pending.get_mut(&addr) {
                    entry.1 = Instant::now() - (PENDING_RESERVATION_TTL + Duration::from_secs(1));
                }
            }
        }
        assert!(
            cm.admits_lattice_edge_over_cap(tighten),
            "stale (expired-TTL) reservations do not count toward the ceiling"
        );
    }

    /// Companion to `over_cap_ceiling_counts_non_stale_pending_reservations` that
    /// drives the PRODUCTION `should_accept` path rather than the predicate
    /// directly (external-review coverage-gap finding): in `should_accept` the
    /// candidate inserts its OWN pending reservation BEFORE the over-cap check, so
    /// at capacity the FIRST strictly-closer over-cap candidate is accepted
    /// (leaving a reservation) and the SECOND is throttled by the speculative-count
    /// ceiling (established + its own reservation + the first's == max + SLACK).
    /// Also pins that the throttled candidate's reservation is cleaned up on the
    /// reject path. Guards against a regression that breaks the self-count or the
    /// reject-path cleanup while the predicate-only test still passes.
    #[test]
    fn should_accept_over_cap_throttles_after_slack_pending() {
        let _nn_guard = NnLatticeOverrideGuard;
        set_nn_lattice_enabled(true);
        assert_eq!(LATTICE_OVERMAX_SLACK, 2, "test assumes SLACK == 2");
        let max = 3usize;
        let own = make_addr(8500);
        let cm = make_connection_manager(Some(own), 2, max, false);
        cm.update_location(Some(Location::new(0.5)));
        let kp = TransportKeypair::new();
        // Successor side filled to the cap; nearest established successor is 0.60
        // (dist 0.10). The accepted-but-only-RESERVED candidates below never enter
        // connections_by_location, so this nearest does not move during the test.
        for (i, l) in [0.60_f64, 0.70, 0.80].into_iter().enumerate() {
            cm.add_connection(
                Location::new(l),
                make_addr(8510 + i as u16),
                kp.public().clone(),
                false,
            );
        }
        assert_eq!(cm.connection_count(), max, "at the cap");
        assert_eq!(cm.get_reserved_connections(), 0, "no reservations yet");

        // First strictly-closer over-cap candidate (0.55, dist 0.05 < 0.10):
        // established(3) + its own reservation(1) = 4 < max(3) + SLACK(2) = 5, so
        // `should_accept` admits it over the cap and it holds a pending reservation.
        assert!(
            cm.should_accept(Location::new(0.55), make_addr(8520)),
            "first over-cap tighten accepted at capacity via should_accept"
        );
        assert_eq!(
            cm.get_reserved_connections(),
            1,
            "accepted over-cap candidate holds a pending reservation"
        );

        // Second, even-closer candidate (0.54, dist 0.06 < 0.10 vs the unchanged
        // established nearest 0.60): established(3) + its own reservation + the
        // first's = 5, NOT < 5, so the speculative ceiling throttles it. It must be
        // REJECTED and must NOT leak a reservation (reject-path cleanup).
        assert!(
            !cm.should_accept(Location::new(0.54), make_addr(8521)),
            "second over-cap tighten throttled once SLACK reservations are held"
        );
        assert_eq!(
            cm.get_reserved_connections(),
            1,
            "throttled candidate's reservation was cleaned up (only the first remains)"
        );
    }

    fn public_addr(a: u8, b: u8, port: u16) -> SocketAddr {
        SocketAddr::from(([203, 0, a, b], port))
    }

    /// #6247: the unreachable-joiner admission stops at three quarters of
    /// `max_connections`, counting pending reservations, so such joiners can
    /// never fill a gateway.
    #[test]
    fn unreachable_joiner_admission_stops_at_three_quarters_of_max() {
        let cm = make_connection_manager(Some(make_addr(9000)), 1, 8, true);
        let kp = TransportKeypair::new();
        for i in 0..5u8 {
            let addr = public_addr(1, i + 1, 1000);
            cm.add_connection(
                Location::from_address(&addr),
                addr,
                kp.public().clone(),
                false,
            );
        }
        assert_eq!(cm.connection_count(), 5);
        // Ceiling 8 * 3 / 4 = 6: five open + none pending leaves one slot.
        let first = public_addr(2, 1, 1000);
        assert!(cm.should_accept_unreachable_joiner(Location::from_address(&first), first));
        assert_eq!(
            cm.get_reserved_connections(),
            1,
            "an admission reserves its slot"
        );
        // Five open + one pending reaches the ceiling.
        let second = public_addr(2, 2, 1000);
        assert!(!cm.should_accept_unreachable_joiner(Location::from_address(&second), second));
        assert_eq!(
            cm.get_reserved_connections(),
            1,
            "a refusal reserves nothing"
        );
    }

    /// #6247: at most `UNREACHABLE_JOINER_PER_SOURCE` ring connections or
    /// reservations from one source, so one host (or one carrier-grade NAT) cannot take the gateway
    /// by this path; another source is unaffected.
    #[test]
    fn unreachable_joiner_admission_bounds_one_source() {
        assert_eq!(UNREACHABLE_JOINER_PER_SOURCE, 2, "test assumes 2");
        let cm = make_connection_manager(Some(make_addr(9100)), 1, 40, true);
        let kp = TransportKeypair::new();
        for port in [1000, 1001] {
            let addr = public_addr(3, 7, port);
            cm.add_connection(
                Location::from_address(&addr),
                addr,
                kp.public().clone(),
                false,
            );
        }
        let same_source = public_addr(3, 7, 1002);
        assert!(
            !cm.should_accept_unreachable_joiner(Location::from_address(&same_source), same_source),
            "a third connection from one source is refused"
        );
        let other_source = public_addr(3, 8, 1000);
        assert!(
            cm.should_accept_unreachable_joiner(
                Location::from_address(&other_source),
                other_source
            )
        );
        // A pending admission counts toward its source too.
        let other_again = public_addr(3, 8, 1001);
        assert!(
            cm.should_accept_unreachable_joiner(Location::from_address(&other_again), other_again)
        );
        let other_third = public_addr(3, 8, 1002);
        assert!(
            !cm.should_accept_unreachable_joiner(Location::from_address(&other_third), other_third),
            "pending admissions count toward the source bound"
        );
    }

    /// #6247: loopback peers all share one address, so the per-source bound
    /// does not apply to them (a local test network); every other limit does.
    #[test]
    fn unreachable_joiner_admission_exempts_loopback_from_the_source_bound() {
        let own = make_addr(9200);
        let cm = make_connection_manager(Some(own), 1, 40, true);
        let kp = TransportKeypair::new();
        for port in [9201, 9202, 9203] {
            let addr = make_addr(port);
            cm.add_connection(
                Location::from_address(&addr),
                addr,
                kp.public().clone(),
                false,
            );
        }
        let joiner = make_addr(9204);
        assert!(cm.should_accept_unreachable_joiner(Location::from_address(&joiner), joiner));
        assert!(
            !cm.should_accept_unreachable_joiner(Location::from_address(&own), own),
            "never admits itself"
        );
    }

    /// #6247: an address already connected or pending is refused, as in
    /// `should_accept`, so a repeated admission cannot double-count.
    #[test]
    fn unreachable_joiner_admission_refuses_a_known_address() {
        let cm = make_connection_manager(Some(make_addr(9300)), 1, 40, true);
        let kp = TransportKeypair::new();
        let connected = public_addr(4, 1, 1000);
        cm.add_connection(
            Location::from_address(&connected),
            connected,
            kp.public().clone(),
            false,
        );
        assert!(
            !cm.should_accept_unreachable_joiner(Location::from_address(&connected), connected)
        );
        let joiner = public_addr(4, 2, 1000);
        assert!(cm.should_accept_unreachable_joiner(Location::from_address(&joiner), joiner));
        assert!(
            !cm.should_accept_unreachable_joiner(Location::from_address(&joiner), joiner),
            "a pending joiner is not admitted twice"
        );
        assert_eq!(cm.get_reserved_connections(), 1);
    }

    /// #6247: refusals are counted under the bound that made them.
    #[test]
    fn unreachable_joiner_admission_counts_each_refusal_by_cause() {
        let cm = make_connection_manager(Some(make_addr(9400)), 1, 8, true);
        let kp = TransportKeypair::new();
        for i in 0..5u8 {
            let addr = public_addr(5, i + 1, 1000);
            cm.add_connection(
                Location::from_address(&addr),
                addr,
                kp.public().clone(),
                false,
            );
        }
        let known = public_addr(5, 1, 1000);
        assert!(!cm.should_accept_unreachable_joiner(Location::from_address(&known), known));
        let first = public_addr(6, 1, 1000);
        assert!(cm.should_accept_unreachable_joiner(Location::from_address(&first), first));
        let second = public_addr(6, 2, 1000);
        assert!(!cm.should_accept_unreachable_joiner(Location::from_address(&second), second));
        assert_eq!(
            cm.unreachable_joiner_counts(),
            UnreachableJoinerCounts {
                admitted: 1,
                admitted_unreachable: 1,
                admitted_rejected: 0,
                refused_known: 1,
                refused_ceiling: 1,
                refused_source: 0,
                refused_rate: 0,
            }
        );
    }

    /// #6247: IPv6 joiners are grouped by /48 for the source bound (one
    /// subscriber commonly holds a whole /48 or /56), and an IPv4-mapped IPv6
    /// address counts as its IPv4 address.
    #[test]
    fn unreachable_joiner_source_groups_ipv6_by_48_and_maps_ipv4() {
        let v6 = |s: &str| -> SocketAddr { format!("[{s}]:1000").parse().unwrap() };
        assert_eq!(
            JoinerSource::of(v6("2001:db8:1:aaaa::1")),
            JoinerSource::of(v6("2001:db8:1:bbbb::2")),
            "two /64s of one /48 are one source"
        );
        assert_ne!(
            JoinerSource::of(v6("2001:db8:1::1")),
            JoinerSource::of(v6("2001:db8:2::1")),
            "two /48s are two sources"
        );
        assert_eq!(
            JoinerSource::of(v6("::ffff:203.0.3.7")),
            JoinerSource::of(public_addr(3, 7, 1000)),
            "an IPv4-mapped address is its IPv4 source"
        );

        let cm = make_connection_manager(Some(make_addr(9500)), 1, 40, true);
        let kp = TransportKeypair::new();
        for addr in [v6("2001:db8:1:aaaa::1"), v6("2001:db8:1:bbbb::2")] {
            cm.add_connection(
                Location::from_address(&addr),
                addr,
                kp.public().clone(),
                false,
            );
        }
        let same_48 = v6("2001:db8:1:cccc::3");
        assert!(!cm.should_accept_unreachable_joiner(Location::from_address(&same_48), same_48));
        let other_48 = v6("2001:db8:2::1");
        assert!(cm.should_accept_unreachable_joiner(Location::from_address(&other_48), other_48));
        assert_eq!(cm.unreachable_joiner_counts().refused_source, 1);
    }

    /// #6247: an IPv4-mapped loopback address is loopback, so it is exempt
    /// from the per-source bound like a plain loopback address.
    #[test]
    fn unreachable_joiner_admission_treats_mapped_loopback_as_loopback() {
        let cm = make_connection_manager(Some(make_addr(9600)), 1, 40, true);
        let kp = TransportKeypair::new();
        let mapped =
            |port: u16| -> SocketAddr { format!("[::ffff:127.0.0.1]:{port}").parse().unwrap() };
        for port in [9601, 9602, 9603] {
            let addr = mapped(port);
            cm.add_connection(
                Location::from_address(&addr),
                addr,
                kp.public().clone(),
                false,
            );
        }
        let joiner = mapped(9604);
        assert!(cm.should_accept_unreachable_joiner(Location::from_address(&joiner), joiner));
    }

    /// #6247: at most `max_connections / UNREACHABLE_JOINER_ADMISSIONS_DIVISOR`
    /// admissions per window; the next window admits again.
    #[tokio::test(start_paused = true)]
    async fn unreachable_joiner_admission_is_rate_limited_per_window() {
        let cm = make_connection_manager(Some(make_addr(9700)), 1, 20, true);
        assert_eq!(
            20 / UNREACHABLE_JOINER_ADMISSIONS_DIVISOR,
            2,
            "test assumes 2"
        );
        for b in 1..=2u8 {
            let addr = public_addr(7, b, 1000);
            assert!(cm.should_accept_unreachable_joiner(Location::from_address(&addr), addr));
        }
        let third = public_addr(7, 3, 1000);
        assert!(!cm.should_accept_unreachable_joiner(Location::from_address(&third), third));
        assert_eq!(cm.unreachable_joiner_counts().refused_rate, 1);
        tokio::time::advance(UNREACHABLE_JOINER_REPORT_WINDOW + Duration::from_secs(1)).await;
        assert!(
            cm.should_accept_unreachable_joiner(Location::from_address(&third), third),
            "a new window admits again"
        );
    }

    /// #6247: a reservation older than `PENDING_RESERVATION_TTL` does not
    /// count toward the fill ceiling.
    #[tokio::test(start_paused = true)]
    async fn unreachable_joiner_admission_ignores_stale_reservations() {
        let cm = make_connection_manager(Some(make_addr(9800)), 1, 8, true);
        let kp = TransportKeypair::new();
        for i in 0..5u8 {
            let addr = public_addr(8, i + 1, 1000);
            cm.add_connection(
                Location::from_address(&addr),
                addr,
                kp.public().clone(),
                false,
            );
        }
        // Ceiling 6: five open plus this reservation reach it while it is live.
        let stale = public_addr(9, 1, 1000);
        cm.inject_reservation(stale, Location::from_address(&stale), Instant::now());
        let joiner = public_addr(9, 2, 1000);
        assert!(!cm.should_accept_unreachable_joiner(Location::from_address(&joiner), joiner));
        tokio::time::advance(PENDING_RESERVATION_TTL + Duration::from_secs(1)).await;
        assert!(
            cm.should_accept_unreachable_joiner(Location::from_address(&joiner), joiner),
            "a stale reservation still counted toward the ceiling"
        );
    }

    /// #6247: reports accumulate within the window, restart after it, and a
    /// flood of addresses cannot grow the table past its bound.
    #[tokio::test(start_paused = true)]
    async fn unreachable_joiner_reports_expire_and_stay_bounded() {
        let cm = make_connection_manager(Some(make_addr(9900)), 1, 40, true);
        let joiner = public_addr(10, 1, 1000);
        for n in 1..=UNREACHABLE_JOINER_MIN_REPORTS {
            assert_eq!(cm.record_unreachable_joiner_report(joiner), n);
        }
        tokio::time::advance(UNREACHABLE_JOINER_REPORT_WINDOW + Duration::from_secs(1)).await;
        assert_eq!(
            cm.record_unreachable_joiner_report(joiner),
            1,
            "reports older than the window are forgotten"
        );
        for i in 0..(UNREACHABLE_JOINER_MAX_TRACKED as u32 + 10) {
            let addr = SocketAddr::from((std::net::Ipv4Addr::from(0xC633_0000 + i), 1000));
            cm.record_unreachable_joiner_report(addr);
        }
        assert!(cm.unreachable_joiners.lock().reports.len() <= UNREACHABLE_JOINER_MAX_TRACKED);
    }

    /// #6247: an admission clears the joiner's reports, so a later relapse
    /// starts counting from zero.
    #[test]
    fn unreachable_joiner_admission_clears_reports() {
        let cm = make_connection_manager(Some(make_addr(9950)), 1, 40, true);
        let joiner = public_addr(11, 1, 1000);
        for _ in 0..UNREACHABLE_JOINER_MIN_REPORTS {
            cm.record_unreachable_joiner_report(joiner);
        }
        assert!(cm.should_accept_unreachable_joiner(Location::from_address(&joiner), joiner));
        assert!(
            !cm.unreachable_joiners.lock().reports.contains_key(&joiner),
            "an admission must clear the joiner's reports"
        );
        // Now a pending ring peer, so further reports are not counted at all.
        assert_eq!(cm.record_unreachable_joiner_report(joiner), 0);
    }

    /// #6247: a joiner that is already a ring peer of this node is not
    /// stranded, so its failed punches are not counted.
    #[test]
    fn unreachable_joiner_reports_skip_existing_ring_peers() {
        let cm = make_connection_manager(Some(make_addr(9960)), 1, 40, true);
        let peer = public_addr(12, 1, 1000);
        cm.add_connection(
            Location::from_address(&peer),
            peer,
            TransportKeypair::new().public().clone(),
            false,
        );
        assert_eq!(cm.record_unreachable_joiner_report(peer), 0);
        assert!(!cm.unreachable_joiners.lock().reports.contains_key(&peer));
    }

    /// #6247: the report window runs from the most recent report, so a joiner
    /// that retries every few minutes keeps accumulating.
    #[tokio::test(start_paused = true)]
    async fn unreachable_joiner_report_window_slides() {
        let cm = make_connection_manager(Some(make_addr(9970)), 1, 40, true);
        let joiner = public_addr(12, 2, 1000);
        let step = UNREACHABLE_JOINER_REPORT_WINDOW * 2 / 3;
        assert_eq!(cm.record_unreachable_joiner_report(joiner), 1);
        tokio::time::advance(step).await;
        assert_eq!(cm.record_unreachable_joiner_report(joiner), 2);
        tokio::time::advance(step).await;
        assert_eq!(
            cm.record_unreachable_joiner_report(joiner),
            3,
            "reports less than a window apart must keep counting"
        );
    }

    /// #6247: a reservation whose peer location is not recorded yet (an
    /// admission between its reservation and `record_pending_location`, or a
    /// normal-path reservation) still counts toward its source.
    #[test]
    fn unreachable_joiner_source_bound_counts_bare_reservations() {
        let cm = make_connection_manager(Some(make_addr(9980)), 1, 40, true);
        for port in [1000, 1001] {
            let addr = public_addr(12, 3, port);
            cm.inject_reservation(addr, Location::from_address(&addr), Instant::now());
        }
        let joiner = public_addr(12, 3, 1002);
        assert!(
            !cm.should_accept_unreachable_joiner(Location::from_address(&joiner), joiner),
            "two reservations from one source must fill its bound"
        );
        assert_eq!(cm.unreachable_joiner_counts().refused_source, 1);
    }

    /// #6735: one non-loopback source cannot exhaust the global fallback rate
    /// window by repeatedly admitting and dropping its own connection: it is
    /// capped at `UNREACHABLE_JOINER_PER_SOURCE` admissions per window across
    /// both causes even when its live connection count returns to zero, leaving
    /// the rest of the gateway's window open for honest sources.
    #[tokio::test(start_paused = true)]
    async fn unreachable_joiner_source_rate_cap_survives_disconnect_cycling() {
        // max_connections = 60 -> ceiling = 45, global rate_cap = 6,
        // rejected_rate_cap = 3 (> UNREACHABLE_JOINER_PER_SOURCE = 2, so the
        // per-source cap is strictly decoupled from the RepeatedRejected sub-cap).
        let cm = make_connection_manager(Some(make_addr(9985)), 1, 60, true);
        for port in [1000u16, 1001] {
            let addr = public_addr(13, 1, port);
            assert!(cm.should_accept_first_hop_fallback(
                Location::from_address(&addr),
                addr,
                FirstHopFallbackCause::RepeatedRejected,
            ));
            // Drop immediately so live + pending for this source returns to 0.
            cm.clear_pending_reservations_for(&[addr]);
            cm.location_for_peer.write().remove(&addr);
        }
        // 3rd attempt from the SAME source in the same window must be refused
        // for BOTH RepeatedRejected and UnreachableAcceptor (cross-cause source
        // accounting), even though live + pending for that source is 0.
        let third_same_source = public_addr(13, 1, 1002);
        assert!(
            !cm.should_accept_first_hop_fallback(
                Location::from_address(&third_same_source),
                third_same_source,
                FirstHopFallbackCause::RepeatedRejected,
            ),
            "one source must not burn more than UNREACHABLE_JOINER_PER_SOURCE admissions per window"
        );
        assert!(
            !cm.should_accept_first_hop_fallback(
                Location::from_address(&third_same_source),
                third_same_source,
                FirstHopFallbackCause::UnreachableAcceptor,
            ),
            "source_admissions cap must apply across both fallback causes"
        );
        assert_eq!(cm.unreachable_joiner_counts().refused_source, 2);
        // Another honest source still has room in the global rate window (2/6 used).
        let honest = public_addr(13, 2, 1000);
        assert!(cm.should_accept_first_hop_fallback(
            Location::from_address(&honest),
            honest,
            FirstHopFallbackCause::UnreachableAcceptor,
        ));
        assert_eq!(cm.unreachable_joiner_counts().admitted, 3);
        assert_eq!(cm.unreachable_joiner_counts().admitted_rejected, 2);
        assert_eq!(cm.unreachable_joiner_counts().admitted_unreachable, 1);

        // After the 10-minute window rolls over, source_admissions must be
        // cleared so the source gets a full fresh UNREACHABLE_JOINER_PER_SOURCE
        // (2) quota, not just 1 call while !window_active, and is capped again
        // on the 3rd attempt.
        tokio::time::advance(UNREACHABLE_JOINER_REPORT_WINDOW + Duration::from_secs(1)).await;
        for port in [1002u16, 1003] {
            let addr = public_addr(13, 1, port);
            assert!(
                cm.should_accept_first_hop_fallback(
                    Location::from_address(&addr),
                    addr,
                    FirstHopFallbackCause::RepeatedRejected,
                ),
                "post-rollover admission on port {port} must succeed (proves source_admissions cleared)"
            );
            cm.clear_pending_reservations_for(&[addr]);
            cm.location_for_peer.write().remove(&addr);
        }
        let rollover_third = public_addr(13, 1, 1004);
        assert!(
            !cm.should_accept_first_hop_fallback(
                Location::from_address(&rollover_third),
                rollover_third,
                FirstHopFallbackCause::RepeatedRejected,
            ),
            "3rd admission from the same source in the new window must be refused again"
        );
        assert_eq!(cm.unreachable_joiner_counts().refused_source, 3);
    }

    /// #6735: one source cycling ephemeral ports past `UNREACHABLE_JOINER_MAX_TRACKED`
    /// evicts its own oldest entries first and cannot evict an honest joiner's
    /// (or 2-peer CGNAT source's) accumulated reports; equal-count sources break
    /// ties by oldest entry timestamp, and equal-timestamp victims break ties
    /// deterministically by `SocketAddr`.
    #[tokio::test(start_paused = true)]
    async fn unreachable_joiner_reports_evict_largest_source_first() {
        let cm = make_connection_manager(Some(make_addr(9990)), 1, 40, true);
        // Two honest peers sharing one CGNAT IPv4 (count = 2 > 1) so the
        // `count > 1` comparator must genuinely choose the larger flooding
        // source over the smaller honest multi-peer source.
        let honest_a = public_addr(14, 1, 1000);
        let honest_b = public_addr(14, 1, 1001);
        assert_eq!(cm.record_unreachable_joiner_report(honest_a), 1);
        assert_eq!(cm.record_unreachable_joiner_report(honest_a), 2);
        assert_eq!(cm.record_unreachable_joiner_report(honest_b), 1);
        assert_eq!(cm.record_unreachable_joiner_report(honest_b), 2);
        tokio::time::advance(Duration::from_secs(5)).await;

        // One noisy IPv4 cycles UNREACHABLE_JOINER_MAX_TRACKED + 50 ports.
        for port in 1000u16..(1000 + UNREACHABLE_JOINER_MAX_TRACKED as u16 + 50) {
            let noisy = public_addr(14, 2, port);
            cm.record_unreachable_joiner_report(noisy);
        }
        assert!(cm.unreachable_joiners.lock().reports.len() <= UNREACHABLE_JOINER_MAX_TRACKED);
        // Both honest CGNAT peers' 2 prior reports survived, so their next reports reach 3.
        assert_eq!(
            cm.record_unreachable_joiner_report(honest_a),
            UNREACHABLE_JOINER_MIN_REPORTS,
            "port-cycling flood from a larger source must not evict a smaller multi-peer source's reports"
        );
        assert_eq!(
            cm.record_unreachable_joiner_report(honest_b),
            UNREACHABLE_JOINER_MIN_REPORTS,
            "second peer of the honest CGNAT source must also survive eviction"
        );

        // Equal-count tie-breaker: two sources with equal entry counts (512 each)
        // must evict the older source first, and within the same timestamp pick
        // the lexicographically smallest SocketAddr deterministically.
        let cm_tie = make_connection_manager(Some(make_addr(9989)), 1, 40, true);
        let half = UNREACHABLE_JOINER_MAX_TRACKED / 2;
        for port in 2000u16..(2000 + half as u16) {
            cm_tie.record_unreachable_joiner_report(public_addr(14, 3, port));
        }
        tokio::time::advance(Duration::from_secs(5)).await;
        for port in 2000u16..(2000 + half as u16) {
            cm_tie.record_unreachable_joiner_report(public_addr(14, 4, port));
        }
        tokio::time::advance(Duration::from_secs(5)).await;
        // Trigger one eviction with a fresh 3rd source: older source (14, 3)
        // must lose its lexicographically smallest equal-timestamp entry (port 2000),
        // while newer equal-count source (14, 4) loses nothing.
        cm_tie.record_unreachable_joiner_report(public_addr(14, 5, 2000));
        {
            let guard = cm_tie.unreachable_joiners.lock();
            assert!(
                !guard.reports.contains_key(&public_addr(14, 3, 2000)),
                "older equal-count source must lose its smallest equal-timestamp SocketAddr first"
            );
            assert!(
                guard.reports.contains_key(&public_addr(14, 3, 2001)),
                "non-victim entry of older equal-count source must remain"
            );
            assert!(
                guard.reports.contains_key(&public_addr(14, 4, 2000)),
                "newer equal-count source must not be evicted before the older source"
            );
        }

        // Same fair eviction across IPv6 /64s within one /48 prefix.
        let cm_v6 = make_connection_manager(Some(make_addr(9991)), 1, 40, true);
        let honest_v6: SocketAddr = "[2001:db8:a:1::1]:1000".parse().unwrap();
        assert_eq!(cm_v6.record_unreachable_joiner_report(honest_v6), 1);
        assert_eq!(cm_v6.record_unreachable_joiner_report(honest_v6), 2);
        tokio::time::advance(Duration::from_secs(5)).await;
        for subnet in 0..(UNREACHABLE_JOINER_MAX_TRACKED + 20) {
            let noisy_v6: SocketAddr = format!("[2001:db8:b:{subnet:x}::1]:1000").parse().unwrap();
            cm_v6.record_unreachable_joiner_report(noisy_v6);
        }
        assert_eq!(
            cm_v6.record_unreachable_joiner_report(honest_v6),
            UNREACHABLE_JOINER_MIN_REPORTS,
            "IPv6 /48 cycling /64s must not evict another /48's reports"
        );
    }

    /// #6735: loopback and IPv4-mapped loopback stay exempt from `source_admissions`
    /// past `UNREACHABLE_JOINER_PER_SOURCE` (so multi-node loopback sims work),
    /// while an IPv6 /48 cycling disconnects across distinct /64s is capped at 2.
    #[tokio::test(start_paused = true)]
    async fn unreachable_joiner_source_rate_cap_exempts_loopback_and_groups_ipv6_48() {
        // max_connections = 60 -> ceiling = 45, global rate_cap = 6, rejected_rate_cap = 3.
        let cm = make_connection_manager(Some(make_addr(9992)), 1, 60, true);
        for port in [1001u16, 1002, 1003] {
            let addr = make_addr(port);
            assert!(
                cm.should_accept_first_hop_fallback(
                    Location::from_address(&addr),
                    addr,
                    FirstHopFallbackCause::RepeatedRejected,
                ),
                "loopback admission #{port} must be exempt from per-source window cap"
            );
        }
        // IPv4-mapped loopback also stays exempt past UNREACHABLE_JOINER_PER_SOURCE.
        for port in [2001u16, 2002, 2003] {
            let addr: SocketAddr = format!("[::ffff:127.0.0.1]:{port}").parse().unwrap();
            assert!(
                cm.should_accept_first_hop_fallback(
                    Location::from_address(&addr),
                    addr,
                    FirstHopFallbackCause::UnreachableAcceptor,
                ),
                "IPv4-mapped loopback admission #{port} must be exempt from per-source window cap"
            );
        }

        // IPv6 /48 cycling disconnects across distinct /64s is capped at 2 per window.
        let cm_v6 = make_connection_manager(Some(make_addr(9993)), 1, 60, true);
        for s in [1u16, 2] {
            let addr: SocketAddr = format!("[2001:db8:42:{s}::1]:1000").parse().unwrap();
            assert!(cm_v6.should_accept_first_hop_fallback(
                Location::from_address(&addr),
                addr,
                FirstHopFallbackCause::RepeatedRejected,
            ));
            cm_v6.clear_pending_reservations_for(&[addr]);
            cm_v6.location_for_peer.write().remove(&addr);
        }
        let third_v6: SocketAddr = "[2001:db8:42:3::1]:1000".parse().unwrap();
        assert!(!cm_v6.should_accept_first_hop_fallback(
            Location::from_address(&third_v6),
            third_v6,
            FirstHopFallbackCause::RepeatedRejected,
        ));
        assert_eq!(cm_v6.unreachable_joiner_counts().refused_source, 1);
    }

    /// #6735: `RepeatedRejected` is capped at `(rate_cap / 2).max(1)` per
    /// window so saturation traffic cannot starve #6247 (`UnreachableAcceptor`)
    /// joiners of the shared window.
    #[tokio::test(start_paused = true)]
    async fn first_hop_fallback_reserves_half_of_rate_cap_for_unreachable_acceptors() {
        // max_connections = 40 -> global rate_cap = 4, rejected_rate_cap = 2.
        let cm = make_connection_manager(Some(make_addr(9994)), 1, 40, true);
        for i in 1u8..=2 {
            let addr = public_addr(15, i, 1000);
            assert!(cm.should_accept_first_hop_fallback(
                Location::from_address(&addr),
                addr,
                FirstHopFallbackCause::RepeatedRejected,
            ));
        }
        // 3rd RepeatedRejected from a fresh source must hit the sub-cap.
        let third_rej = public_addr(15, 3, 1000);
        assert!(!cm.should_accept_first_hop_fallback(
            Location::from_address(&third_rej),
            third_rej,
            FirstHopFallbackCause::RepeatedRejected,
        ));
        assert_eq!(cm.unreachable_joiner_counts().refused_rate, 1);

        // #6247 UnreachableAcceptor still has the remaining 2 slots of rate_cap = 4.
        for i in 4u8..=5 {
            let addr = public_addr(15, i, 1000);
            assert!(cm.should_accept_first_hop_fallback(
                Location::from_address(&addr),
                addr,
                FirstHopFallbackCause::UnreachableAcceptor,
            ));
        }
        // 5th total admission hits the global rate_cap.
        let sixth = public_addr(15, 6, 1000);
        assert!(!cm.should_accept_first_hop_fallback(
            Location::from_address(&sixth),
            sixth,
            FirstHopFallbackCause::UnreachableAcceptor,
        ));
        assert_eq!(cm.unreachable_joiner_counts().refused_rate, 2);

        // Window rollover resets rejected_admitted_in_window so the full
        // rejected_rate_cap (2) is available in the new window (not just 1 call
        // while !window_active) and the 3rd RepeatedRejected is refused again.
        tokio::time::advance(UNREACHABLE_JOINER_REPORT_WINDOW + Duration::from_secs(1)).await;
        for addr in [third_rej, public_addr(15, 7, 1000)] {
            assert!(
                cm.should_accept_first_hop_fallback(
                    Location::from_address(&addr),
                    addr,
                    FirstHopFallbackCause::RepeatedRejected,
                ),
                "post-rollover RepeatedRejected admission for {addr} must succeed"
            );
        }
        let rollover_third_rej = public_addr(15, 8, 1000);
        assert!(
            !cm.should_accept_first_hop_fallback(
                Location::from_address(&rollover_third_rej),
                rollover_third_rej,
                FirstHopFallbackCause::RepeatedRejected,
            ),
            "3rd RepeatedRejected in the new window must hit the sub-cap again"
        );
        assert_eq!(cm.unreachable_joiner_counts().refused_rate, 3);
    }

    /// Regression for the `add_connection` atomicity refactor's cap-bypass
    /// semantics (rule-review coverage-gap warning): a STALE `location_for_peer`
    /// entry with NO matching established `connections_by_location` entry (a
    /// `record_pending_location` that never became a ring connection) must NOT
    /// exempt a peer from the `max_connections` cap. Before the refactor ANY
    /// `previous_location.is_some()` skipped the cap (treating it as a net-zero
    /// relocation); now the cap is skipped only when an established entry is
    /// actually removed (`removed_established`), so a stale pending entry is a
    /// genuine net-add the cap must gate. Without the fix this add overshoots the
    /// cap to `max + 1`.
    #[test]
    fn add_connection_stale_previous_location_still_enforces_cap() {
        // Deliberately NO NnLatticeOverrideGuard: at max=3 (below the lattice
        // floor) the lattice is inactive, AND the candidate below is a FAR
        // successor (dist 0.40 >> nearest 0.10), so it is not a strictly-closer
        // lattice edge and the over-cap exception cannot admit it regardless of
        // the lattice flag state. This isolates pure cap enforcement.
        let max = 3usize;
        let own = make_addr(8600);
        let cm = make_connection_manager(Some(own), 2, max, false);
        cm.update_location(Some(Location::new(0.5)));
        let kp = TransportKeypair::new();
        // Fill the successor side to the cap; nearest established successor 0.60.
        for (i, l) in [0.60_f64, 0.70, 0.80].into_iter().enumerate() {
            cm.add_connection(
                Location::new(l),
                make_addr(8610 + i as u16),
                kp.public().clone(),
                false,
            );
        }
        assert_eq!(cm.connection_count(), max, "at the cap");

        // Register a STALE pending location for a peer that never establishes a
        // ring connection: location_for_peer gets an entry, connections_by_location
        // does not. This is the `record_pending_location`-without-establish case.
        let stale_addr = make_addr(8620);
        cm.record_pending_location(stale_addr, Location::new(0.62));
        assert_eq!(
            cm.connection_count(),
            max,
            "record_pending_location does not create an established connection"
        );

        // add_connection for that addr at capacity, to a FAR successor (0.90). Its
        // stale previous_location (0.62) has no established entry to remove, so
        // removed_established stays false and this is a genuine net-add the cap
        // must reject — NOT a cap-exempt relocation.
        let admitted =
            cm.add_connection(Location::new(0.90), stale_addr, kp.public().clone(), false);
        assert!(
            !admitted,
            "a stale previous_location must not exempt a net-add from the cap"
        );
        assert_eq!(
            cm.connection_count(),
            max,
            "cap enforced: count did not overshoot via the stale-previous-location path"
        );
    }

    /// Source-scrape pin (B1 regression guard, extended for #5827): EACH
    /// connection-lifecycle cap gate must refuse at the cap through the shared
    /// `refuses_connection_at_cap`, which carries the lattice exemption. The
    /// gates are the transient-promotion gate in `promote_existing_connection`
    /// (which `handle_connect_peer` calls for an existing connection), the
    /// outbound pre-flight check in `handle_connect_peer`, and the promotion
    /// gate in `handle_successful_connection`. Without the exemption a lattice edge is
    /// silently dropped at the cap on the real CONNECT path and mechanism 3's
    /// at-capacity displacement is inert: the exact defect the external review
    /// caught for the promotion gates (the over-max unit test passed only
    /// because it bypassed the gate), and that #5827 found still open in the
    /// pre-flight check.
    ///
    /// Each gate is checked inside its own function, between an anchor before
    /// it and its own refusal log line, so a call at one gate cannot stand in
    /// for a missing one at another. Comments (line, trailing and block) are
    /// stripped so prose or a commented-out call cannot satisfy the pin, and a
    /// bare
    /// `>= connection_manager.max_connections` cap test in code (the pre-#5827
    /// pre-flight shape) fails it outright.
    #[test]
    fn lifecycle_gates_apply_lattice_over_cap_predicate() {
        const LIFECYCLE_SRC: &str =
            include_str!("../node/network_bridge/p2p_protoc/connection_lifecycle.rs");

        /// The body of the function whose signature starts with `signature`,
        /// braces included. Panics rather than returning a wrong slice: a
        /// missing anchor or unbalanced braces fail the pin loudly.
        fn fn_body<'a>(src: &'a str, signature: &str) -> &'a str {
            let start = src
                .find(signature)
                .unwrap_or_else(|| panic!("`{signature}` not found in connection_lifecycle.rs"));
            let open = start
                + src[start..]
                    .find('{')
                    .unwrap_or_else(|| panic!("`{signature}` has no body"));
            let mut depth = 0usize;
            for (i, b) in src.as_bytes()[open..].iter().enumerate() {
                match b {
                    b'{' => depth += 1,
                    b'}' => {
                        depth -= 1;
                        if depth == 0 {
                            return &src[open..=open + i];
                        }
                    }
                    _ => {}
                }
            }
            panic!("unbalanced braces in the body of `{signature}`")
        }

        /// The text of `body` from `from` up to (not including) the first `to`
        /// after it.
        fn region<'a>(body: &'a str, from: &str, to: &str) -> &'a str {
            let start = body
                .find(from)
                .unwrap_or_else(|| panic!("gate anchor `{from}` not found in its function"));
            let len = body[start..]
                .find(to)
                .unwrap_or_else(|| panic!("gate log line `{to}` not found after `{from}`"));
            &body[start..start + len]
        }

        /// Whether `call` appears in CODE in `region`: `/* .. */` comments and
        /// everything after `//` on a line are stripped first, so a commented
        /// out call cannot satisfy the pin. (A `//` inside a string literal
        /// also cuts the line; that can only make the pin fail, never pass.)
        fn code_calls(region: &str, call: &str) -> bool {
            let mut code = String::with_capacity(region.len());
            let mut rest = region;
            while let Some(open) = rest.find("/*") {
                code.push_str(&rest[..open]);
                rest = match rest[open..].find("*/") {
                    Some(close) => &rest[open + close + 2..],
                    None => "",
                };
            }
            code.push_str(rest);
            code.lines()
                .map(|l| l.split("//").next().unwrap_or(""))
                .any(|l| l.contains(call))
        }

        const CALL: &str = "connection_manager.refuses_connection_at_cap(loc)";
        let connect_peer = fn_body(LIFECYCLE_SRC, "async fn handle_connect_peer(");
        let promote = fn_body(LIFECYCLE_SRC, "async fn promote_existing_connection(");
        let successful = fn_body(LIFECYCLE_SRC, "async fn handle_successful_connection(");
        assert!(
            // Without `self` or arguments: rustfmt may wrap before the dot or
            // after the opening paren.
            code_calls(connect_peer, ".promote_existing_connection("),
            "handle_connect_peer must promote an existing connection through \
             promote_existing_connection, which holds the transient-promotion gate"
        );
        let gates = [
            (
                "promote_existing_connection transient-promotion gate",
                region(
                    promote,
                    "connection_manager.transient_entry(peer_addr)",
                    "connect_peer: rejecting transient promotion to enforce cap",
                ),
            ),
            (
                "handle_connect_peer outbound pre-flight check (#5827)",
                region(
                    connect_peer,
                    "Pre-flight max_connections check",
                    "connect_peer: skipping connection — at max_connections",
                ),
            ),
            (
                "handle_successful_connection promotion gate",
                region(
                    successful,
                    "if promote_to_ring {",
                    "handle_successful_connection: rejecting new connection to enforce cap",
                ),
            ),
        ];
        for (gate, region) in gates {
            assert!(
                code_calls(region, CALL),
                "the {gate} must refuse at the cap through `{CALL}`"
            );
        }

        assert!(
            !code_calls(LIFECYCLE_SRC, ">= connection_manager.max_connections"),
            "a cap gate compares against max_connections without the lattice \
             exemption; route it through refuses_connection_at_cap (#5827)"
        );
    }

    /// #5827: at `max_connections` the shared cap predicate refuses an ordinary
    /// candidate but lets a strictly-closer per-side nearest lattice edge
    /// through, within the over-cap ceiling. This is the decision the outbound
    /// pre-flight check now makes.
    #[test]
    fn refuses_connection_at_cap_exempts_lattice_edges() {
        let _nn_guard = NnLatticeOverrideGuard;
        set_nn_lattice_enabled(true);
        let own = Location::new(0.5);
        let cm = make_connection_manager(Some(make_addr(8000)), 1, 4, false);
        cm.update_location(Some(own));
        let keypair = TransportKeypair::new();
        for (i, loc) in [0.4, 0.6, 0.1, 0.9].into_iter().enumerate() {
            assert!(cm.add_connection(
                Location::new(loc),
                make_addr(8001 + i as u16),
                keypair.public().clone(),
                false
            ));
        }
        assert_eq!(cm.connection_count(), 4);
        // Not a lattice edge: farther than the held successor (0.6).
        assert!(cm.refuses_connection_at_cap(Location::new(0.7)));
        // A tighter successor than 0.6: the exemption applies.
        assert!(!cm.refuses_connection_at_cap(Location::new(0.55)));
        // Below the cap nothing is refused.
        assert!(cm.prune_alive_connection(make_addr(8003)).is_some());
        assert!(!cm.refuses_connection_at_cap(Location::new(0.7)));
    }

    #[test]
    fn test_prune_nonexistent_connection() {
        let cm = make_connection_manager(Some(make_addr(8000)), 1, 10, false);

        let addr = make_addr(9999);
        let pruned_loc = cm.prune_alive_connection(addr);
        assert!(pruned_loc.is_none());
    }

    // ============ Transient connection tests ============

    #[test]
    fn test_transient_connection_registration() {
        let cm = make_connection_manager(Some(make_addr(8000)), 1, 10, false);

        let addr = make_addr(8001);
        assert_eq!(cm.transient_count(), 0);
        assert!(!cm.is_transient(addr));

        // Register transient
        assert!(cm.try_register_transient(addr, Some(Location::new(0.5))));
        assert_eq!(cm.transient_count(), 1);
        assert!(cm.is_transient(addr));
    }

    #[test]
    fn test_transient_connection_budget_enforcement() {
        // Create manager with budget of 2
        let keypair = TransportKeypair::new();
        let own_addr = make_addr(8000);
        let cm = ConnectionManager::init(
            Rate::new_per_second(1_000_000.0),
            Rate::new_per_second(1_000_000.0),
            1,
            10,
            7,
            (
                keypair.public().clone(),
                Some(own_addr),
                AtomicU64::new(u64::from_le_bytes(0.5f64.to_le_bytes())),
            ),
            false,
            2, // transient_budget = 2
            Duration::from_secs(60),
            0,
        );

        // First two should succeed
        assert!(cm.try_register_transient(make_addr(8001), None));
        assert!(cm.try_register_transient(make_addr(8002), None));
        assert_eq!(cm.transient_count(), 2);

        // Third should fail (over budget)
        assert!(!cm.try_register_transient(make_addr(8003), None));
        assert_eq!(cm.transient_count(), 2);
    }

    #[test]
    fn test_transient_connection_update_existing() {
        let cm = make_connection_manager(Some(make_addr(8000)), 1, 10, false);

        let addr = make_addr(8001);
        assert!(cm.try_register_transient(addr, None));
        assert_eq!(cm.transient_count(), 1);

        // Updating existing should succeed without incrementing count
        assert!(cm.try_register_transient(addr, Some(Location::new(0.3))));
        assert_eq!(cm.transient_count(), 1);
    }

    #[test]
    fn test_drop_transient() {
        let cm = make_connection_manager(Some(make_addr(8000)), 1, 10, false);

        let addr = make_addr(8001);
        cm.try_register_transient(addr, Some(Location::new(0.5)));
        assert_eq!(cm.transient_count(), 1);

        let entry = cm.drop_transient(addr);
        assert!(entry.is_some());
        assert_eq!(cm.transient_count(), 0);
        assert!(!cm.is_transient(addr));
    }

    #[test]
    fn test_drop_nonexistent_transient() {
        let cm = make_connection_manager(Some(make_addr(8000)), 1, 10, false);

        let entry = cm.drop_transient(make_addr(9999));
        assert!(entry.is_none());
    }

    // ============ update_location tests ============

    #[test]
    fn test_update_location() {
        let cm = make_connection_manager(None, 1, 10, false);

        // Initially no location
        cm.update_location(Some(Location::new(0.5)));
        // Location should be updated (we can't directly read it, but it shouldn't panic)
    }

    #[test]
    fn test_update_location_to_none() {
        let cm = make_connection_manager(Some(make_addr(8000)), 1, 10, false);
        cm.update_location(None);
        // Should not panic
    }

    #[test]
    fn test_update_location_preserves_existing() {
        // Issue #2773: Once a location is set, subsequent update_location calls
        // should NOT overwrite it. This ensures distance-based tie-breaker uses
        // consistent locations throughout the peer's lifetime.
        let cm = make_connection_manager(None, 1, 10, false);

        // Set initial location
        let initial_loc = Location::new(0.3);
        cm.update_location(Some(initial_loc));
        assert_eq!(cm.get_stored_location(), Some(initial_loc));

        // Try to update to different location - should be ignored
        let new_loc = Location::new(0.7);
        cm.update_location(Some(new_loc));
        assert_eq!(
            cm.get_stored_location(),
            Some(initial_loc),
            "Location should be preserved, not overwritten"
        );
    }

    // ============ try_set_own_addr tests ============

    #[test]
    fn test_try_set_own_addr_when_unset() {
        // `try_set_own_addr` on an unset `own_addr` calls
        // `network_status::set_external_address`, writing the process-global
        // `NETWORK_STATUS`. Hold the crate-wide lock so this does not race
        // `test_set_own_addr_atomic_with_network_status` or the
        // `node::network_status` tests under `cargo test` (one process, all
        // tests concurrent). See `TEST_GLOBAL_STATE_LOCK` rustdoc.
        let _global = crate::node::network_status::TEST_GLOBAL_STATE_LOCK
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let cm = make_connection_manager(None, 1, 10, false);

        let addr = make_addr(8000);
        let result = cm.try_set_own_addr(addr);
        assert!(result.is_none()); // Returns None when successfully set
        assert_eq!(cm.get_own_addr(), Some(addr));
    }

    #[test]
    fn test_try_set_own_addr_when_already_set() {
        // No `TEST_GLOBAL_STATE_LOCK` needed: `own_addr` starts `Some`, so
        // `try_set_own_addr` takes the early-return branch and never calls
        // `network_status::set_external_address` — this test does not touch
        // the process-global `NETWORK_STATUS`.
        let original_addr = make_addr(8000);
        let cm = make_connection_manager(Some(original_addr), 1, 10, false);

        let new_addr = make_addr(9000);
        let result = cm.try_set_own_addr(new_addr);
        assert_eq!(result, Some(original_addr)); // Returns existing when already set
        assert_eq!(cm.get_own_addr(), Some(original_addr)); // Unchanged
    }

    // ============ set_own_addr TOCTOU regression test (#4172) ============

    /// Regression test for issue #4172.
    ///
    /// `set_own_addr` writes two mirrored pieces of state: the `own_addr`
    /// mutex and `network_status::external_address`. PR #4129 narrowed the
    /// lock so it was released before `set_external_address` was called,
    /// making the two writes non-atomic. Two concurrent `set_own_addr(X)` /
    /// `set_own_addr(Y)` calls could then interleave so that `own_addr` ended
    /// up `Y` while `external_address` ended up `X` permanently.
    ///
    /// ## How the test detects the bug
    ///
    /// Each round spawns several threads, each calling `set_own_addr` with a
    /// distinct address. After all threads join, `set_own_addr` activity has
    /// completely ceased, so the two mirrored values MUST agree — there is
    /// no in-flight writer that could explain a difference. With the fix the
    /// last mutex holder writes both values atomically, so they always
    /// agree. With the bug (lock released before `set_external_address`) the
    /// thread that performs the globally-last `own_addr` write can differ
    /// from the thread that performs the globally-last `set_external_address`
    /// write, leaving a durable mismatch.
    ///
    /// A single round only catches the race when the final writes happen to
    /// interleave, so the test runs many rounds with a `Barrier` aligning
    /// thread starts to maximize contention. With the bug present this
    /// diverges reliably (empirically within ~100 rounds); the assertion
    /// below is exact (`==`), never probabilistic — the fixed code passes
    /// every round.
    #[test]
    fn test_set_own_addr_atomic_with_network_status() {
        use std::sync::{Arc as StdArc, Barrier};

        // GLOBAL-STATE CONTRACT: this test reads and writes the process-global
        // `network_status::external_address` (via `set_own_addr`). Under
        // `cargo test` — the project's documented pre-commit command (see
        // AGENTS.md) — the whole lib-test binary runs in ONE process with
        // tests executing concurrently, so any other test touching that
        // global races this one's `assert_eq!`. (CI's `cargo nextest` masks
        // the race with per-process isolation; `cargo test` does not.)
        //
        // Other writers of this global — `connection_manager`'s
        // `test_try_set_own_addr_*` tests and every `node::network_status`
        // test — take the crate-wide `TEST_GLOBAL_STATE_LOCK`, which this test
        // holds for its entire body. Tests that only need routing to know
        // their address (resync/eviction tests in `node.rs`, `ring.rs`,
        // `node/op_state_manager.rs`) do NOT write the global at all: they use
        // `ConnectionManager::set_own_addr_local_for_test`, so they cannot race
        // this assertion. `test_no_test_calls_global_set_own_addr` pins that.
        // (Before #4918 those tests used the mirroring `set_own_addr` without
        // the lock and flaked this test ~1 run in 3 under `cargo test`.)
        //
        // `network_status::set_external_address` is a no-op until `init()` has
        // run. `init()` is idempotent-overwrite (installs the tracker on the
        // first call, overwrites it in place on later calls), so this is safe
        // even if another test already initialized the global.
        let _global = crate::node::network_status::TEST_GLOBAL_STATE_LOCK
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        crate::node::network_status::init(0, HashSet::new(), "test".to_string());

        // Use a single ConnectionManager across all rounds: the bug is a
        // durable inconsistency, so any round that diverges fails the test.
        let cm = StdArc::new(make_connection_manager(None, 1, 10, false));

        const ROUNDS: u32 = 4_000;
        const THREADS: u16 = 8;

        // Collect the first divergence (if any) instead of asserting inside
        // the loop. Panicking while `_global` is held would poison
        // `TEST_GLOBAL_STATE_LOCK` and cascade `PoisonError`s into every
        // other test that shares it; instead we record the failure, drop the
        // guard, then assert. The check itself is unchanged — exact equality
        // of the two mirrors after all writers for the round have joined.
        let mut divergence: Option<String> = None;
        for round in 0..ROUNDS {
            let barrier = StdArc::new(Barrier::new(THREADS as usize));
            let mut handles = Vec::with_capacity(THREADS as usize);
            for i in 0..THREADS {
                let cm = StdArc::clone(&cm);
                let barrier = StdArc::clone(&barrier);
                // Distinct port per (round, thread) so each call writes a
                // unique value and a mismatch is unambiguous.
                let port = 20_000u16.wrapping_add((round as u16) << 3).wrapping_add(i);
                let addr = make_addr(port);
                handles.push(std::thread::spawn(move || {
                    // Align starts so the threads' critical sections overlap.
                    barrier.wait();
                    // GLOBAL-ADDR-WRITE-OK: this test IS the mirror's
                    // atomicity regression test, and its body holds
                    // TEST_GLOBAL_STATE_LOCK throughout (#4918).
                    cm.set_own_addr(addr);
                }));
            }
            for h in handles {
                h.join().expect("set_own_addr thread panicked");
            }

            // All writers have finished: the two mirrors MUST agree on
            // whichever writer won the race.
            let own = cm.get_own_addr();
            let external = crate::node::network_status::external_address();
            if own.is_none() {
                divergence = Some(format!(
                    "round {round}: own_addr unset after concurrent writes"
                ));
                break;
            }
            if own != external {
                divergence = Some(format!(
                    "round {round}: own_addr ({own:?}) and \
                     network_status::external_address ({external:?}) diverged — \
                     set_own_addr is not atomic (#4172)"
                ));
                break;
            }
        }

        // Release the shared global-state lock before asserting so a failure
        // does not poison it for other tests.
        drop(_global);
        if let Some(msg) = divergence {
            panic!("{msg}");
        }
    }

    /// Every production write of `own_addr` must also update the telemetry
    /// address cell, or telemetry from that node keeps the old (listener)
    /// address in its peer id. Covers all three writers: `try_set_own_addr`
    /// (first learn), `set_own_addr` (explicit change) and
    /// `apply_observed_address` (the path a peer normally learns its address
    /// on). Dropping the cell write from any one of them fails this test.
    #[test]
    fn every_own_addr_write_updates_the_telemetry_cell() {
        let first: SocketAddr = "203.0.113.7:41000".parse().unwrap();
        let changed: SocketAddr = "198.51.100.9:42000".parse().unwrap();
        let observed: SocketAddr = "192.0.2.33:43000".parse().unwrap();

        let cm = make_connection_manager(None, 1, 10, false);
        assert_eq!(*cm.telemetry_learned_addr.read(), None);
        {
            let _global = crate::node::network_status::TEST_GLOBAL_STATE_LOCK
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            cm.try_set_own_addr(first);
            assert_eq!(*cm.telemetry_learned_addr.read(), Some(first));
            // GLOBAL-ADDR-WRITE-OK: holds TEST_GLOBAL_STATE_LOCK (#4918).
            cm.set_own_addr(changed);
            assert_eq!(*cm.telemetry_learned_addr.read(), Some(changed));
        }
        assert!(matches!(
            observe(&cm, observed),
            ObservedAddrOutcome::Applied { .. }
        ));
        assert_eq!(*cm.telemetry_learned_addr.read(), Some(observed));
    }

    /// Guard for #4918: tests that only need routing to know their address
    /// must NOT call the mirroring [`ConnectionManager::set_own_addr`], which
    /// writes the process-global `network_status::external_address` and races
    /// `test_set_own_addr_atomic_with_network_status` unless serialized by
    /// `TEST_GLOBAL_STATE_LOCK`.
    ///
    /// This is a SOURCE-SCRAPE guard on purpose. The race only manifests under
    /// `cargo test`'s shared-process model; CI's `cargo nextest` gives every
    /// test its own process and masks it. A behavioural test therefore could
    /// not catch a regression in CI — but this scrape runs deterministically
    /// under both runners, so it does.
    ///
    /// It walks the WHOLE crate source and checks each call site individually.
    /// Neither a fixed file list nor a per-file allowlist is enough: both are
    /// the same "remember to update it" fragility this fix exists to remove.
    /// The caller inventory for this bug was wrong three times running (5 sites,
    /// then 7, then 9 — the last two found by review), and the two files that
    /// legitimately write the global both contain test modules, so exempting
    /// them wholesale would let the identical race back in. Every call site
    /// must therefore carry an explicit [`MARKER`] annotation justifying it.
    #[test]
    fn test_no_test_calls_global_set_own_addr() {
        use std::path::Path;

        // Built at runtime so this file's own source does not contain the
        // literal being searched for (which would match the guard itself).
        let bare = format!(".set_own_addr{}", "(");
        let bare_observed = format!(".apply_observed_address{}", "(");
        // An annotation on the call line, or anywhere in the comment block
        // immediately above it, marks a write to the process-global mirror as
        // deliberate and justified. The whole block is searched so a
        // multi-line justification can lead with the marker and still read
        // naturally.
        const MARKER: &str = "GLOBAL-ADDR-WRITE-OK";

        fn visit(dir: &Path, out: &mut Vec<(String, usize, String)>, bare: &[&str]) {
            let entries = std::fs::read_dir(dir).expect("read crate source dir");
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    visit(&path, out, bare);
                } else if path.extension().is_some_and(|e| e == "rs") {
                    let src = std::fs::read_to_string(&path).expect("read source file");
                    let lines: Vec<&str> = src.lines().collect();
                    for (i, line) in lines.iter().enumerate() {
                        if !bare.iter().any(|b| line.contains(b)) {
                            continue;
                        }
                        // Walk back over the contiguous comment block directly
                        // above the call, stopping at the first non-comment
                        // line so a marker on an unrelated earlier statement
                        // cannot vouch for this one.
                        let annotated = line.contains(MARKER)
                            || lines[..i]
                                .iter()
                                .rev()
                                .take_while(|l| l.trim_start().starts_with("//"))
                                .any(|l| l.contains(MARKER));
                        if !annotated {
                            out.push((
                                path.to_string_lossy().replace('\\', "/"),
                                i + 1,
                                line.trim().to_string(),
                            ));
                        }
                    }
                }
            }
        }

        let src_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut unannotated = Vec::new();
        visit(&src_root, &mut unannotated, &[&bare, &bare_observed]);

        assert!(
            unannotated.is_empty(),
            "unannotated calls to the mirroring `set_own_addr`, which writes \
             the process-global external_address and races \
             test_set_own_addr_atomic_with_network_status under `cargo test`: \
             {unannotated:#?}\nFor a test that only needs routing to know the \
             address, use `set_own_addr_local_for_test`. If the global mirror \
             is genuinely required, hold TEST_GLOBAL_STATE_LOCK (or be \
             production code) and annotate the line with `{MARKER}` plus a \
             reason. See #4918."
        );

        // The migrated files must still SET an address, so a future edit
        // cannot quietly drop address-setting and pass vacuously.
        for name in [
            "node.rs",
            "ring.rs",
            "node/op_state_manager.rs",
            "operations/update/op_ctx_task.rs",
        ] {
            let src = std::fs::read_to_string(src_root.join(name)).expect("read migrated file");
            assert!(
                src.contains(".set_own_addr_local_for_test("),
                "{name} should set own address via set_own_addr_local_for_test \
                 (see #4918)"
            );
        }
    }

    // ============ routing tests ============

    #[test]
    fn test_routing_empty_connections() {
        let cm = make_connection_manager(Some(make_addr(8000)), 1, 10, false);
        let router = Router::new(&[]);

        let empty_set: HashSet<SocketAddr> = HashSet::new();
        let result = cm.routing(Location::new(0.5), None, &empty_set, &router);
        assert!(result.is_none());
    }

    #[test]
    fn test_routing_with_connections() {
        let cm = make_connection_manager(Some(make_addr(8000)), 1, 10, false);
        let keypair = TransportKeypair::new();
        let router = Router::new(&[]);

        // Add a connection
        let addr = make_addr(8001);
        let loc = Location::new(0.5);
        cm.add_connection(loc, addr, keypair.public().clone(), false);

        let empty_set: HashSet<SocketAddr> = HashSet::new();
        let result = cm.routing(Location::new(0.5), None, &empty_set, &router);
        assert!(result.is_some());
    }

    #[test]
    fn test_routing_skips_requester() {
        let cm = make_connection_manager(Some(make_addr(8000)), 1, 10, false);
        let keypair = TransportKeypair::new();
        let router = Router::new(&[]);

        let addr = make_addr(8001);
        let loc = Location::new(0.5);
        cm.add_connection(loc, addr, keypair.public().clone(), false);

        // Request from the same address should not route back to itself
        let empty_set: HashSet<SocketAddr> = HashSet::new();
        let result = cm.routing(Location::new(0.5), Some(addr), &empty_set, &router);
        assert!(result.is_none());
    }

    #[test]
    fn test_routing_skips_skip_list() {
        let cm = make_connection_manager(Some(make_addr(8000)), 1, 10, false);
        let keypair = TransportKeypair::new();
        let router = Router::new(&[]);

        let addr = make_addr(8001);
        let loc = Location::new(0.5);
        cm.add_connection(loc, addr, keypair.public().clone(), false);

        // Put peer in skip list
        let mut skip_list = HashSet::new();
        skip_list.insert(addr);

        let result = cm.routing(Location::new(0.5), None, &skip_list, &router);
        assert!(result.is_none());
    }

    #[test]
    fn test_routing_skips_transient() {
        let cm = make_connection_manager(Some(make_addr(8000)), 1, 10, false);
        let keypair = TransportKeypair::new();
        let router = Router::new(&[]);

        let addr = make_addr(8001);
        let loc = Location::new(0.5);
        cm.add_connection(loc, addr, keypair.public().clone(), false);

        // Mark as transient
        cm.try_register_transient(addr, Some(loc));

        let empty_set: HashSet<SocketAddr> = HashSet::new();
        let result = cm.routing(Location::new(0.5), None, &empty_set, &router);
        assert!(result.is_none());
    }

    // ============ Self-routing prevention tests ============
    //
    // These tests prevent regression of self-routing bugs that caused infinite loops
    // and network congestion. The bugs manifested in several ways:
    //
    // - #1806: Nodes routing messages back to themselves, creating routing loops
    // - #1786: Connection state inconsistency when a node appeared in its own peer list
    // - #1781: PUT operations failing due to self-connections in the routing path
    // - #1827: Gateway nodes incorrectly routing to themselves under high load
    //
    // The fix involves multiple defense layers:
    // 1. should_accept() rejects connection attempts from own address
    // 2. add_connection() refuses own_addr cleanly in both debug and release builds
    // 3. routing_candidates() filters out the requester to prevent echo routing

    /// Test that add_connection rejects own address cleanly in all builds
    ///
    /// **Bug scenario prevented (#1806, #1781, #1827):**
    /// A node could accidentally add itself to its own connection list, typically
    /// when processing connection messages with incorrectly resolved addresses.
    /// This caused infinite routing loops where a node would route to itself,
    /// then route again to itself, consuming CPU and blocking real operations.
    ///
    /// `add_connection` rejects a connection matching `own_addr` cleanly in
    /// both debug and release builds (returning `false` without panicking or
    /// inserting a ring entry).
    #[test]
    fn test_add_connection_rejects_own_address() {
        let own_addr = make_addr(8000);
        let cm = make_connection_manager(Some(own_addr), 1, 10, false);
        let keypair = TransportKeypair::new();
        let own_loc = Location::new(0.5);

        assert!(
            !cm.add_connection(own_loc, own_addr, keypair.public().clone(), false),
            "add_connection must refuse own_addr cleanly"
        );
        assert_eq!(cm.connection_count(), 0);
    }

    /// Test that routing_candidates() respects requester parameter
    ///
    /// **Bug scenario prevented (#1806, #1786):**
    /// When processing a routing request, if the node sent the response back
    /// to the original requester as a "next hop", this created echo patterns
    /// where messages bounced between two nodes indefinitely. The requester
    /// parameter ensures we never route back to whoever sent us the request.
    ///
    /// **How the original bug manifested:**
    /// Node A sends GET to Node B. Node B, when selecting routing candidates,
    /// would sometimes select Node A as the best candidate (if A was close to
    /// the target location). This caused the GET to bounce back to A, which
    /// would send it back to B, creating a ping-pong loop.
    #[test]
    fn test_routing_candidates_respects_requester() {
        let own_addr = make_addr(8000);
        let cm = make_connection_manager(Some(own_addr), 1, 10, false);
        let keypair = TransportKeypair::new();

        // Add several peers
        let requester_addr = make_addr(8001);
        let requester_loc = Location::new(0.3);
        cm.add_connection(
            requester_loc,
            requester_addr,
            keypair.public().clone(),
            false,
        );

        let peer2_addr = make_addr(8002);
        let peer2_loc = Location::new(0.5);
        cm.add_connection(peer2_loc, peer2_addr, keypair.public().clone(), false);

        let peer3_addr = make_addr(8003);
        let peer3_loc = Location::new(0.7);
        cm.add_connection(peer3_loc, peer3_addr, keypair.public().clone(), false);

        // Get routing candidates with requester specified
        let empty_set: HashSet<SocketAddr> = HashSet::new();
        let target = Location::new(0.5);
        let candidates = cm.routing_candidates(target, Some(requester_addr), &empty_set, true);

        // Should have 2 candidates (excluding requester)
        assert_eq!(
            candidates.len(),
            2,
            "routing_candidates should exclude requester"
        );

        // Verify requester is not in candidates
        for peer in &candidates {
            let addr = peer.socket_addr().expect("Peer should have address");
            assert_ne!(
                addr, requester_addr,
                "routing_candidates must not include requester address"
            );
        }

        // Verify other peers are included
        let addrs: HashSet<SocketAddr> =
            candidates.iter().filter_map(|p| p.socket_addr()).collect();
        assert!(addrs.contains(&peer2_addr));
        assert!(addrs.contains(&peer3_addr));
    }

    /// Test that should_accept rejects self-connection with IPv6 addresses
    ///
    /// **Bug scenario prevented (#1806, #1786):**
    /// Self-connection rejection must work regardless of address format.
    /// Early implementations only checked IPv4 addresses, allowing IPv6
    /// loopback connections to create self-loops.
    ///
    /// This test extends `rejects_self_connection` to cover IPv6 addresses.
    #[test]
    fn test_should_accept_rejects_own_addr_ipv6() {
        let keypair = TransportKeypair::new();

        // Test with IPv6 loopback
        let ipv6_addr: SocketAddr = "[::1]:8000".parse().unwrap();
        let cm = ConnectionManager::init(
            Rate::new_per_second(1_000_000.0),
            Rate::new_per_second(1_000_000.0),
            1,
            10,
            7,
            (
                keypair.public().clone(),
                Some(ipv6_addr),
                AtomicU64::new(u64::from_le_bytes(0.5f64.to_le_bytes())),
            ),
            false,
            10,
            Duration::from_secs(60),
            0,
        );

        assert_eq!(cm.get_own_addr(), Some(ipv6_addr));
        let location = Location::new(0.5);
        let accepted = cm.should_accept(location, ipv6_addr);
        assert!(
            !accepted,
            "should_accept must reject self-connection for IPv6 addresses"
        );

        // Verify different address is accepted
        let other_addr: SocketAddr = "[::1]:8001".parse().unwrap();
        let accepted_other = cm.should_accept(location, other_addr);
        assert!(
            accepted_other,
            "should_accept must accept connection from different IPv6 address"
        );
    }

    // ============ get_connections_by_location tests ============

    #[test]
    fn test_get_connections_by_location() {
        let cm = make_connection_manager(Some(make_addr(8000)), 1, 10, false);
        let keypair = TransportKeypair::new();

        let addr1 = make_addr(8001);
        let addr2 = make_addr(8002);
        let loc1 = Location::new(0.3);
        let loc2 = Location::new(0.7);

        cm.add_connection(loc1, addr1, keypair.public().clone(), false);
        cm.add_connection(loc2, addr2, keypair.public().clone(), false);

        let connections = cm.get_connections_by_location();
        assert_eq!(connections.len(), 2);
        assert!(connections.contains_key(&loc1));
        assert!(connections.contains_key(&loc2));
    }

    // ============ has_connection_or_pending tests ============

    #[test]
    fn test_has_connection_or_pending() {
        let cm = make_connection_manager(Some(make_addr(8000)), 1, 10, false);
        let keypair = TransportKeypair::new();

        let addr = make_addr(8001);
        let loc = Location::new(0.5);

        assert!(!cm.has_connection_or_pending(addr));

        // After accepting (but not adding), should be pending
        cm.should_accept(loc, addr);
        assert!(cm.has_connection_or_pending(addr));

        // After adding, should still return true
        cm.add_connection(loc, addr, keypair.public().clone(), true);
        assert!(cm.has_connection_or_pending(addr));
    }

    // ============ record_pending_location tests ============

    #[test]
    fn test_record_pending_location() {
        let cm = make_connection_manager(Some(make_addr(8000)), 1, 10, false);

        let addr = make_addr(8001);
        let loc = Location::new(0.5);

        cm.record_pending_location(addr, loc);

        // Location should be recorded
        assert!(cm.location_for_peer.read().contains_key(&addr));
    }

    #[test]
    fn test_record_pending_location_already_exists() {
        let cm = make_connection_manager(Some(make_addr(8000)), 1, 10, false);

        let addr = make_addr(8001);
        let loc1 = Location::new(0.5);
        let loc2 = Location::new(0.7);

        cm.record_pending_location(addr, loc1);
        cm.record_pending_location(addr, loc2);

        // Should keep original location
        let locations = cm.location_for_peer.read();
        assert_eq!(locations.get(&addr), Some(&loc1));
    }

    #[test]
    fn test_peer_addr_returns_address_when_joined() {
        let addr = make_addr(8000);
        let cm = make_connection_manager(Some(addr), 5, 20, false);

        let result = cm.peer_addr();
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), addr);
    }

    #[test]
    fn test_peer_addr_returns_error_when_not_joined() {
        let cm = make_connection_manager(None, 5, 20, false);

        let result = cm.peer_addr();
        assert!(result.is_err());
        assert!(matches!(result, Err(super::RingError::PeerNotJoined)));
    }

    #[test]
    fn test_peer_addr_is_consistent_with_get_own_addr() {
        // When get_own_addr returns Some, peer_addr should return Ok with same value
        let addr = make_addr(9000);
        let cm = make_connection_manager(Some(addr), 5, 20, false);
        assert_eq!(cm.get_own_addr(), Some(addr));
        assert_eq!(cm.peer_addr().unwrap(), addr);

        // When get_own_addr returns None, peer_addr should return Err
        let cm_no_addr = make_connection_manager(None, 5, 20, false);
        assert_eq!(cm_no_addr.get_own_addr(), None);
        assert!(cm_no_addr.peer_addr().is_err());
    }

    // ============ pending_reservations TTL tests ============

    #[test]
    fn test_stale_pending_reservations_are_cleaned_up() {
        let cm = make_connection_manager(Some(make_addr(8000)), 5, 20, false);

        let addr1 = make_addr(8001);
        let addr2 = make_addr(8002);
        let loc1 = Location::new(0.1);
        let loc2 = Location::new(0.2);

        // Create reservations via should_accept
        assert!(cm.should_accept(loc1, addr1));
        assert!(cm.should_accept(loc2, addr2));
        assert_eq!(cm.get_reserved_connections(), 2);

        // Cleanup should remove nothing when entries are fresh
        let removed = cm.cleanup_stale_reservations();
        assert_eq!(removed, 0);
        assert_eq!(cm.get_reserved_connections(), 2);

        // Backdate one entry to simulate expiration
        {
            let mut pending = cm.pending_reservations.write();
            if let Some(entry) = pending.get_mut(&addr1) {
                entry.1 = Instant::now() - Duration::from_secs(120);
            }
        }

        // Cleanup should remove only the stale entry
        let removed = cm.cleanup_stale_reservations();
        assert_eq!(removed, 1);
        assert_eq!(cm.get_reserved_connections(), 1);
        assert!(!cm.has_connection_or_pending(addr1));
        assert!(cm.has_connection_or_pending(addr2));
    }

    #[test]
    fn test_has_connection_or_pending_ignores_expired_reservation() {
        let cm = make_connection_manager(Some(make_addr(8000)), 5, 20, false);
        let addr = make_addr(8001);
        let loc = Location::new(0.1);

        // Create a reservation via should_accept
        assert!(cm.should_accept(loc, addr));
        assert!(cm.has_connection_or_pending(addr));

        // Backdate the reservation to simulate expiration
        {
            let mut pending = cm.pending_reservations.write();
            if let Some(entry) = pending.get_mut(&addr) {
                entry.1 = Instant::now() - Duration::from_secs(120);
            }
        }

        // Expired reservation should be invisible
        assert!(
            !cm.has_connection_or_pending(addr),
            "has_connection_or_pending should ignore expired reservations"
        );
    }

    #[test]
    fn test_has_connection_or_pending_sees_fresh_reservation() {
        let cm = make_connection_manager(Some(make_addr(8000)), 5, 20, false);
        let addr = make_addr(8001);
        let loc = Location::new(0.1);

        assert!(cm.should_accept(loc, addr));
        assert!(
            cm.has_connection_or_pending(addr),
            "has_connection_or_pending should see fresh reservations"
        );
    }

    /// Regression test for #3319: when a peer has 0 connections and all gateways
    /// appear "connected/pending" due to stale reservations, clear_pending_reservations_for
    /// must make them retryable immediately.
    #[test]
    fn test_clear_pending_reservations_for_unblocks_gateways() {
        let cm = make_connection_manager(Some(make_addr(8000)), 5, 20, false);

        let gw1_addr = make_addr(31337);
        let gw2_addr = make_addr(31338);
        let other_addr = make_addr(9001);
        let gw1_loc = Location::new(0.5);
        let gw2_loc = Location::new(0.7);
        let other_loc = Location::new(0.3);

        // Simulate failed join_ring_request creating pending reservations
        assert!(cm.should_accept(gw1_loc, gw1_addr));
        assert!(cm.should_accept(gw2_loc, gw2_addr));
        assert!(cm.should_accept(other_loc, other_addr));
        assert_eq!(cm.get_reserved_connections(), 3);

        // All three appear as "connected/pending"
        assert!(cm.has_connection_or_pending(gw1_addr));
        assert!(cm.has_connection_or_pending(gw2_addr));
        assert!(cm.has_connection_or_pending(other_addr));

        // Clear only the gateway addresses
        cm.clear_pending_reservations_for(&[gw1_addr, gw2_addr]);

        // Gateways are now retryable
        assert!(
            !cm.has_connection_or_pending(gw1_addr),
            "gateway 1 should be retryable after clearing"
        );
        assert!(
            !cm.has_connection_or_pending(gw2_addr),
            "gateway 2 should be retryable after clearing"
        );
        // Non-gateway reservation should be untouched
        assert!(
            cm.has_connection_or_pending(other_addr),
            "non-gateway reservation should not be affected"
        );
        assert_eq!(cm.get_reserved_connections(), 1);
    }

    #[test]
    fn test_clear_pending_reservations_for_empty_list() {
        let cm = make_connection_manager(Some(make_addr(8000)), 5, 20, false);
        let addr = make_addr(31337);
        let loc = Location::new(0.5);

        assert!(cm.should_accept(loc, addr));
        assert_eq!(cm.get_reserved_connections(), 1);

        // Clearing with an empty list should be a no-op
        cm.clear_pending_reservations_for(&[]);
        assert_eq!(cm.get_reserved_connections(), 1);
        assert!(cm.has_connection_or_pending(addr));
    }

    #[test]
    fn test_clear_pending_reservations_for_unknown_addrs() {
        let cm = make_connection_manager(Some(make_addr(8000)), 5, 20, false);
        let addr = make_addr(31337);
        let loc = Location::new(0.5);

        assert!(cm.should_accept(loc, addr));
        assert_eq!(cm.get_reserved_connections(), 1);

        // Clearing unknown addresses should be a no-op
        let unknown = make_addr(9999);
        cm.clear_pending_reservations_for(&[unknown]);
        assert_eq!(cm.get_reserved_connections(), 1);
        assert!(cm.has_connection_or_pending(addr));
    }

    #[test]
    fn test_has_connection_or_pending_always_sees_established() {
        let cm = make_connection_manager(Some(make_addr(8000)), 5, 20, false);
        let keypair = TransportKeypair::new();
        let addr = make_addr(8001);
        let loc = Location::new(0.1);

        // Add an established connection
        cm.add_connection(loc, addr, keypair.public().clone(), false);
        assert!(
            cm.has_connection_or_pending(addr),
            "has_connection_or_pending should always see established connections"
        );
    }

    #[test]
    fn test_has_connection_or_pending_ttl_boundary() {
        let cm = make_connection_manager(Some(make_addr(8000)), 5, 20, false);
        let addr = make_addr(8001);
        assert!(cm.should_accept(Location::new(0.1), addr));

        age_reservation(&cm, addr, PENDING_RESERVATION_TTL - Duration::from_secs(1));
        assert!(cm.has_connection_or_pending(addr));

        age_reservation(&cm, addr, PENDING_RESERVATION_TTL + Duration::from_secs(1));
        assert!(!cm.has_connection_or_pending(addr));
    }

    #[test]
    fn test_re_reservation_after_expiry() {
        let cm = make_connection_manager(Some(make_addr(8000)), 5, 20, false);
        let addr = make_addr(8001);
        let loc = Location::new(0.1);

        assert!(cm.should_accept(loc, addr));
        assert!(cm.has_connection_or_pending(addr));

        age_reservation(&cm, addr, Duration::from_secs(120));
        assert!(!cm.has_connection_or_pending(addr));

        assert!(cm.should_accept(loc, addr));
        assert!(cm.has_connection_or_pending(addr));
    }

    #[test]
    fn test_cleanup_frees_slots_for_new_connections() {
        let cm = make_connection_manager(Some(make_addr(8000)), 2, 3, false);
        let addr1 = make_addr(8001);
        let addr2 = make_addr(8002);
        let addr3 = make_addr(8003);

        assert!(cm.should_accept(Location::new(0.1), addr1));
        assert!(cm.should_accept(Location::new(0.2), addr2));

        age_reservation(&cm, addr1, Duration::from_secs(120));
        assert_eq!(cm.cleanup_stale_reservations(), 1);

        assert!(cm.should_accept(Location::new(0.3), addr3));
    }

    // ============ Admission control tests ============

    #[test]
    fn test_admission_control_gateway_limit() {
        let cm = make_connection_manager(Some(make_addr(8000)), 5, 20, true);

        // Gateway should have max_concurrent_connects = MAX_CONCURRENT_GATEWAY_CONNECTS
        let mut guards = Vec::new();
        for _ in 0..MAX_CONCURRENT_GATEWAY_CONNECTS {
            let guard = cm.try_admit_connect();
            assert!(guard.is_some(), "should admit within limit");
            guards.push(guard.unwrap());
        }
        assert!(
            cm.try_admit_connect().is_none(),
            "should reject when at capacity"
        );
    }

    #[test]
    fn test_admission_control_release_frees_slot() {
        let cm = make_connection_manager(Some(make_addr(8000)), 5, 20, true);

        // Fill up all slots
        let mut guards = Vec::new();
        for _ in 0..MAX_CONCURRENT_GATEWAY_CONNECTS {
            guards.push(cm.try_admit_connect().unwrap());
        }
        assert!(cm.try_admit_connect().is_none());

        // Release one slot by dropping the guard
        guards.pop();
        assert!(
            cm.try_admit_connect().is_some(),
            "should admit after release"
        );
    }

    #[test]
    fn test_admission_control_non_gateway_unlimited() {
        let cm = make_connection_manager(Some(make_addr(8000)), 5, 20, false);

        // Non-gateway should have unlimited admission — hold guards to keep slots occupied
        let guards: Vec<_> = (0..100)
            .map(|_| {
                cm.try_admit_connect()
                    .expect("non-gateway should always admit")
            })
            .collect();
        assert_eq!(guards.len(), 100);
    }

    #[test]
    fn test_admission_guard_explicit_release() {
        let cm = make_connection_manager(Some(make_addr(8000)), 5, 20, true);

        let guard = cm.try_admit_connect().unwrap();
        assert_eq!(cm.connect_in_flight.load(Ordering::SeqCst), 1);

        // Explicit release
        guard.release();
        assert_eq!(cm.connect_in_flight.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn test_admission_guard_drop_release() {
        let cm = make_connection_manager(Some(make_addr(8000)), 5, 20, true);

        {
            let _guard = cm.try_admit_connect().unwrap();
            assert_eq!(cm.connect_in_flight.load(Ordering::SeqCst), 1);
        }
        // Guard dropped, slot should be released
        assert_eq!(cm.connect_in_flight.load(Ordering::SeqCst), 0);
    }

    // ============ Phantom location_for_peer cleanup tests (#3088) ============

    /// Regression test for #3088: When open > 0, should_accept inserts into both
    /// pending_reservations and location_for_peer. If the CONNECT times out and only
    /// the reservation is cleaned, a phantom location_for_peer entry remains, causing
    /// has_connection_or_pending to permanently return true for that address.
    #[test]
    fn test_cleanup_removes_orphaned_location_for_peer() {
        let cm = make_connection_manager(Some(make_addr(8000)), 5, 20, false);
        let keypair = TransportKeypair::new();
        let existing_addr = make_addr(8001);
        let phantom_addr = make_addr(8002);
        let phantom_loc = Location::new(0.5);

        // Establish one real connection so open > 0
        cm.add_connection(
            Location::new(0.1),
            existing_addr,
            keypair.public().clone(),
            false,
        );
        assert_eq!(cm.connection_count(), 1);

        // should_accept with open > 0 calls record_pending_location,
        // creating entries in both pending_reservations and location_for_peer
        assert!(cm.should_accept(phantom_loc, phantom_addr));
        assert!(cm.has_connection_or_pending(phantom_addr));

        // Simulate what happens when a CONNECT times out: the pending reservation
        // expires but location_for_peer is not cleaned (the bug)
        age_reservation(&cm, phantom_addr, Duration::from_secs(120));

        // Before the fix, has_connection_or_pending would still return true
        // because location_for_peer still has the entry
        assert!(
            cm.location_for_peer.read().contains_key(&phantom_addr),
            "phantom entry should exist in location_for_peer"
        );

        // cleanup_stale_reservations should now also clean the orphaned location
        let removed = cm.cleanup_stale_reservations();
        assert_eq!(
            removed, 2,
            "should remove exactly 1 stale reservation + 1 orphaned location"
        );

        assert!(
            !cm.location_for_peer.read().contains_key(&phantom_addr),
            "phantom location_for_peer entry should be removed"
        );
        assert!(
            !cm.has_connection_or_pending(phantom_addr),
            "has_connection_or_pending should return false after cleanup"
        );

        // The established connection should be untouched
        assert!(cm.has_connection_or_pending(existing_addr));
        assert_eq!(cm.connection_count(), 1);
    }

    /// Regression test for #3244: has_connection_or_pending should return false for
    /// orphaned location_for_peer entries IMMEDIATELY — without waiting for
    /// cleanup_stale_reservations to run. The previous behavior caused the bootstrap
    /// loop to stall for up to 65 seconds because it thought all gateways were
    /// "connected/pending" when they actually had only stale location_for_peer entries.
    #[test]
    fn test_has_connection_or_pending_ignores_orphaned_location() {
        let cm = make_connection_manager(Some(make_addr(8000)), 5, 20, false);
        let keypair = TransportKeypair::new();
        let existing_addr = make_addr(8001);
        let orphan_addr = make_addr(8002);
        let orphan_loc = Location::new(0.5);

        // Establish one real connection so open > 0
        cm.add_connection(
            Location::new(0.1),
            existing_addr,
            keypair.public().clone(),
            false,
        );

        // should_accept with open > 0 creates entries in both data structures
        assert!(cm.should_accept(orphan_loc, orphan_addr));

        // Expire the pending reservation (simulates connect timeout)
        age_reservation(&cm, orphan_addr, Duration::from_secs(120));

        // The orphaned location_for_peer entry still exists...
        assert!(cm.location_for_peer.read().contains_key(&orphan_addr));
        // ...but has_connection_or_pending should return false because there's
        // no established connection backing it (the fix for #3244).
        assert!(
            !cm.has_connection_or_pending(orphan_addr),
            "has_connection_or_pending should return false for orphaned location_for_peer \
             entries without established connections (#3244)"
        );

        // Established connection should still be visible
        assert!(cm.has_connection_or_pending(existing_addr));
    }

    /// Verify that cleanup_stale_reservations does NOT remove location_for_peer
    /// entries that have a corresponding established connection.
    #[test]
    fn test_cleanup_preserves_established_connection_locations() {
        let cm = make_connection_manager(Some(make_addr(8000)), 5, 20, false);
        let keypair = TransportKeypair::new();
        let addr = make_addr(8001);
        let loc = Location::new(0.3);

        cm.add_connection(loc, addr, keypair.public().clone(), false);
        assert!(cm.location_for_peer.read().contains_key(&addr));

        let removed = cm.cleanup_stale_reservations();
        assert_eq!(removed, 0);
        assert!(cm.location_for_peer.read().contains_key(&addr));
        assert!(cm.has_connection_or_pending(addr));
    }

    /// Verify that a peer can be promoted to ring after its transient entry expires.
    /// This is the key scenario from #3113: transient TTL fires before CONNECT completes,
    /// removing the tracking entry but preserving the transport. When CONNECT succeeds,
    /// the peer must still be added to ring topology.
    #[test]
    fn test_expired_transient_promotion() {
        let cm = make_connection_manager(Some(make_addr(8000)), 1, 10, false);
        let keypair = TransportKeypair::new();

        let addr = make_addr(8001);
        let loc = Location::new(0.5);

        // Step 1: Register transient connection (simulates inbound connection)
        assert!(cm.try_register_transient(addr, Some(loc)));
        assert!(cm.is_transient(addr));
        assert!(!cm.is_in_ring(addr));

        // Step 2: Drop transient (simulates TTL expiry)
        let entry = cm.drop_transient(addr);
        assert!(entry.is_some());
        assert!(!cm.is_transient(addr));
        assert!(!cm.is_in_ring(addr));

        // Step 3: CONNECT succeeds — add_connection should work
        cm.add_connection(loc, addr, keypair.public().clone(), false);
        assert!(cm.is_in_ring(addr));
        assert_eq!(cm.connection_count(), 1);
    }

    /// Verify that `prune_in_transit_connection` clears the phantom
    /// entry directly (Fix 2 of #3088).
    #[test]
    fn test_prune_in_transit_clears_phantom_location() {
        let cm = make_connection_manager(Some(make_addr(8000)), 5, 20, false);
        let keypair = TransportKeypair::new();
        let existing_addr = make_addr(8001);
        let phantom_addr = make_addr(8002);

        // Establish one real connection so open > 0
        cm.add_connection(
            Location::new(0.1),
            existing_addr,
            keypair.public().clone(),
            false,
        );

        // Accept a new peer (creates location_for_peer + pending_reservations entries)
        assert!(cm.should_accept(Location::new(0.5), phantom_addr));
        assert!(cm.has_connection_or_pending(phantom_addr));

        // prune_in_transit_connection should clear the location_for_peer entry
        cm.prune_in_transit_connection(phantom_addr);

        assert!(
            !cm.location_for_peer.read().contains_key(&phantom_addr),
            "prune_in_transit_connection should remove the location_for_peer entry"
        );
        // prune_connection(addr, false) also removes the pending_reservations entry,
        // so has_connection_or_pending should now return false
        assert!(
            !cm.has_connection_or_pending(phantom_addr),
            "has_connection_or_pending should return false after prune_in_transit_connection"
        );
    }

    /// #6227: releasing the pending reservation leaves the ring entry, its
    /// location mapping and its connection time alone.
    #[test]
    fn test_release_pending_reservation_keeps_established_entry() {
        let cm = make_connection_manager(Some(make_addr(8000)), 5, 20, false);
        let keypair = TransportKeypair::new();
        let addr = make_addr(8001);
        let loc = Location::new(0.1);
        cm.add_connection(loc, addr, keypair.public().clone(), false);
        cm.pending_reservations
            .write()
            .insert(addr, (loc, Instant::now(), 0));

        cm.release_pending_reservation(addr);

        assert!(!cm.pending_reservations.read().contains_key(&addr));
        assert!(cm.is_in_ring(addr), "ring entry kept");
        assert!(cm.get_connection_duration_ms(addr).is_some());
        assert_eq!(cm.location_for_peer.read().get(&addr), Some(&loc));
        assert_eq!(cm.connection_count(), 1);
    }

    /// #6227: it releases nothing but the reservation, so another address's
    /// state is untouched.
    #[test]
    fn test_release_pending_reservation_touches_only_that_address() {
        let cm = make_connection_manager(Some(make_addr(8000)), 5, 20, false);
        let (a, b) = (make_addr(8001), make_addr(8002));
        assert!(cm.should_accept(Location::new(0.5), a));
        assert!(cm.should_accept(Location::new(0.6), b));

        cm.release_pending_reservation(a);

        assert!(!cm.pending_reservations.read().contains_key(&a));
        assert!(cm.pending_reservations.read().contains_key(&b));
    }

    // ============ Readiness gating tests ============

    fn make_connection_manager_with_readiness(
        own_addr: Option<SocketAddr>,
        min_conn: usize,
        max_conn: usize,
        is_gateway: bool,
        min_ready_connections: usize,
    ) -> ConnectionManager {
        let keypair = TransportKeypair::new();
        let own_location = if let Some(addr) = own_addr {
            AtomicU64::new(u64::from_le_bytes(
                Location::from_address(&addr).as_f64().to_le_bytes(),
            ))
        } else {
            AtomicU64::new(u64::from_le_bytes((-1f64).to_le_bytes()))
        };

        ConnectionManager::init(
            Rate::new_per_second(1_000_000.0),
            Rate::new_per_second(1_000_000.0),
            min_conn,
            max_conn,
            7,
            (keypair.public().clone(), own_addr, own_location),
            is_gateway,
            10,
            Duration::from_secs(60),
            min_ready_connections,
        )
    }

    #[test]
    fn test_is_peer_ready_with_gating_disabled() {
        let cm = make_connection_manager_with_readiness(Some(make_addr(8000)), 1, 10, false, 0);
        // With min_ready_connections=0, all peers are considered ready
        let peer_addr = make_addr(9000);
        assert!(cm.is_peer_ready(peer_addr));
    }

    #[test]
    fn test_is_peer_ready_with_gating_enabled() {
        let cm = make_connection_manager_with_readiness(Some(make_addr(8000)), 1, 10, false, 2);
        let peer_addr = make_addr(9000);

        // Unknown peer is not ready
        assert!(!cm.is_peer_ready(peer_addr));

        // Mark peer ready
        cm.mark_peer_ready(peer_addr);
        assert!(cm.is_peer_ready(peer_addr));

        // Mark peer not ready
        cm.mark_peer_not_ready(peer_addr);
        assert!(!cm.is_peer_ready(peer_addr));
    }

    #[test]
    fn test_is_self_ready_threshold() {
        let cm = make_connection_manager_with_readiness(Some(make_addr(8000)), 1, 10, false, 2);

        // With 0 connections, not ready
        assert!(!cm.is_self_ready());
        assert_eq!(cm.connection_count(), 0);

        // Add 1 connection — still not ready
        let peer1 = TransportKeypair::new();
        let addr1 = make_addr(9001);
        cm.add_connection(Location::new(0.3), addr1, peer1.public().clone(), false);
        assert!(!cm.is_self_ready());

        // Add 2nd connection — now ready
        let peer2 = TransportKeypair::new();
        let addr2 = make_addr(9002);
        cm.add_connection(Location::new(0.7), addr2, peer2.public().clone(), false);
        assert!(cm.is_self_ready());
    }

    #[test]
    fn test_is_self_ready_disabled() {
        let cm = make_connection_manager_with_readiness(Some(make_addr(8000)), 1, 10, false, 0);
        // With min_ready_connections=0, always ready
        assert!(cm.is_self_ready());
    }

    /// `ceil(min(min, max) / 3)`: 25 -> 9 (the measured boundary: <= 8
    /// connections is under-connected), 24 -> 8, and tiny configs round up.
    /// A `max_connections` below `min_connections` lowers the target; a max of
    /// 0 makes the floor 0, so nothing is under-connected by the floor.
    #[test]
    fn put_terminus_floor_derives_from_the_connectivity_target() {
        // min < max (production: 25 below 64 and 200).
        assert_eq!(put_terminus_floor(25, 64), 9);
        assert_eq!(put_terminus_floor(25, 200), 9);
        assert_eq!(put_terminus_floor(24, 64), 8);
        assert_eq!(put_terminus_floor(10, 64), 4);
        assert_eq!(put_terminus_floor(3, 64), 1);
        assert_eq!(put_terminus_floor(1, 64), 1);
        assert_eq!(put_terminus_floor(0, 64), 0);
        // min > max: the node cannot reach min, so max is the target (a sim
        // regular node: default min 25, max 7).
        assert_eq!(put_terminus_floor(25, 7), 3);
        assert_eq!(put_terminus_floor(25, 6), 2);
        assert_eq!(put_terminus_floor(13, 4), 2);
        // min == max.
        assert_eq!(put_terminus_floor(9, 9), 3);
        // max 0.
        assert_eq!(put_terminus_floor(25, 0), 0);
    }

    #[test]
    fn put_underconnected_boundaries_at_the_derived_floor() {
        // min 25, max 64, readiness gate disabled: floor is 9.
        assert!(put_is_underconnected(0, 25, 64, 0), "zero connections");
        assert!(put_is_underconnected(8, 25, 64, 0), "one below the floor");
        assert!(!put_is_underconnected(9, 25, 64, 0), "at the floor");
        assert!(!put_is_underconnected(10, 25, 64, 0), "one above the floor");
        assert!(!put_is_underconnected(64, 25, 64, 0));
        // min 1: only a node with no connection at all.
        assert!(put_is_underconnected(0, 1, 64, 0));
        assert!(!put_is_underconnected(1, 1, 64, 0));
        // A sim regular node (min 25, max 7): floor 3, so a converged node with
        // 3 or more connections is NOT under-connected.
        assert!(put_is_underconnected(2, 25, 7, 0));
        assert!(!put_is_underconnected(3, 25, 7, 0));
        assert!(!put_is_underconnected(7, 25, 7, 0));
        // max 0: the floor half never fires.
        assert!(!put_is_underconnected(0, 25, 0, 0));
    }

    /// Still joining: below the readiness threshold counts even when the
    /// derived floor is satisfied; a disabled gate (0) adds nothing.
    #[test]
    fn put_underconnected_includes_still_joining() {
        // floor(6, 64) = 2; readiness gate 5.
        assert!(
            put_is_underconnected(4, 6, 64, 5),
            "joining, above the floor"
        );
        assert!(!put_is_underconnected(5, 6, 64, 5), "ready");
        assert!(!put_is_underconnected(4, 6, 64, 0), "gate disabled");
        // Readiness above what max lets the node reach: always joining.
        assert!(put_is_underconnected(4, 13, 4, 5));
    }

    /// The live predicate counts established connections (`connection_count`),
    /// not pending reservations, so a speculative reservation cannot lift a
    /// node out of the state.
    #[test]
    fn is_underconnected_counts_established_connections_only() {
        // min 6, max 10 -> floor 2.
        let cm = make_connection_manager_with_readiness(Some(make_addr(8000)), 6, 10, false, 0);
        assert!(cm.is_underconnected_for_put_terminus(), "no connections");
        let peer = |port: u16| {
            PeerKeyLocation::new(TransportKeypair::new().public().clone(), make_addr(port))
        };
        cm.insert_raw_connection_for_test(Location::new(0.1), peer(9001));
        assert!(cm.is_underconnected_for_put_terminus(), "one connection");
        cm.insert_raw_connection_for_test(Location::new(0.2), peer(9002));
        assert!(!cm.is_underconnected_for_put_terminus(), "at the floor");
    }

    #[test]
    fn test_routing_candidates_filters_unready_peers() {
        let own_addr = make_addr(8000);
        let cm = make_connection_manager_with_readiness(Some(own_addr), 1, 10, false, 2);

        // Add two peers
        let peer1 = TransportKeypair::new();
        let addr1 = make_addr(9001);
        cm.add_connection(Location::new(0.3), addr1, peer1.public().clone(), false);

        let peer2 = TransportKeypair::new();
        let addr2 = make_addr(9002);
        cm.add_connection(Location::new(0.7), addr2, peer2.public().clone(), false);

        // Neither peer is ready — fallback returns all not-ready peers rather than
        // empty (to prevent EmptyRing failures, see #3356).
        let target = Location::new(0.5);
        let skip = HashSet::<SocketAddr>::new();
        let candidates = cm.routing_candidates(target, Some(own_addr), &skip, true);
        assert_eq!(
            candidates.len(),
            2,
            "all-not-ready fallback should return both peers"
        );

        // Mark peer1 ready — only peer1 should appear (fallback does NOT activate
        // when at least one peer is ready).
        cm.mark_peer_ready(addr1);
        let candidates = cm.routing_candidates(target, Some(own_addr), &skip, true);
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].socket_addr(), Some(addr1));

        // Mark peer2 ready — both should appear
        cm.mark_peer_ready(addr2);
        let candidates = cm.routing_candidates(target, Some(own_addr), &skip, true);
        assert_eq!(candidates.len(), 2);
    }

    /// Two connected peers in one IPv4 /24, so in one `Location` bucket.
    fn two_peers_sharing_a_location() -> (ConnectionManager, SocketAddr, SocketAddr) {
        let own_addr: SocketAddr = "198.51.100.1:31337".parse().unwrap();
        let cm = make_connection_manager_with_readiness(Some(own_addr), 1, 10, false, 2);
        let [a, b] = ["203.0.113.10:31337", "203.0.113.20:31337"].map(|addr| {
            let addr: SocketAddr = addr.parse().unwrap();
            cm.add_connection(
                Location::from_address(&addr),
                addr,
                TransportKeypair::new().public().clone(),
                false,
            );
            addr
        });
        assert_eq!(
            cm.get_connections_by_location().len(),
            1,
            "premise: both peers are in one location bucket"
        );
        assert_eq!(cm.num_connections(), 2, "premise: both are connected");
        (cm, a, b)
    }

    /// The addresses `routing_candidates` returns, sorted by `SocketAddr`.
    fn candidate_addrs(
        cm: &ConnectionManager,
        requesting: Option<SocketAddr>,
        skip: &HashSet<SocketAddr>,
        check_readiness: bool,
    ) -> Vec<SocketAddr> {
        let mut addrs: Vec<_> = cm
            .routing_candidates(Location::new(0.5), requesting, skip, check_readiness)
            .iter()
            .map(|c| c.socket_addr().unwrap())
            .collect();
        addrs.sort();
        addrs
    }

    /// An ineligible peer must not hide an eligible one that shares its
    /// location. The pick within a bucket is random, so each case repeats: when
    /// the pick came before the filters, about half the rounds returned nothing
    /// (or, for readiness, the peer that was not ready).
    #[test]
    fn routing_candidates_filters_before_picking_from_shared_location() {
        const ROUNDS: usize = 64;
        let none = HashSet::new();

        // Either peer may be the ineligible one: sort order must not matter.
        for swap in [false, true] {
            let setup = || {
                let (cm, a, b) = two_peers_sharing_a_location();
                let (bad, good) = if swap { (b, a) } else { (a, b) };
                (cm, bad, good)
            };

            let (cm, bad, good) = setup();
            let skip = HashSet::from([bad]);
            for _ in 0..ROUNDS {
                assert_eq!(candidate_addrs(&cm, None, &skip, false), [good], "skipped");
                // Neither is ready: the not-ready fallback is filtered too.
                assert_eq!(
                    candidate_addrs(&cm, None, &skip, true),
                    [good],
                    "skipped, not-ready fallback"
                );
                assert_eq!(
                    candidate_addrs(&cm, Some(bad), &none, false),
                    [good],
                    "requester"
                );
            }

            cm.mark_peer_ready(good);
            for _ in 0..ROUNDS {
                assert_eq!(candidate_addrs(&cm, None, &none, true), [good], "not ready");
            }

            let (cm, bad, good) = setup();
            assert!(cm.try_register_transient(bad, None));
            for _ in 0..ROUNDS {
                assert_eq!(
                    candidate_addrs(&cm, None, &none, false),
                    [good],
                    "transient"
                );
            }
        }
    }

    /// A bucket still yields at most one candidate, drawn at random from its
    /// eligible peers, and none when every peer in it is ineligible.
    #[test]
    fn routing_candidates_keeps_one_random_candidate_per_shared_location() {
        let (cm, a, b) = two_peers_sharing_a_location();
        let none = HashSet::new();

        // Not ready (fallback pool), then ready.
        for ready in [false, true] {
            if ready {
                cm.mark_peer_ready(a);
                cm.mark_peer_ready(b);
            }
            let mut seen = HashSet::new();
            for _ in 0..64 {
                let picked = candidate_addrs(&cm, None, &none, true);
                assert_eq!(picked.len(), 1, "one candidate per location");
                seen.extend(picked);
            }
            assert_eq!(seen, HashSet::from([a, b]), "both peers get picked");
        }

        let both = HashSet::from([a, b]);
        assert!(candidate_addrs(&cm, None, &both, true).is_empty());
    }

    /// A location costs one `GlobalRng` draw even when no peer there is eligible.
    /// Skipping that draw shifted the random sequence of every seeded simulation
    /// and broke eight of them that pin a seed.
    #[test]
    fn routing_candidates_draws_once_for_a_location_without_eligible_peers() {
        let (cm, a, b) = two_peers_sharing_a_location();
        let next_draw_after = |skip: &HashSet<SocketAddr>| {
            let _guard = GlobalRng::seed_guard(42);
            candidate_addrs(&cm, None, skip, false);
            GlobalRng::random_range(0..u64::MAX)
        };
        assert_eq!(
            next_draw_after(&HashSet::from([a, b])),
            next_draw_after(&HashSet::new())
        );
    }

    #[test]
    fn test_prune_connection_cleans_up_ready_peers() {
        let own_addr = make_addr(8000);
        let cm = make_connection_manager_with_readiness(Some(own_addr), 1, 10, false, 2);

        let peer1 = TransportKeypair::new();
        let addr1 = make_addr(9001);
        cm.add_connection(Location::new(0.3), addr1, peer1.public().clone(), false);
        cm.mark_peer_ready(addr1);
        assert!(cm.is_peer_ready(addr1));

        // Prune the connection — should clean up ready state
        cm.prune_alive_connection(addr1);
        assert!(
            !cm.is_peer_ready(addr1),
            "ready state should be cleaned up after prune"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_is_peer_ready_optimistic_timeout() {
        let cm = make_connection_manager_with_readiness(Some(make_addr(8000)), 1, 10, false, 2);
        let peer = TransportKeypair::new();
        let addr = make_addr(9001);
        cm.add_connection(Location::new(0.3), addr, peer.public().clone(), false);

        // Peer not in ready_peers and connection is fresh — not ready
        assert!(!cm.is_peer_ready(addr));

        // Advance past the 60s optimistic timeout
        tokio::time::advance(Duration::from_secs(61)).await;

        // Now the optimistic timeout kicks in — peer treated as ready
        assert!(
            cm.is_peer_ready(addr),
            "peer should be optimistically ready after 60s"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_is_peer_ready_optimistic_timeout_not_yet() {
        let cm = make_connection_manager_with_readiness(Some(make_addr(8000)), 1, 10, false, 2);
        let peer = TransportKeypair::new();
        let addr = make_addr(9001);
        cm.add_connection(Location::new(0.3), addr, peer.public().clone(), false);

        // Advance only 30s — not enough for the 60s timeout
        tokio::time::advance(Duration::from_secs(30)).await;

        assert!(
            !cm.is_peer_ready(addr),
            "peer should NOT be optimistically ready after only 30s"
        );
    }

    #[test]
    fn test_connected_since_cleanup_on_prune() {
        let own_addr = make_addr(8000);
        let cm = make_connection_manager_with_readiness(Some(own_addr), 1, 10, false, 2);
        let peer = TransportKeypair::new();
        let addr = make_addr(9001);
        cm.add_connection(Location::new(0.3), addr, peer.public().clone(), false);

        // Verify connected_since was populated
        assert!(
            cm.connected_since.read().contains_key(&addr),
            "connected_since should be populated after add_connection"
        );

        // Prune the connection
        cm.prune_alive_connection(addr);

        // connected_since should be cleaned up
        assert!(
            !cm.connected_since.read().contains_key(&addr),
            "connected_since should be cleaned up after prune"
        );
    }

    // ============ Concurrent stress tests (#3105) ============
    //
    // These tests exercise the documented lock ordering invariant:
    //   location_for_peer → connections_by_location → pending_reservations
    //
    // A deadlock manifests as a test timeout. Each test spawns many concurrent
    // tasks that call methods acquiring multiple locks in various combinations.

    /// Stress test: concurrent add_connection + prune_connection + should_accept.
    ///
    /// Exercises all three RwLock-guarded maps simultaneously to detect ABBA
    /// deadlocks. This is the scenario that caused the deadlock fixed in #3095:
    /// `cleanup_stale_reservations` acquired `pending_reservations` before
    /// `connections_by_location`, while `prune_connection` did the opposite.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_concurrent_connection_lifecycle_stress() {
        use rand::rngs::StdRng;
        use rand::{Rng, SeedableRng};
        use std::sync::Arc;

        const NUM_TASKS: usize = 80;
        const OPS_PER_TASK: usize = 200;
        const SEED: u64 = 0xDEAD_BEEF_CAFE_3105;

        let cm = Arc::new(make_connection_manager(Some(make_addr(7000)), 2, 50, false));

        let barrier = Arc::new(tokio::sync::Barrier::new(NUM_TASKS));

        let mut handles = Vec::with_capacity(NUM_TASKS);
        for task_id in 0..NUM_TASKS {
            let cm = Arc::clone(&cm);
            let barrier = Arc::clone(&barrier);

            handles.push(tokio::spawn(async move {
                // Each task gets a deterministic RNG derived from the global seed
                // and its task_id, so runs are reproducible.
                let mut rng = StdRng::seed_from_u64(SEED.wrapping_add(task_id as u64));

                // Wait for all tasks to be ready before starting, maximizing contention.
                barrier.wait().await;

                for _ in 0..OPS_PER_TASK {
                    // Pick a peer port in a small range to create contention on the
                    // same addresses across tasks.
                    let port: u16 = rng.random_range(9000..9050);
                    let addr = make_addr(port);
                    let loc = Location::new(rng.random_range(0.01..0.99));

                    match rng.random_range(0u8..8) {
                        // should_accept: acquires pending_reservations(R), location_for_peer(R/W),
                        // pending_reservations(W), topology_manager(W), connections_by_location(R)
                        0 => {
                            let _ = cm.should_accept(loc, addr);
                        }
                        // add_connection: acquires location_for_peer(W), pending_reservations(W)
                        // (released at once), then connections_by_location(W)
                        1 => {
                            let keypair = TransportKeypair::new();
                            cm.add_connection(loc, addr, keypair.public().clone(), rng.random());
                        }
                        // prune_alive_connection: acquires location_for_peer(W),
                        // connections_by_location(W)
                        2 => {
                            let _ = cm.prune_alive_connection(addr);
                        }
                        // prune_in_transit_connection: acquires location_for_peer(W),
                        // connections_by_location(W), pending_reservations(W)
                        3 => {
                            let _ = cm.prune_in_transit_connection(addr);
                        }
                        // cleanup_stale_reservations: acquires pending_reservations(W),
                        // then location_for_peer(W), connections_by_location(R),
                        // pending_reservations(R)
                        4 => {
                            let _ = cm.cleanup_stale_reservations();
                        }
                        // Read-heavy path: has_connection_or_pending acquires
                        // location_for_peer(R), pending_reservations(R)
                        5 => {
                            let _ = cm.has_connection_or_pending(addr);
                            let _ = cm.connection_count();
                            let _ = cm.num_connections();
                        }
                        // get_peer_by_addr: acquires connections_by_location(R),
                        // location_for_peer(R)
                        6 => {
                            let _ = cm.get_peer_by_addr(addr);
                        }
                        // Transient operations (DashMap, mostly lock-free but interact
                        // with other bookkeeping)
                        7 => {
                            if rng.random() {
                                let _ = cm.try_register_transient(addr, Some(loc));
                            } else {
                                let _ = cm.drop_transient(addr);
                            }
                        }
                        _ => unreachable!(),
                    }

                    // Yield occasionally to let the scheduler interleave tasks.
                    if rng.random_range(0..4) == 0 {
                        tokio::task::yield_now().await;
                    }
                }
            }));
        }

        // All tasks must complete within 30 seconds; a hang indicates a deadlock.
        let result =
            tokio::time::timeout(Duration::from_secs(30), futures::future::join_all(handles)).await;

        let results = result.expect("DEADLOCK DETECTED: concurrent ConnectionManager operations did not complete within 30 seconds");
        for (i, r) in results.into_iter().enumerate() {
            r.unwrap_or_else(|e| panic!("task {i} panicked: {e}"));
        }

        // Whatever the interleaving, no established peer may lose its mapping.
        let locations = cm.location_for_peer.read();
        for (loc, conns) in cm.connections_by_location.read().iter() {
            for conn in conns {
                let addr = conn.location.socket_addr().unwrap();
                assert_eq!(locations.get(&addr), Some(loc), "mapping of live {addr}");
            }
        }
    }

    /// Wait until `ready` holds, so a test can park another thread at a known lock.
    fn wait_until(what: &str, ready: impl Fn() -> bool) {
        for _ in 0..30_000 {
            if ready() {
                return;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        panic!("timed out waiting until {what}");
    }

    /// A reservation made after `cleanup_stale_reservations` has dropped the
    /// expired ones, but before it looks for orphaned mappings, is live: its
    /// `location_for_peer` entry must survive. Covers an address that is new and
    /// one whose previous reservation has just expired.
    #[test]
    fn cleanup_keeps_mapping_for_reservation_made_between_phases() {
        let cm = make_connection_manager(Some(make_addr(8000)), 5, 20, false);
        let (renewed, fresh, orphan) = (make_addr(8001), make_addr(8002), make_addr(8003));
        let loc = Location::new(0.1);
        let expired_at = Instant::now() - PENDING_RESERVATION_TTL * 2;
        cm.pending_reservations
            .write()
            .insert(renewed, (loc, expired_at, 1));

        std::thread::scope(|scope| {
            // Holding this lock parks the cleanup between its two phases.
            let mut locations = cm.location_for_peer.write();
            let cleanup = scope.spawn(|| cm.cleanup_stale_reservations());
            wait_until("the expired reservation is dropped", || {
                cm.pending_reservations.read().is_empty()
            });
            for (token, addr) in [(2, renewed), (3, fresh)] {
                cm.pending_reservations
                    .write()
                    .insert(addr, (loc, Instant::now(), token));
                locations.insert(addr, loc);
            }
            locations.insert(orphan, loc);
            drop(locations);
            assert_eq!(
                cleanup.join().unwrap(),
                2,
                "only the expired reservation and the orphaned mapping are stale"
            );
        });

        let locations = cm.location_for_peer.read();
        assert!(
            locations.contains_key(&renewed),
            "re-reserved peer forgotten"
        );
        assert!(
            locations.contains_key(&fresh),
            "newly reserved peer forgotten"
        );
        assert!(!locations.contains_key(&orphan), "orphan must still go");
    }

    /// `add_connection` must not let anyone see (and a cleanup remove) the
    /// peer's mapping while the reservation is gone and the ring entry is not
    /// there yet.
    #[test]
    fn add_connection_publishes_mapping_and_ring_entry_atomically() {
        let cm = make_connection_manager(Some(make_addr(8000)), 5, 20, false);
        let addr = make_addr(8001);
        let loc = Location::new(0.1);
        assert!(cm.should_accept(loc, addr));

        std::thread::scope(|scope| {
            let ring = cm.connections_by_location.read();
            let add = scope.spawn(|| {
                cm.add_connection(loc, addr, TransportKeypair::new().public().clone(), true)
            });
            // A queued writer refuses new readers, so this is false only once
            // the add is waiting for the ring map.
            wait_until("the add waits for connections_by_location", || {
                cm.connections_by_location.try_read().is_none()
            });
            assert!(!cm.pending_reservations.read().contains_key(&addr));
            assert!(
                cm.location_for_peer.try_read().is_none(),
                "mapping exposed before its ring entry exists"
            );
            drop(ring);
            assert!(add.join().unwrap());
        });

        assert_eq!(cm.cleanup_stale_reservations(), 0);
        assert!(cm.location_for_peer.read().contains_key(&addr));
        assert!(cm.is_in_ring(addr));
    }

    /// F4 regression (targeted): the over-cap lattice ceiling
    /// (`max_connections + LATTICE_OVERMAX_SLACK`) holds atomically under
    /// CONCURRENT `add_connection` calls. Before f214dab the over-cap admission
    /// did a non-atomic check-then-insert (read `connection_count()` under one
    /// lock, insert under a fresh write lock), so many concurrent adders each read
    /// the same stale count and all inserted past the ceiling (the broad stress
    /// tests breached it to 60-73 vs a ceiling of 52). The fix holds the
    /// `connections_by_location` write guard across the whole count-check +
    /// admission-check + insert, making the ceiling a HARD bound.
    ///
    /// This is a FOCUSED complement to the broad lifecycle/prune stress tests: it
    /// pre-fills a node to exactly `max` on one ring side, then races many tasks
    /// that each attempt a strictly-closer successor edge (each admissible over
    /// cap the instant it checks). The asserted invariant is a BOUND, so it never
    /// flakes on interleaving; a non-atomic regression breaches the ceiling
    /// (tripping the F4 `debug_assert` inside `add_connection` in debug/test
    /// builds, and this post-condition assert regardless). Uses `max >= 25` so the
    /// lattice is active via the real minimum-degree floor on every worker thread
    /// (the per-thread force-active override does not propagate across
    /// `tokio::spawn`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_over_cap_lattice_adds_never_breach_ceiling() {
        use std::sync::Arc;

        // `_nn_guard` defensively restores this thread's lattice overrides on drop.
        // The test relies on the REAL floor (max >= NN_LATTICE_MIN_MAX_CONNECTIONS),
        // not a force override, so the lattice is active on the spawned worker
        // threads too (a thread-local force-active would not propagate there).
        let _nn_guard = NnLatticeOverrideGuard;
        const MAX: usize = 30;
        const NUM_TASKS: usize = 48;
        // Compile-time: `MAX` must clear the minimum-degree floor so the lattice is
        // active via the real gate on every worker thread (a per-thread
        // force-active override does not propagate across `tokio::spawn`).
        const _: () = assert!(MAX >= NN_LATTICE_MIN_MAX_CONNECTIONS);

        let cm = Arc::new(make_connection_manager(None, 5, MAX, false));
        cm.update_location(Some(Location::new(0.5)));
        assert_eq!(cm.get_stored_location(), Some(Location::new(0.5)));

        // Pre-fill EXACTLY `max` established connections, all on the successor side
        // at distance >= 0.10 (nearest successor ends at 0.60, dist 0.10). Each add
        // is under the cap, so it inserts unconditionally. The predecessor side is
        // left empty.
        let kp = TransportKeypair::new();
        for i in 0..MAX {
            let loc = Location::new(0.60 + i as f64 * 0.002);
            cm.add_connection(loc, make_addr(19000 + i as u16), kp.public().clone(), false);
        }
        assert_eq!(cm.connection_count(), MAX, "pre-filled to exactly max");

        // Race many tasks, each adding a DISTINCT successor location strictly
        // closer than the pre-filled nearest (0.10) — every one is admissible over
        // the cap at the moment it checks, so a non-atomic check-then-insert lets
        // several slip in past the ceiling simultaneously.
        let barrier = Arc::new(tokio::sync::Barrier::new(NUM_TASKS));
        let mut handles = Vec::with_capacity(NUM_TASKS);
        for task_id in 0..NUM_TASKS {
            let cm = Arc::clone(&cm);
            let barrier = Arc::clone(&barrier);
            let kp = kp.clone();
            handles.push(tokio::spawn(async move {
                // 0.589 .. 0.542: all in (0.5, 0.6), dist (0.042, 0.089) < 0.10,
                // all distinct, all strictly-closer successor tightens.
                let loc = Location::new(0.589 - task_id as f64 * 0.001);
                barrier.wait().await;
                cm.add_connection(
                    loc,
                    make_addr(20000 + task_id as u16),
                    kp.public().clone(),
                    false,
                );
            }));
        }
        let result =
            tokio::time::timeout(Duration::from_secs(30), futures::future::join_all(handles)).await;
        for (i, r) in result
            .expect(
                "DEADLOCK DETECTED: concurrent over-cap adds did not complete within 30 seconds",
            )
            .into_iter()
            .enumerate()
        {
            r.unwrap_or_else(|e| panic!("task {i} panicked: {e}"));
        }

        let final_count = cm.connection_count();
        assert!(
            final_count <= MAX + LATTICE_OVERMAX_SLACK,
            "over-cap ceiling breached under concurrent adds: {final_count} > \
             {MAX} + {LATTICE_OVERMAX_SLACK} (the atomic check-then-insert guard was defeated)"
        );
        // At count == max the first admissible racing add always succeeds, so at
        // least one over-cap admit MUST have happened — otherwise the test is
        // vacuous (it never exercised the over-cap path).
        assert!(
            final_count > MAX,
            "expected at least one over-cap lattice admit; got {final_count} (over-cap path not exercised)"
        );
    }

    /// Stress test: concurrent admission control under gateway limits.
    ///
    /// Exercises the CAS loop in `try_admit_connect` with many concurrent tasks
    /// to verify the atomic counter never goes negative or exceeds the limit,
    /// and that guards properly release slots on drop.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_concurrent_admission_control_stress() {
        use std::sync::Arc;

        const NUM_TASKS: usize = 80;
        const OPS_PER_TASK: usize = 500;

        // Gateway mode: limited to MAX_CONCURRENT_GATEWAY_CONNECTS (8)
        let cm = Arc::new(make_connection_manager(Some(make_addr(7000)), 2, 50, true));

        let barrier = Arc::new(tokio::sync::Barrier::new(NUM_TASKS));

        let mut handles = Vec::with_capacity(NUM_TASKS);
        for _ in 0..NUM_TASKS {
            let cm = Arc::clone(&cm);
            let barrier = Arc::clone(&barrier);

            handles.push(tokio::spawn(async move {
                barrier.wait().await;

                for _ in 0..OPS_PER_TASK {
                    // Acquire a slot, hold it briefly, then release via drop
                    if let Some(guard) = cm.try_admit_connect() {
                        // Verify invariant: in-flight count is within bounds
                        let current = cm.connect_in_flight.load(Ordering::SeqCst);
                        assert!(
                            current <= MAX_CONCURRENT_GATEWAY_CONNECTS,
                            "in-flight count {current} exceeded limit {MAX_CONCURRENT_GATEWAY_CONNECTS}"
                        );
                        // Hold the guard briefly to create contention
                        tokio::task::yield_now().await;
                        drop(guard);
                    }
                }
            }));
        }

        let result =
            tokio::time::timeout(Duration::from_secs(30), futures::future::join_all(handles)).await;

        let results = result.expect(
            "DEADLOCK DETECTED: concurrent admission control did not complete within 30 seconds",
        );
        for (i, r) in results.into_iter().enumerate() {
            r.unwrap_or_else(|e| panic!("task {i} panicked: {e}"));
        }

        // After all tasks complete, all slots must be released
        assert_eq!(
            cm.connect_in_flight.load(Ordering::SeqCst),
            0,
            "all admission slots should be released after test completes"
        );
    }

    /// Stress test: concurrent cleanup + accept + prune (the exact deadlock scenario from #3095).
    ///
    /// This specifically targets the lock ordering between `cleanup_stale_reservations`
    /// and `prune_connection`. The original deadlock was:
    ///   Thread A: cleanup_stale_reservations → pending_reservations(W), connections_by_location(R)
    ///   Thread B: prune_connection → location_for_peer(W), connections_by_location(W), pending_reservations(W)
    ///
    /// The fix ensures cleanup releases pending_reservations before acquiring location_for_peer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_concurrent_cleanup_vs_prune_stress() {
        use rand::rngs::StdRng;
        use rand::{Rng, SeedableRng};
        use std::sync::Arc;

        const NUM_TASKS: usize = 60;
        const OPS_PER_TASK: usize = 300;
        const SEED: u64 = 0xCAFE_BABE_3095_DEAD;

        let cm = Arc::new(make_connection_manager(Some(make_addr(7000)), 2, 50, false));

        let barrier = Arc::new(tokio::sync::Barrier::new(NUM_TASKS));

        let mut handles = Vec::with_capacity(NUM_TASKS);
        for task_id in 0..NUM_TASKS {
            let cm = Arc::clone(&cm);
            let barrier = Arc::clone(&barrier);

            handles.push(tokio::spawn(async move {
                let mut rng = StdRng::seed_from_u64(SEED.wrapping_add(task_id as u64));
                barrier.wait().await;

                for _ in 0..OPS_PER_TASK {
                    let port: u16 = rng.random_range(9000..9030);
                    let addr = make_addr(port);
                    let loc = Location::new(rng.random_range(0.01..0.99));

                    match rng.random_range(0u8..6) {
                        // Inject a reservation that will look stale to cleanup
                        0 => {
                            cm.inject_reservation(
                                addr,
                                loc,
                                Instant::now() - Duration::from_secs(120),
                            );
                        }
                        // should_accept (creates both reservation + location_for_peer)
                        1 => {
                            let _ = cm.should_accept(loc, addr);
                        }
                        // cleanup_stale_reservations (the method that caused #3095)
                        2 => {
                            let _ = cm.cleanup_stale_reservations();
                        }
                        // prune_connection variants (the other side of the deadlock)
                        3 => {
                            if rng.random() {
                                let _ = cm.prune_alive_connection(addr);
                            } else {
                                let _ = cm.prune_in_transit_connection(addr);
                            }
                        }
                        // add_connection (interacts with all three maps)
                        4 => {
                            let keypair = TransportKeypair::new();
                            cm.add_connection(loc, addr, keypair.public().clone(), rng.random());
                        }
                        // clear_pending_reservations_for (#3319 isolation recovery)
                        5 => {
                            let addrs: Vec<_> = (0..3)
                                .map(|_| make_addr(rng.random_range(9000..9030)))
                                .collect();
                            cm.clear_pending_reservations_for(&addrs);
                        }
                        _ => unreachable!(),
                    }

                    if rng.random_range(0..3) == 0 {
                        tokio::task::yield_now().await;
                    }
                }
            }));
        }

        let result =
            tokio::time::timeout(Duration::from_secs(30), futures::future::join_all(handles)).await;

        let results = result.expect(
            "DEADLOCK DETECTED: concurrent cleanup vs prune did not complete within 30 seconds",
        );
        for (i, r) in results.into_iter().enumerate() {
            r.unwrap_or_else(|e| panic!("task {i} panicked: {e}"));
        }
    }

    // ============ PeerHealthTracker tests ============

    #[test]
    fn test_peer_health_tracker_records_success_failure() {
        let mut tracker = PeerHealthTracker::new();
        let addr = make_addr(9001);
        tracker.init_peer(addr);

        tracker.record_success(addr);
        tracker.record_success(addr);
        tracker.record_failure(addr);

        let stats = tracker.stats.get(&addr).unwrap();
        assert_eq!(stats.successes, 2);
        assert_eq!(stats.failures, 1);
        assert!(stats.last_success.is_some());
    }

    #[test]
    fn test_peer_health_tracker_evicts_high_failure_rate() {
        let mut tracker = PeerHealthTracker::new();
        let addr = make_addr(9002);
        tracker.init_peer(addr);

        // 1 success + 19 failures = 20 events, 95% failure rate
        tracker.record_success(addr);
        for _ in 0..19 {
            tracker.record_failure(addr);
        }

        let unhealthy = tracker.unhealthy_peers(1, 5);
        assert!(
            unhealthy.contains(&addr),
            "Peer with 95% failure rate (20 events) should be evicted"
        );
    }

    #[test]
    fn test_peer_health_tracker_spares_low_sample_peer() {
        let mut tracker = PeerHealthTracker::new();
        let addr = make_addr(9003);
        tracker.init_peer(addr);

        // 3 failures / 0 successes, but < 10 total events
        for _ in 0..3 {
            tracker.record_failure(addr);
        }

        let unhealthy = tracker.unhealthy_peers(1, 5);
        // Should NOT be evicted: only 3 events, below HEALTH_MIN_EVENTS=10,
        // and added_at is recent (not past HEALTH_NO_SUCCESS_TIMEOUT).
        assert!(
            !unhealthy.contains(&addr),
            "Peer with only 3 events should not be evicted by failure rate"
        );
    }

    #[test]
    fn test_peer_health_tracker_spares_degraded_peer_at_min_connections() {
        let mut tracker = PeerHealthTracker::new();
        let addr = make_addr(9004);
        tracker.init_peer(addr);

        // 1 success then 19 failures = 95% failure rate, above threshold
        tracker.record_success(addr);
        for _ in 0..19 {
            tracker.record_failure(addr);
        }

        // current_count=3, min_connections=3 => degraded peers (with successes) protected
        let unhealthy = tracker.unhealthy_peers(3, 3);
        assert!(
            unhealthy.is_empty(),
            "Degraded peer with successes should not be evicted at min_connections"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_peer_health_tracker_no_success_timeout() {
        let mut tracker = PeerHealthTracker::new();
        let addr_old = make_addr(9005);
        let addr_young = make_addr(9006);

        tracker.init_peer(addr_old);
        tracker.init_peer(addr_young);

        tracker.record_failure(addr_old);
        tracker.record_failure(addr_young);

        // Advance past the no-success timeout (10 min + 1 min margin)
        tokio::time::advance(Duration::from_secs(660)).await;

        // Record fresh failures to advance "now" for the young peer
        tracker.remove_peer(addr_young);
        tracker.init_peer(addr_young);
        tracker.record_failure(addr_young);

        let unhealthy = tracker.unhealthy_peers(1, 5);
        assert!(
            unhealthy.contains(&addr_old),
            "Peer added 11 min ago with 0 successes and 1 failure should be evicted"
        );
        assert!(
            !unhealthy.contains(&addr_young),
            "Freshly added peer should NOT be evicted"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_peer_health_tracker_recent_failure_burst() {
        let mut tracker = PeerHealthTracker::new();
        let addr = make_addr(9007);
        tracker.init_peer(addr);

        // Record some early successes
        for _ in 0..5 {
            tracker.record_success(addr);
        }

        // Advance past the last-success timeout
        tokio::time::advance(Duration::from_secs(660)).await;

        // Now record a burst of failures (> HEALTH_BURST_MIN_FAILURES=10)
        for _ in 0..15 {
            tracker.record_failure(addr);
        }

        let unhealthy = tracker.unhealthy_peers(1, 5);
        assert!(
            unhealthy.contains(&addr),
            "Peer with last success >10 min ago and 15 failures should be evicted"
        );
    }

    /// Failures that a later success has answered must not count towards the
    /// burst criterion: a long-lived peer collects more than
    /// HEALTH_BURST_MIN_FAILURES of them over days, and was then evicted the
    /// first time it went 10 minutes without a request from this node.
    #[tokio::test(start_paused = true)]
    async fn test_peer_health_tracker_burst_ignores_failures_before_last_success() {
        let mut tracker = PeerHealthTracker::new();
        let addr = make_addr(9015);
        tracker.init_peer(addr);

        for _ in 0..100 {
            tracker.record_success(addr);
        }
        for _ in 0..=HEALTH_BURST_MIN_FAILURES {
            tracker.record_failure(addr);
        }
        tracker.record_success(addr);

        tokio::time::advance(HEALTH_LAST_SUCCESS_TIMEOUT + Duration::from_secs(60)).await;
        assert!(
            tracker.unhealthy_peers(1, 5).is_empty(),
            "A quiet peer whose failures all precede its last success is healthy"
        );

        // At the threshold it is still spared; one more failure is a burst.
        for _ in 0..HEALTH_BURST_MIN_FAILURES {
            tracker.record_failure(addr);
        }
        assert!(
            tracker.unhealthy_peers(1, 5).is_empty(),
            "HEALTH_BURST_MIN_FAILURES failures since the last success are not yet a burst"
        );
        tracker.record_failure(addr);
        assert_eq!(
            tracker.unhealthy_peers(1, 5),
            vec![addr],
            "More than HEALTH_BURST_MIN_FAILURES failures since the last success are a burst"
        );

        // The lifetime totals keep every event.
        assert_eq!(
            tracker.counts(&addr),
            Some((101, 2 * (HEALTH_BURST_MIN_FAILURES + 1)))
        );
    }

    #[test]
    fn test_peer_health_tracker_cleanup_on_prune() {
        let mut tracker = PeerHealthTracker::new();
        let addr = make_addr(9008);
        tracker.init_peer(addr);
        tracker.record_failure(addr);

        assert!(tracker.stats.contains_key(&addr));
        tracker.remove_peer(addr);
        assert!(!tracker.stats.contains_key(&addr));
    }

    #[test]
    fn test_peer_health_tracker_fresh_slate_on_reconnect() {
        let mut tracker = PeerHealthTracker::new();
        let addr = make_addr(9009);

        // First connection: accumulate failures
        tracker.init_peer(addr);
        for _ in 0..20 {
            tracker.record_failure(addr);
        }
        let stats_before = tracker.stats.get(&addr).unwrap().failures;
        assert_eq!(stats_before, 20);

        // Disconnect and reconnect
        tracker.remove_peer(addr);
        tracker.init_peer(addr);

        let stats_after = tracker.stats.get(&addr).unwrap();
        assert_eq!(stats_after.successes, 0);
        assert_eq!(stats_after.failures, 0);
        assert!(stats_after.last_success.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn test_peer_health_tracker_never_succeeded_evicted_below_min() {
        let mut tracker = PeerHealthTracker::new();
        let never_ok = make_addr(9010);
        let has_ok = make_addr(9011);

        tracker.init_peer(never_ok);
        tracker.init_peer(has_ok);

        // Advance past no-success timeout so the never-succeeded peer qualifies
        tokio::time::advance(Duration::from_secs(660)).await;

        // never_ok: 0 successes, 5 failures
        for _ in 0..5 {
            tracker.record_failure(never_ok);
        }
        // has_ok: 1 success then 19 failures = 20 events, 95% failure rate
        tracker.record_success(has_ok);
        for _ in 0..19 {
            tracker.record_failure(has_ok);
        }

        // current_count=2, min_connections=2 => old logic would evict nobody.
        // New logic: never-succeeded peers are always evictable, but degraded
        // peers (has_ok with successes>0) are protected by min.
        let unhealthy = tracker.unhealthy_peers(2, 2);
        assert!(
            unhealthy.contains(&never_ok),
            "Never-succeeded peer should be evicted even at min_connections"
        );
        assert!(
            !unhealthy.contains(&has_ok),
            "Degraded peer with successes should be protected by min_connections"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_peer_health_tracker_safety_floor_retains_one_connection() {
        let mut tracker = PeerHealthTracker::new();
        let addr_a = make_addr(9012);
        let addr_b = make_addr(9013);
        let addr_c = make_addr(9014);

        tracker.init_peer(addr_a);
        tracker.init_peer(addr_b);
        tracker.init_peer(addr_c);

        // Advance past no-success timeout
        tokio::time::advance(Duration::from_secs(660)).await;

        // All 3 peers: 0 successes, failures only
        for addr in [addr_a, addr_b, addr_c] {
            for _ in 0..5 {
                tracker.record_failure(addr);
            }
        }

        // current_count=3, min_connections=3, all never-succeeded.
        // Safety floor: should evict at most 2, retaining 1 connection.
        let unhealthy = tracker.unhealthy_peers(3, 3);
        assert_eq!(
            unhealthy.len(),
            2,
            "Should evict at most current_count-1 never-succeeded peers, got {}",
            unhealthy.len()
        );
    }

    // ============ failed_addr / adaptive TTL tests ============

    #[test]
    fn test_failed_addr_backoff_base_cases() {
        // Verify the ExponentialBackoff config used for failed addresses
        let backoff = ExponentialBackoff::new(FAILED_ADDR_BASE_TTL, FAILED_ADDR_MAX_TTL);
        // First failure (count=1): base TTL = 5 min
        assert_eq!(backoff.delay_for_failures(1), Duration::from_secs(300));
        // Second failure: 10 min
        assert_eq!(backoff.delay_for_failures(2), Duration::from_secs(600));
        // Third: 20 min
        assert_eq!(backoff.delay_for_failures(3), Duration::from_secs(1200));
        // Fourth: 40 min
        assert_eq!(backoff.delay_for_failures(4), Duration::from_secs(2400));
        // Fifth: would be 80 min, capped to 60 min
        assert_eq!(backoff.delay_for_failures(5), FAILED_ADDR_MAX_TTL);
    }

    #[test]
    fn test_failed_addr_backoff_cap_and_overflow() {
        let backoff = ExponentialBackoff::new(FAILED_ADDR_BASE_TTL, FAILED_ADDR_MAX_TTL);
        // High counts and extreme values should cap at MAX_TTL, never panic
        assert_eq!(backoff.delay_for_failures(100), FAILED_ADDR_MAX_TTL);
        assert_eq!(backoff.delay_for_failures(u32::MAX), FAILED_ADDR_MAX_TTL);
    }

    #[test]
    fn test_failed_addr_backoff_monotonic() {
        let backoff = ExponentialBackoff::new(FAILED_ADDR_BASE_TTL, FAILED_ADDR_MAX_TTL);
        // TTL should never decrease with increasing failure count
        let mut prev = backoff.delay_for_failures(1);
        for count in 2..=20 {
            let current = backoff.delay_for_failures(count);
            assert!(current >= prev, "TTL decreased at count={count}");
            prev = current;
        }
    }

    #[test]
    fn test_record_and_query_failed_addrs() {
        let cm = make_connection_manager(Some(make_addr(9000)), 1, 10, false);
        let addr = make_addr(9001);

        // No failures initially
        assert!(cm.recently_failed_addrs().is_empty());

        // Record a failure — addr should appear in the list
        cm.record_failed_addr(addr);
        let failed = cm.recently_failed_addrs();
        assert!(failed.contains(&addr));

        // Internal count should be 1 after first failure
        assert_eq!(cm.recently_failed_addrs.lock().failure_count(&addr), 1);
    }

    #[test]
    fn test_record_failed_addr_accumulates_count() {
        let cm = make_connection_manager(Some(make_addr(9100)), 1, 10, false);
        let addr = make_addr(9101);

        for expected in 1..=5u32 {
            cm.record_failed_addr(addr);
            assert_eq!(
                cm.recently_failed_addrs.lock().failure_count(&addr),
                expected
            );
        }
    }

    #[test]
    fn test_clear_failed_addr_resets_count() {
        let cm = make_connection_manager(Some(make_addr(9200)), 1, 10, false);
        let addr = make_addr(9201);

        cm.record_failed_addr(addr);
        cm.record_failed_addr(addr);
        assert_eq!(cm.recently_failed_addrs.lock().failure_count(&addr), 2);

        // Clear removes the entry entirely
        cm.clear_failed_addr(addr);
        assert_eq!(cm.recently_failed_addrs.lock().failure_count(&addr), 0);

        // Re-recording starts from count=1
        cm.record_failed_addr(addr);
        assert_eq!(cm.recently_failed_addrs.lock().failure_count(&addr), 1);
    }

    #[test]
    fn test_cleanup_stale_failed_addrs_respects_adaptive_ttl() {
        let cm = make_connection_manager(Some(make_addr(9300)), 1, 10, false);
        let addr_once = make_addr(9301); // 1 failure → expires soon
        let addr_many = make_addr(9302); // 4 failures → expires much later

        cm.record_failed_addr(addr_once);
        for _ in 0..4 {
            cm.record_failed_addr(addr_many);
        }

        // Simulate time passage: force addr_once's retry_after into the past
        // while leaving addr_many's retry_after far in the future.
        {
            let mut tracker = cm.recently_failed_addrs.lock();
            tracker.set_retry_after(&addr_once, Instant::now() - Duration::from_secs(1));
            // addr_many's retry_after remains its original future instant
        }

        let removed = cm.cleanup_stale_failed_addrs();
        assert_eq!(removed, 1, "only the single-failure entry should expire");

        let remaining = cm.recently_failed_addrs();
        assert!(!remaining.contains(&addr_once));
        assert!(remaining.contains(&addr_many));
    }

    #[test]
    fn test_recently_failed_addrs_stable_across_consecutive_calls() {
        // Core invariant this PR establishes: jitter is applied once at record_failed_addr
        // time, so two consecutive calls to recently_failed_addrs() within the same
        // millisecond always agree on which addresses are blocked.
        let cm = make_connection_manager(Some(make_addr(9400)), 1, 10, false);
        let addr = make_addr(9401);

        cm.record_failed_addr(addr);

        let first = cm.recently_failed_addrs();
        let second = cm.recently_failed_addrs();

        assert_eq!(
            first, second,
            "recently_failed_addrs must return identical results on consecutive calls"
        );
        assert!(first.contains(&addr));
    }

    #[test]
    fn test_acceptor_reliability_scoring() {
        // Reliability scoring should give lower scores to peers with more failures
        // and higher scores to peers with more successes. No cap — all peers remain
        // routable, just with different weights.
        let own_addr: SocketAddr = "10.0.0.100:9000".parse().unwrap();
        let cm = make_connection_manager(Some(own_addr), 1, 200, true);
        let now = Instant::now();

        let good_addr: SocketAddr = "10.0.0.1:9000".parse().unwrap();
        let bad_addr: SocketAddr = "10.0.0.2:9000".parse().unwrap();
        let unknown_addr: SocketAddr = "10.0.0.3:9000".parse().unwrap();

        // Good peer: 8 successes, 2 failures
        for _ in 0..8 {
            cm.record_acceptor_outcome(good_addr, true, now);
        }
        for _ in 0..2 {
            cm.record_acceptor_outcome(good_addr, false, now);
        }

        // Bad peer: 1 success, 9 failures
        cm.record_acceptor_outcome(bad_addr, true, now);
        for _ in 0..9 {
            cm.record_acceptor_outcome(bad_addr, false, now);
        }

        let good_score = cm.peer_acceptor_reliability(good_addr, now);
        let bad_score = cm.peer_acceptor_reliability(bad_addr, now);
        let unknown_score = cm.peer_acceptor_reliability(unknown_addr, now);

        // Good peer: (8+1)/(10+2) = 0.75
        assert!(
            (good_score - 0.75).abs() < 0.01,
            "good peer should have ~0.75 reliability, got {}",
            good_score
        );
        // Bad peer: (1+1)/(10+2) ≈ 0.167
        assert!(
            (bad_score - 1.0 / 6.0).abs() < 0.01,
            "bad peer should have ~0.167 reliability, got {}",
            bad_score
        );
        // Unknown peer: 0.5 prior
        assert!(
            (unknown_score - 0.5).abs() < f64::EPSILON,
            "unknown peer should have 0.5 reliability, got {}",
            unknown_score
        );
        // Ordering: good > unknown > bad
        assert!(
            good_score > unknown_score,
            "good peer should be more reliable than unknown"
        );
        assert!(
            unknown_score > bad_score,
            "unknown peer should be more reliable than bad peer"
        );
    }

    #[test]
    fn test_acceptor_reliability_failure_only_peers() {
        // Peers with only failures (no successes) should score below the 0.5
        // unknown prior, with more failures producing lower scores.
        let own_addr: SocketAddr = "10.0.0.100:9000".parse().unwrap();
        let cm = make_connection_manager(Some(own_addr), 1, 200, true);
        let now = Instant::now();

        let high_failure_addr: SocketAddr = "10.0.0.1:9000".parse().unwrap();
        let low_failure_addr: SocketAddr = "10.0.0.2:9000".parse().unwrap();

        // High failure: 0 successes, 10 failures → (0+1)/(10+2) ≈ 0.083
        for _ in 0..10 {
            cm.record_acceptor_outcome(high_failure_addr, false, now);
        }
        // Low failure: 0 successes, 3 failures → (0+1)/(3+2) = 0.2
        for _ in 0..3 {
            cm.record_acceptor_outcome(low_failure_addr, false, now);
        }

        let high_score = cm.peer_acceptor_reliability(high_failure_addr, now);
        let low_score = cm.peer_acceptor_reliability(low_failure_addr, now);

        assert!(
            low_score > high_score,
            "peer with fewer failures ({}) should have higher reliability than peer with more ({})",
            low_score,
            high_score
        );
        // Both should be below the unknown prior of 0.5
        assert!(high_score < 0.5, "high-failure peer should be below prior");
        assert!(low_score < 0.5, "low-failure peer should be below prior");
    }

    #[test]
    fn test_acceptor_reliability_ttl_expiry() {
        let cm = crate::ring::ConnectionManager::test_default();
        let addr: SocketAddr = "10.0.0.7:9000".parse().unwrap();
        let now = Instant::now();

        // Record failures
        for _ in 0..5 {
            cm.record_acceptor_outcome(addr, false, now);
        }
        let score = cm.peer_acceptor_reliability(addr, now);
        assert!(score < 0.3, "5 failures should give low score, got {score}");

        // After TTL expires, should return to prior
        let expired = now + ConnectionManager::ACCEPTOR_STATS_TTL + Duration::from_secs(1);
        let score = cm.peer_acceptor_reliability(addr, expired);
        assert!(
            (score - 0.5).abs() < f64::EPSILON,
            "expired stats should return 0.5 prior, got {score}"
        );

        // Cleanup should remove the entry
        cm.cleanup_expired_acceptor_stats(expired);
        // Recording again should start fresh
        cm.record_acceptor_outcome(addr, true, expired);
        let score = cm.peer_acceptor_reliability(addr, expired);
        // 1 success, 0 failures: (1+1)/(1+2) = 0.667
        assert!(
            (score - 2.0 / 3.0).abs() < 0.01,
            "fresh entry after cleanup should reflect new data, got {score}"
        );
    }

    #[test]
    fn test_prune_in_transit_logs_debug_not_info_or_warn() {
        let cm = make_connection_manager(Some(make_addr(8100)), 5, 20, false);
        let keypair = TransportKeypair::new();
        let active_addr = make_addr(8101);
        let absent_addr = make_addr(8102);

        assert!(cm.add_connection(
            Location::new(0.2),
            active_addr,
            keypair.public().clone(),
            false
        ));

        let (logs, guard) = crate::util::test_log_capture::install();
        assert_eq!(cm.prune_in_transit_connection(absent_addr), None);
        assert!(cm.prune_alive_connection(active_addr).is_some());
        drop(guard);

        let captured = logs.lock().unwrap();
        assert!(
            captured.iter().any(|line| {
                line.starts_with("DEBUG ")
                    && line.contains("Pruning connection from ring topology")
                    && line.contains(&absent_addr.to_string())
            }),
            "in-transit prune must log at DEBUG; captured: {captured:?}"
        );
        assert!(
            !captured.iter().any(|line| {
                line.starts_with("INFO ")
                    && line.contains("Pruning connection from ring topology")
                    && line.contains(&absent_addr.to_string())
            }),
            "in-transit prune must NOT log at INFO; captured: {captured:?}"
        );
        assert!(
            captured.iter().any(|line| {
                line.starts_with("DEBUG ")
                    && line.contains("no pending reservation to release for in-transit peer")
                    && line.contains(&absent_addr.to_string())
            }),
            "missing in-transit reservation must log at DEBUG; captured: {captured:?}"
        );
        assert!(
            !captured.iter().any(|line| {
                line.starts_with("WARN ")
                    && line.contains("no pending reservation to release for in-transit peer")
            }),
            "missing in-transit reservation must NOT log at WARN; captured: {captured:?}"
        );
        assert!(
            captured.iter().any(|line| {
                line.starts_with("INFO ")
                    && line.contains("Pruning connection from ring topology")
                    && line.contains(&active_addr.to_string())
            }),
            "active prune must keep logging at INFO; captured: {captured:?}"
        );
    }

    #[test]
    fn test_cleanup_stale_reservations_warns_once_for_expired_and_warns_for_genuine_orphan() {
        let cm = make_connection_manager(Some(make_addr(8110)), 5, 20, false);
        let keypair = TransportKeypair::new();
        let existing_addr = make_addr(8111);
        let expired_addr = make_addr(8112);
        let orphan_addr = make_addr(8113);

        assert!(cm.add_connection(
            Location::new(0.1),
            existing_addr,
            keypair.public().clone(),
            false
        ));
        assert!(cm.should_accept(Location::new(0.4), expired_addr));
        age_reservation(&cm, expired_addr, Duration::from_secs(120));

        // Genuine orphan: present only in location_for_peer, never in pending_reservations.
        cm.location_for_peer
            .write()
            .insert(orphan_addr, Location::new(0.7));

        let (logs, guard) = crate::util::test_log_capture::install();
        let removed = cm.cleanup_stale_reservations();
        drop(guard);

        assert_eq!(
            removed, 3,
            "1 expired reservation + 1 companion location + 1 genuine orphan"
        );
        assert!(!cm.location_for_peer.read().contains_key(&expired_addr));
        assert!(!cm.location_for_peer.read().contains_key(&orphan_addr));

        let captured = logs.lock().unwrap();
        assert!(
            captured.iter().any(|line| {
                line.starts_with("WARN ")
                    && line.contains("Removing stale pending reservation")
                    && line.contains(&expired_addr.to_string())
            }),
            "expired reservation must emit Phase 1 WARN; captured: {captured:?}"
        );
        assert!(
            !captured.iter().any(|line| {
                line.starts_with("WARN ")
                    && line.contains("Removing orphaned location_for_peer entry")
                    && line.contains(&expired_addr.to_string())
            }),
            "expired reservation companion location must NOT double-warn; captured: {captured:?}"
        );
        assert!(
            captured.iter().any(|line| {
                line.starts_with("DEBUG ")
                    && line.contains("Removing location_for_peer entry for expired reservation")
                    && line.contains(&expired_addr.to_string())
            }),
            "expired reservation companion location must log at DEBUG; captured: {captured:?}"
        );
        assert!(
            captured.iter().any(|line| {
                line.starts_with("WARN ")
                    && line.contains("Removing orphaned location_for_peer entry")
                    && line.contains(&orphan_addr.to_string())
            }),
            "genuine orphan location must still emit WARN; captured: {captured:?}"
        );
    }

    #[test]
    fn test_release_pending_reservation_preserves_established_and_silent_when_absent() {
        let cm = make_connection_manager(Some(make_addr(8120)), 5, 20, false);
        let keypair = TransportKeypair::new();
        let established_addr = make_addr(8121);
        let pending_addr = make_addr(8122);
        let absent_addr = make_addr(8123);

        assert!(cm.add_connection(
            Location::new(0.15),
            established_addr,
            keypair.public().clone(),
            false,
        ));
        assert!(cm.should_accept(Location::new(0.45), pending_addr));
        assert!(cm.has_connection_or_pending(pending_addr));

        let (logs, guard) = crate::util::test_log_capture::install();
        assert!(
            cm.release_pending_reservation(pending_addr),
            "releasing an existing pending reservation must return true"
        );
        assert!(
            !cm.has_connection_or_pending(pending_addr),
            "released pending reservation must clear has_connection_or_pending"
        );
        assert!(
            !cm.release_pending_reservation(absent_addr),
            "releasing an absent address must return false"
        );
        assert!(
            !cm.release_pending_reservation(established_addr),
            "releasing an established peer with no reservation must return false"
        );
        drop(guard);

        assert!(
            cm.is_in_ring(established_addr),
            "release_pending_reservation must NEVER remove an established ring connection"
        );
        let captured = logs.lock().unwrap();
        assert!(
            captured.iter().any(|line| {
                line.starts_with("DEBUG ")
                    && line.contains("Cleared stale pending reservation for isolated peer recovery")
                    && line.contains(&pending_addr.to_string())
            }),
            "releasing a present pending reservation must log DEBUG; captured: {captured:?}"
        );
        assert!(
            !captured.iter().any(|line| line.starts_with("WARN ")),
            "release_pending_reservation must not emit WARN logs; captured: {captured:?}"
        );

        // Ownership token guard: a stale token cannot wipe a fresher reservation,
        // while the matching token releases it cleanly.
        assert!(cm.should_accept(Location::new(0.65), pending_addr));
        let token1 = cm
            .pending_reservation_token(pending_addr)
            .expect("first token");
        assert!(
            !cm.release_pending_reservation_if_token(pending_addr, token1 + 999),
            "mismatched token must not release reservation"
        );
        assert!(
            cm.has_connection_or_pending(pending_addr),
            "reservation must remain intact after mismatched token"
        );
        assert!(
            cm.release_pending_reservation_if_token(pending_addr, token1),
            "matching token must release reservation"
        );
        assert!(
            !cm.has_connection_or_pending(pending_addr),
            "matching token release must clear has_connection_or_pending"
        );

        // take_pending_reservation silently consumes a pending reservation and
        // returns None with zero warnings when absent, never touching established peers.
        assert!(cm.should_accept(Location::new(0.75), pending_addr));
        let (take_logs, take_guard) = crate::util::test_log_capture::install();
        assert_eq!(
            cm.take_pending_reservation(pending_addr),
            Some(Location::new(0.75))
        );
        assert!(!cm.has_connection_or_pending(pending_addr));
        assert_eq!(cm.take_pending_reservation(absent_addr), None);
        assert_eq!(cm.take_pending_reservation(established_addr), None);
        drop(take_guard);
        assert!(cm.is_in_ring(established_addr));
        let take_captured = take_logs.lock().unwrap();
        assert!(
            take_captured.iter().any(|line| {
                line.starts_with("DEBUG ")
                    && line.contains("Cleared stale pending reservation for isolated peer recovery")
                    && line.contains(&pending_addr.to_string())
            }),
            "take_pending_reservation must log DEBUG when consuming a present reservation; captured: {take_captured:?}"
        );
        assert!(
            !take_captured.iter().any(|line| line.starts_with("WARN ")),
            "take_pending_reservation must not warn when absent; captured: {take_captured:?}"
        );
    }

    #[test]
    fn test_prune_alive_without_location_cleans_stale_ready_peer() {
        let cm = make_connection_manager_with_readiness(Some(make_addr(8000)), 1, 10, false, 2);
        let transient_addr = make_addr(9601);

        // Simulate a ReadyState arriving on an unpromoted/transient link.
        cm.mark_peer_ready(transient_addr);
        assert!(cm.is_marked_ready(transient_addr));

        // Tearing down the connection must clear ready_peers even when the peer
        // never had an entry in location_for_peer.
        cm.prune_alive_connection(transient_addr);
        assert!(
            !cm.is_marked_ready(transient_addr),
            "prune_alive_connection must clear stale ready_peers entry without location mapping"
        );
    }

    #[test]
    fn test_add_connection_replaced_key_clears_stale_ready_state() {
        let cm = make_connection_manager_with_readiness(Some(make_addr(8000)), 1, 10, false, 2);
        let addr = make_addr(9602);
        let key1 = TransportKeypair::new();
        let key2 = TransportKeypair::new();

        cm.add_connection(Location::new(0.25), addr, key1.public().clone(), false);
        cm.mark_peer_ready(addr);
        assert!(cm.is_marked_ready(addr));

        // A different peer key taking over the same address must not inherit
        // the replaced peer's readiness.
        let outcome =
            cm.add_connection_detailed(Location::new(0.25), addr, key2.public().clone(), false);
        assert_eq!(outcome, RingAddOutcome::ReplacedKey);
        assert!(
            !cm.is_marked_ready(addr),
            "ReplacedKey must clear stale ready_peers entry"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_acceptor_reliability_resets_expired_counts_on_new_outcome() {
        let cm = make_connection_manager(Some(make_addr(8000)), 1, 10, false);
        let acceptor = make_addr(9603);
        let t0 = Instant::now();

        for _ in 0..5 {
            cm.record_acceptor_outcome(acceptor, false, t0);
        }

        // Advance past TTL without running periodic cleanup first.
        let t1 = t0 + ConnectionManager::ACCEPTOR_STATS_TTL + Duration::from_secs(1);
        cm.record_acceptor_outcome(acceptor, true, t1);

        // Expected fresh window: (1 + 1) / (1 + 2) = 2/3, not (1 + 1) / (6 + 2) = 2/8.
        let rel = cm.peer_acceptor_reliability(acceptor, t1);
        assert!(
            (rel - (2.0 / 3.0)).abs() < 1e-9,
            "expired acceptor counts must reset on a new outcome (got {rel})"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_acceptor_reliability_cap_evicts_expired_then_oldest() {
        let cm = make_connection_manager(Some(make_addr(8000)), 1, 10, false);
        let cap = ConnectionManager::ACCEPTOR_STATS_MAX_ENTRIES;
        let t0 = Instant::now();
        let addr_of = |i: usize| -> SocketAddr {
            SocketAddr::from(([10, 80, (i / 256) as u8, (i % 256) as u8], 9000))
        };

        // Record one entry at t0, then advance 10 seconds and fill the rest of
        // the cap so `addr_of(0)` is the oldest entry.
        cm.record_acceptor_outcome(addr_of(0), true, t0);
        let t1 = t0 + Duration::from_secs(10);
        for i in 1..cap {
            cm.record_acceptor_outcome(addr_of(i), true, t1);
        }
        assert_eq!(cm.acceptor_reliability.read().len(), cap);

        // Updating an already-tracked peer at capacity must not evict anyone.
        cm.record_acceptor_outcome(addr_of(1), false, t1 + Duration::from_secs(1));
        assert_eq!(cm.acceptor_reliability.read().len(), cap);
        assert!(cm.acceptor_reliability.read().contains_key(&addr_of(0)));

        // Inserting a brand-new peer when all entries are fresh evicts the
        // oldest `last_updated` entry (`addr_of(0)`).
        let fresh_new = addr_of(cap);
        let t2 = t1 + Duration::from_secs(2);
        cm.record_acceptor_outcome(fresh_new, true, t2);
        {
            let map = cm.acceptor_reliability.read();
            assert_eq!(map.len(), cap);
            assert!(
                !map.contains_key(&addr_of(0)),
                "oldest fresh acceptor must be evicted at capacity"
            );
            assert!(map.contains_key(&fresh_new));
            assert!(map.contains_key(&addr_of(1)));
        }

        // Advance so `addr_of(2..cap)` at t1 expire while `addr_of(1)` and
        // `fresh_new` remain fresh: inserting another new peer must sweep the
        // expired entries first and spare the fresh ones.
        let t3 = t1 + ConnectionManager::ACCEPTOR_STATS_TTL;
        let another_new = addr_of(cap + 1);
        cm.record_acceptor_outcome(another_new, true, t3);
        let map = cm.acceptor_reliability.read();
        assert_eq!(
            map.len(),
            3,
            "all expired entries must be swept at capacity, leaving only the 3 fresh peers"
        );
        assert!(map.contains_key(&addr_of(1)), "fresh peer must survive");
        assert!(map.contains_key(&fresh_new), "fresh peer must survive");
        assert!(map.contains_key(&another_new));
        assert!(
            !map.contains_key(&addr_of(2)),
            "expired peers must be swept before evicting fresh ones"
        );
        assert!(
            !map.contains_key(&addr_of(3)),
            "all expired peers must be swept, not only the smallest key"
        );
    }

    #[test]
    fn test_concurrent_add_and_prune_leaves_no_orphaned_per_peer_state() {
        use std::sync::Barrier;

        let cm = Arc::new(make_connection_manager(Some(make_addr(8000)), 1, 20, false));
        let addr = make_addr(9610);
        let key = TransportKeypair::new();
        let pub_key = key.public().clone();
        let mut observed_pruned = 0usize;

        for round in 0..200 {
            let start = Arc::new(Barrier::new(2));
            let cm_add = Arc::clone(&cm);
            let s_add = Arc::clone(&start);
            let pk = pub_key.clone();
            let cm_prune = Arc::clone(&cm);
            let s_prune = Arc::clone(&start);
            // Alternate spawn order across rounds so neither thread is
            // systematically biased to release the barrier first on 1-2 vCPU runners.
            let (t1, t2) = if round % 2 == 0 {
                (
                    std::thread::spawn(move || {
                        s_add.wait();
                        cm_add.add_connection(Location::new(0.4), addr, pk, false);
                    }),
                    std::thread::spawn(move || {
                        s_prune.wait();
                        cm_prune.prune_alive_connection(addr);
                    }),
                )
            } else {
                (
                    std::thread::spawn(move || {
                        s_prune.wait();
                        cm_prune.prune_alive_connection(addr);
                    }),
                    std::thread::spawn(move || {
                        s_add.wait();
                        cm_add.add_connection(Location::new(0.4), addr, pk, false);
                    }),
                )
            };
            t1.join().expect("worker 1");
            t2.join().expect("worker 2");

            // Check invariant directly WITHOUT calling a cleanup prune first:
            // whenever the peer is not in the ring, neither connected_since nor
            // peer_health may retain an orphaned entry from a racing add.
            if !cm.is_in_ring(addr) {
                observed_pruned += 1;
                assert!(
                    cm.connected_since(addr).is_none(),
                    "orphaned connected_since entry left after racing add + prune"
                );
                assert!(
                    !cm.peer_health.lock().stats.contains_key(&addr),
                    "orphaned peer_health entry left after racing add + prune"
                );
            }
        }
        assert!(
            observed_pruned > 0,
            "test must observe at least one round ending with peer pruned"
        );
    }
}

#[cfg(test)]
#[path = "lattice_degree_model.rs"]
mod lattice_degree_model;
