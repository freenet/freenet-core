//! # Connect Protocol
//!
//! This module implements the connect protocol for establishing peer connections in the Freenet
//! network. Understanding this protocol is essential for working on topology and routing.
//!
//! ## Key Concepts
//!
//! - **Joiner**: The peer initiating the connection request
//! - **Relay**: Any peer that receives and processes the request (first hop is often a gateway,
//!   but can be any known peer)
//! - **Acceptor**: A peer that agrees to connect with the joiner
//!
//! ## Critical Behavior: Accept at (or Near) the Terminus
//!
//! **Relays ACCEPT when they can't forward to a closer peer** (terminus). Relays within
//! `NEAR_TERMINUS_DISTANCE` of the target may also accept probabilistically while still
//! forwarding (near-terminus acceptance). For a single request:
//!
//! ```text
//! Joiner sends ConnectRequest targeting location 0.3
//!     |
//!     v
//! Gateway (loc=0.7) ──> FORWARDS toward 0.3 (not at terminus, doesn't accept)
//!     |
//!     v
//! Relay A (loc=0.5) ──> FORWARDS toward 0.3 (not at terminus, doesn't accept)
//!     |
//!     v
//! Relay B (loc=0.35) ──> FORWARDS toward 0.3 (not at terminus, doesn't accept)
//!     |
//!     v
//! Relay C (loc=0.31) ──> ACCEPTS (at terminus - no closer peer to forward to)
//! ```
//!
//! The joiner typically receives one ConnectResponse from the terminus, plus one more for
//! each near-terminus relay that also accepted. To get multiple connections, the joiner sends multiple ConnectRequests
//! targeting different locations. Terminus acceptance makes the acceptor land near the
//! joiner's `desired_location`; the choice of `desired_location` (see "Why Target Location
//! Matters") is what shapes the distance distribution of the joiner's connections.
//!
//! ## Message Flow
//!
//! 1. **ConnectRequest**: Joiner → Relay₁ → Relay₂ → ... (routed toward `desired_location`)
//! 2. **ConnectResponse**: Each acceptor → back through relay chain → Joiner
//! 3. **ObservedAddress**: First relay → Joiner (tells joiner their external IP for NAT traversal)
//!
//! ## Address Discovery (NAT Traversal)
//!
//! The joiner typically doesn't know its external address (behind NAT). The protocol handles this:
//!
//! 1. Joiner creates ConnectRequest with `joiner.peer_addr = Unknown`
//! 2. First relay observes joiner's address from UDP packet source
//! 3. First relay fills in `joiner.peer_addr` and sends `ObservedAddress` back to joiner
//! 4. Subsequent relays see the already-filled address
//!
//! ## Acceptance Criteria
//!
//! Relays accept connect requests at the routing terminus - meaning they can't forward to a
//! peer closer to the target location - so the acceptor is near `desired_location` rather
//! than whichever relay the request happened to pass through. If the terminus declines
//! (e.g. the joiner is already connected or pending there, or it is at capacity), the
//! request routes uphill, bounded by `uphill_budget`, and a peer farther from the target
//! may accept instead.
//!
//! **Algorithm** (`RelayState::handle_request`):
//! 1. First, check if we can forward to a closer peer via `select_next_hop()`
//! 2. If we CAN forward: forward. If we are within `NEAR_TERMINUS_DISTANCE` of the target,
//!    also accept with a probability that grows as we get closer, if `should_accept()` allows
//! 3. If we CAN'T forward (terminus): accept if `should_accept()` allows, otherwise route
//!    uphill. A relay that has already forwarded never also accepts at terminus.
//!
//! Without UDP (`breaker::udp_fallback()` false), a node that would decide `Native` but
//! cannot admit the native setup also counts as unable to accept, in both steps 2 and 3
//! (`RelayState::plan_acceptance`, #6615): a `Udp` decision could not be dialled.
//!
//! Address scope (#6378, `ScopeFilter`), applied by every relay that has learned a public
//! address, home nodes included. A peer such a relay sees on a private address is behind
//! its own NAT and reaches it through hairpin NAT; the address works from this relay alone.
//! So the relay:
//! - forwards (and routes uphill) a public joiner only to neighbours it sees on public
//!   addresses (`crosses_address_scope`);
//! - never forwards a joiner it sees on a private address: it accepts it itself if
//!   `should_accept` allows, otherwise rejects with `JoinerOutOfScope`;
//! - refuses with `JoinerOutOfScope`, before routing, a private joiner address filled in
//!   by an upstream relay it sees on a public address (a host on that relay's LAN).
//!
//! `JoinerOutOfScope` marks a rejected private joiner only, so telemetry can count the
//! #6378 case. A public joiner whose only hops the rule removed gets the ordinary
//! topology reason. "Public address" is this relay's own socket address as the ring
//! knows it (observed, configured or the listener's), classified by
//! `is_non_global_observed_ip`.
//!
//! `should_accept()` (`ConnectionManager::should_accept`) applies capacity limits and the
//! Kleinberg gap score (see the `topology` module docs):
//! - At max_connections → **reject** (except nearest-neighbor lattice edges)
//! - Below min_connections → accept below 3 open connections, then probabilistically,
//!   favoring candidates that fill gaps in log-distance coverage
//! - Between min and max → feed the gap score through the `ConnectionEvaluator`
//!
//! ## Joining With No Ring Connection
//!
//! A gateway join sent while the joiner has no ring connection (`bootstrap` module, #5858):
//! - **Overlaps.** The startup loop and the maintenance loop's zero-connection fallback share
//!   one `BootstrapPacer`. A round runs in the background, so the next starts after a
//!   jittered backoff (5, 10, 20, then 30 s) without waiting for earlier CONNECTs, which
//!   still collect replies to their TTL. At most `MAX_OUTSTANDING_BOOTSTRAP_ROUNDS` are
//!   outstanding; the backoff resets once a ring connection has lasted 30 s.
//! - **Dials concurrently.** Up to `MAX_CONCURRENT_ACCEPTOR_DIALS` acceptors are dialled at
//!   once, so an unreachable acceptor cannot hold a reachable one past its hole-punch
//!   window. A peer that already has a connection still dials one at a time.
//! - **Redials a dead gateway link.** While the joiner does not know its address, the
//!   gateway answers with `ObservedAddress`; two joins in a row through one gateway without
//!   it by `GATEWAY_ANSWER_DEADLINE` drop that transport so the next round re-handshakes
//!   (at most once per 2 min per gateway).
//! - **Finishes its dials.** However collection ends (Rejected, TTL, the waiter closing),
//!   the acceptors already taken are still dialled, at most `acceptor_limit` per CONNECT.
//!
//! ## Routing
//!
//! The request is routed toward `desired_location` using greedy routing:
//! - Each relay forwards to its neighbor closest to `desired_location`
//! - The `visited` list prevents routing loops
//! - TTL decrements at each hop
//!
//! ## Why Target Location Matters
//!
//! The small-world (Kleinberg 1/d) structure comes from WHICH locations a peer targets, not
//! from terminus acceptance itself. Terminus acceptance only ensures each new connection
//! lands near its target; target selection and acceptance scoring together aim for
//! connections spread roughly uniformly in log-distance (the 1/d distribution).
//!
//! In `join_ring_request` (used for gateway joins, cached-peer reconnects and the startup
//! loop):
//! - Fewer than `GAP_TARGET_THRESHOLD` (3) connections: target the peer's own location, with
//!   jitter after consecutive failures (and an occasional widened step once jitter saturates)
//! - `GAP_TARGET_THRESHOLD` or more: target the midpoint of the largest gap in the peer's
//!   connection distances in log-distance space (`small_world_rand::gap_target`), falling
//!   back to jitter if there are fewer than 3 distinct neighbor locations
//!
//! Ring maintenance (`TopologyManager::adjust_topology`, executed by `Ring::acquire_new`)
//! chooses its own targets: own location and evenly spaced ring locations during bootstrap,
//! then directional gap targets (see the `topology` module docs).

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

use futures::{StreamExt, stream::FuturesUnordered};
#[cfg(test)]
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::config::{GlobalExecutor, GlobalRng};
use crate::dev_tool::Location;
use crate::message::{InnerMessage, NodeEvent, Transaction};
use crate::node::OpManager;
use crate::node::network_status::StartupRoundOutcome;
use crate::operations::OpError;
use crate::ring::{
    FirstHopFallbackCause, KnownPeerKeyLocation, PeerAddr, PeerKeyLocation,
    UNREACHABLE_JOINER_MIN_REPORTS,
};
use crate::router::{EstimatorType, IsotonicEstimator, IsotonicEvent};
use crate::transport::TransportKeypair;
use crate::util::{Contains, IterExt};

use super::VisitedPeers;

pub(crate) mod bootstrap;
pub(crate) mod native;
pub(crate) mod op_ctx_task;
mod wire;

#[cfg(any(test, feature = "testing"))]
pub(crate) use wire::carries_native_fields;
#[cfg(any(test, feature = "testing"))]
pub(crate) use wire::connect_wire_index;
#[cfg(any(test, feature = "testing"))]
pub use wire::sim_trace as native_wire_trace;

#[cfg(test)]
const FORWARD_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(20);
const RECENCY_COOLDOWN: Duration = Duration::from_secs(30);

/// Minimum forward estimator score for a peer to be considered for CONNECT forwarding.
/// Peers scoring below this threshold are filtered out when alternatives exist,
/// preventing routing through known-bad paths.
const MIN_FORWARD_SCORE: f64 = 0.15;

/// Ring distance threshold below which a relay may probabilistically accept a
/// connection even when it can still forward. This implements "near-terminus
/// acceptance" — relays that are close to the target both accept AND forward,
/// giving the joiner more diverse connection options without waiting to reach
/// the strict terminus.
///
/// Value 0.05 = within 5% of the ring from the target. At this distance the
/// relay is topologically relevant to the joiner.
const NEAR_TERMINUS_DISTANCE: f64 = 0.05;

/// Base probability that a near-terminus relay accepts while forwarding.
/// Actual probability scales linearly with proximity: closer = higher chance.
/// At distance 0 this is the full probability; at `NEAR_TERMINUS_DISTANCE` it's 0.
const NEAR_TERMINUS_ACCEPT_PROB: f64 = 0.6;

/// Tolerance band for reliability-based uphill peer selection.
/// Candidates within this delta of the best reliability score are
/// treated as equivalent, allowing distance-based partitioning to
/// differentiate among similarly-reliable peers.
const UPHILL_RELIABILITY_TOLERANCE: f64 = 0.1;

/// Filter out scored peers below `MIN_FORWARD_SCORE` when alternatives exist.
///
/// If filtering would leave zero scored peers AND zero eligible (unscored) peers,
/// the scored list is left unchanged so we still have a fallback.
fn filter_low_score_peers<T>(scored: &mut Vec<(f64, T)>, eligible_count: usize) {
    if scored.len() + eligible_count <= 1 {
        return;
    }
    let survivors = scored
        .iter()
        .filter(|(s, _)| *s >= MIN_FORWARD_SCORE)
        .count();
    // Only filter if at least one scored peer survives OR unscored fallbacks exist.
    if survivors > 0 || eligible_count > 0 {
        scored.retain(|(score, _)| *score >= MIN_FORWARD_SCORE);
    }
}

/// Top-level message envelope used by the new connect handshake.
///
/// Encoded through [`wire::ConnectMsgWire`]: the native offer and decision
/// reach the wire only through `wire::encode_for_peer`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(try_from = "wire::ConnectMsgWire", into = "wire::ConnectMsgWire")]
pub(crate) enum ConnectMsg {
    /// Join request that travels *towards* the target location.
    /// Routing is determined by `payload.desired_location`, not an embedded target.
    /// The sender is determined from the transport layer's source address.
    Request {
        id: Transaction,
        payload: ConnectRequest,
    },
    /// Join acceptance that travels back along the discovered path.
    /// Routing uses hop-by-hop via `upstream_addr` stored in operation state.
    /// The sender is determined from the transport layer's source address.
    Response {
        id: Transaction,
        payload: ConnectResponse,
    },
    /// Informational packet letting the joiner know the address a peer observed.
    /// Routing uses hop-by-hop via `upstream_addr` stored in operation state.
    ObservedAddress {
        id: Transaction,
        address: SocketAddr,
    },
    /// Explicit rejection sent back when a relay at terminus can't accept and has
    /// no routing options. Travels hop-by-hop back to the joiner like Response.
    Rejected {
        id: Transaction,
        desired_location: Location,
    },
    /// Sent by the joiner upstream to its first hop (gateway) when hole-punch to an
    /// acceptor fails. Each relay that receives it may forward it downstream (toward
    /// the acceptor-facing relay for re-routing) or try re-routing locally. If no
    /// relay can re-route, propagates back upstream to the joiner.
    ConnectFailed {
        id: Transaction,
        failed_acceptor_addr: SocketAddr,
    },
}

impl InnerMessage for ConnectMsg {
    fn id(&self) -> &Transaction {
        match self {
            ConnectMsg::Request { id, .. }
            | ConnectMsg::Response { id, .. }
            | ConnectMsg::ObservedAddress { id, .. }
            | ConnectMsg::Rejected { id, .. }
            | ConnectMsg::ConnectFailed { id, .. } => id,
        }
    }

    fn requested_location(&self) -> Option<Location> {
        match self {
            ConnectMsg::Request { payload, .. } => Some(payload.desired_location),
            ConnectMsg::Rejected {
                desired_location, ..
            } => Some(*desired_location),
            ConnectMsg::Response { .. }
            | ConnectMsg::ObservedAddress { .. }
            | ConnectMsg::ConnectFailed { .. } => None,
        }
    }
}

impl fmt::Display for ConnectMsg {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConnectMsg::Request { payload, .. } => write!(
                f,
                "ConnectRequest {{ desired: {}, ttl: {}, uphill: {}, joiner: {} }}",
                payload.desired_location, payload.ttl, payload.uphill_budget, payload.joiner
            ),
            ConnectMsg::Response { payload, .. } => {
                write!(f, "ConnectResponse {{ acceptor: {} }}", payload.acceptor,)
            }
            ConnectMsg::ObservedAddress { address, .. } => {
                write!(f, "ObservedAddress {{ address: {address} }}")
            }
            ConnectMsg::Rejected {
                desired_location, ..
            } => {
                write!(f, "Rejected {{ desired: {desired_location} }}")
            }
            ConnectMsg::ConnectFailed {
                failed_acceptor_addr,
                ..
            } => {
                write!(
                    f,
                    "ConnectFailed {{ failed_acceptor: {failed_acceptor_addr} }}"
                )
            }
        }
    }
}

/// Maximum number of uphill routing hops per CONNECT transaction.
///
/// Uphill routing occurs when a terminus peer cannot accept a connection
/// (already connected, at capacity, NAT failure) and forwards the request
/// away from the target to give other peers a chance.
///
/// This budget bounds amplification to O(UPHILL_BUDGET) messages per transaction,
/// independent of TTL. With ~84% NAT hole-punch failure rate in production,
/// 8 candidates give P(at least one success) ≈ 1 - 0.84^8 ≈ 72%.
pub(crate) const DEFAULT_UPHILL_BUDGET: u8 = 8;

/// Maximum number of retries a single relay may attempt after receiving
/// downstream `ConnectMsg::Rejected` for one CONNECT transaction (1 initial
/// forward + up to 2 retries = 3 forwards). Bounds DFS branching factor per
/// relay so dead-end joiner transactions cannot explode combinatorially across
/// the ring (#6512).
pub(crate) const MAX_RELAY_REJECT_RETRIES: usize = 2;

/// Maximum number of re-routes a single relay may attempt after receiving
/// `ConnectMsg::ConnectFailed` (hole-punch failure) for one CONNECT
/// transaction. Kept separate from [`MAX_RELAY_REJECT_RETRIES`] so synchronous
/// rejections cannot starve NAT hole-punch recovery, which is already
/// naturally paced by the joiner's dial timeouts.
pub(crate) const MAX_RELAY_CONNECT_FAILED_RETRIES: usize = DEFAULT_UPHILL_BUDGET as usize;

/// Whether forwarding a CONNECT for a joiner at `joiner` to `candidate` would
/// put the two in different address scopes, as seen by a relay at `own` (#6378).
///
/// A relay fills in the joiner's address from the packet source, and the
/// acceptor's address the same way on the way back, so the two ends learn each
/// other's addresses as the relays next to them see them. When a relay has a
/// public address but sees a peer on a non-global one (RFC 1918, loopback,
/// link-local, ULA, CGNAT; see [`crate::ring::is_non_global_observed_ip`]),
/// that peer sits behind the relay's own NAT and reaches it through hairpin
/// NAT, so the address works from the relay alone. A peer on the public
/// internet given it punches toward a private address of its own network and
/// the connection never forms: every handshake attempt goes unanswered
/// (`max connection attempts reached`, `failed_sends=0`). A peer behind the
/// same home router as a gateway could join through that gateway only by the
/// gateway accepting it itself, and the gateway could not offer it to anyone
/// as an acceptor.
///
/// So a relay with a public address pairs only same-scope ends: a public
/// joiner goes only to public neighbours. A non-global joiner is not
/// forwarded at all (see [`ScopeFilter`]), so this function decides only the
/// public-joiner case in practice. A relay whose own address is not public (an
/// all-LAN or loopback network, every simulation) applies no rule, and neither
/// does one missing any of the three addresses.
///
/// The rule applies to every hop, not only acceptors: a relay cannot tell
/// whether a neighbour will accept or forward, and a neighbour that accepts is
/// reported to the joiner at the address this relay sees it at. A neighbour
/// reachable only on a private address is therefore not used as a hop for a
/// public joiner even when it would have forwarded on to a public acceptor.
fn crosses_address_scope(
    own: Option<SocketAddr>,
    joiner: Option<SocketAddr>,
    candidate: Option<SocketAddr>,
) -> bool {
    use crate::ring::is_non_global_observed_ip;
    let (Some(own), Some(joiner), Some(candidate)) = (own, joiner, candidate) else {
        return false;
    };
    if is_non_global_observed_ip(&own.ip()) {
        return false;
    }
    is_non_global_observed_ip(&joiner.ip()) != is_non_global_observed_ip(&candidate.ip())
}

/// The address-scope rule (#6378) for one relay decision, handed to hop
/// selection so that out-of-scope neighbours never enter the candidate pool
/// (and so never take part in scoring or the low-score filter).
pub(crate) struct ScopeFilter {
    own: Option<SocketAddr>,
    joiner: Option<SocketAddr>,
    /// The joiner's address is non-global, while this relay and the upstream
    /// it got the request from both sit on the public side as this relay
    /// sees them. The address was then filled in by a relay across the
    /// internet from its own packet source and names a host on THAT relay's
    /// LAN, which neither this relay nor any neighbour of it can reach: the
    /// relay refuses before routing (`JoinerOutOfScope`).
    ///
    /// An upstream this relay sees on a non-global address shares a network
    /// with it (an all-LAN relay with no public address forwarding to this
    /// one), so the joiner may be reachable here and is not refused; it is
    /// still not forwarded (`joiner_private`). A joiner this relay observed
    /// itself is its own upstream, non-global too, so it is never refused here.
    joiner_unreachable: bool,
    /// The joiner's address is non-global and this relay's own is public. No
    /// neighbour is a usable hop: under hairpin NAT this relay sees the joiner
    /// at the router's LAN address with a port only this relay's own flow
    /// maps, so even a LAN neighbour cannot reach it there (and that
    /// neighbour, which reaches this relay by its public address, would refuse
    /// the joiner as foreign). The relay accepts the joiner itself or rejects.
    joiner_private: bool,
    /// Set when the filter turned a candidate away (whether or not another
    /// filter would also have), for the per-decision log line
    /// (`RelayState::log_scope_exclusions`). Selection is synchronous; do not
    /// hold a `ScopeFilter` across an `.await` (`Cell` is not `Sync`).
    excluded_any: std::cell::Cell<bool>,
}

impl ScopeFilter {
    fn new(own: Option<SocketAddr>, joiner: Option<SocketAddr>, upstream: SocketAddr) -> Self {
        use crate::ring::is_non_global_observed_ip;
        let joiner_private = match (own, joiner) {
            (Some(own), Some(joiner)) => {
                !is_non_global_observed_ip(&own.ip()) && is_non_global_observed_ip(&joiner.ip())
            }
            _ => false,
        };
        let joiner_unreachable = joiner_private && !is_non_global_observed_ip(&upstream.ip());
        Self {
            own,
            joiner,
            joiner_unreachable,
            joiner_private,
            excluded_any: std::cell::Cell::new(false),
        }
    }

    /// Whether `candidate` must not be this decision's next hop.
    pub(crate) fn excludes(&self, candidate: &PeerKeyLocation) -> bool {
        let excluded = self.joiner_private
            || crosses_address_scope(self.own, self.joiner, candidate.socket_addr());
        if excluded {
            self.excluded_any.set(true);
        }
        excluded
    }
}

/// Minimum retention window for remembering recently relayed CONNECT
/// transaction IDs (`OpManager::recent_relay_connect_requests`). Matches
/// `OPERATION_TTL` (60 s); entries live 1 to 2 generations (60 to 120 s) so
/// late DFS sibling branches never re-enter an already-exhausted relay (#6512).
pub(crate) const CONNECT_RECENT_TX_RETENTION: Duration = Duration::from_secs(60);

/// Maximum transaction IDs per generation in `recent_relay_connect_requests`.
/// Two generations hold at most 32,768 `Transaction` IDs (~3.2 MiB with hash
/// table overhead), covering bursts far above normal fleet CONNECT rates.
pub(crate) const CONNECT_RECENT_TX_GENERATION_CAP: usize = 16_384;

/// Two-message request payload.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ConnectRequest {
    /// Joiner's advertised location (fallbacks to the joiner's socket address).
    pub desired_location: Location,
    /// Joiner's identity and address. When the joiner creates this request,
    /// `joiner.peer_addr` is set to `PeerAddr::Unknown` because the joiner
    /// doesn't know its own external address (especially behind NAT).
    /// The first recipient (gateway) fills this in from the packet source address.
    pub joiner: PeerKeyLocation,
    /// Remaining hops before the request stops travelling.
    pub ttl: u8,
    /// Bloom filter tracking visited peers to prevent routing loops.
    /// Uses transaction-specific hashing for privacy (same peer hashes differently
    /// in different transactions, preventing topology inference).
    pub visited: VisitedPeers,
    /// Remaining uphill routing budget. Decremented only when routing away
    /// from the target (uphill hops). Normal toward-target hops use only TTL.
    /// Bounds amplification to O(uphill_budget) per transaction regardless of TTL.
    #[serde(default = "default_uphill_budget")]
    pub uphill_budget: u8,
    /// The joiner's QUIC-native offer. Never in these bytes: it travels in
    /// the `RequestNative` wire variant, to peers at or above the floor
    /// (`wire::encode_for_peer`), and is `None` after any other hop.
    /// Set by `prepare_join_request`; a relay keeps it in
    /// `RelayState.request`, so every re-route re-sends it.
    #[serde(skip)]
    pub native_offer: Option<native::NativeOffer>,
}

fn default_uphill_budget() -> u8 {
    DEFAULT_UPHILL_BUDGET
}

/// Acceptance payload returned by candidates.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct ConnectResponse {
    /// The peer that accepted the join request.
    pub acceptor: PeerKeyLocation,
    /// The acceptor's QUIC-native decision, `Some` when the request carried
    /// an offer. Never in these bytes: it travels in the `ResponseNative` wire
    /// variant, to peers at or above the floor, and is `None` after any other
    /// hop, which the joiner reads as `Udp`.
    #[serde(skip)]
    pub native_decision: Option<native::NativeDecision>,
}

/// State machine retained for in-file relay/joiner unit tests
/// (`tests::*` in this file). Production CONNECT runs entirely on the
/// drivers in `op_ctx_task.rs` and rebuilds `RelayState`
/// in task locals; nothing constructs `ConnectState::Relaying` or
/// `Completed` outside the test module.
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub(crate) enum ConnectState {
    WaitingForResponses(JoinerState),
    Relaying(Box<RelayState>),
    Completed,
}

#[derive(Debug, Clone)]
#[allow(dead_code)] // Fields only read by in-file unit tests.
pub(crate) struct JoinerState {
    pub target_connections: usize,
    pub observed_address: Option<SocketAddr>,
    pub accepted: HashSet<PeerKeyLocation>,
    pub last_progress: Instant,
    pub started_without_address: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct RelayState {
    /// Address of the peer that sent us this request (for response routing).
    /// This is determined from the transport layer's source address.
    pub upstream_addr: SocketAddr,
    pub request: ConnectRequest,
    pub forwarded_to: Option<PeerKeyLocation>,
    /// When the request was forwarded to `forwarded_to` peer.
    /// Used for GC timeout logging and diagnostics.
    pub forwarded_at: Option<Instant>,
    pub observed_sent: bool,
    pub accepted_locally: bool,
    /// Set to true after successfully forwarding a ConnectResponse upstream.
    /// Prevents false "uphill route timed out" logging in GC, and preserves
    /// `forwarded_to` for ConnectFailed downstream propagation.
    pub response_forwarded: bool,
    /// Number of downstream `Rejected` replies already handled by this relay
    /// for this transaction. Capped at [`MAX_RELAY_REJECT_RETRIES`] (#6512).
    pub reject_retries: usize,
    /// Number of downstream `ConnectFailed` re-routes already handled by this
    /// relay for this transaction. Capped separately at
    /// [`MAX_RELAY_CONNECT_FAILED_RETRIES`] so hole-punch recovery is not
    /// starved by synchronous rejections (#6512).
    pub connect_failed_retries: usize,
}

/// Abstractions required to evaluate an inbound connect request at an
/// intermediate peer.
pub(crate) trait RelayContext {
    /// Location of the current peer.
    fn self_location(&self) -> &PeerKeyLocation;

    /// Determine whether we should accept the joiner immediately.
    ///
    /// Takes a `KnownPeerKeyLocation` to enforce at compile time that the joiner's
    /// address must be known before acceptance decisions can be made.
    fn should_accept(&self, joiner: &KnownPeerKeyLocation) -> bool;

    /// Cause-tagged first-hop fallback admission check for a joiner this node
    /// reaches directly after repeated failed-acceptor reports
    /// (`ConnectFailed`, #6247) or downstream rejections (`Rejected`, #6735)
    /// ([`RelayState::accept_unreachable_joiner`] /
    /// [`RelayState::accept_rejected_joiner`]). Skips the topology filter
    /// of [`Self::should_accept`] and keeps its hard limits; see
    /// `ConnectionManager::should_accept_first_hop_fallback`.
    fn should_accept_first_hop_fallback(
        &self,
        joiner: &KnownPeerKeyLocation,
        cause: FirstHopFallbackCause,
    ) -> bool;

    /// `None` for a joiner that can be in the ring with this node. For one that
    /// has only IPv6 while this node is in the IPv4 ring (#7074), whether this
    /// node can serve it as a leaf over the connection it holds to it.
    fn leaf_admission(&self, joiner_addr: SocketAddr) -> Option<bool>;

    /// Records a first-hop fallback failure report (`ConnectFailed` or
    /// `Rejected`) for the joiner at `joiner_addr` and returns its reports in
    /// the current window, kept across the joiner's transactions (#6247,
    /// #6735); see `ConnectionManager::record_unreachable_joiner_report`.
    fn record_unreachable_joiner_report(&self, joiner_addr: SocketAddr) -> u32;

    /// Choose the next hop for the request, avoiding peers already visited
    /// and peers `scope` excludes (#6378).
    fn select_next_hop(
        &self,
        desired_location: Location,
        visited: &VisitedPeers,
        scope: &ScopeFilter,
        recency: &HashMap<PeerKeyLocation, Instant>,
        estimator: &ConnectForwardEstimator,
    ) -> Option<PeerKeyLocation>;

    /// Choose an uphill hop for the request when at terminus but cannot accept.
    /// "Uphill" means routing AWAY from the target (farther from desired_location),
    /// which gives peers farther from the target a chance to accept. Peers
    /// `scope` excludes are never chosen (#6378).
    fn select_uphill_hop(
        &self,
        desired_location: Location,
        visited: &VisitedPeers,
        scope: &ScopeFilter,
        recency: &HashMap<PeerKeyLocation, Instant>,
    ) -> Option<PeerKeyLocation>;

    /// This node's readiness for QUIC-native connections, read when it
    /// decides as acceptor (`NativeConnectState::acceptor_readiness`).
    fn native_readiness(&self) -> native::NativeReadiness;

    /// Whether this node holds a transport to the joiner, by key or by
    /// address, read when it decides as acceptor. An existing transport is
    /// reused, so the decision is then `Udp`.
    fn holds_transport_to(&self, joiner: &PeerKeyLocation) -> bool;

    /// Admits a native setup with the joiner before this node, as acceptor,
    /// decides `Native` (`NativeConnectState::admit_acceptor_setup`). A refusal
    /// decides `Udp` while UDP exists, and without UDP the node asks before
    /// it commits to accepting and declines the joiner on a refusal
    /// ([`RelayState::plan_acceptance`], #6615). The ticket rides in the
    /// `AcceptOutcome` and is dropped at the acceptor's native dial deadline.
    fn admit_native_setup(
        &self,
        joiner: &PeerKeyLocation,
    ) -> Result<native::SetupTicket, native::SetupAdmissionRefusal>;

    /// Whether a native setup with the joiner would be admitted now, without
    /// taking one (`NativeConnectState::acceptor_setup_room`).
    fn native_setup_room(
        &self,
        joiner: &PeerKeyLocation,
    ) -> Result<(), native::SetupAdmissionRefusal>;
}

/// Bundle of the two side-effects a relay must emit atomically when it
/// decides to accept a CONNECT request: the `ConnectResponse` message to send
/// upstream AND the `PeerKeyLocation` of the joiner whose transient transport
/// connection must be promoted to a ring connection.
///
/// These MUST be handled together. Accepting without promoting leaves the
/// joiner stuck in `transient_connections` on the acceptor, so downstream
/// lookups like `get_peer_by_addr` (used by subscribe interest registration
/// and broadcast fan-out) cannot find the peer. This was the root cause of
/// issue #3838 — the `Rejected`/`ConnectFailed` retry paths in
/// `process_message` had drifted apart and sent the response without
/// promoting the joiner. Combining the two fields into one struct makes that
/// class of bug unrepresentable.
#[derive(Debug)]
pub(crate) struct AcceptOutcome {
    pub response: ConnectResponse,
    pub joiner: PeerKeyLocation,
    /// The comparison arm of the decision in `response`
    /// ([`native::acceptor_arm`]), kept for the dial's outcome.
    pub native_arm: Option<crate::transport::ConnectArm>,
    /// The native setup admission a `Native` decision holds until the
    /// acceptor's native dial deadline; dropped with an accept that is never
    /// dispatched, which releases it.
    pub native_admission: Option<native::SetupTicket>,
}

/// Why a relay could not accept/forward and rejected the request.
///
/// Five diagnostically different conditions that must stay distinguishable
/// downstream: [`NoUphillPeers`](Self::NoUphillPeers) is a
/// topology/connectivity condition (nothing unvisited left to route to),
/// [`JoinerOutOfScope`](Self::JoinerOutOfScope) is the address-scope rule
/// leaving no hop for this joiner (#6378),
/// [`UphillBudgetExhausted`](Self::UphillBudgetExhausted) is the
/// amplification bound working as designed,
/// [`TtlExhausted`](Self::TtlExhausted) is the request running out of network
/// reach, and [`RetryLimitReached`](Self::RetryLimitReached) is the per-relay
/// backtracking retry cap bounding DFS fan-out (#6512). The budget and TTL
/// bounds have different remedies, which is why they are separate variants
/// rather than one.
///
/// Carried *inside* [`RelayActions::rejected`] rather than as a second field
/// beside a bool, so that a call site cannot consume the fact of a rejection
/// without also getting its cause. That is the same reasoning as
/// [`AcceptOutcome`] (#3838): paired fields which are only meaningful
/// together drift apart at different call sites, and the type system should
/// forbid it rather than a comment asking callers to remember.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RejectReason {
    /// At terminus, cannot accept, and `select_uphill_hop` found no
    /// unvisited strictly-uphill candidate. A topology/connectivity
    /// condition — there is nowhere left to route.
    NoUphillPeers,
    /// At terminus, cannot accept, and the uphill budget is spent. The
    /// amplification bound working as designed; the knob is
    /// `DEFAULT_UPHILL_BUDGET`.
    UphillBudgetExhausted,
    /// At terminus, cannot accept, and the TTL is spent. The request ran
    /// out of network reach; the knob is `max_hops_to_live`.
    TtlExhausted,
    /// This relay already exhausted its per-transaction retry limit
    /// ([`MAX_RELAY_REJECT_RETRIES`] or [`MAX_RELAY_CONNECT_FAILED_RETRIES`])
    /// and stopped backtracking (#6512).
    RetryLimitReached,
    /// The joiner's address is private as this relay sees it, and this relay
    /// has a public address (`ScopeFilter`, #6378): either the address was
    /// filled in by a relay across the internet (refused before any routing),
    /// or it came from this relay's packet source or a non-global upstream,
    /// may not be forwarded and could not be accepted. A policy refusal, not
    /// a topology condition. A PUBLIC joiner whose only hops were removed by
    /// the rule gets the ordinary topology reason, so this one marks private
    /// joiners only.
    JoinerOutOfScope,
    /// The joiner has only an IPv6 address and this relay is in the IPv4 ring.
    /// Only a gateway the joiner is connected to can serve it, as a leaf
    /// (#7074), and this relay is not one or has no room.
    JoinerIpv6Only,
}

impl RejectReason {
    /// Stable reason string for the `connect_rejected` telemetry event.
    ///
    /// This is the ONLY thing that distinguishes the causes in a release
    /// build: the corresponding log lines are `debug!` (#5335) and
    /// `release_max_level_info` compiles them out entirely, so a constant
    /// reason string here would erase the distinction in production.
    ///
    /// Budget and TTL are SEPARATE variants deliberately. They are the two
    /// halves of the `uphill_budget > 0 && ttl >= 2` gate below and have
    /// different remedies, but the `debug!` line that used to carry `ttl`
    /// and `uphill_budget` as structured fields no longer reaches
    /// production — so merging them would leave an operator unable to tell
    /// which knob to reach for.
    ///
    /// Keep these strings distinct, and keep each aligned with the log
    /// message in the branch that produces it, so a log line and an event
    /// describing the same rejection never disagree. That pairing is pinned
    /// by `each_reject_branch_logs_the_message_matching_its_reason`.
    pub(crate) fn as_event_reason(self) -> &'static str {
        match self {
            Self::NoUphillPeers => "no uphill peers available",
            Self::UphillBudgetExhausted => "uphill budget exhausted",
            Self::TtlExhausted => "TTL exhausted",
            Self::RetryLimitReached => "relay retry limit reached",
            Self::JoinerOutOfScope => "joiner address out of relay scope",
            Self::JoinerIpv6Only => "cannot serve IPv6-only joiner",
        }
    }
}

/// Result of processing a request at a relay.
#[derive(Debug, Default)]
pub(crate) struct RelayActions {
    /// Set when this relay decided to accept the joiner itself. The joiner
    /// and the response travel together so callers cannot forget to promote
    /// the transient connection to a ring connection. See [`AcceptOutcome`].
    pub accept: Option<AcceptOutcome>,
    pub forward: Option<(PeerKeyLocation, ConnectRequest)>,
    pub observed_address: Option<(PeerKeyLocation, SocketAddr)>,
    /// `Some` when this call reached terminus, could not accept, and had no
    /// routing option left — carrying *why*, so the cause travels with the
    /// decision instead of in a parallel field. See [`RejectReason`].
    ///
    /// This states what `handle_request` PRODUCES, not what the drivers do
    /// with it, and the two are deliberately not the same shape — do not
    /// read `Some` as "an explicit Rejected is sent" or `None` as "one is
    /// not". In `connect/op_ctx_task.rs`, the retry-on-`Rejected` path sends
    /// `Rejected` upstream whenever neither a forward nor an accept came
    /// back, `rejected` being `None` included; and the
    /// retry-on-`ConnectFailed` path propagates `ConnectFailed` upstream
    /// even when this is `Some`. Both predate this field carrying a payload.
    /// In particular, do NOT "tidy" either site into an `if let Some(..)`
    /// gate on this field — that would silently change which message the
    /// upstream peer receives.
    pub rejected: Option<RejectReason>,
}

#[derive(Debug, Clone)]
pub(crate) struct ForwardAttempt {
    #[cfg_attr(not(test), allow(dead_code))]
    peer: PeerKeyLocation,
    #[cfg_attr(not(test), allow(dead_code))]
    desired: Location,
    #[cfg_attr(not(test), allow(dead_code))]
    sent_at: Instant,
}

#[derive(Debug, Clone)]
pub(crate) struct ConnectForwardEstimator {
    estimator: IsotonicEstimator,
}

impl ConnectForwardEstimator {
    pub(crate) fn new() -> Self {
        // Seed with neutral points to allow construction without history. This estimator
        // learns, per-node, how often downstream peers accept/complete forwarded Connect
        // requests so we can bias forwarding toward peers likely to have capacity.
        let key = TransportKeypair::new();
        let dummy_peer = PeerKeyLocation::new(key.public().clone(), "127.0.0.1:0".parse().unwrap());
        let seed_events = [
            IsotonicEvent {
                peer: dummy_peer.clone(),
                contract_location: Location::new(0.0),
                result: 0.5,
            },
            IsotonicEvent {
                peer: dummy_peer,
                contract_location: Location::new(0.5),
                result: 0.5,
            },
        ];

        Self {
            estimator: IsotonicEstimator::new(seed_events, EstimatorType::Negative),
        }
    }

    pub(super) fn record(&mut self, peer: &PeerKeyLocation, desired: Location, success: bool) {
        if peer.location().is_none() {
            return;
        }
        // Treat each downstream forward attempt as a Bernoulli outcome for this peer and
        // desired ring location; these accumulate to bias future routing choices.
        let event = IsotonicEvent {
            peer: peer.clone(),
            contract_location: desired,
            result: if success { 1.0 } else { 0.0 },
        };
        self.estimator.add_event(event);
    }

    fn estimate(&self, peer: &PeerKeyLocation, desired: Location) -> Option<f64> {
        peer.location()?;
        self.estimator
            .estimate_retrieval_time(peer, desired)
            .ok()
            .map(|p| p.clamp(0.0, 1.0))
    }

    /// Return the sampled PAV curve, data range, event count, and peer adjustment count.
    #[allow(clippy::type_complexity)]
    pub(crate) fn snapshot(&self) -> (Vec<(f64, f64)>, (f64, f64), usize, usize) {
        let curve = self.estimator.sampled_curve(0.0, 1.0, 50);
        let data_range = self.estimator.data_x_range();
        (
            curve,
            data_range,
            self.estimator.len(),
            self.estimator.peer_adjustments.len(),
        )
    }
}
/// The acceptor's QUIC-native verdict on one request, read once
/// ([`RelayState::plan_native`]). A `Native` decision needs a native setup
/// slot, so the slot is taken here. The ticket is held by this value: a plan
/// that is dropped because the node does not accept releases its slot.
pub(crate) struct NativePlan {
    /// `None`: the request carried no offer, so nothing is decided.
    verdict: Option<NativeVerdict>,
}

struct NativeVerdict {
    /// The pair's bucket is below the offered percent and the acceptor holds
    /// no transport to the joiner (the sim trace's `in_slice`).
    in_slice: bool,
    decision: native::NativeDecision,
    arm: Option<crate::transport::ConnectArm>,
    /// For a `Native` decision: the admitted setup, or why it was refused.
    admission: Option<Result<native::SetupTicket, native::SetupAdmissionRefusal>>,
    #[cfg(any(test, feature = "testing"))]
    arm_cause: &'static str,
}

impl NativePlan {
    /// The refusal of a `Native` decision's setup, for which this node,
    /// without UDP, declines the joiner so the CONNECT can find another
    /// acceptor ([`RelayState::plan_acceptance`]): no room (`Full`) or the
    /// joiner's source holds its share here (`SourceFull`), both this node's
    /// own state, so another acceptor may admit. `NoAddress` declines too,
    /// since without UDP there is no other answer; it does not occur in
    /// practice, as a node plans only once the joiner's address is known.
    fn declined(&self) -> Option<native::SetupAdmissionRefusal> {
        match self.verdict.as_ref()?.admission.as_ref()? {
            Err(refusal) => Some(*refusal),
            Ok(_) => None,
        }
    }
}

/// What a node that could accept a joiner does with it
/// ([`RelayState::plan_acceptance`]).
enum AcceptancePlan {
    /// Accept, deciding from this plan.
    Accept(NativePlan),
    /// Decline for lack of room for the native setup, so the CONNECT goes on
    /// to another acceptor (#6615). Only once UDP is removed.
    Decline(native::SetupAdmissionRefusal),
    /// `should_accept` said no.
    Refuse,
}

impl RelayState {
    /// Whether this node accepts the joiner, and its native plan if so.
    ///
    /// While UDP is there to fall back to (`breaker::udp_fallback()`):
    /// `should_accept`, then the native plan, and a
    /// setup it cannot admit is decided `Udp` ([`Self::native_decision`]), so
    /// the joiner dials UDP at once to the acceptor nearest its target.
    ///
    /// Without UDP a `Udp` decision cannot be dialled, so the plan is read
    /// FIRST and a [`NativePlan::declined`] refusal declines the joiner as a
    /// node that cannot accept does: the CONNECT goes on to an acceptor with
    /// room, or is rejected and the joiner retries (#6615). The plan is read
    /// before `should_accept` because that reserves a connection slot a
    /// decline would have to give back; an admitted plan that `should_accept`
    /// then refuses is dropped, which releases its setup slot.
    fn plan_acceptance<C: RelayContext>(
        &self,
        ctx: &C,
        joiner: &KnownPeerKeyLocation,
    ) -> AcceptancePlan {
        let own_key = ctx.self_location().pub_key();
        if crate::transport::quic::breaker::udp_fallback() {
            return if ctx.should_accept(joiner) {
                AcceptancePlan::Accept(self.plan_native(ctx, own_key))
            } else {
                AcceptancePlan::Refuse
            };
        }
        let plan = self.plan_native(ctx, own_key);
        if let Some(refusal) = plan.declined() {
            AcceptancePlan::Decline(refusal)
        } else if ctx.should_accept(joiner) {
            AcceptancePlan::Accept(plan)
        } else {
            AcceptancePlan::Refuse
        }
    }

    /// The acceptor's QUIC-native verdict for the response this node may be
    /// about to send ([`NativePlan`]): the decision (`native::decide_native`)
    /// and, for a `Native` one, the admitted setup or its refusal
    /// ([`Self::plan_acceptance`] decides when). Whether this node holds a
    /// transport to the joiner is read now, not when the request first
    /// arrived: a re-routed request can be accepted here long after, and the
    /// joiner may have connected in between.
    fn plan_native<C: RelayContext>(
        &self,
        ctx: &C,
        own_key: &crate::transport::TransportPublicKey,
    ) -> NativePlan {
        let Some(offer) = self.request.native_offer else {
            return NativePlan { verdict: None };
        };
        let bucket = native::native_bucket(own_key, self.request.joiner.pub_key());
        let readiness = ctx.native_readiness();
        let holds = ctx.holds_transport_to(&self.request.joiner);
        let decision = native::decide_native(Some(offer), readiness, bucket, holds);
        let arm = native::acceptor_arm(Some(offer), readiness, bucket, holds);
        #[cfg(any(test, feature = "testing"))]
        let arm_cause = native::acceptor_verdict(Some(offer), readiness, bucket, holds)
            .map_or("no_offer", |(_, cause)| cause.label());
        // A `Native` decision holds a native setup slot and an allow-set slot
        // here for up to the server's window, so it is admitted first.
        let admission = (decision == native::NativeDecision::Native)
            .then(|| ctx.admit_native_setup(&self.request.joiner));
        NativePlan {
            verdict: Some(NativeVerdict {
                in_slice: !holds && bucket < offer.effective_percent(),
                decision,
                arm,
                admission,
                #[cfg(any(test, feature = "testing"))]
                arm_cause,
            }),
        }
    }

    /// Counts a native setup this node declined as acceptor
    /// ([`NativePlan::declined`], only without UDP): the CONNECT goes on to
    /// another acceptor or is rejected, rather than being decided `Udp` here
    /// (#6615). Counted per decline, so a joiner declined again on a retried
    /// request counts again, and a joiner this node would also have refused
    /// for another reason (`should_accept`, not asked) counts too.
    fn record_native_declined<C: RelayContext>(
        &self,
        #[cfg_attr(not(any(test, feature = "testing")), allow(unused_variables))] ctx: &C,
        refusal: native::SetupAdmissionRefusal,
        #[cfg_attr(not(any(test, feature = "testing")), allow(unused_variables))]
        outcome: &'static str,
    ) {
        crate::transport::metrics::TRANSPORT_METRICS.record_connect_native_setup_declined();
        tracing::debug!(
            joiner_addr = ?self.request.joiner.socket_addr(),
            ?refusal,
            "connect: native setup not admitted here; declining the joiner (routed uphill or rejected)"
        );
        #[cfg(any(test, feature = "testing"))]
        if let Some(own) = ctx.self_location().socket_addr() {
            native_wire_trace::record_at(
                own,
                native_wire_trace::NativeWireEvent::SetupDeclined {
                    own,
                    refusal: refusal.label(),
                    joiner: self.request.joiner.socket_addr(),
                    outcome,
                },
            );
        }
    }

    /// The decision this node sends as acceptor, from its [`NativePlan`]:
    /// `None` when the request carried no offer, else the decision, counted.
    ///
    /// A `Native` decision whose setup was refused is decided `Udp`, so the
    /// joiner dials UDP at once instead of waiting out the fallback. A refusal
    /// reaches here only while UDP is there to fall back to; without it the
    /// node declines instead ([`Self::plan_acceptance`], #6615). The pair is
    /// then in neither arm: it
    /// left the treated arm for a reason other than the slice, and a control
    /// pair at an acceptor with no room leaves the control arm the same way.
    fn native_decision<C: RelayContext>(
        &self,
        ctx: &C,
        plan: NativePlan,
    ) -> (
        Option<native::NativeDecision>,
        Option<crate::transport::ConnectArm>,
        Option<native::SetupTicket>,
    ) {
        let Some(NativeVerdict {
            in_slice,
            mut decision,
            mut arm,
            admission: planned,
            #[cfg(any(test, feature = "testing"))]
            arm_cause,
        }) = plan.verdict
        else {
            return (None, None, None);
        };
        #[cfg(not(any(test, feature = "testing")))]
        let _ = in_slice;
        let mut admission = None;
        #[cfg(any(test, feature = "testing"))]
        let mut setup_refused: Option<&'static str> = None;
        match planned {
            Some(Ok(ticket)) => admission = Some(ticket),
            #[cfg_attr(not(any(test, feature = "testing")), allow(unused_variables))]
            Some(Err(refusal)) => {
                #[cfg(any(test, feature = "testing"))]
                {
                    setup_refused = Some(refusal.label());
                }
                crate::transport::metrics::TRANSPORT_METRICS
                    .record_connect_native_refused_decided_udp();
                decision = native::NativeDecision::Udp;
                arm = None;
            }
            None => {
                if arm == Some(crate::transport::ConnectArm::Control)
                    && ctx.native_setup_room(&self.request.joiner).is_err()
                {
                    arm = None;
                    crate::transport::metrics::TRANSPORT_METRICS
                        .record_connect_native_control_dropped();
                }
            }
        }
        crate::transport::metrics::TRANSPORT_METRICS.record_connect_native_decided(decision);
        #[cfg(any(test, feature = "testing"))]
        if let Some(own) = ctx.self_location().socket_addr() {
            native_wire_trace::record_at(
                own,
                native_wire_trace::NativeWireEvent::Decided {
                    own,
                    native: decision == native::NativeDecision::Native,
                    in_slice,
                    cause: if setup_refused.is_some() {
                        "setup_refused"
                    } else {
                        arm_cause
                    },
                    refusal: setup_refused,
                    joiner: self.request.joiner.socket_addr(),
                },
            );
        }
        (Some(decision), arm, admission)
    }

    /// Record a downstream `ConnectMsg::Rejected` before re-running
    /// [`Self::handle_request`] (#6512).
    pub(crate) fn record_downstream_rejected(&mut self) {
        self.reject_retries = self.reject_retries.saturating_add(1);
    }

    /// The first hop's fallback for a joiner that cannot reach an acceptor
    /// (#6247) or whose downstream relays repeatedly reject it (#6735).
    ///
    /// A first hop that is not the CONNECT's terminus (a gateway, usually,
    /// for a joiner targeting a location away from it) forwards the request
    /// and re-routes it after each `ConnectFailed` or `Rejected`, and never
    /// accepts the joiner itself. A joiner behind a NAT that drops every
    /// peer's hole punch, or a late joiner arriving into a saturated ring
    /// where every relay is full, then ends with no ring connection even
    /// though this node, which it reaches directly, has room. So each backed
    /// failure (`ConnectFailed` for an acceptor whose answer this relay passed
    /// upstream, or a failed transaction that saw a real downstream `Rejected`
    /// with non-degenerate routing budgets and no relayed `Response`) is
    /// recorded against the joiner across its transactions; once the joiner
    /// has `UNREACHABLE_JOINER_MIN_REPORTS` reports in the window, this node
    /// accepts it itself if [`RelayContext::should_accept_first_hop_fallback`]
    /// admits it.
    ///
    /// `backed` is the caller's proof that the failure came from a real
    /// downstream interaction: on `ConnectFailed`, a relayed acceptor answer
    /// backs one report; on `Rejected`, a real (non-synthetic) downstream
    /// `Rejected` with `initial_ttl >= max_ttl.min(MIN_REJECTED_FALLBACK_TTL)`
    /// (and `>= 2`), `initial_uphill_budget >= MIN_REJECTED_FALLBACK_UPHILL_BUDGET`,
    /// `initial_visited_bits <= MAX_REJECTED_FALLBACK_VISITED_BITS`, and no
    /// relayed `Response` backs at most one report per failed transaction.
    ///
    /// Only the first hop does this: the node that filled in the joiner's
    /// address from the packet source (the joiner is its upstream) and holds a
    /// transport to it, so the connection exists already and only needs
    /// promoting. A node further along never takes this path. On
    /// `ConnectFailed`, re-routing to other acceptors continues as before; on
    /// `Rejected`, this runs only after all normal retry/accept options are
    /// exhausted, right before sending `Rejected` upstream.
    pub(crate) fn accept_unreachable_joiner<C: RelayContext>(
        &mut self,
        ctx: &C,
        backed: bool,
    ) -> Option<AcceptOutcome> {
        self.accept_first_hop_fallback(ctx, backed, FirstHopFallbackCause::UnreachableAcceptor)
    }

    /// First-hop fallback entry point for repeated downstream `Rejected`
    /// replies (#6735), sharing the same report table and hard admission
    /// bounds as [`Self::accept_unreachable_joiner`] while tagging logs and
    /// counters with [`FirstHopFallbackCause::RepeatedRejected`].
    pub(crate) fn accept_rejected_joiner<C: RelayContext>(
        &mut self,
        ctx: &C,
        backed: bool,
    ) -> Option<AcceptOutcome> {
        self.accept_first_hop_fallback(ctx, backed, FirstHopFallbackCause::RepeatedRejected)
    }

    fn accept_first_hop_fallback<C: RelayContext>(
        &mut self,
        ctx: &C,
        backed: bool,
        cause: FirstHopFallbackCause,
    ) -> Option<AcceptOutcome> {
        if self.accepted_locally || !backed {
            return None;
        }
        let joiner = KnownPeerKeyLocation::try_from(&self.request.joiner).ok()?;
        if joiner.socket_addr() != self.upstream_addr
            || !ctx.holds_transport_to(&self.request.joiner)
        {
            return None;
        }
        let reports = ctx.record_unreachable_joiner_report(joiner.socket_addr());
        if reports < UNREACHABLE_JOINER_MIN_REPORTS {
            return None;
        }
        // The native plan is read before the admission, as
        // `plan_acceptance` reads it without UDP: the admission reserves a
        // connection slot a decline would have to give back. Holding a
        // transport to the joiner means the decision is never `Native`, so
        // in practice nothing is declined here.
        let own_key = ctx.self_location().pub_key().clone();
        let plan = self.plan_native(ctx, &own_key);
        if plan.declined().is_some() || !ctx.should_accept_first_hop_fallback(&joiner, cause) {
            return None;
        }
        self.accepted_locally = true;
        let acceptor = PeerKeyLocation::with_unknown_addr(own_key);
        let (native_decision, native_arm, native_admission) = self.native_decision(ctx, plan);
        tracing::debug!(
            joiner_pub_key = %self.request.joiner.pub_key(),
            joiner_addr = %self.upstream_addr,
            ?cause,
            reports,
            "connect: first hop accepting stranded joiner locally (#6247, #6735)"
        );
        Some(AcceptOutcome {
            response: ConnectResponse {
                acceptor,
                native_decision,
            },
            joiner: self.request.joiner.clone(),
            native_arm,
            native_admission,
        })
    }

    /// Record a downstream `ConnectMsg::ConnectFailed` re-route before
    /// re-running [`Self::handle_request`] (#6512).
    pub(crate) fn record_connect_failed(&mut self) {
        self.connect_failed_retries = self.connect_failed_retries.saturating_add(1);
    }

    /// Helper to prepare and execute forwarding to a peer.
    /// Returns the forward action to add to RelayActions.
    ///
    /// `now` is passed in (not derived from `Instant::now()`) so callers can
    /// provide a consistent timestamp shared with other time-sensitive operations
    /// in the same routing decision.
    fn forward_to_peer<C: RelayContext>(
        &mut self,
        _ctx: &C,
        peer: PeerKeyLocation,
        forward_attempts: &mut HashMap<PeerKeyLocation, ForwardAttempt>,
        now: Instant,
    ) -> (PeerKeyLocation, ConnectRequest) {
        let mut forward_req = self.request.clone();
        forward_req.ttl = forward_req.ttl.saturating_sub(1);
        // Note: self_addr is already marked as visited in handle_request() before
        // forward_to_peer is called, so no need to mark it again here.
        let forward_snapshot = forward_req.clone();
        // Record the chosen downstream peer in this relay's own visited set
        // after cloning `forward_snapshot` so retries on Rejected or
        // ConnectFailed never re-pick it and subsequent retry hops also learn
        // that this peer was already tried (#6512).
        if let Some(peer_addr) = peer.socket_addr() {
            forward_req.visited.mark_visited(peer_addr);
        }
        self.forwarded_to = Some(peer.clone());
        self.forwarded_at = Some(now);
        self.request = forward_req;
        forward_attempts.insert(
            peer.clone(),
            ForwardAttempt {
                peer: peer.clone(),
                desired: self.request.desired_location,
                sent_at: now,
            },
        );
        (peer, forward_snapshot)
    }

    /// One line per relay decision in which the address-scope rule (#6378)
    /// turned a neighbour away or decided a private joiner. INFO only for a
    /// rejected private joiner that did not come from a public upstream (the
    /// #6378 case, the one release builds keep); everything else is debug,
    /// which release builds compile out. Every scope reject also reaches
    /// `connect_rejected` telemetry as `JoinerOutOfScope`.
    fn log_scope_exclusions(&self, scope: &ScopeFilter, outcome: &RelayActions) {
        if !scope.excluded_any.get() && !scope.joiner_private {
            return;
        }
        let label = if outcome.forward.is_some() {
            "forwarded in scope"
        } else if outcome.accept.is_some() {
            "accepted locally"
        } else if outcome.rejected.is_some() {
            "rejected"
        } else {
            "no action"
        };
        // INFO only for the #6378 case: a private joiner seen at this relay's
        // packet source, or filled in by an upstream on a non-global address,
        // that this relay had to reject. Rare, and only a peer that really
        // reaches this relay on a private address can cause it. A private joiner
        // accepted here, a public joiner passing over a LAN neighbour (routine
        // on any public relay with one), and the foreign-joiner refusal (which
        // anyone sending a request with a private joiner address can trigger)
        // stay at debug (#5335).
        if scope.joiner_private && !scope.joiner_unreachable && outcome.rejected.is_some() {
            tracing::info!(
                joiner_addr = ?scope.joiner,
                own_addr = ?scope.own,
                upstream_addr = %self.upstream_addr,
                outcome = label,
                "connect: address-scope rule rejected a private joiner (#6378)"
            );
        } else {
            tracing::debug!(
                joiner_addr = ?scope.joiner,
                upstream_addr = %self.upstream_addr,
                joiner_unreachable = scope.joiner_unreachable,
                outcome = label,
                "connect: address-scope rule excluded neighbours (#6378)"
            );
        }
    }

    pub(crate) fn handle_request<C: RelayContext>(
        &mut self,
        ctx: &C,
        recency: &HashMap<PeerKeyLocation, Instant>,
        forward_attempts: &mut HashMap<PeerKeyLocation, ForwardAttempt>,
        estimator: &ConnectForwardEstimator,
        now: Instant,
    ) -> RelayActions {
        let mut actions = RelayActions::default();
        tracing::debug!(
            joiner_addr = ?self.request.joiner.peer_addr,
            upstream_addr = %self.upstream_addr,
            observed_sent = self.observed_sent,
            "RelayState::handle_request() start"
        );
        // Add upstream's address (determined from transport layer) to visited list.
        // Mark upstream first since their observation of our address is more reliable for NAT.
        self.request.visited.mark_visited(self.upstream_addr);
        // Add our own address to visited list
        if let Some(self_addr) = ctx.self_location().socket_addr() {
            self.request.visited.mark_visited(self_addr);
        }

        // Fill in joiner's external address from transport layer if unknown.
        // This is the key step where the first recipient (gateway) determines the joiner's
        // external address from the actual packet source address.
        let discovered_joiner_addr = if self.request.joiner.peer_addr.is_unknown() {
            self.request.joiner.set_addr(self.upstream_addr);
            true
        } else {
            false
        };

        // Only send ObservedAddress if WE discovered the joiner's address (it was unknown
        // and we just filled it in from the packet source). If the address was already known
        // in the incoming request, the upstream relay already sent ObservedAddress.
        // NOTE: Always emit ObservedAddress from the first hop (gateway) since it observes
        // the joiner's external address from the packet source. The `discovered_joiner_addr`
        // flag indicates we just filled in the address from the transport layer.
        if discovered_joiner_addr {
            if let PeerAddr::Known(joiner_addr) = &self.request.joiner.peer_addr {
                if !self.observed_sent {
                    self.observed_sent = true;
                    let expected_location = crate::ring::Location::from_address(joiner_addr);
                    tracing::debug!(
                        joiner_addr = %joiner_addr,
                        expected_location = %expected_location,
                        upstream_addr = %self.upstream_addr,
                        "discovered joiner addr, emitting ObservedAddress"
                    );
                    actions.observed_address = Some((self.request.joiner.clone(), *joiner_addr));
                }
            }
        }

        // ACCEPT AT TERMINUS: Relays accept when they can't forward to a closer peer, so the
        // acceptor is near the joiner's desired_location (if the terminus declines, the
        // request routes uphill below).
        //
        // Algorithm:
        // 1. First, check if we can forward to a closer peer
        // 2. If we can forward: forward, and if we're within NEAR_TERMINUS_DISTANCE of the
        //    target, also accept probabilistically
        // 3. If we can't forward (terminus): accept if should_accept() allows
        //
        // This prevents early relays (gateway, first hops) from accepting connections far
        // from the requested target, which would defeat the joiner's target selection.

        let within_retry_cap = self.reject_retries <= MAX_RELAY_REJECT_RETRIES
            && self.connect_failed_retries <= MAX_RELAY_CONNECT_FAILED_RETRIES;
        // When TTL is still positive and this relay has exhausted its retry
        // cap, stop backtracking immediately instead of falling through into
        // strict-terminus acceptance (which would let an early/gateway relay
        // far from `desired_location` accept locally). When TTL == 0, let the
        // normal terminus path run so strict-terminus acceptance and
        // `TtlExhausted` take precedence (#6512).
        if self.request.ttl > 0 && !within_retry_cap {
            if !self.accepted_locally && self.forwarded_to.is_none() {
                tracing::debug!(
                    target = %self.request.desired_location,
                    ttl = self.request.ttl,
                    uphill_budget = self.request.uphill_budget,
                    reject_retries = self.reject_retries,
                    connect_failed_retries = self.connect_failed_retries,
                    visited = ?self.request.visited,
                    "connect: relay retry limit reached, cannot forward: rejecting"
                );
                actions.rejected = Some(RejectReason::RetryLimitReached);
            }
            return actions;
        }
        // The address-scope rule (#6378), built once the joiner's address is
        // filled in. See `crosses_address_scope` and `ScopeFilter`.
        let scope = ScopeFilter::new(
            ctx.self_location().socket_addr(),
            self.request.joiner.socket_addr(),
            self.upstream_addr,
        );
        // A joiner address that names a host on another relay's LAN can be
        // neither forwarded nor accepted here: refuse with its own cause
        // rather than falling through to a topology reject.
        if scope.joiner_unreachable {
            if !self.accepted_locally && self.forwarded_to.is_none() {
                tracing::debug!(
                    joiner_addr = ?self.request.joiner.socket_addr(),
                    upstream_addr = %self.upstream_addr,
                    "connect: joiner address out of relay scope — rejecting"
                );
                actions.rejected = Some(RejectReason::JoinerOutOfScope);
            }
            self.log_scope_exclusions(&scope, &actions);
            return actions;
        }
        // An IPv6-only joiner cannot connect to the peers of an IPv4 ring, so
        // it is never forwarded: the gateway it reached serves it as a leaf, or
        // nobody does (#7074).
        let joiner_addr = self.request.joiner.socket_addr();
        if let Some(can_serve) = joiner_addr.and_then(|addr| ctx.leaf_admission(addr)) {
            if self.accepted_locally {
                return actions;
            }
            // Read before accepting, as `accept_first_hop_fallback` does.
            let own_key = ctx.self_location().pub_key().clone();
            let plan = self.plan_native(ctx, &own_key);
            if can_serve && joiner_addr == Some(self.upstream_addr) && plan.declined().is_none() {
                actions.accept = Some(self.accept_at_terminus(ctx, plan));
            } else {
                tracing::debug!(
                    ?joiner_addr,
                    upstream_addr = %self.upstream_addr,
                    "connect: cannot serve IPv6-only joiner — rejecting"
                );
                actions.rejected = Some(RejectReason::JoinerIpv6Only);
            }
            return actions;
        }
        // A private joiner is never forwarded (`ScopeFilter::joiner_private`).
        // Enforced here as well as by the selectors' candidate filter, so the
        // invariant does not rest on every `RelayContext` honouring `scope`.
        let can_forward =
            self.forwarded_to.is_none() && self.request.ttl > 0 && !scope.joiner_private;
        let next_hop = if can_forward {
            ctx.select_next_hop(
                self.request.desired_location,
                &self.request.visited,
                &scope,
                recency,
                estimator,
            )
        } else {
            None
        };

        let is_terminus = next_hop.is_none();

        // Forward if we have a next hop
        if let Some(next) = next_hop {
            let dist = ring_distance(next.location(), Some(self.request.desired_location));
            tracing::debug!(
                target = %self.request.desired_location,
                ttl = self.request.ttl,
                next_peer = %next.pub_key(),
                next_loc = ?next.location(),
                ring_distance_to_target = ?dist,
                "connect: forwarding join request to next hop (not accepting - not at terminus)"
            );
            actions.forward = Some(self.forward_to_peer(ctx, next, forward_attempts, now));

            // Near-terminus acceptance: if this relay is close to the target,
            // probabilistically also accept while forwarding. This gives the
            // joiner more diverse connections without waiting for strict terminus.
            if !self.accepted_locally {
                let my_dist = ring_distance(
                    ctx.self_location().location(),
                    Some(self.request.desired_location),
                );
                if let Some(d) = my_dist {
                    if d < NEAR_TERMINUS_DISTANCE {
                        // Probability scales linearly: closer → higher chance
                        let accept_prob =
                            NEAR_TERMINUS_ACCEPT_PROB * (1.0 - d / NEAR_TERMINUS_DISTANCE);
                        let roll: f64 = GlobalRng::random_range(0.0..1.0);
                        if roll < accept_prob {
                            if let Ok(joiner_known) =
                                KnownPeerKeyLocation::try_from(&self.request.joiner)
                            {
                                let self_loc = ctx.self_location();
                                let plan = match self.plan_acceptance(ctx, &joiner_known) {
                                    AcceptancePlan::Accept(plan) => Some(plan),
                                    AcceptancePlan::Decline(refusal) => {
                                        // The forward above carries the
                                        // CONNECT on, so this node only
                                        // skips the extra accept (#6615).
                                        self.record_native_declined(ctx, refusal, "forwarded");
                                        None
                                    }
                                    AcceptancePlan::Refuse => None,
                                };
                                if let Some(plan) = plan {
                                    self.accepted_locally = true;
                                    let acceptor = PeerKeyLocation::with_unknown_addr(
                                        self_loc.pub_key().clone(),
                                    );
                                    let (native_decision, native_arm, native_admission) =
                                        self.native_decision(ctx, plan);
                                    actions.accept = Some(AcceptOutcome {
                                        response: ConnectResponse {
                                            acceptor,
                                            native_decision,
                                        },
                                        joiner: self.request.joiner.clone(),
                                        native_arm,
                                        native_admission,
                                    });
                                    tracing::info!(
                                        acceptor_loc = ?self_loc.location(),
                                        joiner_loc = ?self.request.joiner.location(),
                                        ring_distance = d,
                                        accept_prob,
                                        "connect: near-terminus acceptance (also forwarding)"
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }

        // Strict-terminus acceptance (can't forward to a closer peer)
        // IMPORTANT: Also check that we haven't already forwarded - once we forward,
        // we're committed to that path and should not also accept. This prevents
        // the "double-accept" bug where a retry call could trigger acceptance
        // after we've already forwarded the request elsewhere.
        //
        // The joiner must have a known address by this point (filled in by first relay).
        // If conversion fails, we cannot accept - the joiner's address is still unknown.
        let joiner_known = match KnownPeerKeyLocation::try_from(&self.request.joiner) {
            Ok(known) => Some(known),
            Err(e) => {
                // This is an internal consistency error - by this point in the connect flow,
                // the joiner's address should have been filled in by the first relay.
                // Log as error to aid debugging of NAT traversal or protocol issues.
                tracing::error!(
                    joiner_pub_key = %e.pub_key,
                    upstream_addr = %self.upstream_addr,
                    "INTERNAL ERROR: joiner has unknown address at acceptance check - first relay should have filled this in"
                );
                None
            }
        };
        let at_free_terminus = is_terminus && !self.accepted_locally && self.forwarded_to.is_none();
        // Without UDP, a native setup this node cannot admit makes it decline
        // the joiner as a node that cannot accept does, so the branches below
        // route it uphill or reject it (#6615, `plan_acceptance`). A declined
        // private joiner is rejected as out of scope: no other hop may take
        // it, and the decline counter records the capacity cause.
        let mut declined: Option<native::SetupAdmissionRefusal> = None;
        let mut accept_plan: Option<NativePlan> = None;
        if at_free_terminus {
            if let Some(joiner) = joiner_known.as_ref() {
                match self.plan_acceptance(ctx, joiner) {
                    AcceptancePlan::Accept(plan) => accept_plan = Some(plan),
                    AcceptancePlan::Decline(refusal) => declined = Some(refusal),
                    AcceptancePlan::Refuse => {}
                }
            }
        }
        if let Some(plan) = accept_plan {
            actions.accept = Some(self.accept_at_terminus(ctx, plan));
        } else if at_free_terminus && scope.joiner_private {
            // A private joiner this relay cannot accept has no other hop
            // (`ScopeFilter::joiner_private`), so it is refused with the
            // scope reason at once: routing uphill could only come back
            // empty, and the TTL or uphill-budget gates below would report
            // the cause as something else.
            tracing::debug!(
                target = %self.request.desired_location,
                joiner_addr = ?self.request.joiner.socket_addr(),
                "connect: joiner address out of relay scope — rejecting"
            );
            actions.rejected = Some(RejectReason::JoinerOutOfScope);
        } else if is_terminus && !self.accepted_locally && self.forwarded_to.is_none() {
            // At terminus but should_accept() returned false (e.g., already connected
            // or at capacity). Route uphill to give other peers a chance to accept.
            //
            // Amplification is bounded by uphill_budget (separate from TTL).
            // Each uphill hop decrements uphill_budget by 1 but only decrements
            // TTL by the normal -1 (no extra burn). This separates the two concerns:
            // - TTL controls network reach (how far a CONNECT can travel)
            // - uphill_budget controls amplification (how many uphill retries)
            //
            // With DEFAULT_UPHILL_BUDGET=8 and ~84% NAT failure rate, peers get
            // enough candidates for ~72% chance of finding a reachable acceptor.
            if self.request.uphill_budget > 0 && self.request.ttl >= 2 {
                let uphill_hop = ctx.select_uphill_hop(
                    self.request.desired_location,
                    &self.request.visited,
                    &scope,
                    recency,
                );

                if let Some(uphill_peer) = uphill_hop {
                    let dist =
                        ring_distance(uphill_peer.location(), Some(self.request.desired_location));
                    tracing::debug!(
                        target = %self.request.desired_location,
                        ttl = self.request.ttl,
                        uphill_budget = self.request.uphill_budget,
                        uphill_peer = %uphill_peer.pub_key(),
                        uphill_loc = ?uphill_peer.location(),
                        ring_distance_to_target = ?dist,
                        "connect: at terminus but cannot accept, routing uphill"
                    );
                    // Decrement uphill_budget on both the forwarded request AND
                    // self.request, so retries from the same relay also consume budget.
                    // TTL is decremented normally (-1) by forward_to_peer — no extra burn.
                    let (peer, mut fwd_req) =
                        self.forward_to_peer(ctx, uphill_peer, forward_attempts, now);
                    fwd_req.uphill_budget = fwd_req.uphill_budget.saturating_sub(1);
                    self.request.uphill_budget = self.request.uphill_budget.saturating_sub(1);
                    actions.forward = Some((peer, fwd_req));
                } else {
                    // debug!, not info!: reaching terminus with no unvisited
                    // uphill candidate is a routine, expected outcome of ring
                    // routing, not an anomaly — it fires 25-65 times/minute as
                    // standing baseline on a moderately busy peer (#5335), and
                    // the rejection is already carried as structured telemetry
                    // by `NetEventLog::connect_rejected` at the caller plus the
                    // aggregate `connect_rejects_emitted` snapshot counter.
                    // Matches the sibling already-forwarded arm below.
                    tracing::debug!(
                        target = %self.request.desired_location,
                        ttl = self.request.ttl,
                        uphill_budget = self.request.uphill_budget,
                        visited = ?self.request.visited,
                        "connect: at terminus, cannot accept, no uphill peers available — rejecting"
                    );
                    actions.rejected = Some(RejectReason::NoUphillPeers);
                }
            } else if self.request.uphill_budget == 0 {
                // debug!, not info!: a spent uphill budget is the amplification
                // bound doing its job, not a fault. Same #5335 rationale as the
                // sibling arm above.
                //
                // Budget is checked FIRST, so when BOTH are spent this reports
                // budget. Deliberate: budget is decremented once per uphill
                // retry while TTL also falls on ordinary forwards, so the
                // budget is the tighter bound on this path and the more
                // actionable of the two.
                tracing::debug!(
                    target = %self.request.desired_location,
                    ttl = self.request.ttl,
                    uphill_budget = self.request.uphill_budget,
                    visited = ?self.request.visited,
                    "connect: at terminus, cannot accept, uphill budget exhausted — rejecting"
                );
                actions.rejected = Some(RejectReason::UphillBudgetExhausted);
            } else {
                // Reaching here means `ttl < 2` (the other half of the gate).
                tracing::debug!(
                    target = %self.request.desired_location,
                    ttl = self.request.ttl,
                    uphill_budget = self.request.uphill_budget,
                    visited = ?self.request.visited,
                    "connect: at terminus, cannot accept, TTL exhausted — rejecting"
                );
                actions.rejected = Some(RejectReason::TtlExhausted);
            }
        } else if is_terminus && self.forwarded_to.is_some() {
            tracing::debug!(
                target = %self.request.desired_location,
                forwarded_to = ?self.forwarded_to,
                "connect: at terminus but already forwarded - waiting for response"
            );
        }

        // A declined joiner went uphill or was rejected by the branches
        // above; without UDP there is nothing to decide here (#6615).
        // A private joiner declined for capacity is rejected as out of scope
        // above, but the cause is the setup refusal the decline counts, so it
        // must not reach the #6378 INFO line, which counts scope rejections.
        if let Some(refusal) = declined {
            let outcome = if actions.forward.is_some() {
                "uphill"
            } else {
                "rejected"
            };
            self.record_native_declined(ctx, refusal, outcome);
        }
        if declined.is_none() || !scope.joiner_private {
            self.log_scope_exclusions(&scope, &actions);
        }
        actions
    }

    /// Accept the joiner here, at terminus, with `plan`'s native decision.
    fn accept_at_terminus<C: RelayContext>(&mut self, ctx: &C, plan: NativePlan) -> AcceptOutcome {
        self.accepted_locally = true;
        // Use unknown address for the acceptor - the acceptor doesn't know their own
        // external address (especially behind NAT). The first relay that receives this
        // response will fill in the address from the packet source, similar to how
        // joiner addresses are filled in for ConnectRequest.
        let self_loc = ctx.self_location();
        let acceptor = PeerKeyLocation::with_unknown_addr(self_loc.pub_key().clone());
        let dist = ring_distance(self_loc.location(), self.request.joiner.location());
        let (native_decision, native_arm, native_admission) = self.native_decision(ctx, plan);
        // Response is routed hop-by-hop via upstream_addr, no target embedded in message
        tracing::info!(
            acceptor_pub_key = %self_loc.pub_key(),
            joiner_pub_key = %self.request.joiner.pub_key(),
            acceptor_loc = ?self_loc.location(),
            joiner_loc = ?self.request.joiner.location(),
            ring_distance = ?dist,
            "connect: acceptance issued at terminus (acceptor addr will be filled by relay)"
        );
        AcceptOutcome {
            response: ConnectResponse {
                acceptor,
                native_decision,
            },
            joiner: self.request.joiner.clone(),
            native_arm,
            native_admission,
        }
    }
}

pub(crate) struct RelayEnv<'a> {
    pub op_manager: &'a OpManager,
    self_location: PeerKeyLocation,
}

impl<'a> RelayEnv<'a> {
    pub fn new(op_manager: &'a OpManager) -> Self {
        let self_location = op_manager.ring.connection_manager.own_location();
        Self {
            op_manager,
            self_location,
        }
    }
}

/// Acceptor answers a relay passed upstream in one CONNECT transaction, each
/// able to back one failed-acceptor report (#6247).
///
/// A report counts only if it names an acceptor whose answer this relay
/// relayed, and each answer backs one report. That stops a `ConnectFailed`
/// echoed back from downstream (mode (b) propagation) counting twice, and
/// stops reports naming acceptors that never answered. A `Response` reaches
/// the relay's driver only from a peer the relay forwarded the request to
/// (`dispatch::waiter_for_message`), so the joiner cannot supply the answers
/// itself. What this cannot stop is a joiner that lies about a punch to an
/// acceptor that really answered, or a downstream peer that invents answers;
/// the admission's own limits bound both.
///
/// Only a report from the joiner's side uses an answer up
/// (`WaiterReply::UpstreamConnectFailed`), since that side made the punch.
#[derive(Debug, Default)]
pub(crate) struct RelayedAcceptors {
    addrs: Vec<SocketAddr>,
}

impl RelayedAcceptors {
    /// More answers than any transaction's acceptor budget; a downstream peer
    /// sending more cannot grow this.
    const MAX: usize = 64;

    /// Record an acceptor answer relayed upstream.
    pub(crate) fn relayed(&mut self, acceptor: Option<SocketAddr>) {
        if let Some(addr) = acceptor {
            if self.addrs.len() < Self::MAX && !self.addrs.contains(&addr) {
                self.addrs.push(addr);
            }
        }
    }

    /// Whether a report of `failed` is backed by a relayed answer, consuming
    /// that answer so it backs no other report.
    pub(crate) fn take_backing(&mut self, failed: SocketAddr) -> bool {
        match self.addrs.iter().position(|a| *a == failed) {
            Some(i) => {
                self.addrs.swap_remove(i);
                true
            }
            None => false,
        }
    }
}

/// The checks [`RelayEnv::should_accept_first_hop_fallback`] makes before
/// the connection manager's admission (#6247, #6735): the operator blocklist
/// binds here as it does in `should_accept`, and the joiner must have a
/// transport at its own address on this node.
fn unreachable_joiner_gate(
    blocked: Option<&std::collections::HashSet<SocketAddr>>,
    addr: SocketAddr,
    transport_at_addr: bool,
) -> bool {
    transport_at_addr && !blocked.is_some_and(|blocked| blocked.contains(&addr))
}

impl RelayContext for RelayEnv<'_> {
    fn self_location(&self) -> &PeerKeyLocation {
        &self.self_location
    }

    fn native_readiness(&self) -> native::NativeReadiness {
        self.op_manager
            .ring
            .connection_manager
            .native_connect()
            .acceptor_readiness()
    }

    fn admit_native_setup(
        &self,
        joiner: &PeerKeyLocation,
    ) -> Result<native::SetupTicket, native::SetupAdmissionRefusal> {
        self.op_manager
            .ring
            .connection_manager
            .native_connect()
            .admit_acceptor_setup(joiner.socket_addr())
    }

    fn native_setup_room(
        &self,
        joiner: &PeerKeyLocation,
    ) -> Result<(), native::SetupAdmissionRefusal> {
        self.op_manager
            .ring
            .connection_manager
            .native_connect()
            .acceptor_setup_room(joiner.socket_addr())
    }

    /// A ring connection to the joiner's key, or any transport the bridge
    /// holds open at its address: a ring connection, a transient one (a
    /// gateway holds one for every joiner it relays for), or one whose
    /// transient entry expired while the transport stayed open.
    fn holds_transport_to(&self, joiner: &PeerKeyLocation) -> bool {
        let connections = &self.op_manager.ring.connection_manager;
        connections.get_peer_by_pub_key(joiner.pub_key()).is_some()
            || joiner.socket_addr().is_some_and(|addr| {
                connections.has_open_transport(addr)
                    || connections.is_transient(addr)
                    || connections.get_peer_by_addr(addr).is_some()
            })
    }

    fn should_accept(&self, joiner: &KnownPeerKeyLocation) -> bool {
        let addr = joiner.socket_addr();
        let location = joiner.location();

        // Check blocklist before capacity. If we block this peer, return false
        // so the uphill hop mechanism can route to an alternate acceptor.
        if let Some(blocked) = &self.op_manager.blocked_addresses {
            if blocked.contains(&addr) {
                tracing::info!(
                    joiner_addr = %addr,
                    "connect: rejecting join from blocked peer at routing level"
                );
                return false;
            }
        }

        self.op_manager
            .ring
            .connection_manager
            .should_accept(location, addr)
    }

    fn should_accept_first_hop_fallback(
        &self,
        joiner: &KnownPeerKeyLocation,
        cause: FirstHopFallbackCause,
    ) -> bool {
        let addr = joiner.socket_addr();
        let connections = &self.op_manager.ring.connection_manager;
        unreachable_joiner_gate(
            self.op_manager.blocked_addresses.as_deref(),
            addr,
            // A transport at the joiner's address itself, not merely a ring
            // connection to its key (`holds_transport_to` accepts either): the
            // admission promotes the connection this node already holds.
            connections.has_open_transport(addr) || connections.is_transient(addr),
        ) && connections.should_accept_first_hop_fallback(joiner.location(), addr, cause)
    }

    fn leaf_admission(&self, joiner_addr: SocketAddr) -> Option<bool> {
        let own = self.self_location.socket_addr()?;
        if !crate::ring::leaves::is_leaf_pair(own, joiner_addr) {
            return None;
        }
        let connections = &self.op_manager.ring.connection_manager;
        let holds_transport =
            connections.has_open_transport(joiner_addr) || connections.is_transient(joiner_addr);
        Some(
            connections.serves_as_leaf(joiner_addr)
                && !connections.is_leaf(joiner_addr)
                && unreachable_joiner_gate(
                    self.op_manager.blocked_addresses.as_deref(),
                    joiner_addr,
                    holds_transport,
                )
                && connections.has_room_for_leaf(joiner_addr).is_ok(),
        )
    }

    fn record_unreachable_joiner_report(&self, joiner_addr: SocketAddr) -> u32 {
        self.op_manager
            .ring
            .connection_manager
            .record_unreachable_joiner_report(joiner_addr)
    }

    fn select_next_hop(
        &self,
        desired_location: Location,
        visited: &VisitedPeers,
        scope: &ScopeFilter,
        recency: &HashMap<PeerKeyLocation, Instant>,
        estimator: &ConnectForwardEstimator,
    ) -> Option<PeerKeyLocation> {
        // Capture now once so that the reliability lookup and the recency cooldown
        // check both see the same timestamp for this routing decision.
        let now = Instant::now();

        let skip = SkipListWithSelf {
            visited,
            self_addr: self.self_location.socket_addr(),
        };
        let router = self.op_manager.ring.router.read();

        let mut candidates = self.op_manager.ring.connection_manager.routing_candidates(
            desired_location,
            None,
            skip,
            false, // CONNECT bypasses readiness filter to allow routing to not-yet-ready peers
        );
        // Out-of-scope neighbours never enter the pool (#6378).
        candidates.retain(|cand| !scope.excludes(cand));

        // Calculate our own distance to the target for greedy routing check
        let my_distance = self
            .self_location
            .location()
            .map(|loc| loc.distance(desired_location));
        let mut scored: Vec<(f64, PeerKeyLocation)> = Vec::with_capacity(candidates.len());
        let mut fallbacks: Vec<PeerKeyLocation> = Vec::with_capacity(candidates.len());

        let conn_mgr = &self.op_manager.ring.connection_manager;

        for cand in candidates {
            if let Some(ts) = recency.get(&cand) {
                if now.duration_since(*ts) < RECENCY_COOLDOWN {
                    continue;
                }
            }

            // GREEDY ROUTING: Only consider neighbors that are CLOSER to the target
            // than we are. We use `>` (not `>=`) to allow equally-distant peers,
            // giving more flexibility near ring boundary 0.0/1.0. Routing loops
            // are prevented by the `visited` list, not by this distance check.
            if let (Some(cand_loc), Some(my_dist)) = (cand.location(), my_distance) {
                if cand_loc.distance(desired_location) > my_dist {
                    continue;
                }
            }

            // Acceptor reliability: unknown peers get 0.5, observed failures lower.
            let reliability = cand
                .socket_addr()
                .map(|addr| conn_mgr.peer_acceptor_reliability(addr, now))
                .unwrap_or(0.5);

            if cand.location().is_some() {
                if let Some(estimator_score) = estimator.estimate(&cand, desired_location) {
                    // Combine path quality (estimator) with endpoint reliability.
                    // These signals partially overlap (the estimator sees end-to-end
                    // outcomes including hole-punch failures), but telemetry shows
                    // the estimator's global curve is too optimistic at close distances
                    // for specific bad peers (scores 0.4-0.8 where true rate is ~0.05).
                    // Multiplication is the correct combination for P(path_success) ×
                    // P(holepunch_success) — the partial overlap means we slightly
                    // over-penalize, but this is preferable to under-penalizing.
                    let combined_score = estimator_score * reliability;
                    scored.push((combined_score, cand.clone()));
                    continue;
                }
                // No estimator data — keep as fallback to avoid ranking untrained
                // peers above routes with learned history (score 0.5 from raw
                // reliability could beat a trained route at 0.4 * 1.0 = 0.4).
                fallbacks.push(cand.clone());
                continue;
            }
            // Candidates without a location go to fallback pool.
            fallbacks.push(cand.clone());
        }

        // Filter out low-score peers when alternatives exist.
        filter_low_score_peers(&mut scored, fallbacks.len());

        // If all remaining scored candidates have very low acceptor reliability
        // (from actual observed failures, not just sparse estimator data) and
        // there are no fallbacks, return None so the caller escalates to uphill
        // routing. Without this, a single unreliable closer peer would prevent
        // the node from ever reaching terminus — it would keep forwarding to
        // the bad peer instead of trying uphill alternatives.
        //
        // We check reliability directly (not the combined score) because a low
        // combined score from a fresh estimator × 0.5 prior should NOT trigger
        // uphill escalation — those are untested peers, not known-bad ones.
        if !scored.is_empty() && fallbacks.is_empty() {
            let all_unreliable = scored.iter().all(|(_, cand)| {
                cand.socket_addr()
                    .map(|addr| conn_mgr.peer_acceptor_reliability(addr, now))
                    .unwrap_or(0.5)
                    < MIN_FORWARD_SCORE
            });
            if all_unreliable {
                tracing::debug!(
                    candidates = scored.len(),
                    "connect: all closer peers have low acceptor reliability, escalating to uphill"
                );
                return None;
            }
        }

        if !scored.is_empty() {
            let best_score = scored
                .iter()
                .map(|(s, _)| *s)
                .max_by(|a, b| a.partial_cmp(b).unwrap())
                .unwrap_or(0.0);
            let best: Vec<_> = scored
                .into_iter()
                .filter(|(s, _)| (*s - best_score).abs() < f64::EPSILON)
                .map(|(_, c)| c)
                .collect();
            if !best.is_empty() {
                return router.select_peer(best.iter(), desired_location).cloned();
            }
        }

        if fallbacks.is_empty() {
            None
        } else {
            router
                .select_peer(fallbacks.iter(), desired_location)
                .cloned()
        }
    }

    fn select_uphill_hop(
        &self,
        desired_location: Location,
        visited: &VisitedPeers,
        scope: &ScopeFilter,
        recency: &HashMap<PeerKeyLocation, Instant>,
    ) -> Option<PeerKeyLocation> {
        // SMARTER UPHILL ROUTING: When at terminus but can't accept, prefer
        // uphill peers that are still relatively close to the target.
        //
        // This method is only called when select_next_hop returned None (terminus).
        // All remaining candidates are "uphill" (farther from target than us).
        // We prefer peers that are still within a reasonable distance of the
        // target, as they are more likely to have neighbors near the target
        // that we don't know about.
        //
        let now = Instant::now();
        let skip = SkipListWithSelf {
            visited,
            self_addr: self.self_location.socket_addr(),
        };
        let router = self.op_manager.ring.router.read();
        let conn_mgr = &self.op_manager.ring.connection_manager;

        let mut candidates = conn_mgr.routing_candidates(
            desired_location,
            None,
            skip,
            false, // CONNECT bypasses readiness filter to allow routing to not-yet-ready peers
        );
        // Out-of-scope neighbours never enter the pool (#6378).
        candidates.retain(|cand| !scope.excludes(cand));

        // Score candidates by acceptor reliability, filtering out recency cooldown.
        // Single pass: score candidates, track the best reliability,
        // discard peers in recency cooldown.
        let mut best_reliability = 0.0_f64;
        let scored: Vec<(f64, PeerKeyLocation)> = candidates
            .into_iter()
            .filter_map(|cand| {
                // Skip peers we recently forwarded to
                if let Some(ts) = recency.get(&cand) {
                    if now.duration_since(*ts) < RECENCY_COOLDOWN {
                        return None;
                    }
                }
                let reliability = cand
                    .socket_addr()
                    .map(|addr| conn_mgr.peer_acceptor_reliability(addr, now))
                    .unwrap_or(0.5);
                best_reliability = best_reliability.max(reliability);
                Some((reliability, cand))
            })
            .collect();

        if scored.is_empty() {
            tracing::debug!(
                target = %desired_location,
                "connect: no uphill candidates available"
            );
            return None;
        }

        // Keep candidates whose reliability is within 0.1 of the best and
        // immediately partition into "close uphill" (within 2× NEAR_TERMINUS_DISTANCE of target)
        // and "far uphill". This avoids an intermediate Vec allocation.
        let close_threshold = NEAR_TERMINUS_DISTANCE * 2.0;
        let (close, far): (Vec<_>, Vec<_>) = scored
            .into_iter()
            .filter(|(r, _)| best_reliability - *r < UPHILL_RELIABILITY_TOLERANCE)
            .map(|(_, c)| c)
            .partition(|cand: &PeerKeyLocation| {
                cand.location()
                    .map(|loc| loc.distance(desired_location).as_f64() < close_threshold)
                    .unwrap_or(false)
            });

        if !close.is_empty() {
            tracing::debug!(
                target = %desired_location,
                close_count = close.len(),
                far_count = far.len(),
                "connect: preferring close uphill peer"
            );
            router.select_peer(close.iter(), desired_location).cloned()
        } else {
            router.select_peer(far.iter(), desired_location).cloned()
        }
    }
}

#[derive(Debug)]
#[allow(dead_code)] // Constructed only by in-file unit tests.
pub struct AcceptedPeer {
    pub peer: PeerKeyLocation,
}

#[derive(Debug, Default)]
#[allow(dead_code)] // Constructed only by in-file unit tests.
pub struct JoinerAcceptance {
    pub new_acceptor: Option<AcceptedPeer>,
    pub satisfied: bool,
    pub assigned_location: bool,
}

#[allow(dead_code)] // Methods used only by in-file unit tests.
impl JoinerState {
    pub(crate) fn register_acceptance(
        &mut self,
        response: &ConnectResponse,
        now: Instant,
    ) -> JoinerAcceptance {
        let mut acceptance = JoinerAcceptance::default();
        if self.accepted.insert(response.acceptor.clone()) {
            self.last_progress = now;
            acceptance.new_acceptor = Some(AcceptedPeer {
                peer: response.acceptor.clone(),
            });
            acceptance.assigned_location = self.accepted.len() == 1;
        }
        acceptance.satisfied = self.accepted.len() >= self.target_connections;
        acceptance
    }

    pub(crate) fn update_observed_address(&mut self, address: SocketAddr, now: Instant) {
        self.observed_address = Some(address);
        self.last_progress = now;
    }
}

/// Test-only fixture wrapping the relay/joiner state machine.
#[cfg(test)]
#[derive(Debug, Clone)]
pub(crate) struct ConnectOp {
    pub(crate) id: Transaction,
    pub(crate) state: Option<ConnectState>,
    recency: HashMap<PeerKeyLocation, Instant>,
    forward_attempts: HashMap<PeerKeyLocation, ForwardAttempt>,
    connect_forward_estimator: Arc<RwLock<ConnectForwardEstimator>>,
}

#[cfg(test)]
impl ConnectOp {
    fn record_forward_outcome(&mut self, peer: &PeerKeyLocation, desired: Location, success: bool) {
        self.forward_attempts.remove(peer);
        if !success {
            tracing::debug!(
                peer = %peer.pub_key,
                desired = %desired,
                "connect forward failed, recording failure in estimator"
            );
        }
        self.connect_forward_estimator
            .write()
            .record(peer, desired, success);
    }

    pub(crate) fn expire_forward_attempts(&mut self, now: Instant) {
        let mut expired = Vec::with_capacity(self.forward_attempts.len());
        for (peer, attempt) in self.forward_attempts.iter() {
            if now.duration_since(attempt.sent_at) >= FORWARD_ATTEMPT_TIMEOUT {
                expired.push((peer.clone(), attempt.desired));
            }
        }
        // Sort by public key for deterministic processing order
        expired.sort_by(|a, b| a.0.pub_key.cmp(&b.0.pub_key));
        for (peer, desired) in expired {
            if let Some(attempt) = self.forward_attempts.remove(&peer) {
                self.record_forward_outcome(&attempt.peer, desired, false);
            }
        }
    }

    pub(crate) fn new_joiner(
        id: Transaction,
        target_connections: usize,
        observed_address: Option<SocketAddr>,
        connect_forward_estimator: Arc<RwLock<ConnectForwardEstimator>>,
    ) -> Self {
        let started_without_address = observed_address.is_none();
        let state = ConnectState::WaitingForResponses(JoinerState {
            target_connections,
            observed_address,
            accepted: HashSet::new(),
            last_progress: Instant::now(),
            started_without_address,
        });
        Self {
            id,
            state: Some(state),
            recency: HashMap::new(),
            forward_attempts: HashMap::new(),
            connect_forward_estimator,
        }
    }

    /// Construct a relay-side `ConnectOp` from an inbound `Request`.
    pub(crate) fn new_relay(
        id: Transaction,
        upstream_addr: SocketAddr,
        mut request: ConnectRequest,
        connect_forward_estimator: Arc<RwLock<ConnectForwardEstimator>>,
    ) -> Self {
        // Restore bloom filter hash keys from transaction ID after deserialization.
        // The bloom filter uses transaction-specific hash keys for privacy, and these
        // must be restored since hash keys aren't serialized.
        request.visited = request.visited.with_transaction(&id);
        // Clamp uphill_budget to prevent amplification from malicious peers
        // sending inflated values. Without halving, the budget directly controls
        // the number of uphill hops, so we must enforce the cap.
        request.uphill_budget = request.uphill_budget.min(DEFAULT_UPHILL_BUDGET);
        let state = ConnectState::Relaying(Box::new(RelayState {
            upstream_addr,
            request,
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        }));
        Self {
            id,
            state: Some(state),
            recency: HashMap::new(),
            forward_attempts: HashMap::new(),
            connect_forward_estimator,
        }
    }

    pub(crate) fn initiate_join_request(
        own: PeerKeyLocation,
        target: PeerKeyLocation,
        desired_location: Location,
        ttl: u8,
        target_connections: usize,
        connect_forward_estimator: Arc<RwLock<ConnectForwardEstimator>>,
        exclude_addrs: &[SocketAddr],
    ) -> (Transaction, Self, ConnectMsg) {
        let tx = Transaction::new::<ConnectMsg>();
        let msg = prepare_join_request(
            tx,
            &own,
            &target,
            desired_location,
            ttl,
            exclude_addrs,
            native::NativeConnectState::new(None).readiness(),
        );

        let op = ConnectOp::new_joiner(
            tx,
            target_connections,
            own.socket_addr(),
            connect_forward_estimator,
        );

        (tx, op, msg)
    }

    pub(crate) fn handle_request<C: RelayContext>(
        &mut self,
        ctx: &C,
        upstream_addr: SocketAddr,
        request: ConnectRequest,
        estimator: &ConnectForwardEstimator,
        now: Instant,
    ) -> RelayActions {
        self.expire_forward_attempts(now);
        if !matches!(self.state, Some(ConnectState::Relaying(_))) {
            self.state = Some(ConnectState::Relaying(Box::new(RelayState {
                upstream_addr,
                request: request.clone(),
                forwarded_to: None,
                forwarded_at: None,
                observed_sent: false,
                accepted_locally: false,
                response_forwarded: false,
                reject_retries: 0,
                connect_failed_retries: 0,
            })));
        }

        match self.state.as_mut() {
            Some(ConnectState::Relaying(state)) => {
                state.upstream_addr = upstream_addr;
                // Restore bloom filter hash keys from the transaction ID before
                // installing the new request on the relay state. The incoming
                // `request` has just been deserialized off the wire, so its
                // `VisitedPeers::hash_keys` are zeroed (`#[serde(skip)]`). Only
                // `ConnectOp::new_relay` re-keys on first receipt; this re-entry
                // path previously assigned the zeroed bloom directly, which
                // corrupted subsequent `mark_visited`/`probably_visited` calls
                // and produced CONNECT forwarding loops at scale (observed in
                // 50-node CI sims as non-monotonic visited set-bit oscillation).
                let mut request = request;
                request.visited = request.visited.with_transaction(&self.id);
                state.request = request;
                state.handle_request(
                    ctx,
                    &self.recency,
                    &mut self.forward_attempts,
                    estimator,
                    now,
                )
            }
            _ => RelayActions::default(),
        }
    }
}

/// Skip list that combines visited peers and own address.
/// Ensures we never select ourselves as a forwarding target and avoids
/// peers already visited in this CONNECT transaction.
struct SkipListWithSelf<'a> {
    visited: &'a VisitedPeers,
    self_addr: Option<SocketAddr>,
}

impl Contains<SocketAddr> for SkipListWithSelf<'_> {
    fn has_element(&self, target: SocketAddr) -> bool {
        if let Some(self_addr) = self.self_addr {
            if target == self_addr {
                return true;
            }
        }
        self.visited.probably_visited(target)
    }
}

impl Contains<&SocketAddr> for SkipListWithSelf<'_> {
    fn has_element(&self, target: &SocketAddr) -> bool {
        self.has_element(*target)
    }
}

fn ring_distance(a: Option<Location>, b: Option<Location>) -> Option<f64> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.distance(b).as_f64()),
        _ => None,
    }
}

/// Fire the acceptor-side NodeEvents required to promote the joiner's
/// transient transport connection into a ring connection. Must be invoked at
/// every site where a relay decides to accept a CONNECT — the happy-path
/// `handle_request` branch AND the retry branches that reach acceptance after
/// receiving `Rejected` / `ConnectFailed` from an uphill peer. Skipping this
/// call leaves the joiner stuck in `transient_connections` on the acceptor,
/// so downstream lookups like `get_peer_by_addr` (used by subscribe interest
/// registration, broadcast fan-out, etc.) never find the peer.
pub(super) async fn dispatch_expect_connection_from(
    op_manager: &OpManager,
    tx: Transaction,
    peer: PeerKeyLocation,
    decision: Option<native::NativeDecision>,
    arm: Option<crate::transport::ConnectArm>,
    admission: Option<native::SetupTicket>,
) -> Result<(), OpError> {
    let Some(addr) = peer.socket_addr() else {
        // Protocol invariant violation: `handle_request` only sets
        // `AcceptOutcome` when the joiner's address has been filled in (the
        // `KnownPeerKeyLocation::try_from` check upstream). Reaching this
        // branch means something broke that invariant. Log loudly rather than
        // silently no-op so we don't reintroduce #3838 in a new form.
        tracing::error!(
            tx = %tx,
            joiner_pub_key = %peer.pub_key(),
            "INTERNAL ERROR: acceptor reached dispatch_expect_connection_from with unknown joiner address — handle_request acceptance invariant violated"
        );
        return Ok(());
    };

    if decision != Some(native::NativeDecision::Native) {
        tracing::info!(
            joiner_addr = %addr,
            tx = %tx,
            "connect: acceptor accepted joiner, initiating hole punch"
        );
        let mut rx = acceptor_udp_dial(op_manager, tx, &peer, addr).await?;
        // This side's own dial of a pair the slice sent to UDP: the control
        // arm. It is the decided transport, not a fallback, so it is counted
        // here and nowhere else. The attempt is counted now, so a dial whose
        // callback closes or fails early is still an attempt.
        let control = arm == Some(crate::transport::ConnectArm::Control);
        if control {
            crate::transport::TRANSPORT_METRICS.record_connect_arm_started(
                crate::transport::ConnectArm::Control,
                crate::transport::NativeConnectSide::Acceptor,
            );
        }
        GlobalExecutor::spawn(async move {
            let result = rx.recv().await;
            if let (true, Some(Ok(_))) = (control, &result) {
                crate::transport::TRANSPORT_METRICS.record_connect_arm_established(
                    crate::transport::ConnectArm::Control,
                    crate::transport::NativeConnectSide::Acceptor,
                );
            }
            log_acceptor_dial(&peer, tx, result);
        });
        return Ok(());
    }

    // Native: no UDP expectation, since the connection comes from the QUIC
    // endpoint (the setup's waiter is registered when the dial runs, before
    // the joiner's dial can arrive). A failed setup is followed by today's UDP
    // dial, so until UDP is removed a failed native setup never costs the
    // join. That dial starts `NATIVE_FALLBACK_AFTER` after this decision,
    // never earlier, when the joiner starts its own (measured from the
    // response's arrival), so the two hole punches overlap.
    tracing::info!(
        joiner_addr = %addr,
        tx = %tx,
        "connect: acceptor accepted joiner, setting up a QUIC-native connection"
    );
    let decided_at = Instant::now();
    // The dial's absolute deadline ends every window its setup can run in:
    // the setup runs for what is left of it when it starts, cut to its own
    // window, and does not start with less than `NATIVE_MIN_WINDOW_LEFT`
    // left, however late it starts behind the event loop and the handshake
    // driver.
    let dial_deadline = tokio::time::Instant::now() + native::NATIVE_CONNECT_WITHIN;
    let (callback, mut rx) = mpsc::channel(1);
    op_manager
        .notify_node_event(NodeEvent::ConnectPeer {
            peer: peer.clone(),
            tx,
            callback,
            is_gw: false,
            origin: crate::transport::NatAttemptOrigin::ConnectAcceptor,
            transport: native::DialTransport::Native {
                deadline: dial_deadline,
            },
        })
        .await?;
    // The admission (`RelayContext::admit_native_setup`) is released at the
    // dial's deadline, after which the setup can hold no setup slot. Not at
    // the dial's answer: that can come before the setup ends (a UDP
    // connection beside it or from the joiner, a transient-budget refusal),
    // or never (a native request queued behind a stalled UDP dial to the same
    // address). If the dispatch above failed, the admission was dropped with
    // it.
    if let Some(ticket) = admission {
        GlobalExecutor::spawn(async move {
            tokio::time::sleep_until(dial_deadline).await;
            drop(ticket);
        });
    }
    // Test-only: a UDP dial beside the native one, at once.
    #[cfg(any(test, feature = "testing"))]
    if native_wire_trace::udp_beside_forced(addr, true) {
        let mut beside = acceptor_udp_dial(op_manager, tx, &peer, addr).await?;
        let peer = peer.clone();
        GlobalExecutor::spawn(async move {
            log_acceptor_dial(&peer, tx, beside.recv().await);
        });
    }
    let op_manager = op_manager.clone();
    // Not registered with the task monitor, like the UDP branch's task above:
    // it ends when the native dial is answered (within its deadline unless
    // queued behind a stalled dial) and, after a failure, one UDP dial; an
    // event loop that has gone fails its sends.
    GlobalExecutor::spawn(async move {
        // Demotion is recorded where the setup's end is known (the
        // connection lifecycle); this task only falls back.
        match rx.recv().await {
            Some(Ok((connected_peer, _))) => {
                tracing::info!(
                    %connected_peer,
                    tx = %tx,
                    "connect: acceptor connected to the joiner (natively, or by the joiner's UDP fallback)"
                );
            }
            failed @ (Some(Err(_)) | None) => {
                // A UDP connect after this counts as a rescue only if the
                // native setup failed on the path, as on the joiner's side.
                let path_failed = op_ctx_task::native_path_failed(&failed);
                tracing::info!(
                    %peer,
                    tx = %tx,
                    path_failed,
                    closed = failed.is_none(),
                    "connect: acceptor's QUIC-native setup failed; falling back to UDP"
                );
                tokio::time::sleep_until(decided_at + crate::transport::NATIVE_FALLBACK_AFTER)
                    .await;
                // A node shutting down meanwhile starts no new dial.
                if op_manager
                    .shutting_down_handle()
                    .load(std::sync::atomic::Ordering::SeqCst)
                {
                    tracing::debug!(%peer, tx = %tx, "connect: shutting down; no UDP fallback");
                    return;
                }
                match acceptor_udp_dial(&op_manager, tx, &peer, addr).await {
                    Ok(mut rx) => {
                        let result = rx.recv().await;
                        let connected = matches!(result, Some(Ok(_)));
                        // Counts this side's own dial. When the joiner's UDP
                        // fallback connects first, the `Some(Ok(..))` arm
                        // above counts nothing and the joiner counts it;
                        // phase D reads the sum of the two sides.
                        if connected {
                            crate::transport::TRANSPORT_METRICS
                                .record_connect_native_fallback_connected(
                                    crate::transport::NativeConnectSide::Acceptor,
                                );
                        }
                        if connected && path_failed {
                            crate::transport::TRANSPORT_METRICS
                                .record_connect_native_rescued_by_udp(
                                    crate::transport::NativeConnectSide::Acceptor,
                                );
                        }
                        #[cfg(any(test, feature = "testing"))]
                        native_wire_trace::record_at(
                            addr,
                            native_wire_trace::NativeWireEvent::UdpFallbackEnded {
                                own: op_manager.ring.connection_manager.get_own_addr(),
                                peer: addr,
                                connected,
                                path_failed,
                            },
                        );
                        log_acceptor_dial(&peer, tx, result);
                    }
                    Err(error) => tracing::warn!(
                        %peer,
                        tx = %tx,
                        %error,
                        "connect: acceptor's UDP fallback could not be started"
                    ),
                }
            }
        }
    });
    Ok(())
}

/// The acceptor's UDP hole punch towards `peer` at `addr`: an expected-inbound
/// registration, then a dial. Returns where the dial's result arrives.
async fn acceptor_udp_dial(
    op_manager: &OpManager,
    tx: Transaction,
    peer: &PeerKeyLocation,
    addr: SocketAddr,
) -> Result<mpsc::Receiver<crate::message::ConnectResult>, OpError> {
    op_manager
        .notify_node_event(NodeEvent::ExpectPeerConnection {
            addr,
            peer_key: peer.pub_key().clone(),
        })
        .await?;
    let (callback, rx) = mpsc::channel(1);
    op_manager
        .notify_node_event(NodeEvent::ConnectPeer {
            peer: peer.clone(),
            tx,
            callback,
            is_gw: false,
            origin: crate::transport::NatAttemptOrigin::ConnectAcceptor,
            transport: native::DialTransport::Udp,
        })
        .await?;
    Ok(rx)
}

fn log_acceptor_dial(
    peer: &PeerKeyLocation,
    tx: Transaction,
    result: Option<crate::message::ConnectResult>,
) {
    match result {
        Some(Ok((connected_peer, _))) => {
            tracing::info!(
                %connected_peer,
                tx=%tx,
                "connect: acceptor hole-punch connection succeeded"
            );
        }
        Some(Err(_)) => {
            tracing::debug!(
                %peer,
                tx=%tx,
                "connect: acceptor hole-punch connection failed (joiner may connect to us instead)"
            );
        }
        None => {}
    }
}

/// Build a `ConnectMsg::Request` for a joiner-initiated CONNECT.
///
/// Pure helper so `op_ctx_task::start_client_connect` and
/// `ring::Ring::acquire_new` can construct the wire message without
/// allocating a legacy `ConnectOp` carrier. Caller owns the
/// `Transaction`.
///
/// Bloom filter saturation note: `VisitedPeers` uses a 512-bit filter
/// with k=4 hash functions. Pre-loading N entries raises the false-positive
/// rate; at typical network sizes (≤ 20 connections in current deployments)
/// it stays below about 0.1% (measured rates are in the `VisitedPeers` docs).
/// At DEFAULT_GATEWAY_MAX_CONNECTIONS (200), the rate reaches ~39%, which would cause
/// routing to occasionally skip reachable peers. This is an accepted trade-off
/// for current network sizes.
pub(crate) fn prepare_join_request(
    tx: Transaction,
    own: &PeerKeyLocation,
    target: &PeerKeyLocation,
    desired_location: Location,
    ttl: u8,
    exclude_addrs: &[SocketAddr],
    readiness: native::NativeReadiness,
) -> ConnectMsg {
    let mut visited = VisitedPeers::new(&tx);
    if let Some(own_addr) = own.socket_addr() {
        visited.mark_visited(own_addr);
    }
    if let Some(target_addr) = target.socket_addr() {
        visited.mark_visited(target_addr);
    }
    for addr in exclude_addrs {
        visited.mark_visited(*addr);
    }
    if !exclude_addrs.is_empty() {
        tracing::debug!(
            excluded_addrs = exclude_addrs.len(),
            "connect: pre-populated visited filter with excluded peer addresses (failed + connected)"
        );
    }

    // Create joiner with PeerAddr::Unknown - the joiner doesn't know their own
    // external address (especially behind NAT). The first recipient (gateway)
    // will fill this in from the packet source address.
    let joiner = PeerKeyLocation::with_unknown_addr(own.pub_key.clone());
    // Every request carries an offer, at percent 0 while this node cannot
    // dial native; the encoder drops it on a hop to a peer below the floor.
    let offer = readiness.offer();
    crate::transport::metrics::TRANSPORT_METRICS
        .record_connect_native_offered(offer, readiness.ready);
    let request = ConnectRequest {
        desired_location,
        joiner,
        ttl,
        visited,
        uphill_budget: DEFAULT_UPHILL_BUDGET,
        native_offer: Some(offer),
    };

    ConnectMsg::Request {
        id: tx,
        payload: request,
    }
}

/// RAII guard that releases a pending reservation acquired by
/// `join_ring_request_inner` only if the address still carries the exact
/// monotonic reservation token we created. Prevents an exiting or timed-out
/// round from wiping a fresher reservation made by an overlapping round.
struct OwnedReservationGuard<'a> {
    op_manager: &'a OpManager,
    addr: SocketAddr,
    token: u64,
}

impl<'a> OwnedReservationGuard<'a> {
    fn new(op_manager: &'a OpManager, addr: SocketAddr, token: u64) -> Self {
        Self {
            op_manager,
            addr,
            token,
        }
    }
}

impl Drop for OwnedReservationGuard<'_> {
    fn drop(&mut self) {
        self.op_manager
            .ring
            .connection_manager
            .release_pending_reservation_if_token(self.addr, self.token);
    }
}

#[tracing::instrument(fields(peer = %op_manager.ring.connection_manager.pub_key), skip_all)]
pub(crate) async fn join_ring_request(
    gateway: &PeerKeyLocation,
    op_manager: &OpManager,
    overall_timeout: Option<std::time::Duration>,
    round_cancel: Option<tokio_util::sync::CancellationToken>,
) -> Result<(), OpError> {
    join_ring_request_inner(gateway, op_manager, overall_timeout, true, round_cancel)
        .await
        .map(|_| ())
}

async fn join_ring_request_inner(
    gateway: &PeerKeyLocation,
    op_manager: &OpManager,
    overall_timeout: Option<std::time::Duration>,
    count_jitter_failure: bool,
    round_cancel: Option<tokio_util::sync::CancellationToken>,
) -> Result<usize, OpError> {
    use crate::node::ConnectionError;
    if round_cancel.as_ref().is_some_and(|c| c.is_cancelled()) {
        return Ok(0);
    }
    let gateway_location = gateway.location().ok_or_else(|| {
        tracing::error!(
            phase = "error",
            "Gateway location not found, this should not be possible, report an error"
        );
        OpError::ConnError(ConnectionError::LocationUnknown)
    })?;

    let gateway_addr = gateway.socket_addr().ok_or_else(|| {
        tracing::error!(phase = "error", "Gateway address not found");
        OpError::ConnError(ConnectionError::LocationUnknown)
    })?;

    let Some(token) = op_manager
        .ring
        .connection_manager
        .should_accept_with_token(gateway_location, gateway_addr)
    else {
        return Err(OpError::ConnError(ConnectionError::UnwantedConnection));
    };
    let _reservation_guard = OwnedReservationGuard::new(op_manager, gateway_addr, token);

    let own = op_manager.ring.connection_manager.own_location();
    let base_location = own.location().unwrap_or_else(Location::random);

    // Capture now once so the jitter failure counter and any other time-sensitive
    // calls in this function share a consistent timestamp.
    let now = Instant::now();

    let current_connections = op_manager.ring.connection_manager.connection_count();

    // Number of consecutive connect failures after which the bounded jitter
    // magnitude (0.05 * 2^(failures-2)) saturates at its 0.25 cap: with the
    // `(failures - 2).min(3)` shift, the cap is reached at `failures == 5`.
    // Beyond this point, growing the offset no longer moves the target — the
    // joiner keeps landing within ±0.25 of its own location, i.e. back in the
    // SAME saturated gateway neighborhood. This is the #4362 bootstrap dead
    // zone: late joiners cluster near a few gateways, those gateways hit
    // max_connections, terminus-Rejects pile up, and bounded jitter cannot
    // escape the local wall.
    const JITTER_SATURATION_FAILURES: u32 = 5;
    // Once failures exceed the saturation point AND we are still bootstrapping,
    // widen the bootstrap target so retries route AWAY from the saturated
    // neighborhood toward regions with spare capacity. One extra attempt of
    // headroom past saturation avoids over-eagerly abandoning local
    // exploration on a brief transient. See #4362.
    //
    // The widening is a BOUNDED probabilistic expansion of the jitter window,
    // NOT a fresh uniform draw across the whole ring. A full ring-wide random
    // target sends the joiner to an arbitrary location whose greedy route
    // crosses the saturated regions and terminus-rejects on the way — that
    // amplified the network-wide rejection count ~12x without improving the
    // already-high reach-min rate. A bounded expansion (up to half the ring,
    // the maximum ring distance) lets the joiner escape its local wall while
    // keeping routes short, so it finds spare capacity without flooding.
    const WIDE_REROUTE_FAILURE_THRESHOLD: u32 = JITTER_SATURATION_FAILURES + 1;
    // Probability, per saturated retry, of taking the widened jitter rather
    // than the standard bounded one. Keeping most retries at the standard
    // magnitude preserves NAT-friendly local exploration; the occasional wide
    // step is what breaks out of the dead zone. Named (not a bare literal):
    // a coin flip is the simplest rate that escapes without dominating.
    const WIDE_REROUTE_PROBABILITY: f64 = 0.5;
    // Maximum widened jitter magnitude = half the ring (the largest possible
    // ring distance). Bounds the escape step so routes stay short.
    const WIDE_REROUTE_MAX_MAGNITUDE: f64 = 0.5;

    // Helper: apply jitter to base_location for NAT-compatible acceptor exploration.
    // After consecutive hole-punch failures, the same location routes to the same
    // acceptors. Jittering explores different ring regions.
    //
    // `failures` counts this attempt as the next failure, as before #5858, but
    // the counter itself only grows when a CONNECT has ended without a
    // connection (below): with overlapping bootstrap rounds, counting every
    // attempt reached the widened re-route in seconds instead of minutes.
    let jittered = std::sync::atomic::AtomicBool::new(false);
    let apply_bootstrap_jitter = |base: Location| -> Location {
        jittered.store(true, std::sync::atomic::Ordering::Relaxed);
        let failures = op_manager
            .ring
            .connection_manager
            .connect_jitter_failures_at(now)
            .saturating_add(1);
        // Bootstrap-only widened re-route: once bounded jitter has saturated
        // and we are still below the gap-targeting threshold (true bootstrap),
        // occasionally take a larger (but still bounded) jitter step so the
        // retry leaves the saturated ±0.25 window without sending a full
        // ring-wide random target through every saturated region (#4362).
        let saturated_bootstrap = failures >= WIDE_REROUTE_FAILURE_THRESHOLD
            && current_connections < GAP_TARGET_THRESHOLD;
        if saturated_bootstrap && GlobalRng::random_bool(WIDE_REROUTE_PROBABILITY) {
            let uniform_01 = (GlobalRng::random_u64() as f64) / (u64::MAX as f64);
            let offset = WIDE_REROUTE_MAX_MAGNITUDE * (2.0 * uniform_01 - 1.0);
            let widened = (base.as_f64() + offset).rem_euclid(1.0);
            tracing::info!(
                failures,
                base = %base,
                widened,
                "connect: widened bootstrap re-route after saturated jitter (#4362)"
            );
            return Location::new(widened);
        }
        if failures > 1 {
            // Jitter magnitude: 0.05 * 2^(failures-2), capped at 0.25
            let magnitude = (0.05 * (1u32 << (failures - 2).min(3)) as f64).min(0.25);
            let uniform_01 = (GlobalRng::random_u64() as f64) / (u64::MAX as f64);
            let offset = magnitude * (2.0 * uniform_01 - 1.0);
            let jittered = (base.as_f64() + offset).rem_euclid(1.0);
            tracing::info!(
                failures,
                magnitude,
                base = %base,
                jittered,
                "connect: applying location jitter after consecutive failures"
            );
            Location::new(jittered)
        } else {
            base
        }
    };

    // Choose desired_location based on whether we have enough connections for
    // gap-based targeting (Kleinberg-optimal) or need bootstrap targeting.
    //
    // With connections: use gap_target to find the largest gap in our connection
    // distribution in log-distance space and target its midpoint. This produces
    // Kleinberg-optimal 1/d-distributed connections.
    //
    // Without connections (true bootstrap): target own location with jitter.
    // Own-location targeting spreads requests across gateway neighbors (each
    // joiner has a unique location). Jitter after failures explores different
    // ring regions to find NAT-compatible acceptors.
    // Minimum connections needed for meaningful gap analysis. Independent of
    // min_connections because this is about statistical sample size for the 1/d
    // distribution, not connection targets. 3 points are sufficient to identify
    // the largest gap in log-distance space.
    const GAP_TARGET_THRESHOLD: usize = 3;
    let desired_location = if current_connections >= GAP_TARGET_THRESHOLD {
        // Use gap_target: find the largest gap in our current connections
        // and target its midpoint for Kleinberg-optimal placement.
        if let Some(my_loc) = own.location() {
            let distances: Vec<f64> = op_manager
                .ring
                .connection_manager
                .location_for_all_peers()
                .into_iter()
                .map(|peer_loc| my_loc.distance(peer_loc).as_f64())
                .collect();
            if distances.len() >= GAP_TARGET_THRESHOLD {
                let target =
                    crate::topology::small_world_rand::gap_target(my_loc, distances.into_iter());
                tracing::info!(
                    current_connections,
                    own_location = %my_loc,
                    target = %target,
                    distance = my_loc.distance(target).as_f64(),
                    "connect: using gap_target for Kleinberg-optimal placement"
                );
                target
            } else {
                // Fewer unique neighbor locations than connections (e.g. sybil
                // masking collapses peers to same ring location). Fall back to
                // jitter-based exploration to avoid retrying the same acceptors.
                apply_bootstrap_jitter(base_location)
            }
        } else {
            apply_bootstrap_jitter(base_location)
        }
    } else {
        // Bootstrap mode: target own location with jitter after failures.
        apply_bootstrap_jitter(base_location)
    };
    let tx = Transaction::new::<ConnectMsg>();
    // #5858: one join attempt, counted toward
    // `bootstrap_connect_attempts_before_first_connection`. Deliberately here
    // and not in `start_client_connect`, which also serves the gateway version
    // probe, lattice probes and ring acquisition. Gateways never "join".
    if !op_manager.ring.is_gateway() {
        crate::node::network_status::record_bootstrap_connect_attempt();
    }
    let connected = op_ctx_task::start_client_connect_counted(
        tx,
        gateway.clone(),
        gateway_addr,
        op_manager,
        own,
        desired_location,
        round_cancel,
        overall_timeout,
        op_ctx_task::ClientConnectKind::Bootstrap,
    )
    .await;
    if count_jitter_failure
        && jittered.load(std::sync::atomic::Ordering::Relaxed)
        && !matches!(connected, Ok(n) if n > 0)
    {
        // A jittered attempt ended without a connection: the next one
        // jitters further (#4362). Gap-targeted attempts never touched the
        // counter, as before.
        op_manager
            .ring
            .connection_manager
            .increment_connect_jitter_failures(Instant::now());
    }
    // The gateway did not take this node as a leaf (it may have no free slot),
    // so IPv4 is tried next, even if it failed before. Closing the link frees
    // the slot if the gateway did take it and only its answer was lost (#7074).
    let connections = &op_manager.ring.connection_manager;
    if connections.is_leaf_gateway_addr(gateway_addr) && !connections.is_in_ring(gateway_addr) {
        op_manager.gateway_dials.try_others_first(gateway_addr);
        let drop_link = NodeEvent::DropConnection(
            gateway_addr,
            crate::tracing::DisconnectReason::Explicit("not_served_as_leaf".into()),
        );
        if let Err(error) = op_manager.notify_node_event(drop_link).await {
            tracing::debug!(%error, %gateway_addr, "connect: could not close the link");
        }
    }
    connected
}

/// Resolve the socket address of a gateway selected for a version probe.
///
/// Extracted from [`gateway_version_probe`] so the failure mode (gateway with
/// no known address) is unit-testable without an `OpManager`. Caller logs the
/// failure at debug level and retries on the next maintenance cycle.
pub(crate) fn resolve_probe_gateway_addr(
    gateway: &PeerKeyLocation,
) -> Result<std::net::SocketAddr, OpError> {
    use crate::node::ConnectionError;

    gateway.socket_addr().ok_or_else(|| {
        tracing::error!(phase = "error", "Gateway address not found");
        OpError::ConnError(ConnectionError::LocationUnknown)
    })
}

/// Maximum time a periodic gateway version probe waits for the transient
/// transport handshake to complete (#6703). Exceeds `GATEWAY_JOIN_BUDGET`
/// (16 s) so a native-first dial that falls back to UDP completes before the
/// probe times out.
pub(crate) const GATEWAY_VERSION_PROBE_TIMEOUT: Duration = Duration::from_secs(20);

/// Bound on waiting for the event loop to drop a version probe's transient
/// gateway link (#6703).
const PROBE_LINK_DROP_WAIT: Duration = Duration::from_secs(2);

/// RAII guard that queues a best-effort `NodeEvent::DropProbeGatewayLink` if
/// [`gateway_version_probe`] is cancelled while awaiting the dial callback.
struct ProbeLinkCleanupGuard<'a> {
    op_manager: &'a OpManager,
    gateway_addr: SocketAddr,
    armed: bool,
}

impl Drop for ProbeLinkCleanupGuard<'_> {
    fn drop(&mut self) {
        if self.armed
            && !self
                .op_manager
                .ring
                .connection_manager
                .has_connection_or_pending(self.gateway_addr)
        {
            let (done, _rx) = tokio::sync::mpsc::channel(1);
            if let Err(e) = self
                .op_manager
                .try_notify_node_event(NodeEvent::DropProbeGatewayLink {
                    addr: self.gateway_addr,
                    done,
                })
            {
                tracing::debug!(
                    gateway = %self.gateway_addr,
                    error = %e,
                    "gateway version probe: could not queue link drop on cancellation"
                );
            }
        }
    }
}

/// Release a non-ring gateway link opened for a periodic version probe (#6703),
/// so the gateway does not hold a transient slot until the zombie sweep. Never
/// drops a ring connection, a pending ring reservation, or a link with another
/// active dial or transaction (checked on the event loop).
async fn drop_probe_gateway_link(
    op_manager: &OpManager,
    tx: Transaction,
    gateway_addr: SocketAddr,
) {
    if op_manager
        .ring
        .connection_manager
        .has_connection_or_pending(gateway_addr)
    {
        return;
    }
    let (done, mut dropped) = tokio::sync::mpsc::channel(1);
    if let Err(e) = op_manager.try_notify_node_event(NodeEvent::DropProbeGatewayLink {
        addr: gateway_addr,
        done,
    }) {
        tracing::debug!(
            %tx,
            gateway = %gateway_addr,
            error = %e,
            "gateway version probe: could not queue drop of probe gateway link"
        );
        return;
    }
    if tokio::time::timeout(PROBE_LINK_DROP_WAIT, dropped.recv())
        .await
        .is_err()
    {
        tracing::debug!(
            %tx,
            gateway = %gateway_addr,
            "gateway version probe: probe gateway link drop not confirmed in time; continuing"
        );
    }
}

/// Probe a gateway for its protocol version via a handshake-only transient
/// transport dial (#3677, #6703).
///
/// Both QUIC-native (`Hello` exchange, via `report_peer_version()` /
/// `signal_urgent_update()`, or `signal_version_mismatch()` on
/// `VersionIncompatible`) and legacy UDP (`AckConnectionV2` via
/// `report_peer_version()`, or `SymmetricMessage::ack_error` via
/// `signal_version_mismatch()`) exchange version info during the transport
/// handshake before any application message is sent. Probing at the transport
/// layer skips `ConnectMsg::Request` (so unsaturated or lattice-active gateways
/// never promote the prober into their ring) and closes the probe-only
/// transient link as soon as the handshake finishes, freeing the gateway's
/// transient slot in ~1 RTT over QUIC-native instead of holding it until the
/// zombie sweep.
///
/// Called periodically from `Ring::connection_maintenance`. Skips dialing when
/// the gateway is already connected or has a pending dial.
///
/// # Cancellation safety
///
/// Cancellation-safe: `ProbeLinkCleanupGuard` is declared before the dial
/// callback receiver `rx`, so dropping the future closes `rx` before queuing
/// `NodeEvent::DropProbeGatewayLink`. If the dial is still in flight when
/// cancelled, `handle_successful_connection` sees the closed callback and
/// closes the probe-only link immediately on establishment.
#[tracing::instrument(fields(peer = %op_manager.ring.connection_manager.pub_key), skip_all)]
pub(crate) async fn gateway_version_probe(
    gateway: &PeerKeyLocation,
    op_manager: &OpManager,
) -> Result<bool, OpError> {
    let gateway_addr = resolve_probe_gateway_addr(gateway)?;
    if op_manager
        .ring
        .connection_manager
        .has_connection_or_pending(gateway_addr)
    {
        return Ok(false);
    }

    // Declare `cleanup` BEFORE `rx` so Rust's reverse-declaration drop order
    // closes `rx` before `ProbeLinkCleanupGuard::drop` queues
    // `DropProbeGatewayLink` on cancellation (#6703).
    let mut cleanup = ProbeLinkCleanupGuard {
        op_manager,
        gateway_addr,
        armed: false,
    };

    let tx = Transaction::new::<ConnectMsg>();
    let (callback, mut rx) = tokio::sync::mpsc::channel(1);
    op_manager
        .notify_node_event(NodeEvent::ProbeGatewayVersion {
            gateway: gateway.clone(),
            tx,
            callback,
        })
        .await?;
    cleanup.armed = true;

    let mut answered = false;
    let connected_addr = match tokio::time::timeout(GATEWAY_VERSION_PROBE_TIMEOUT, rx.recv()).await
    {
        Ok(Some(Ok((addr, _)))) => {
            answered = true;
            Some(addr)
        }
        Ok(Some(Err(_))) | Ok(None) => None,
        Err(_) => {
            tracing::debug!(
                %tx,
                gateway = %gateway_addr,
                timeout_secs = GATEWAY_VERSION_PROBE_TIMEOUT.as_secs(),
                "gateway version probe timed out waiting for handshake"
            );
            Some(gateway_addr)
        }
    };
    // Close `rx` BEFORE disarming and queuing `DropProbeGatewayLink` so an
    // in-flight dial completing after timeout sees `callback.is_closed()` and
    // tears down the probe-only connection immediately instead of delivering to
    // an abandoned receiver (#6703).
    drop(rx);
    cleanup.armed = false;

    if let Some(addr) = connected_addr {
        drop_probe_gateway_link(op_manager, tx, addr).await;
    }
    Ok(answered)
}

/// When a gateway is in backoff but the node already has ring connections,
/// we cap the per-iteration gateway-backoff sleep to this value so the loop
/// re-checks `open_conns` frequently.  The concurrent `connection_maintenance`
/// task adds connections via ring-based acquisition every 5s; polling at ~30s
/// intervals lets `initial_join_procedure` notice when `min_connections`
/// is reached without waiting for the full gateway backoff to expire.
///
/// ±20% jitter is applied at each call site to prevent thundering herd.
/// See issue #3304.
pub(crate) const GATEWAY_BACKOFF_POLL_CAP: Duration = Duration::from_secs(30);

/// Runs one round's gateway joins. A paced bootstrap round's joins run in a
/// spawned task that holds the round until every CONNECT has ended (#5858),
/// so the join loop can start the next round after the pacer's backoff
/// instead of waiting for these to reach their TTL. Without a round (this peer
/// has a connection) they are awaited, as before. Returns whether the joins
/// were spawned.
async fn run_gateway_joins<F>(
    joins: F,
    round: Option<bootstrap::BootstrapRoundGuard>,
    shutdown: tokio_util::sync::CancellationToken,
) -> bool
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    match round {
        Some(mut round) => {
            round.issue();
            GlobalExecutor::spawn(async move {
                // Ends with the node rather than outliving it.
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => {},
                    _ = joins => {},
                }
                drop(round);
            });
            true
        }
        None => {
            joins.await;
            false
        }
    }
}

/// `gateways` has one entry per address, as `NodeConfig::get_gateways` gives
/// them. Each round uses one address of each gateway and moves on to the
/// gateway's next one after a dial to it failed (#3666).
pub(crate) async fn initial_join_procedure(
    op_manager: Arc<OpManager>,
    gateways: &[PeerKeyLocation],
) -> Result<JoinHandle<()>, OpError> {
    let gateway_count = op_manager
        .gateway_dials
        .one_address_each(gateways, |_| false)
        .len();
    let number_of_parallel_connections = {
        let max_potential_conns_per_gw = op_manager.ring.max_hops_to_live;
        let needed_to_cover_max =
            op_manager.ring.connection_manager.max_connections / max_potential_conns_per_gw;
        gateway_count.min(needed_to_cover_max).max(2)
    };
    let gateway_entries = gateways.to_vec();
    let handle = GlobalExecutor::spawn(async move {
        if gateway_entries.is_empty() {
            tracing::warn!(
                phase = "error",
                "No gateways available, aborting join procedure"
            );
            return;
        }

        const BASE_WAIT_SECS: u64 = 1;
        const LONG_WAIT_SECS: u64 = 30;
        // Per-peer timeout for cached peer reconnection attempts.
        // Kept short to avoid delaying gateway bootstrap if NAT holes
        // have expired or cached peers are unreachable.
        const CACHED_PEER_TIMEOUT: Duration = Duration::from_secs(5);
        // Use min_connections as the bootstrap threshold so the gateway-directed
        // join loop keeps driving connections until the node has enough peers for
        // ring-based acquisition to take over reliably. Previously hardcoded to 4,
        // which caused nodes to plateau far below min_connections when ring-based
        // acquisition was slow or had insufficient routing candidates.
        //
        // Gateway load note: higher min_connections increases gateway traffic during
        // bootstrap. This is throttled by per-gateway exponential backoff, the
        // parallel connection cap (number_of_parallel_connections), and the
        // LONG_WAIT_SECS sleep once the threshold is reached.
        let bootstrap_threshold = op_manager.ring.connection_manager.min_connections;

        tracing::info!(
            bootstrap_threshold,
            addresses = gateway_entries.len(),
            "Starting initial join procedure with {} gateways",
            gateway_count
        );

        // Attempt fast reconnection to cached peers before gateway bootstrap.
        // After a brief restart, NAT holes to previously-connected peers may
        // still be open. Connecting directly is faster than routing through
        // gateways and avoids gateway load.
        if let Some(ref cache_dir) = op_manager.ring.peer_cache_dir {
            let cache = crate::ring::peer_cache::PeerCache::load(
                cache_dir,
                op_manager.ring.time_source.as_ref(),
            );
            if !cache.peers.is_empty() {
                tracing::info!(
                    cached_peers = cache.peers.len(),
                    "Attempting fast reconnection to cached peers"
                );
                let cached_peer_locs: Vec<PeerKeyLocation> = cache
                    .peers
                    .iter()
                    .take(number_of_parallel_connections)
                    .map(|cp| PeerKeyLocation::new(cp.pub_key.clone(), cp.addr))
                    .collect();

                // Spawn each cached peer reconnection as a separate task for true
                // parallelism (not just cooperative concurrency). Each task has its
                // own timeout so we don't need to track abort handles.
                let mut cached_futs: FuturesUnordered<_> = cached_peer_locs
                    .iter()
                    .map(|peer| {
                        let op_mgr = op_manager.clone();
                        let peer = peer.clone();
                        GlobalExecutor::spawn(async move {
                            // Pass timeout into the driver instead of
                            // wrapping in `tokio::time::timeout`. Outer
                            // wrappers cancel the future mid-flight,
                            // leaving `pending_op_results` slots until
                            // the 60s sweep (#3100). The internal
                            // timeout exits gracefully through the
                            // normal `release_pending_op_slot` cleanup.
                            // Driver returns Ok(()) on internal timeout
                            // — same outcome as the legacy "timed out"
                            // branch.
                            match join_ring_request_inner(
                                &peer,
                                &op_mgr,
                                Some(CACHED_PEER_TIMEOUT),
                                false,
                                None,
                            )
                            .await
                            {
                                Ok(n) if n > 0 => {
                                    tracing::info!(
                                        peer = %peer,
                                        connected = n,
                                        "Reconnected to cached peer"
                                    );
                                    true
                                }
                                Ok(_) => {
                                    tracing::debug!(
                                        peer = %peer,
                                        "Cached peer reconnection timed out without establishing a ring connection"
                                    );
                                    false
                                }
                                Err(e) => {
                                    tracing::debug!(
                                        peer = %peer, error = %e,
                                        "Cached peer reconnection failed"
                                    );
                                    false
                                }
                            }
                        })
                    })
                    .collect();

                let mut successes = 0usize;
                while let Some(result) = cached_futs.next().await {
                    if matches!(result, Ok(true)) {
                        successes += 1;
                    }
                }

                tracing::info!(
                    successes,
                    attempted = cached_peer_locs.len(),
                    "Cached peer reconnection complete"
                );
            }
        }

        // Issue #4787 instrumentation (joiner-side): record how long it takes
        // this process to first reach `bootstrap_threshold` connections, and
        // classify every below-threshold round by what it actually did. The
        // latency is measured from the process-start anchor inside
        // `record_bootstrap_min_connections_reached`, NOT from here: a clock
        // started at this point excludes the cached-peer fast-reconnect block
        // above (up to CACHED_PEER_TIMEOUT) and all node startup before the
        // spawn, so on a restart — the issue's own scenario — a successful
        // cached reconnect would report ~0s for a bootstrap that took seconds.
        let mut min_connections_reached = false;

        loop {
            let open_conns = op_manager.ring.open_connections();
            op_manager
                .bootstrap_pacer
                .lock()
                .observe_connections(tokio::time::Instant::now(), open_conns > 0);

            if !min_connections_reached && open_conns >= bootstrap_threshold {
                min_connections_reached = true;
                crate::node::network_status::record_bootstrap_min_connections_reached();
            }

            // With no ring connection, rounds are paced by the bootstrap pacer
            // shared with the maintenance loop (#5858). A round's joins run in
            // a spawned task (`run_gateway_joins`), so the next round starts
            // after the pacer's backoff while earlier CONNECTs are still
            // collecting replies, up to `MAX_OUTSTANDING_BOOTSTRAP_ROUNDS`.
            let mut bootstrap_round = if open_conns == 0 {
                match bootstrap::wait_for_bootstrap_round(
                    &op_manager.bootstrap_pacer,
                    &op_manager.gateway_backoff_cleared,
                    || op_manager.ring.open_connections() > 0,
                )
                .await
                {
                    Some(round) => Some(round),
                    None => continue,
                }
            } else {
                None
            };
            if bootstrap_round.is_some() {
                let owned = op_manager.bootstrap_pacer.lock().take_owned_reservations();
                op_manager
                    .ring
                    .connection_manager
                    .clear_owned_reservations(&owned);
            }
            // A paced round's joins were spawned; the pacer spaces the next.
            let mut round_issued = false;

            // Has this round already been classified (#4787)? Each branch that
            // decides what the round does records its own outcome BEFORE
            // awaiting anything, so a CONNECT fan-out that hangs still leaves a
            // counted round; whatever reaches the bottom unrecorded is a round
            // that issued nothing AND had no more specific reason, which is a
            // quiet "nothing to do" and NOT the stall the issue was filed
            // about. The stall — gateway transports up, no real peers acquired
            // — routes CONNECTs through the connected gateways and is counted
            // as `ConnectIssuedRouted`.
            let mut round_recorded = false;
            let mut record_round = |outcome: StartupRoundOutcome| {
                if !round_recorded && !min_connections_reached {
                    crate::node::network_status::record_bootstrap_startup_round(outcome);
                }
                round_recorded = true;
            };

            // One address per gateway from here on, so that a gateway counts
            // once: the address already connected or being connected, else the
            // one whose turn it is.
            let gateways = op_manager.gateway_dials.to_dial(
                &op_manager.ring.connection_manager,
                &gateway_entries,
                |addr| {
                    op_manager
                        .ring
                        .connection_manager
                        .has_connection_or_pending(addr)
                },
            );
            let mut unconnected_gateways: Vec<_> =
                op_manager.ring.is_not_connected(gateways.iter()).collect();

            tracing::debug!(
                "Connection status: open_connections = {}, unconnected_gateways = {}",
                open_conns,
                unconnected_gateways.len()
            );

            let mut unconnected_count = unconnected_gateways.len();

            // When fully isolated (0 connections) but all gateways appear "connected/pending",
            // force-clear stale pending reservations so gateways become retryable immediately.
            // Without this, the peer is stuck for up to PENDING_RESERVATION_TTL (60s) per
            // failed attempt, compounding with gateway backoff to cause 20+ minute recovery
            // delays (#3319). The reservations were created by previous failed join_ring_request()
            // calls and no longer represent real in-progress connections.
            if open_conns == 0 && unconnected_count == 0 {
                let gateway_addrs: Vec<_> = gateway_entries
                    .iter()
                    .filter_map(|gw| gw.socket_addr())
                    .collect();
                let cleared = op_manager
                    .ring
                    .connection_manager
                    .clear_pending_reservations_for(&gateway_addrs);
                if cleared > 0 {
                    tracing::warn!(
                        cleared,
                        total_gateways = gateways.len(),
                        "Fully isolated: cleared stale gateway reservations to unblock recovery"
                    );
                    unconnected_gateways =
                        op_manager.ring.is_not_connected(gateways.iter()).collect();
                    unconnected_count = unconnected_gateways.len();
                }
                // Don't clear gateway backoff here: let the normal exponential backoff
                // control retry timing to avoid thundering herd when multiple peers lose
                // connectivity simultaneously. The 120-second isolation recovery in
                // connection_maintenance resets both backoff and reservations periodically.
            } else if open_conns < bootstrap_threshold && unconnected_count == 0 {
                tracing::info!(
                    open_conns,
                    total_gateways = gateways.len(),
                    "Below bootstrap threshold but all gateways appear connected/pending — \
                     waiting for handshakes to complete or pending reservations to expire"
                );
            }

            // Not for a leaf: its gateways have nobody to connect it to (#7074).
            let use_connected_as_routers = open_conns < bootstrap_threshold
                && !op_manager.ring.connection_manager.is_leaf_node()
                && unconnected_count == 0
                && bootstrap_threshold.saturating_sub(open_conns) > gateways.len();

            if open_conns < bootstrap_threshold && unconnected_count > 0 {
                // Filter out gateways that are in backoff due to previous failures.
                // This prevents hammering acceptors that consistently fail (e.g., NAT issues).
                //
                // Design note: We track backoff per-gateway because join_ring_request uses
                // the joiner's own desired_location each time. Backing off the gateway gives the
                // network time to stabilize before we retry through that gateway again.
                let (eligible_gateways, min_backoff) = {
                    let backoff = op_manager.gateway_backoff.lock();
                    let mut min_remaining: Option<Duration> = None;
                    let eligible: Vec<_> = unconnected_gateways
                        .into_iter()
                        .filter(|gw| {
                            if let Some(addr) = gw.socket_addr() {
                                if backoff.is_in_backoff(addr) {
                                    // Track the minimum remaining backoff for logging/waiting
                                    if let Some(remaining) = backoff.remaining_backoff(addr) {
                                        min_remaining = Some(
                                            min_remaining
                                                .map(|m| m.min(remaining))
                                                .unwrap_or(remaining),
                                        );
                                    }
                                    tracing::debug!(
                                        gateway = %gw,
                                        "Skipping gateway due to backoff from previous failures"
                                    );
                                    return false;
                                }
                            }
                            true
                        })
                        .collect();
                    (eligible, min_remaining)
                };

                let eligible_count = eligible_gateways.len();

                if eligible_count == 0 {
                    // All gateways are in backoff - wait for the shortest one,
                    // but also wake up if connection_maintenance clears the backoff
                    // (e.g. during isolation recovery or suspend detection).
                    if let Some(min_wait) = min_backoff {
                        // When we already have some ring connections, cap the wait at
                        // GATEWAY_BACKOFF_POLL_CAP so we re-check open_conns frequently.
                        // Apply ±20% jitter (24–36s) to prevent thundering herd.
                        let effective_wait = if open_conns > 0 {
                            let jitter_ms = GlobalRng::random_range(
                                0u64..(GATEWAY_BACKOFF_POLL_CAP.as_millis() / 5) as u64,
                            );
                            let cap = GATEWAY_BACKOFF_POLL_CAP.mul_f64(0.8)
                                + Duration::from_millis(jitter_ms);
                            min_wait.min(cap)
                        } else {
                            min_wait
                        };
                        tracing::info!(
                            wait_secs = effective_wait.as_secs(),
                            gateway_backoff_secs = min_wait.as_secs(),
                            total_gateways = unconnected_count,
                            open_connections = open_conns,
                            "All gateways in backoff, waiting before retry"
                        );
                        record_round(StartupRoundOutcome::BackoffBlocked);
                        // This round sent nothing: end it before sleeping, or
                        // it would block the maintenance path's round for the
                        // whole wait.
                        drop(bootstrap_round.take());
                        tokio::select! {
                            _ = tokio::time::sleep(effective_wait) => {},
                            _ = op_manager.gateway_backoff_cleared.notified() => {
                                tracing::info!("Gateway backoff cleared externally, retrying immediately");
                            },
                        }
                        continue;
                    }
                }

                // #4787: `eligible_count == 0` can still reach here when every
                // gateway was filtered for backoff but none reported a
                // remaining duration, in which case the CONNECT fan-out below
                // is empty and no CONNECT is issued. Classify by what actually
                // happens, not by which branch we are in.
                //
                // No live-loop test drives THIS `BackoffBlocked` specifically,
                // and that is a property of the branch rather than an omission:
                // `is_in_backoff` and `remaining_backoff` evaluate the same
                // predicate (`Instant::now() < retry_after`, `util/backoff.rs`)
                // from separate clock reads, so reaching here needs the clock to
                // cross `retry_after` between two calls a few instructions
                // apart. The reachable all-in-backoff dial round takes the
                // `min_backoff` wait path above and IS pinned, by
                // `startup_rounds_report_backoff_when_all_unconnected_gateways_are_backed_off`.
                // The arm stays because the alternative — assuming
                // `eligible_count == 0` here means CONNECTs were issued — would
                // silently mislabel the round if that race ever widened.
                record_round(if eligible_count > 0 {
                    StartupRoundOutcome::ConnectIssuedGateway
                } else {
                    StartupRoundOutcome::BackoffBlocked
                });
                tracing::info!(
                    "Below bootstrap threshold ({} < {}), attempting to connect to {} gateways (skipped {} in backoff)",
                    open_conns,
                    bootstrap_threshold,
                    number_of_parallel_connections.min(eligible_count),
                    unconnected_count - eligible_count
                );
                let round_cancel = bootstrap_round.as_ref().map(|r| r.cancel_token());
                let select_all = FuturesUnordered::new();
                for gateway in eligible_gateways
                    .into_iter()
                    .shuffle()
                    .take(number_of_parallel_connections)
                {
                    tracing::info!(%gateway, "Attempting connection to gateway");
                    if let (Some(round), Some(addr)) =
                        (bootstrap_round.as_ref(), gateway.socket_addr())
                    {
                        round.own_reservation(addr);
                    }
                    let gateway = gateway.clone();
                    let op_manager = op_manager.clone();
                    let round_cancel = round_cancel.clone();
                    select_all.push(async move {
                        (
                            join_ring_request(&gateway, &op_manager, None, round_cancel).await,
                            gateway,
                        )
                    });
                }
                let joins = select_all.for_each(|(res, gateway)| async move {
                    if let Err(error) = res {
                        if !matches!(
                            error,
                            OpError::ConnError(crate::node::ConnectionError::UnwantedConnection)
                        ) {
                            tracing::error!(
                                %gateway,
                                %error,
                                "Failed while attempting connection to gateway"
                            );
                        }
                    }
                });
                let round = if eligible_count > 0 {
                    bootstrap_round.take()
                } else {
                    None
                };
                round_issued =
                    run_gateway_joins(joins, round, op_manager.ring.shutdown_token()).await;
            } else if use_connected_as_routers {
                // All gateways connected but still need many more peers.
                // Route CONNECTs through connected gateways toward gap locations.
                // #4787: count the gateways excluded specifically FOR backoff,
                // separately from those excluded for having no resolved socket
                // address, so the empty-`eligible` case below is classified by
                // the actual reason.
                //
                // In THIS branch the no-address case is currently unreachable,
                // and a reader should not waste time trying to construct it:
                // `gateways` is non-empty (the join task returns early
                // otherwise), and `is_not_connected` counts an address-less
                // peer as UNCONNECTED (`ring.rs`), so any such gateway would
                // have made `unconnected_count > 0` and taken the branch above
                // instead. The count is kept anyway rather than assuming
                // `eligible.is_empty()` means backoff: that identity holds only
                // via an invariant enforced two modules away, and a counter
                // that silently mislabels a round if it ever changes is the
                // failure mode this whole PR is about.
                let (eligible, blocked_by_backoff) = {
                    let backoff = op_manager.gateway_backoff.lock();
                    let mut blocked = 0usize;
                    let eligible: Vec<_> = gateways
                        .iter()
                        .filter(|gw| match gw.socket_addr() {
                            Some(addr) if backoff.is_in_backoff(addr) => {
                                blocked += 1;
                                false
                            }
                            Some(_) => true,
                            None => false,
                        })
                        .collect();
                    (eligible, blocked)
                };

                if !eligible.is_empty() {
                    // #4787: these are CONNECT rounds too, and they are THE
                    // rounds a stalled joiner issues — its gateway transports
                    // are up, so the branch above (which needs an UNCONNECTED
                    // gateway) never runs. They are counted separately from the
                    // dial-a-gateway case above precisely because this is the
                    // series that moves during the stall the issue describes;
                    // an operator told to watch `no_target` instead would watch
                    // a flat zero for the whole outage.
                    record_round(StartupRoundOutcome::ConnectIssuedRouted);
                    tracing::info!(
                        eligible = eligible.len(),
                        total_gateways = gateways.len(),
                        "Routing CONNECTs through connected gateways"
                    );
                    let round_cancel = bootstrap_round.as_ref().map(|r| r.cancel_token());
                    let select_all = FuturesUnordered::new();
                    for gateway in eligible
                        .into_iter()
                        .shuffle()
                        .take(number_of_parallel_connections)
                    {
                        let gateway = gateway.clone();
                        let op_manager = op_manager.clone();
                        let round_cancel = round_cancel.clone();
                        select_all.push(async move {
                            (
                                join_ring_request(&gateway, &op_manager, None, round_cancel).await,
                                gateway,
                            )
                        });
                    }
                    let joins = select_all.for_each(|(res, gateway)| async move {
                        if let Err(error) = res {
                            if !matches!(
                                error,
                                OpError::ConnError(
                                    crate::node::ConnectionError::UnwantedConnection
                                )
                            ) {
                                tracing::error!(
                                    %gateway,
                                    %error,
                                    "Failed while routing CONNECT through gateway"
                                );
                            }
                        }
                    });
                    round_issued = run_gateway_joins(
                        joins,
                        bootstrap_round.take(),
                        op_manager.ring.shutdown_token(),
                    )
                    .await;
                } else if blocked_by_backoff > 0 {
                    // #4787: nothing was issued because every gateway this
                    // round could route through is in exponential backoff —
                    // which is `BackoffBlocked`, not `NoTarget`. Without this
                    // the round fell through to the default at the bottom of
                    // the loop and was misreported. Reachable from the
                    // fully-isolated path (`open_conns == 0` with every gateway
                    // transport apparently up and every gateway backed off),
                    // i.e. exactly when the classification matters most.
                    record_round(StartupRoundOutcome::BackoffBlocked);
                    tracing::info!(
                        blocked_by_backoff,
                        total_gateways = gateways.len(),
                        open_connections = open_conns,
                        "All connected gateways in backoff, cannot route CONNECTs this round"
                    );
                }
            } else if open_conns >= bootstrap_threshold {
                tracing::trace!(
                    "Have {} connections (>= threshold of {}), not attempting gateway connections",
                    open_conns,
                    bootstrap_threshold
                );
            }

            // Nothing was issued this round and no branch above claimed a more
            // specific reason (#4787). Principally: every gateway is connected
            // AND the node is within `gateways.len()` of the threshold, so
            // `use_connected_as_routers` is false and the round deliberately
            // waits for handshakes or pending reservations to resolve. This is
            // NOT the stall signature — see `startup_rounds_connect_issued_routed`.
            //
            // `record_round` is gated on `!min_connections_reached` so these
            // stay startup-only counters: a later transient dip below
            // `bootstrap_threshold` is ordinary post-bootstrap churn, not
            // bootstrap. `min_connections_reached` is set at the top of this
            // iteration, so reaching here with it false means
            // `open_conns < bootstrap_threshold`.
            record_round(StartupRoundOutcome::NoTarget);

            // A round that sent nothing frees its slot without backing off.
            drop(bootstrap_round.take());
            if round_issued {
                // The pacer spaces the next round, with its own jitter, so
                // the fixed wait below is skipped (#5858).
                continue;
            }

            // Add random jitter to prevent thundering herd after gateway restart.
            // Without jitter, all peers that lose their gateway connection retry
            // at the same interval, causing synchronized reconnection storms.
            // With no connection this wait is reached only by a round that sent
            // nothing; a round that sent CONNECTs is spaced by the pacer above.
            let jitter_ms = GlobalRng::random_u64() % 2000; // 0-2s jitter
            let base_wait_ms = if open_conns == 0 {
                tracing::debug!(
                    "No connections yet, waiting ~{}s before retry",
                    BASE_WAIT_SECS
                );
                BASE_WAIT_SECS * 1000
            } else if open_conns < bootstrap_threshold {
                let wait = BASE_WAIT_SECS * 3 * 1000;
                tracing::debug!(
                    "Have {} connections (below threshold of {}), waiting ~{}ms",
                    open_conns,
                    bootstrap_threshold,
                    wait + jitter_ms
                );
                wait
            } else {
                tracing::trace!(
                    "Connection pool healthy ({} connections), waiting ~{}s",
                    open_conns,
                    LONG_WAIT_SECS
                );
                LONG_WAIT_SECS * 1000
            };

            tokio::time::sleep(Duration::from_millis(base_wait_ms + jitter_ms)).await;
        }
    });
    Ok(handle)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::TransportKeypair;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    // --- #4787 joiner-side bootstrap instrumentation ---------------------
    //
    // These drive the REAL `initial_join_procedure` loop against a real
    // `OpManager`, which is what the previous source-scrape pin could not do:
    // a text assertion that a gate exists says nothing about whether the loop
    // ever reaches it, and the two shapes below are exactly the cases where it
    // did not.

    /// Build a minimal but real `OpManager` for driving the join loop.
    async fn bootstrap_test_op_manager(id: &str, own_addr: &str) -> Arc<OpManager> {
        bootstrap_test_op_manager_with(id, own_addr, false).await
    }

    async fn bootstrap_test_op_manager_with(
        id: &str,
        own_addr: &str,
        is_gateway: bool,
    ) -> Arc<OpManager> {
        bootstrap_test_op_manager_with_register(
            id,
            own_addr,
            is_gateway,
            crate::tracing::DynamicRegister::new(vec![]),
        )
        .await
    }

    async fn bootstrap_test_op_manager_with_register(
        id: &str,
        own_addr: &str,
        is_gateway: bool,
        event_register: crate::tracing::DynamicRegister,
    ) -> Arc<OpManager> {
        let config_args = crate::config::ConfigArgs {
            id: Some(id.to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let mut node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        node_config.is_gateway = is_gateway;
        let (_notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, _ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = tokio::sync::mpsc::channel(100);
        let task_monitor = crate::node::background_task_monitor::BackgroundTaskMonitor::new();
        let op_manager = Arc::new(
            OpManager::new(
                notification_tx,
                ops_ch_channel,
                &node_config,
                event_register,
                connection_manager,
                result_router_tx,
                &task_monitor,
            )
            .expect("build OpManager"),
        );
        op_manager.ring.attach_op_manager(&op_manager);
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test(own_addr.parse().unwrap());
        // The receivers above must outlive the loop under test, otherwise the
        // CONNECT fan-out fails for the wrong reason. Leak them for the
        // duration of the test process rather than threading them back out.
        std::mem::forget((_notification_rx, _ch_channel, _result_router_rx));
        op_manager
    }

    /// Run `body` with the process-global `NETWORK_STATUS` guard held.
    ///
    /// The guard is acquired and released in this SYNC frame and the async body
    /// runs inside `block_on`, so the lock is never live across an `.await` in
    /// an async fn — the shape `clippy::await_holding_lock` forbids — while
    /// still serializing these tests against every other test that touches the
    /// singleton.
    fn with_network_status_lock<F>(body: F)
    where
        F: std::future::Future<Output = ()>,
    {
        let _lock = crate::node::network_status::TEST_GLOBAL_STATE_LOCK
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        crate::node::network_status::init(0, HashSet::new(), "test".to_string());
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build test runtime")
            .block_on(body);
    }

    /// Comment-stripped, whitespace-free text of `body`, for pins.
    fn squash(body: &str) -> String {
        body.lines()
            .map(|line| line.split_once("//").map_or(line, |(code, _)| code))
            .collect::<Vec<_>>()
            .join("\n")
            .split_whitespace()
            .collect()
    }

    /// The maintenance loop's zero-connection bootstrap (#5858), for what the
    /// behavioural test below cannot see: the loop calls it, awaits no join
    /// inline (awaited, the joins held the loop for a transaction TTL), and
    /// the spawned task owns the whole round guard (a disjoint capture of
    /// `round.connected` would end the round when the call returned).
    #[test]
    fn maintenance_bootstrap_takes_the_round_and_spawns_its_joins() {
        const RING: &str = include_str!("../ring.rs");
        let maintenance = squash(fn_body(RING, "async fn connection_maintenance("));
        assert!(
            maintenance.contains(
                "ifcurrent_conn_count==0&&!op_manager.configured_gateways.is_empty(){\
                 self.maintenance_gateway_bootstrap(&op_manager,&op_manager.configured_gateways);}"
            ),
            "the maintenance loop must run the zero-connection bootstrap"
        );
        assert_eq!(
            maintenance.matches("join_ring_request(").count(),
            0,
            "no join may be awaited inline in the maintenance loop"
        );
        let body = squash(fn_body(
            RING,
            "pub(crate) fn maintenance_gateway_bootstrap(",
        ));
        let begin = body
            .find(
                "letSome(mutround)=crate::operations::connect::bootstrap::BootstrapRoundGuard::\
                 try_begin(&op_manager.bootstrap_pacer,tokio::time::Instant::now(),)else{returnfalse;};",
            )
            .expect("the bootstrap must take the shared round before acting");
        let spawn = body
            .find("GlobalExecutor::spawn(asyncmove{")
            .expect("the joins must run in a spawned task");
        let owns = body
            .find("letround=round;")
            .expect("the spawned task must move the round guard in");
        let join = body
            .find("join_ring_request(")
            .expect("the bootstrap must join through the gateways");
        let release = body
            .find("sleep_or_shutdown(&shutdown,joins).await;drop(round);")
            .expect("the round must be held until its joins end");
        assert!(
            begin < spawn && spawn < owns && owns < join && join < release,
            "take the round, then spawn the joins holding it until they end"
        );
    }

    /// While isolated the maintenance loop sends no version probe (#5858):
    /// the paced bootstrap rounds already reach the gateways, and an unpaced
    /// probe dial next to them would contend with bootstrap.
    #[test]
    fn maintenance_skips_version_probes_while_isolated() {
        const RING: &str = include_str!("../ring.rs");
        let maintenance = squash(fn_body(RING, "async fn connection_maintenance("));
        let probe = maintenance
            .find("crate::operations::connect::gateway_version_probe(gateway,&op_manager)")
            .expect("the maintenance loop probes gateway versions");
        let guard = maintenance
            .find("ifcurrent_conn_count>0&&should_probe_gateway(")
            .expect("the version probe must be skipped at zero connections");
        assert!(guard < probe, "the guard must gate the probe");
    }

    /// The Turmoil runner marks its thread as running a simulation before it
    /// builds any host, as the other runners do, so its nodes leave the
    /// process-global network_status alone (Codex P2).
    #[test]
    fn the_turmoil_runner_sets_the_simulation_marker() {
        const TESTING: &str = include_str!("../node/testing_impl.rs");
        let start = TESTING
            .find("    pub fn run_simulation<R, F, Fut>(")
            .expect("run_simulation not found");
        let end = start
            + TESTING[start..]
                .find("\n    }\n")
                .expect("end of run_simulation");
        let body = squash(&TESTING[start..end]);
        let marker = body
            .find("crate::ring::topology_registry::set_current_network_name(&self.name);")
            .expect("run_simulation must set the simulation marker");
        let build = body
            .find("turmoil::Builder::new()")
            .expect("run_simulation builds the Turmoil simulation");
        assert!(
            marker < build,
            "the marker must be set before any host runs"
        );
    }

    /// The maintenance bootstrap and the join loop share one pacer (#5858):
    /// while one path is taking a round, or inside the backoff after it, the
    /// other starts none; and the maintenance round clears only reservations
    /// that paced rounds own, so the reservation of a CONNECT sent outside any
    /// round survives it.
    #[test]
    fn maintenance_and_join_loop_bootstrap_rounds_exclude_each_other() {
        let _lock = crate::node::network_status::TEST_GLOBAL_STATE_LOCK
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        crate::node::network_status::init(0, HashSet::new(), "test".to_string());
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .expect("build test runtime")
            .block_on(async {
                let config_args = crate::config::ConfigArgs {
                    id: Some("bootstrap-5858-exclusion".to_string()),
                    mode: Some(crate::contract::OperationMode::Local),
                    ..Default::default()
                };
                let node_config =
                    crate::node::NodeConfig::new(config_args.build().await.expect("Config"))
                        .await
                        .expect("NodeConfig");
                let (notification_rx, notification_tx) =
                    crate::node::event_loop_notification_channel();
                let (ops_ch_channel, ch_channel, _wait_for_event) =
                    crate::contract::contract_handler_channel();
                let connection_manager = crate::ring::ConnectionManager::new(&node_config);
                let (result_router_tx, result_router_rx) = tokio::sync::mpsc::channel(100);
                let task_monitor =
                    crate::node::background_task_monitor::BackgroundTaskMonitor::new();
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
                    .expect("OpManager"),
                );
                op_manager.ring.attach_op_manager(&op_manager);
                op_manager
                    .ring
                    .connection_manager
                    .set_own_addr_local_for_test("127.0.0.1:14859".parse().unwrap());
                let crate::node::EventLoopNotificationsReceiver {
                    notifications_receiver,
                    mut op_execution_receiver,
                } = notification_rx;
                std::mem::forget((ch_channel, result_router_rx, notifications_receiver));

                let mut gateways = vec![bootstrap_gateway(25870), bootstrap_gateway(25871)];
                // The second gateway's other address: it still gets one CONNECT.
                gateways.push(PeerKeyLocation::new(
                    gateways[1].pub_key().clone(),
                    "[2001:db8::1]:25871".parse().unwrap(),
                ));
                let live = gateways[0].socket_addr().unwrap();
                let owned = gateways[1].socket_addr().unwrap();
                let pacer = &op_manager.bootstrap_pacer;
                let ring = &op_manager.ring;

                let join_loop_round =
                    bootstrap::BootstrapRoundGuard::try_begin(pacer, Instant::now())
                        .expect("no round is running yet");
                assert!(
                    !ring.maintenance_gateway_bootstrap(&op_manager, &gateways),
                    "maintenance must not start a round while the join loop runs one"
                );
                drop(join_loop_round);
                assert!(
                    op_execution_receiver.try_recv().is_err(),
                    "no CONNECT may go out while the other path's round runs"
                );

                // A finished paced round left its reservation at `owned`; a
                // CONNECT sent outside any round holds one at `live`.
                bootstrap::BootstrapRoundGuard::try_begin(pacer, Instant::now())
                    .expect("the join loop's round ended")
                    .own_reservation(owned);
                for addr in [live, owned] {
                    ring.connection_manager.inject_reservation(
                        addr,
                        Location::from_address(&addr),
                        Instant::now(),
                    );
                }
                assert!(ring.maintenance_gateway_bootstrap(&op_manager, &gateways));
                assert!(
                    ring.connection_manager.has_connection_or_pending(live),
                    "the reservation of a CONNECT outside any round was cleared"
                );
                assert!(
                    bootstrap::BootstrapRoundGuard::try_begin(pacer, Instant::now()).is_none(),
                    "the join loop must not start a round inside the backoff after maintenance's"
                );

                let mut targets = Vec::new();
                let mut held = Vec::new();
                while let Ok(Some((reply, msg, target))) =
                    tokio::time::timeout(Duration::from_secs(1), op_execution_receiver.recv()).await
                {
                    if matches!(
                        msg,
                        crate::message::NetMessage::V1(crate::message::NetMessageV1::Connect(
                            ConnectMsg::Request { .. }
                        ))
                    ) {
                        targets.push(target);
                    }
                    held.push(reply);
                }
                assert_eq!(
                    targets,
                    vec![Some(owned)],
                    "only the gateway whose leftover reservation was cleared is joined"
                );
            });
    }

    /// A joiner whose gateways never answer (#5858): every round's CONNECTs
    /// go unanswered. Before the fix the loop waited for each round's
    /// CONNECTs to reach the transaction TTL, so the second round started a
    /// TTL later; now the next round starts after the pacer's backoff while
    /// the earlier CONNECTs keep waiting, up to the cap on outstanding rounds,
    /// and a round whose CONNECTs end frees its slot. Paused time; the test
    /// plays the event loop, holding each CONNECT's reply channel open (neither
    /// answered nor closed) until it chooses to end that transaction.
    #[test]
    fn isolated_joiner_overlaps_rounds_up_to_the_cap() {
        let _lock = crate::node::network_status::TEST_GLOBAL_STATE_LOCK
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        crate::node::network_status::init(0, HashSet::new(), "test".to_string());
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .expect("build test runtime")
            .block_on(async {
                let config_args = crate::config::ConfigArgs {
                    id: Some("bootstrap-5858-pacing".to_string()),
                    mode: Some(crate::contract::OperationMode::Local),
                    ..Default::default()
                };
                let node_config =
                    crate::node::NodeConfig::new(config_args.build().await.expect("Config"))
                        .await
                        .expect("NodeConfig");
                let (notification_rx, notification_tx) =
                    crate::node::event_loop_notification_channel();
                let (ops_ch_channel, ch_channel, _wait_for_event) =
                    crate::contract::contract_handler_channel();
                let connection_manager = crate::ring::ConnectionManager::new(&node_config);
                let (result_router_tx, result_router_rx) = tokio::sync::mpsc::channel(100);
                let task_monitor =
                    crate::node::background_task_monitor::BackgroundTaskMonitor::new();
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
                    .expect("OpManager"),
                );
                // Do not attach op_manager to ring here: connection_maintenance's
                // periodic isolation recovery calls backoff_reset() every 30s and
                // cancels saturated rounds, whereas this test pins initial_join_procedure's
                // round cap and slot-release behavior in isolation.
                op_manager
                    .ring
                    .connection_manager
                    .set_own_addr_local_for_test("127.0.0.1:14858".parse().unwrap());
                let crate::node::EventLoopNotificationsReceiver {
                    notifications_receiver,
                    mut op_execution_receiver,
                } = notification_rx;
                std::mem::forget((ch_channel, result_router_rx, notifications_receiver));

                let gateways = vec![bootstrap_gateway(25858), bootstrap_gateway(25859)];
                let start = Instant::now();
                let handle = initial_join_procedure(op_manager.clone(), &gateways)
                    .await
                    .expect("spawn join procedure");
                let mut requests = Vec::new();
                let mut held = Vec::new();
                let mut collect_until =
                    async |until: Duration, requests: &mut Vec<Duration>, held: &mut Vec<_>| {
                        while let Ok(Some((reply, msg, _target))) = tokio::time::timeout(
                            until.saturating_sub(start.elapsed()),
                            op_execution_receiver.recv(),
                        )
                        .await
                        {
                            if matches!(
                                msg,
                                crate::message::NetMessage::V1(
                                    crate::message::NetMessageV1::Connect(
                                        ConnectMsg::Request { .. }
                                    )
                                )
                            ) {
                                requests.push(start.elapsed());
                            }
                            held.push(reply);
                        }
                    };
                collect_until(Duration::from_secs(85), &mut requests, &mut held).await;

                let rounds = |requests: &[Duration]| {
                    let mut starts: Vec<Duration> = Vec::new();
                    for t in requests {
                        if starts
                            .last()
                            .is_none_or(|s| *t > *s + Duration::from_secs(1))
                        {
                            starts.push(*t);
                        }
                    }
                    starts
                };
                let starts = rounds(&requests);
                assert!(
                    starts.get(1).is_some_and(|t| *t < Duration::from_secs(7)),
                    "the second round must start after the first backoff while the first \
                     round's CONNECTs are still waiting; CONNECT requests at {requests:?}"
                );
                assert_eq!(
                    starts.len(),
                    bootstrap::MAX_OUTSTANDING_BOOTSTRAP_ROUNDS,
                    "rounds overlap only up to the cap while none has ended; requests at \
                     {requests:?}"
                );
                assert_eq!(
                    requests.len(),
                    2 * bootstrap::MAX_OUTSTANDING_BOOTSTRAP_ROUNDS,
                    "one CONNECT per gateway per round; requests at {requests:?}"
                );

                // The first round's two CONNECTs end (their transactions
                // close): its slot frees, and the next round follows at once,
                // the backoff having long passed.
                held.drain(..2);
                collect_until(Duration::from_secs(95), &mut requests, &mut held).await;
                handle.abort();
                let after: Vec<_> = requests
                    .iter()
                    .filter(|t| **t >= Duration::from_secs(85))
                    .collect();
                assert_eq!(
                    after.len(),
                    2,
                    "a freed slot must start one more round; requests at {requests:?}"
                );
                assert!(
                    after.iter().all(|t| **t < Duration::from_secs(88)),
                    "the round must follow the freed slot promptly; requests at {requests:?}"
                );
                drop(held);
            });
    }

    fn bootstrap_gateway(port: u16) -> PeerKeyLocation {
        let pub_key = TransportKeypair::new().public().clone();
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
        PeerKeyLocation::new(pub_key, addr)
    }

    /// Total below-threshold rounds recorded so far, by category.
    #[derive(Debug, Clone, Copy)]
    struct RoundTotals {
        /// Dialled gateways this node was not yet connected to.
        gateway: u64,
        /// Routed CONNECTs through already-connected gateways — the #4787
        /// stall signature.
        routed: u64,
        backoff: u64,
        no_target: u64,
    }

    impl RoundTotals {
        fn read() -> Self {
            let b = crate::node::network_status::bootstrap_churn_counts()
                .expect("network_status singleton initialized by the test");
            Self {
                gateway: b.startup_rounds_connect_issued_gateway,
                routed: b.startup_rounds_connect_issued_routed,
                backoff: b.startup_rounds_backoff_blocked,
                no_target: b.startup_rounds_no_target,
            }
        }

        fn total(&self) -> u64 {
            self.gateway + self.routed + self.backoff + self.no_target
        }
    }

    /// Poll until the join loop has classified at least one round, or give up.
    async fn wait_for_startup_round(deadline: Duration) -> RoundTotals {
        let start = std::time::Instant::now();
        loop {
            let totals = RoundTotals::read();
            if totals.total() > 0 || start.elapsed() >= deadline {
                return totals;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    /// The #4787 stall, reproduced: the joiner's gateway transports are UP (so
    /// `is_not_connected` yields nothing) while the node sits far below
    /// `min_connections`. The first version of this instrumentation put its
    /// only increment inside `open_conns < threshold && unconnected_count > 0`,
    /// so it recorded ZERO for the entire multi-minute stall it was added to
    /// measure.
    ///
    /// This pins WHICH series moves, not merely that something does. With
    /// `min_connections = 25` and 1-3 gateways the stall takes the
    /// `use_connected_as_routers` branch, so the moving series is
    /// `connect_issued_routed` — and NOT `no_target`, which four doc sites
    /// previously named as "the #4787 stall signature". An operator following
    /// that guidance would have watched a series that reads flat zero for the
    /// whole outage, which is the same defect (a counter that reads healthy
    /// during the failure it observes) this PR exists to fix.
    #[test]
    fn startup_rounds_counted_while_all_gateways_appear_connected() {
        with_network_status_lock(async {
            let op_manager =
                bootstrap_test_op_manager("bootstrap-4787-stall", "127.0.0.1:14787").await;
            let cm = &op_manager.ring.connection_manager;
            let gateways = vec![bootstrap_gateway(24787), bootstrap_gateway(24788)];

            // Make every gateway look connected — the stall's defining symptom.
            for gw in &gateways {
                let addr = gw.socket_addr().expect("gateway has an address");
                assert!(
                    cm.add_connection(
                        Location::from_address(&addr),
                        addr,
                        gw.pub_key().clone(),
                        false
                    ),
                    "test setup: gateway must be accepted into the ring"
                );
            }
            assert_eq!(op_manager.ring.open_connections(), gateways.len());
            assert!(
                op_manager.ring.open_connections() < cm.min_connections,
                "test setup: node must be below the bootstrap threshold"
            );
            assert_eq!(
                op_manager.ring.is_not_connected(gateways.iter()).count(),
                0,
                "test setup: no gateway may look unconnected — that is the stall"
            );

            let handle = initial_join_procedure(op_manager.clone(), &gateways)
                .await
                .expect("spawn join procedure");
            let t = wait_for_startup_round(Duration::from_secs(10)).await;
            handle.abort();

            assert!(
                t.total() > 0,
                "the join loop must count a below-threshold round during the stall; got {t:?}"
            );
            // With 25 - 2 > 2 the loop routes CONNECTs through the connected
            // gateways (`use_connected_as_routers`), a path the first version of
            // this instrumentation left uncounted entirely.
            assert!(
                t.routed > 0,
                "the stall must move `connect_issued_routed` — the series the \
             docs now name as its signature; got {t:?}"
            );
            // The discrimination that makes the split worth having: the stall
            // must NOT show up in the ordinary dial-a-gateway series, and must
            // NOT show up as `no_target`, which the docs used to name.
            assert_eq!(
                t.gateway, 0,
                "no gateway is unconnected here, so the dial-a-gateway series \
             must stay at zero; got {t:?}"
            );
            assert_eq!(
                t.no_target, 0,
                "`no_target` must stay flat through the stall — documenting it \
             as the stall signature is precisely the bug this pins; got {t:?}"
            );

            // And the joiner must be visibly un-bootstrapped rather than absent.
            let b = crate::node::network_status::bootstrap_churn_counts().expect("initialized");
            assert_eq!(
                b.time_to_min_connections, None,
                "a node that never reached min_connections must report no latency, \
             while still being present in the snapshot"
            );
        });
    }

    fn first_conn_stats() -> crate::node::network_status::BootstrapChurnStats {
        crate::node::network_status::bootstrap_churn_counts().expect("initialized")
    }

    /// Short-timeout `join_ring_request`: the result is irrelevant (nothing
    /// answers), only whether the attempt was counted.
    async fn dial(gateway: &PeerKeyLocation, op_manager: &OpManager) {
        join_ring_request(gateway, op_manager, Some(Duration::from_millis(100)), None)
            .await
            .ok();
    }

    /// The #4362 jitter counter grows when a join attempt has ended without a
    /// connection, not when it starts (review item 5): with overlapping
    /// bootstrap rounds, counting starts reached the widened re-route in
    /// seconds.
    #[test]
    fn jitter_failures_count_ended_attempts_not_started_ones() {
        with_network_status_lock(async {
            let op_manager =
                bootstrap_test_op_manager("jitter-5858-ended", "127.0.0.1:14861").await;
            // Virtual time from here on: the probe below must see the attempt
            // still running however slow the machine is.
            tokio::time::pause();
            let cm = &op_manager.ring.connection_manager;
            let gateway = bootstrap_gateway(24871);
            let attempt = join_ring_request(
                &gateway,
                &op_manager,
                Some(Duration::from_millis(300)),
                None,
            );
            let during = async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                cm.connect_jitter_failure_count()
            };
            let (_, during) = tokio::join!(attempt, during);
            assert_eq!(during, 0, "an attempt still running is not a failure");
            assert_eq!(
                cm.connect_jitter_failure_count(),
                1,
                "an attempt that ended without a connection is"
            );
        });
    }

    /// A gap-targeted attempt (3+ connections) never touched the #4362 jitter
    /// counter on main and still does not when it ends without a connection
    /// (re-review N4).
    #[test]
    fn a_gap_targeted_attempt_does_not_grow_the_jitter_counter() {
        with_network_status_lock(async {
            let op_manager = bootstrap_test_op_manager("jitter-5858-gap", "127.0.0.1:14862").await;
            tokio::time::pause();
            let cm = &op_manager.ring.connection_manager;
            for (i, loc) in [0.1, 0.4, 0.7].into_iter().enumerate() {
                let addr: SocketAddr = format!("127.0.0.5:{}", 26000 + i).parse().unwrap();
                assert!(cm.add_connection(
                    Location::new(loc),
                    addr,
                    TransportKeypair::new().public().clone(),
                    false
                ));
            }
            let gateway = bootstrap_gateway(24872);
            join_ring_request(
                &gateway,
                &op_manager,
                Some(Duration::from_millis(300)),
                None,
            )
            .await
            .ok();
            assert_eq!(cm.connect_jitter_failure_count(), 0);
        });
    }

    /// #5858: `connect_attempts_before_first_connection` counts exactly one
    /// per `join_ring_request` that issues a CONNECT, and nothing else. The
    /// gateway version probe runs via a handshake-only transient dial and must
    /// NOT count (it is not an attempt to obtain a first connection), nor may a
    /// join refused before it issues (`UnwantedConnection`). Lattice probes and
    /// ring acquisition do not pass through `join_ring_request`.
    #[test]
    fn join_attempts_counted_once_per_dial_and_not_for_probes() {
        with_network_status_lock(async {
            let op_manager =
                bootstrap_test_op_manager("first-conn-5858-attempts", "127.0.0.1:14858").await;
            let (gw_a, gw_b, gw_c, gw_d) = (
                bootstrap_gateway(24858),
                bootstrap_gateway(24859),
                bootstrap_gateway(24860),
                bootstrap_gateway(24861),
            );
            assert_eq!(
                first_conn_stats().connect_attempts_before_first_connection,
                0
            );

            dial(&gw_a, &op_manager).await;
            assert_eq!(
                first_conn_stats().connect_attempts_before_first_connection,
                1,
                "one dial, one attempt"
            );
            dial(&gw_b, &op_manager).await;
            assert_eq!(
                first_conn_stats().connect_attempts_before_first_connection,
                2,
                "a second dial adds exactly one"
            );

            tokio::time::timeout(
                Duration::from_millis(300),
                gateway_version_probe(&gw_c, &op_manager),
            )
            .await
            .ok();
            assert_eq!(
                first_conn_stats().connect_attempts_before_first_connection,
                2,
                "a gateway version probe is not a join attempt"
            );

            // A join refused before it issues anything is not an attempt.
            let cm = &op_manager.ring.connection_manager;
            let addr_d = gw_d.socket_addr().expect("gateway has an address");
            assert!(cm.add_connection(
                Location::from_address(&addr_d),
                addr_d,
                gw_d.pub_key().clone(),
                false
            ));
            let refused =
                join_ring_request(&gw_d, &op_manager, Some(Duration::from_millis(100)), None).await;
            assert!(
                matches!(
                    refused,
                    Err(OpError::ConnError(
                        crate::node::ConnectionError::UnwantedConnection
                    ))
                ),
                "test setup: joining an already-connected gateway must be refused, got {refused:?}"
            );
            assert_eq!(
                first_conn_stats().connect_attempts_before_first_connection,
                2,
                "a refused join is not an attempt"
            );
        });
    }

    /// `Ring::prune_connection` emits the `disconnect` event with the reason
    /// it was given and THIS connection's bytes: traffic to the address
    /// before the connection joined the ring (e.g. an earlier NAT attempt) is
    /// excluded.
    #[test]
    fn disconnect_event_reports_reason_and_connection_bytes() {
        with_network_status_lock(async {
            let listener = crate::tracing::TestEventListener::new().await;
            let logs = listener.logs.clone();
            let op_manager = bootstrap_test_op_manager_with_register(
                "disconnect-reason-bytes",
                "127.0.0.1:14871",
                false,
                crate::tracing::DynamicRegister::new(vec![Box::new(listener)]),
            )
            .await;
            let kp = TransportKeypair::new();
            let addr: SocketAddr = "127.0.0.9:25871".parse().unwrap();
            // Injected per-address totals: the shared per-peer table is
            // bounded (LRU) and moved by concurrent tests.
            let set_bytes = |bytes: (u64, u64)| {
                crate::transport::metrics::PEER_BYTES_OVERRIDE
                    .with(|o| o.borrow_mut().insert(addr, bytes));
            };
            // Bytes from before the connection existed.
            set_bytes((0, 1_000));
            assert!(op_manager.ring.connection_manager.add_connection(
                Location::from_address(&addr),
                addr,
                kp.public().clone(),
                false
            ));
            set_bytes((300, 1_500));
            op_manager
                .ring
                .prune_connection(
                    crate::node::PeerId::new(kp.public().clone(), addr),
                    crate::tracing::DisconnectReason::Timeout,
                )
                .await;
            crate::transport::metrics::PEER_BYTES_OVERRIDE.with(|o| o.borrow_mut().remove(&addr));
            let logs = logs.lock().await;
            let event = logs
                .iter()
                .find_map(|log| {
                    if let crate::tracing::EventKind::Disconnected {
                        reason,
                        bytes_sent,
                        bytes_received,
                        ..
                    } = &log.kind
                    {
                        Some((reason.clone(), *bytes_sent, *bytes_received))
                    } else {
                        None
                    }
                })
                .expect("prune_connection must emit a disconnect event");
            assert_eq!(
                event,
                (
                    crate::tracing::DisconnectReason::Timeout,
                    Some(300),
                    Some(500)
                )
            );
        });
    }

    /// #5858 wiring through the REAL ring add path on a joiner: the first
    /// accepted `Ring::add_connection_reporting` records the latency and
    /// freezes the attempt count; dropping to zero connections and rejoining,
    /// or dialling again, moves neither.
    #[test]
    fn first_ring_connection_recorded_by_ring_add_and_never_reset() {
        with_network_status_lock(async {
            let op_manager =
                bootstrap_test_op_manager("first-conn-5858-joiner", "127.0.0.1:14859").await;
            assert_eq!(first_conn_stats().time_to_first_ring_connection, None);

            dial(&bootstrap_gateway(24862), &op_manager).await;
            assert_eq!(
                first_conn_stats().connect_attempts_before_first_connection,
                1
            );
            assert_eq!(
                first_conn_stats().time_to_first_ring_connection,
                None,
                "a dial alone is not a connection"
            );

            let kp = TransportKeypair::new();
            let peer = crate::node::PeerId::new(
                kp.public().clone(),
                "127.0.0.3:25858".parse().expect("addr"),
            );
            let outcome = op_manager
                .ring
                .add_connection_reporting(Location::new(0.25), peer.clone(), false)
                .await;
            assert!(outcome.added, "test setup: ring must accept the connection");
            let first = first_conn_stats()
                .time_to_first_ring_connection
                .expect("the first accepted ring add must record the latency");

            // Drop to zero connections, rejoin, dial again.
            op_manager
                .ring
                .prune_connection(peer, crate::tracing::DisconnectReason::Pruned)
                .await;
            assert_eq!(op_manager.ring.open_connections(), 0);
            let kp2 = TransportKeypair::new();
            let peer2 = crate::node::PeerId::new(
                kp2.public().clone(),
                "127.0.0.4:25859".parse().expect("addr"),
            );
            assert!(
                op_manager
                    .ring
                    .add_connection_reporting(Location::new(0.75), peer2, false)
                    .await
                    .added
            );
            dial(&bootstrap_gateway(24863), &op_manager).await;

            let b = first_conn_stats();
            assert_eq!(
                b.time_to_first_ring_connection,
                Some(first),
                "a drop to zero and a rejoin must not reset the first-connection latency"
            );
            assert_eq!(
                b.connect_attempts_before_first_connection, 1,
                "attempts after the first connection are not counted"
            );
        });
    }

    /// #5858: a REJECTED ring add must not record a first connection. The ring
    /// is filled to its hard ceiling through the `ConnectionManager` directly
    /// (which does not touch the telemetry), so the one add through
    /// `Ring::add_connection_reporting` is the rejected one.
    #[test]
    fn rejected_ring_add_does_not_record_first_connection() {
        with_network_status_lock(async {
            let op_manager =
                bootstrap_test_op_manager("first-conn-5858-rejected", "127.0.0.1:14860").await;
            let cm = &op_manager.ring.connection_manager;
            let mut filled = 0usize;
            loop {
                let kp = TransportKeypair::new();
                let addr: SocketAddr = format!("127.0.0.5:{}", 30000 + filled)
                    .parse()
                    .expect("addr");
                let loc = Location::new(((filled % 997) as f64 + 0.5) / 997.0);
                if !cm.add_connection(loc, addr, kp.public().clone(), false) {
                    break;
                }
                filled += 1;
                assert!(filled < 1000, "ring never reached its ceiling");
            }
            assert!(filled >= cm.max_connections, "test setup: ring is full");
            assert_eq!(first_conn_stats().time_to_first_ring_connection, None);

            let kp = TransportKeypair::new();
            let peer = crate::node::PeerId::new(
                kp.public().clone(),
                "127.0.0.6:25860".parse().expect("addr"),
            );
            let outcome = op_manager
                .ring
                .add_connection_reporting(Location::new(0.123), peer, false)
                .await;
            assert!(!outcome.added, "test setup: the ring must reject this add");
            assert_eq!(
                first_conn_stats().time_to_first_ring_connection,
                None,
                "a rejected add is not a connection"
            );
        });
    }

    /// #5858: a gateway never records either field: its "first connection" is
    /// whenever some joiner dials it, which says nothing about join latency.
    #[test]
    fn gateway_records_neither_first_connection_nor_attempts() {
        with_network_status_lock(async {
            let op_manager =
                bootstrap_test_op_manager_with("first-conn-5858-gateway", "127.0.0.1:14861", true)
                    .await;
            assert!(
                op_manager.ring.is_gateway(),
                "test setup: node is a gateway"
            );

            dial(&bootstrap_gateway(24864), &op_manager).await;
            let kp = TransportKeypair::new();
            let peer = crate::node::PeerId::new(
                kp.public().clone(),
                "127.0.0.7:25861".parse().expect("addr"),
            );
            assert!(
                op_manager
                    .ring
                    .add_connection_reporting(Location::new(0.5), peer, false)
                    .await
                    .added
            );
            let b = first_conn_stats();
            assert_eq!(b.time_to_first_ring_connection, None);
            assert_eq!(b.connect_attempts_before_first_connection, 0);
        });
    }

    /// The ordinary case still counts: gateways unconnected and not in backoff
    /// means a real CONNECT round is issued to them.
    #[test]
    fn startup_rounds_counted_when_gateways_are_unconnected() {
        with_network_status_lock(async {
            let op_manager =
                bootstrap_test_op_manager("bootstrap-4787-unconnected", "127.0.0.1:14789").await;
            let gateways = vec![bootstrap_gateway(24790), bootstrap_gateway(24791)];
            assert_eq!(
                op_manager.ring.is_not_connected(gateways.iter()).count(),
                gateways.len(),
                "test setup: both gateways must look unconnected"
            );

            let handle = initial_join_procedure(op_manager.clone(), &gateways)
                .await
                .expect("spawn join procedure");
            let t = wait_for_startup_round(Duration::from_secs(10)).await;
            handle.abort();

            assert!(
                t.gateway > 0,
                "a round that dials unconnected gateways must count as \
             connect_issued_gateway; got {t:?}"
            );
            // The other half of the split: ordinary bootstrap must not be
            // mistaken for the stall signature.
            assert_eq!(
                t.routed, 0,
                "dialling unconnected gateways is not a routed CONNECT round; got {t:?}"
            );
        });
    }

    /// #3666: the join loop asks a gateway with two addresses once per round, at
    /// one address, and asks at the other once a dial to the first has failed,
    /// whichever family comes first. Paused time; the test plays the event
    /// loop, which records the failed dial and ends the CONNECT's waiter.
    #[test]
    fn join_loop_moves_to_a_gateways_other_address_after_a_failed_dial() {
        let v4: SocketAddr = "192.0.2.1:31337".parse().unwrap();
        let v6: SocketAddr = "[2001:db8::1]:31337".parse().unwrap();
        for (id, first, second) in [("gw-3666-v4", v4, v6), ("gw-3666-v6", v6, v4)] {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .start_paused(true)
                .build()
                .expect("build test runtime")
                .block_on(async {
                    let key = TransportKeypair::new().public().clone();
                    let gateways = [first, second].map(|a| PeerKeyLocation::new(key.clone(), a));
                    let (op_manager, mut rx, _, _guards) =
                        crate::operations::route_attempt::driver_test_support::op_manager_with_peers_and_gateways(
                            id, 0, &gateways,
                        )
                        .await;
                    // `_guards` holds TEST_GLOBAL_STATE_LOCK until the runtime ends.
                    crate::node::network_status::init(0, HashSet::new(), "test".to_string());
                    let handle = initial_join_procedure(op_manager.clone(), &gateways)
                        .await
                        .expect("spawn join procedure");
                    let mut asked = Vec::new();
                    while asked.len() < 3 {
                        let (reply, _msg, target) =
                            tokio::time::timeout(Duration::from_secs(120), rx.recv())
                                .await
                                .unwrap_or_else(|_| panic!("no further CONNECT after {asked:?}"))
                                .expect("channel open");
                        let target = target.expect("a gateway CONNECT names its address");
                        // Nothing else may be sent in the same round.
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        assert!(rx.try_recv().is_err(), "asked twice in one round");
                        asked.push(target);
                        op_manager.gateway_dials.record_failure(target);
                        drop(reply);
                    }
                    handle.abort();
                    assert_eq!(asked, vec![first, second, first]);
                });
        }
    }

    /// Branch A's backoff case: gateways are UNCONNECTED (so the dial branch
    /// is taken, not the routed one) and every one of them is in exponential
    /// backoff, so the round issues nothing and waits. That is `BackoffBlocked`.
    ///
    /// The sibling classification in branch B is pinned by
    /// `startup_rounds_report_backoff_when_routing_through_connected_gateways`;
    /// this is the same outcome reached by the other path, which had no live
    /// test.
    #[test]
    fn startup_rounds_report_backoff_when_all_unconnected_gateways_are_backed_off() {
        with_network_status_lock(async {
            let op_manager =
                bootstrap_test_op_manager("bootstrap-4787-dial-backoff", "127.0.0.1:14798").await;
            let gateways = vec![bootstrap_gateway(24799), bootstrap_gateway(24800)];

            // Unconnected, unlike the routed-branch test: this is what selects
            // `open_conns < threshold && unconnected_count > 0`.
            assert_eq!(
                op_manager.ring.is_not_connected(gateways.iter()).count(),
                gateways.len(),
                "test setup: both gateways must look unconnected"
            );

            {
                let mut backoff = op_manager.gateway_backoff.lock();
                for gw in &gateways {
                    let addr = gw.socket_addr().expect("gateway has an address");
                    backoff.record_failure(addr);
                    assert!(
                        backoff.is_in_backoff(addr),
                        "test setup: gateway must actually be in backoff"
                    );
                    assert!(
                        backoff.remaining_backoff(addr).is_some(),
                        "test setup: backoff must report a remaining duration, or \
                     the loop takes the race fallback instead of the wait path"
                    );
                }
            }

            let handle = initial_join_procedure(op_manager.clone(), &gateways)
                .await
                .expect("spawn join procedure");
            let t = wait_for_startup_round(Duration::from_secs(10)).await;
            handle.abort();

            assert!(
                t.backoff > 0,
                "a dial round with every unconnected gateway in backoff must count \
             as backoff_blocked; got {t:?}"
            );
            assert_eq!(
                t.gateway, 0,
                "nothing was dialled — every gateway was filtered for backoff; got {t:?}"
            );
            assert_eq!(
                t.no_target, 0,
                "the round had a target and a specific reason for skipping it; got {t:?}"
            );
        });
    }

    /// Finding 2: `use_connected_as_routers` with every gateway in backoff
    /// issues nothing, and that is `BackoffBlocked` — not `NoTarget`. Before
    /// the fix this branch had no `else`, so the round fell through to the
    /// `NoTarget` default at the bottom of the loop and was misreported as
    /// "gateways all connected, nothing to do" while the real reason was
    /// exponential backoff.
    ///
    /// The same branch is reached from the fully-isolated path
    /// (`open_conns == 0` with every gateway transport apparently up); the
    /// setup here uses real ring connections because that is deterministic to
    /// construct, and the classification under test is identical.
    #[test]
    fn startup_rounds_report_backoff_when_routing_through_connected_gateways() {
        with_network_status_lock(async {
            let op_manager =
                bootstrap_test_op_manager("bootstrap-4787-routed-backoff", "127.0.0.1:14792").await;
            let cm = &op_manager.ring.connection_manager;
            let gateways = vec![bootstrap_gateway(24793), bootstrap_gateway(24794)];

            for gw in &gateways {
                let addr = gw.socket_addr().expect("gateway has an address");
                assert!(
                    cm.add_connection(
                        Location::from_address(&addr),
                        addr,
                        gw.pub_key().clone(),
                        false
                    ),
                    "test setup: gateway must be accepted into the ring"
                );
            }
            assert_eq!(
                op_manager.ring.is_not_connected(gateways.iter()).count(),
                0,
                "test setup: no gateway may look unconnected"
            );
            assert!(
                op_manager.ring.open_connections() < cm.min_connections,
                "test setup: node must be below the bootstrap threshold"
            );

            // Every gateway in backoff, so the routed-CONNECT branch has no
            // eligible gateway to route through.
            {
                let mut backoff = op_manager.gateway_backoff.lock();
                for gw in &gateways {
                    let addr = gw.socket_addr().expect("gateway has an address");
                    backoff.record_failure(addr);
                    assert!(
                        backoff.is_in_backoff(addr),
                        "test setup: gateway must actually be in backoff"
                    );
                }
            }

            let handle = initial_join_procedure(op_manager.clone(), &gateways)
                .await
                .expect("spawn join procedure");
            let t = wait_for_startup_round(Duration::from_secs(10)).await;
            handle.abort();

            assert!(
                t.backoff > 0,
                "a routed-CONNECT round blocked entirely by gateway backoff must \
             count as backoff_blocked; got {t:?}"
            );
            assert_eq!(
                t.no_target, 0,
                "misclassifying a backoff-blocked round as `no_target` is the bug \
             this pins; got {t:?}"
            );
            assert_eq!(
                t.routed, 0,
                "nothing was routed — no gateway was eligible; got {t:?}"
            );
        });
    }

    /// The one arm with no positive pin, and the one whose documented meaning
    /// this change altered most: `NoTarget` is now specifically "all gateways
    /// connected AND the node is within `gateways.len()` of the threshold", so
    /// `use_connected_as_routers` is false and the round deliberately issues
    /// nothing. Every other shape must land in one of the three siblings.
    ///
    /// Without this, `NoTarget` was only ever asserted to be ZERO (by the two
    /// tests above), which a counter that can never fire would also satisfy.
    #[test]
    fn startup_rounds_report_no_target_when_close_to_threshold() {
        with_network_status_lock(async {
            let op_manager =
                bootstrap_test_op_manager("bootstrap-4787-no-target", "127.0.0.1:14795").await;
            let cm = &op_manager.ring.connection_manager;
            let gateways = vec![bootstrap_gateway(24796), bootstrap_gateway(24797)];
            let min_conns = cm.min_connections;
            assert!(
                min_conns > gateways.len() + 1,
                "test setup: this shape needs room for non-gateway peers below \
             the threshold; min_connections={min_conns}"
            );

            // Fill the ring to exactly `min_connections - 1`, gateways included,
            // so the remaining gap is 1 — which is <= gateways.len(), the
            // condition that makes `use_connected_as_routers` false.
            let mut addrs: Vec<SocketAddr> = gateways
                .iter()
                .map(|gw| gw.socket_addr().expect("gateway has an address"))
                .collect();
            for port in 30000..(30000 + (min_conns - 1 - gateways.len()) as u16) {
                addrs.push(SocketAddr::new(
                    IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)),
                    port,
                ));
            }
            for addr in &addrs {
                let pub_key = TransportKeypair::new().public().clone();
                assert!(
                    cm.add_connection(Location::from_address(addr), *addr, pub_key, false),
                    "test setup: ring must accept {addr}"
                );
            }

            let open = op_manager.ring.open_connections();
            assert_eq!(
                open,
                min_conns - 1,
                "test setup: node must sit exactly one connection below the threshold"
            );
            assert!(
                min_conns - open <= gateways.len(),
                "test setup: the gap must be within gateways.len(), or the loop \
             routes CONNECTs instead of idling"
            );
            assert_eq!(
                op_manager.ring.is_not_connected(gateways.iter()).count(),
                0,
                "test setup: no gateway may look unconnected"
            );

            let handle = initial_join_procedure(op_manager.clone(), &gateways)
                .await
                .expect("spawn join procedure");
            let t = wait_for_startup_round(Duration::from_secs(10)).await;
            handle.abort();

            assert!(
                t.no_target > 0,
                "a below-threshold round that deliberately issues nothing must \
             count as no_target; got {t:?}"
            );
            assert_eq!(
                t.routed, 0,
                "the gap is within gateways.len(), so nothing may be routed; got {t:?}"
            );
            assert_eq!(
                t.gateway, 0,
                "every gateway is connected, so nothing may be dialled; got {t:?}"
            );
        });
    }

    #[test]
    fn cached_peer_timeout_does_not_log_reconnected_or_increment_jitter_failures() {
        with_network_status_lock(async {
            tokio::time::pause();
            let cached_peer = bootstrap_gateway(25901);
            let cached_addr = cached_peer.socket_addr().unwrap();

            let config_args = crate::config::ConfigArgs {
                id: Some("cached-peer-timeout-no-false-log".to_string()),
                mode: Some(crate::contract::OperationMode::Local),
                ..Default::default()
            };
            let node_config =
                crate::node::NodeConfig::new(config_args.build().await.expect("Config"))
                    .await
                    .expect("NodeConfig");
            let (notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
            let (ops_ch_channel, ch_channel, _wait_for_event) =
                crate::contract::contract_handler_channel();
            let connection_manager = crate::ring::ConnectionManager::new(&node_config);
            let (result_router_tx, result_router_rx) = tokio::sync::mpsc::channel(100);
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
                .expect("OpManager"),
            );
            op_manager.ring.attach_op_manager(&op_manager);
            op_manager
                .ring
                .connection_manager
                .set_own_addr_local_for_test("127.0.0.1:14901".parse().unwrap());
            let cache_dir = op_manager
                .ring
                .peer_cache_dir
                .as_ref()
                .expect("non-gateway node has peer_cache_dir");
            std::fs::create_dir_all(cache_dir).expect("create peer_cache_dir");
            let cache = crate::ring::peer_cache::PeerCache {
                peers: vec![crate::ring::peer_cache::CachedPeer {
                    pub_key: cached_peer.pub_key().clone(),
                    addr: cached_addr,
                    saved_at: std::time::SystemTime::now(),
                }],
            };
            cache.save(cache_dir).expect("save peer cache");
            let crate::node::EventLoopNotificationsReceiver {
                notifications_receiver,
                mut op_execution_receiver,
            } = notification_rx;
            std::mem::forget((ch_channel, result_router_rx, notifications_receiver));

            // 1. Direct unit check of join_ring_request_inner: count_jitter_failure=false
            // leaves connect_jitter_failures at 0 and releases its own reservation on exit.
            let op_mgr_direct = op_manager.clone();
            let peer_direct = cached_peer.clone();
            let direct_task = tokio::spawn(async move {
                join_ring_request_inner(
                    &peer_direct,
                    &op_mgr_direct,
                    Some(Duration::from_millis(50)),
                    false,
                    None,
                )
                .await
            });
            let (held_direct, _msg, target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution_receiver.recv())
                    .await
                    .expect("direct request sent")
                    .expect("channel open");
            assert_eq!(target, Some(cached_addr));
            let direct_connected = tokio::time::timeout(Duration::from_secs(1), direct_task)
                .await
                .expect("direct task exits on timeout")
                .expect("no panic")
                .expect("timeout returns Ok(0)");
            drop(held_direct);
            assert_eq!(direct_connected, 0);
            assert!(
                !op_manager
                    .ring
                    .connection_manager
                    .has_connection_or_pending(cached_addr),
                "OwnedReservationGuard must release reservation on timeout exit"
            );
            assert_eq!(
                op_manager
                    .ring
                    .connection_manager
                    .connect_jitter_failures_at(Instant::now()),
                0,
                "cached-peer attempt with count_jitter_failure=false must not increment jitter failures"
            );

            // 1b. Contrast: count_jitter_failure=true increments connect_jitter_failures to 1,
            // AND overlapping round's newer reservation is NOT wiped when the older round exits.
            let gw_overlap = bootstrap_gateway(25909);
            let gw_overlap_addr = gw_overlap.socket_addr().unwrap();
            let op_mgr_r1 = op_manager.clone();
            let peer_r1 = gw_overlap.clone();
            let r1_task = tokio::spawn(async move {
                join_ring_request_inner(
                    &peer_r1,
                    &op_mgr_r1,
                    Some(Duration::from_millis(80)),
                    true,
                    None,
                )
                .await
            });
            let (held_r1, _msg, target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution_receiver.recv())
                    .await
                    .expect("round 1 request sent")
                    .expect("channel open");
            assert_eq!(target, Some(gw_overlap_addr));
            // Simulate Round 2 clearing Round 1's reservation and inserting a fresher one.
            op_manager
                .ring
                .connection_manager
                .clear_pending_reservations_for(&[gw_overlap_addr]);
            assert!(
                op_manager
                    .ring
                    .connection_manager
                    .should_accept(Location::from_address(&gw_overlap_addr), gw_overlap_addr)
            );
            let r2_token = op_manager
                .ring
                .connection_manager
                .pending_reservation_token(gw_overlap_addr)
                .expect("round 2 reservation token");
            let r1_res = tokio::time::timeout(Duration::from_secs(1), r1_task)
                .await
                .expect("round 1 exits on timeout")
                .expect("no panic")
                .expect("timeout returns Ok(0)");
            drop(held_r1);
            assert_eq!(r1_res, 0);
            assert_eq!(
                op_manager
                    .ring
                    .connection_manager
                    .pending_reservation_token(gw_overlap_addr),
                Some(r2_token),
                "round 1 exit must NOT wipe round 2's fresher reservation token"
            );
            assert_eq!(
                op_manager
                    .ring
                    .connection_manager
                    .connect_jitter_failures_at(Instant::now()),
                1,
                "count_jitter_failure=true must increment connect_jitter_failures"
            );
            op_manager
                .ring
                .connection_manager
                .release_pending_reservation(gw_overlap_addr);
            // 1c. Pre-cancelled round_cancel short-circuits before reserving or sending.
            let pre_cancelled = tokio_util::sync::CancellationToken::new();
            pre_cancelled.cancel();
            let skipped_gw = bootstrap_gateway(25911);
            let skipped_addr = skipped_gw.socket_addr().unwrap();
            let skipped_res = join_ring_request_inner(
                &skipped_gw,
                &op_manager,
                Some(Duration::from_millis(50)),
                true,
                Some(pre_cancelled),
            )
            .await
            .expect("pre-cancelled join returns Ok(0)");
            assert_eq!(skipped_res, 0);
            assert!(
                !op_manager
                    .ring
                    .connection_manager
                    .has_connection_or_pending(skipped_addr),
                "pre-cancelled join must not create a pending reservation"
            );
            assert!(
                op_execution_receiver.try_recv().is_err(),
                "pre-cancelled join must not emit a ConnectMsg::Request"
            );

            // Reset jitter failures so section 2 verifies cached-peer phase keeps it unchanged.
            let jitter_before_cached = op_manager
                .ring
                .connection_manager
                .connect_jitter_failures_at(Instant::now());

            // 2. Full initial_join_procedure cached-peer phase: timeout logs
            // successes=0, never logs "Reconnected to cached peer", and keeps
            // connect_jitter_failures unchanged.
            let gateways = vec![bootstrap_gateway(25902)];
            let (logs, guard) = crate::util::test_log_capture::install();
            let handle = initial_join_procedure(op_manager.clone(), &gateways)
                .await
                .expect("spawn join procedure");
            let (held_cached, _msg, target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution_receiver.recv())
                    .await
                    .expect("cached peer connect sent")
                    .expect("channel open");
            assert_eq!(target, Some(cached_addr));
            // Wait past CACHED_PEER_TIMEOUT (5s in paused time) until gateway round starts.
            let (_held_gw, _gw_msg, gw_target) =
                tokio::time::timeout(Duration::from_secs(10), op_execution_receiver.recv())
                    .await
                    .expect("gateway bootstrap starts after cached peer timeout")
                    .expect("channel open");
            assert_eq!(gw_target, gateways[0].socket_addr());
            handle.abort();
            drop(held_cached);
            drop(guard);

            assert_eq!(
                op_manager
                    .ring
                    .connection_manager
                    .connect_jitter_failures_at(Instant::now()),
                jitter_before_cached,
                "cached-peer timeout in initial_join_procedure must not pollute connect_jitter_failures"
            );
            let captured = logs.lock().unwrap();
            assert!(
                captured.iter().any(|line| {
                    line.contains("Cached peer reconnection complete")
                        && line.contains("successes=0")
                }),
                "cached peer completion must report successes=0 on timeout; captured: {captured:?}"
            );
            assert!(
                !captured
                    .iter()
                    .any(|line| line.contains("Reconnected to cached peer")),
                "timed-out cached peer must NEVER log 'Reconnected to cached peer'; captured: {captured:?}"
            );
        });
    }

    #[test]
    fn isolated_second_round_clears_owned_reservations_without_spurious_warn() {
        with_network_status_lock(async {
            tokio::time::pause();
            let config_args = crate::config::ConfigArgs {
                id: Some("isolated-owned-res-no-warn".to_string()),
                mode: Some(crate::contract::OperationMode::Local),
                ..Default::default()
            };
            let node_config =
                crate::node::NodeConfig::new(config_args.build().await.expect("Config"))
                    .await
                    .expect("NodeConfig");
            let (notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
            let (ops_ch_channel, ch_channel, _wait_for_event) =
                crate::contract::contract_handler_channel();
            let connection_manager = crate::ring::ConnectionManager::new(&node_config);
            let (result_router_tx, result_router_rx) = tokio::sync::mpsc::channel(100);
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
                .expect("OpManager"),
            );
            op_manager.ring.attach_op_manager(&op_manager);
            op_manager
                .ring
                .connection_manager
                .set_own_addr_local_for_test("127.0.0.1:14902".parse().unwrap());
            let crate::node::EventLoopNotificationsReceiver {
                notifications_receiver,
                mut op_execution_receiver,
            } = notification_rx;
            std::mem::forget((ch_channel, result_router_rx, notifications_receiver));

            let gateways = vec![bootstrap_gateway(25910)];
            let (logs, guard) = crate::util::test_log_capture::install();
            let handle = initial_join_procedure(op_manager.clone(), &gateways)
                .await
                .expect("spawn join procedure");

            // Collect 2 rounds while holding Round 1's reply channel open so its
            // owned pending reservation is still present when Round 2 begins.
            let mut held = Vec::new();
            for _ in 0..2 {
                let (reply, _msg, target) =
                    tokio::time::timeout(Duration::from_secs(15), op_execution_receiver.recv())
                        .await
                        .expect("round CONNECT sent")
                        .expect("channel open");
                assert_eq!(target, gateways[0].socket_addr());
                held.push(reply);
            }
            handle.abort();
            drop(guard);
            drop(held);

            let totals = RoundTotals::read();
            assert_eq!(
                totals.gateway, 2,
                "both rounds must be classified as ConnectIssuedGateway; got {totals:?}"
            );
            assert_eq!(
                totals.routed, 0,
                "second round must NOT fall through to ConnectIssuedRouted; got {totals:?}"
            );
            let captured = logs.lock().unwrap();
            assert!(
                captured
                    .iter()
                    .filter(|line| line.contains("Attempting connection to gateway"))
                    .count()
                    >= 2,
                "both rounds must take the gateway-dial branch; captured: {captured:?}"
            );
            assert!(
                !captured.iter().any(|line| {
                    line.contains("Fully isolated: cleared stale gateway reservations")
                }),
                "owned reservations from Round 1 must NOT trigger spurious WARN on Round 2; captured: {captured:?}"
            );
        });
    }

    #[test]
    fn isolated_non_owned_reservations_warn_once_and_route_as_gateway_round() {
        with_network_status_lock(async {
            tokio::time::pause();
            let op_manager =
                bootstrap_test_op_manager("isolated-non-owned-res", "127.0.0.1:14903").await;
            let gateways = vec![bootstrap_gateway(25920)];
            let gw_addr = gateways[0].socket_addr().unwrap();
            // Inject a non-owned pending reservation (not recorded in bootstrap_pacer).
            op_manager.ring.connection_manager.inject_reservation(
                gw_addr,
                Location::from_address(&gw_addr),
                Instant::now(),
            );
            assert_eq!(op_manager.ring.is_not_connected(gateways.iter()).count(), 0);

            let (logs, guard) = crate::util::test_log_capture::install();
            let handle = initial_join_procedure(op_manager.clone(), &gateways)
                .await
                .expect("spawn join procedure");
            let totals = wait_for_startup_round(Duration::from_secs(10)).await;
            handle.abort();
            drop(guard);

            assert_eq!(
                totals.gateway, 1,
                "after clearing non-owned stale reservations, round must recompute and issue gateway round; got {totals:?}"
            );
            assert_eq!(
                totals.routed, 0,
                "must NOT misclassify recovered round as ConnectIssuedRouted; got {totals:?}"
            );
            let captured = logs.lock().unwrap();
            let warn_count = captured
                .iter()
                .filter(|line| {
                    line.starts_with("WARN ")
                        && line.contains("Fully isolated: cleared stale gateway reservations")
                        && line.contains("cleared=1")
                })
                .count();
            assert_eq!(
                warn_count, 1,
                "clearing genuine non-owned stale reservation must emit WARN exactly once with cleared=1; captured: {captured:?}"
            );

            // Contrast: clearing once removes any reservation from the newly
            // spawned round, and a subsequent call with no reservation present
            // returns 0 (the `if cleared > 0` guard suppresses any WARN).
            let _ = op_manager
                .ring
                .connection_manager
                .clear_pending_reservations_for(&[gw_addr]);
            assert_eq!(
                op_manager
                    .ring
                    .connection_manager
                    .clear_pending_reservations_for(&[gw_addr]),
                0,
                "no reservation remaining must return cleared=0"
            );
        });
    }

    #[test]
    fn resolve_probe_gateway_addr_returns_known_socket() {
        let pub_key = TransportKeypair::new().public().clone();
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 12345);
        let gateway = PeerKeyLocation::new(pub_key, addr);

        let resolved = resolve_probe_gateway_addr(&gateway).expect("known address resolves");
        assert_eq!(resolved, addr);
    }

    #[test]
    fn resolve_probe_gateway_addr_errors_on_unknown_address() {
        // The probe loop in connection_maintenance treats this Err as a debug
        // log + continue. The structural guarantee here is that we never call
        // send_gateway_connect with a placeholder address — we surface the
        // error before any network state is mutated.
        let pub_key = TransportKeypair::new().public().clone();
        let gateway = PeerKeyLocation::with_unknown_addr(pub_key);

        let err =
            resolve_probe_gateway_addr(&gateway).expect_err("unknown address must fail to resolve");
        assert!(
            matches!(
                err,
                OpError::ConnError(crate::node::ConnectionError::LocationUnknown)
            ),
            "expected LocationUnknown, got {err:?}"
        );
    }

    struct TestRelayContext {
        self_loc: PeerKeyLocation,
        accept: bool,
        next_hop: Option<PeerKeyLocation>,
        uphill_hop: Option<PeerKeyLocation>,
        native: Option<native::NativeReadiness>,
        holds_transport: bool,
        admission: Result<(), native::SetupAdmissionRefusal>,
        /// When non-empty, replaces `next_hop`: selection returns the first
        /// candidate that is neither visited nor excluded by the scope
        /// filter, as the real context does. Used by the address-scope tests
        /// (#6378).
        next_hop_candidates: Vec<PeerKeyLocation>,
        /// As `next_hop_candidates`, for the uphill selection.
        uphill_candidates: Vec<PeerKeyLocation>,
        /// Selection ignores the scope filter, as a `RelayContext` that
        /// forgot it would: for the guard `handle_request` keeps itself.
        ignore_scope: bool,
        /// How many times `should_accept` was asked (the real one reserves a
        /// connection slot each time it says yes).
        should_accept_calls: std::cell::Cell<usize>,
        /// Admit native setups through this real admission state instead of
        /// `admission`, so a test can see slots taken and released.
        real_admission: Option<std::sync::Arc<native::NativeConnectState>>,
        /// What `should_accept_first_hop_fallback` answers (#6247, #6735).
        accept_unreachable: bool,
        /// Whether an IPv6-only joiner finds a free leaf slot here (#7074).
        leaf_room: bool,
        /// Last [`FirstHopFallbackCause`] passed to `should_accept_first_hop_fallback`.
        last_fallback_cause: std::cell::Cell<Option<FirstHopFallbackCause>>,
        /// Failed-acceptor reports recorded for the joiner so far, as the
        /// connection manager would count them across transactions.
        unreachable_reports: std::cell::Cell<u32>,
    }

    impl TestRelayContext {
        fn new(self_loc: PeerKeyLocation) -> Self {
            Self {
                self_loc,
                accept: true,
                next_hop: None,
                uphill_hop: None,
                native: None,
                holds_transport: false,
                admission: Ok(()),
                next_hop_candidates: Vec::new(),
                uphill_candidates: Vec::new(),
                ignore_scope: false,
                should_accept_calls: std::cell::Cell::new(0),
                real_admission: None,
                accept_unreachable: true,
                leaf_room: true,
                last_fallback_cause: std::cell::Cell::new(None),
                unreachable_reports: std::cell::Cell::new(0),
            }
        }

        fn real_admission(mut self, state: std::sync::Arc<native::NativeConnectState>) -> Self {
            self.real_admission = Some(state);
            self
        }

        fn accept_unreachable(mut self, accept: bool) -> Self {
            self.accept_unreachable = accept;
            self
        }

        fn unreachable_reports(self, reports: u32) -> Self {
            self.unreachable_reports.set(reports);
            self
        }

        fn ignore_scope(mut self) -> Self {
            self.ignore_scope = true;
            self
        }

        fn next_hop_candidates(mut self, candidates: Vec<PeerKeyLocation>) -> Self {
            self.next_hop_candidates = candidates;
            self
        }

        fn uphill_candidates(mut self, candidates: Vec<PeerKeyLocation>) -> Self {
            self.uphill_candidates = candidates;
            self
        }

        /// Selection as the real context filters it: the first candidate
        /// neither visited nor excluded by `scope`. With no candidate list the
        /// fixed hop is used, under the same scope filter.
        fn select(
            candidates: &[PeerKeyLocation],
            fixed: &Option<PeerKeyLocation>,
            visited: &VisitedPeers,
            scope: &ScopeFilter,
        ) -> Option<PeerKeyLocation> {
            if candidates.is_empty() {
                return fixed.clone().filter(|hop| !scope.excludes(hop));
            }
            candidates
                .iter()
                .filter(|c| {
                    c.socket_addr()
                        .is_none_or(|addr| !visited.probably_visited(addr))
                })
                .find(|c| !scope.excludes(c))
                .cloned()
        }

        /// What admitting a native setup answers.
        fn admission(mut self, admission: Result<(), native::SetupAdmissionRefusal>) -> Self {
            self.admission = admission;
            self
        }

        /// Whether the acceptor holds a transport to the joiner.
        fn holds_transport(mut self, held: bool) -> Self {
            self.holds_transport = held;
            self
        }

        /// Acceptor readiness for QUIC-native decisions, in place of this
        /// build's (never ready).
        fn native(mut self, readiness: native::NativeReadiness) -> Self {
            self.native = Some(readiness);
            self
        }

        fn accept(mut self, accept: bool) -> Self {
            self.accept = accept;
            self
        }

        fn next_hop(mut self, hop: Option<PeerKeyLocation>) -> Self {
            self.next_hop = hop;
            self
        }

        fn uphill_hop(mut self, hop: Option<PeerKeyLocation>) -> Self {
            self.uphill_hop = hop;
            self
        }
    }

    impl RelayContext for TestRelayContext {
        fn self_location(&self) -> &PeerKeyLocation {
            &self.self_loc
        }

        fn should_accept(&self, _joiner: &KnownPeerKeyLocation) -> bool {
            self.should_accept_calls
                .set(self.should_accept_calls.get() + 1);
            self.accept
        }

        fn should_accept_first_hop_fallback(
            &self,
            _joiner: &KnownPeerKeyLocation,
            cause: FirstHopFallbackCause,
        ) -> bool {
            self.last_fallback_cause.set(Some(cause));
            self.accept_unreachable
        }

        fn leaf_admission(&self, joiner_addr: SocketAddr) -> Option<bool> {
            crate::ring::leaves::is_leaf_pair(self.self_loc.socket_addr()?, joiner_addr)
                .then_some(self.leaf_room)
        }

        fn record_unreachable_joiner_report(&self, _joiner_addr: SocketAddr) -> u32 {
            let n = self.unreachable_reports.get() + 1;
            self.unreachable_reports.set(n);
            n
        }

        fn select_next_hop(
            &self,
            _desired_location: Location,
            visited: &VisitedPeers,
            scope: &ScopeFilter,
            _recency: &HashMap<PeerKeyLocation, Instant>,
            _estimator: &ConnectForwardEstimator,
        ) -> Option<PeerKeyLocation> {
            let inert = ScopeFilter::new(None, None, SocketAddr::from(([0, 0, 0, 0], 0)));
            let scope = if self.ignore_scope { &inert } else { scope };
            Self::select(&self.next_hop_candidates, &self.next_hop, visited, scope)
        }

        fn select_uphill_hop(
            &self,
            _desired_location: Location,
            visited: &VisitedPeers,
            scope: &ScopeFilter,
            _recency: &HashMap<PeerKeyLocation, Instant>,
        ) -> Option<PeerKeyLocation> {
            let inert = ScopeFilter::new(None, None, SocketAddr::from(([0, 0, 0, 0], 0)));
            let scope = if self.ignore_scope { &inert } else { scope };
            Self::select(&self.uphill_candidates, &self.uphill_hop, visited, scope)
        }

        fn native_readiness(&self) -> native::NativeReadiness {
            self.native.unwrap_or_else(native::NativeReadiness::current)
        }

        fn holds_transport_to(&self, _joiner: &PeerKeyLocation) -> bool {
            self.holds_transport
        }

        fn admit_native_setup(
            &self,
            joiner: &PeerKeyLocation,
        ) -> Result<native::SetupTicket, native::SetupAdmissionRefusal> {
            if let Some(state) = &self.real_admission {
                return state.admit_acceptor_setup(joiner.socket_addr());
            }
            self.admission
                .map(|()| native::SetupTicket::detached(joiner.socket_addr().expect("known")))
        }

        fn native_setup_room(
            &self,
            joiner: &PeerKeyLocation,
        ) -> Result<(), native::SetupAdmissionRefusal> {
            if let Some(state) = &self.real_admission {
                return state.acceptor_setup_room(joiner.socket_addr());
            }
            self.admission
        }
    }

    fn peer_at(addr: &str) -> PeerKeyLocation {
        let keypair = TransportKeypair::new();
        PeerKeyLocation::new(keypair.public().clone(), addr.parse().unwrap())
    }

    /// A relay state for a CONNECT that arrived from `upstream`, whose joiner
    /// did not know its own address (as every joiner sends it).
    ///
    /// The target sits opposite `PUBLIC_GATEWAY` on the ring: a random
    /// target sometimes fell within `NEAR_TERMINUS_DISTANCE`, and the
    /// probabilistic near-terminus accept on a forward then made the outcome
    /// of a later re-run depend on the roll. A relay at another address may
    /// still be near it, so a test there must not assert on `accept` after a
    /// forward.
    fn relay_state_from(upstream: &str) -> RelayState {
        let joiner_key = TransportKeypair::new();
        let gateway_loc = Location::from_address(&PUBLIC_GATEWAY.parse().unwrap());
        RelayState {
            upstream_addr: upstream.parse().unwrap(),
            request: ConnectRequest {
                desired_location: Location::new((gateway_loc.as_f64() + 0.5) % 1.0),
                joiner: PeerKeyLocation::with_unknown_addr(joiner_key.public().clone()),
                ttl: 5,
                visited: VisitedPeers::default(),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        }
    }

    /// A first hop's relay state: the joiner's address is the upstream, filled
    /// in from the packet source as `handle_request` does.
    fn first_hop_state(upstream: &str) -> RelayState {
        let mut state = relay_state_from(upstream);
        state.request.joiner.set_addr(state.upstream_addr);
        state
    }

    /// #7074: a gateway in the IPv4 ring takes an IPv6-only joiner itself at
    /// once, although it has closer peers and its topology filter would refuse,
    /// and never forwards it: no peer of that ring could connect to it. Without
    /// a free slot, or behind another relay, the joiner is rejected.
    #[test]
    fn ipv6_only_joiner_is_served_by_the_gateway_it_reached_or_by_nobody() {
        const LEAF: &str = "[2001:db8:1::7]:40000";
        let handle = |state: &mut RelayState, leaf_room: bool| {
            let mut ctx = TestRelayContext::new(peer_at(PUBLIC_GATEWAY))
                .accept(false)
                .holds_transport(true)
                .next_hop(Some(peer_at("198.51.100.9:31337")))
                .uphill_hop(Some(peer_at("198.51.100.10:31337")));
            ctx.leaf_room = leaf_room;
            let actions = state.handle_request(
                &ctx,
                &HashMap::new(),
                &mut HashMap::new(),
                &ConnectForwardEstimator::new(),
                Instant::now(),
            );
            assert_eq!(ctx.should_accept_calls.get(), 0, "reserves no ring slot");
            actions
        };

        let mut state = relay_state_from(LEAF);
        let actions = handle(&mut state, true);
        assert!(actions.forward.is_none() && actions.rejected.is_none());
        let accept = actions.accept.expect("served as a leaf");
        assert_eq!(accept.joiner.socket_addr(), Some(LEAF.parse().unwrap()));
        assert!(
            actions.observed_address.is_some(),
            "the leaf learns its address"
        );

        let mut full = relay_state_from(LEAF);
        // Another gateway filled in the joiner's address and passed it on.
        let mut behind = relay_state_from("198.51.100.20:31337");
        behind.request.joiner.set_addr(LEAF.parse().unwrap());
        for (state, leaf_room) in [(&mut full, false), (&mut behind, true)] {
            let actions = handle(state, leaf_room);
            assert!(actions.forward.is_none() && actions.accept.is_none());
            assert_eq!(actions.rejected, Some(RejectReason::JoinerIpv6Only));
        }

        // An IPv4 joiner is still forwarded.
        let actions = handle(&mut relay_state_from("198.51.100.21:40000"), true);
        assert!(actions.forward.is_some() && actions.rejected.is_none());
    }

    /// #6247: the first hop takes a joiner its acceptors could not reach once
    /// the joiner has `UNREACHABLE_JOINER_MIN_REPORTS` backed reports, and not
    /// before; and only once per transaction.
    #[test]
    fn first_hop_accepts_unreachable_joiner_at_the_report_threshold() {
        let self_loc = peer_at("203.0.113.10:31337");
        let ctx = TestRelayContext::new(self_loc.clone()).holds_transport(true);
        let mut state = first_hop_state("198.51.100.20:40000");

        for report in 1..UNREACHABLE_JOINER_MIN_REPORTS {
            assert!(
                state.accept_unreachable_joiner(&ctx, true).is_none(),
                "no accept at report {report}"
            );
            assert!(!state.accepted_locally);
        }
        let accept = state
            .accept_unreachable_joiner(&ctx, true)
            .expect("accepts at the threshold");
        assert_eq!(
            ctx.unreachable_reports.get(),
            UNREACHABLE_JOINER_MIN_REPORTS
        );
        assert!(state.accepted_locally);
        assert_eq!(
            ctx.last_fallback_cause.get(),
            Some(FirstHopFallbackCause::UnreachableAcceptor),
            "accept_unreachable_joiner must pass FirstHopFallbackCause::UnreachableAcceptor"
        );
        assert_eq!(accept.response.acceptor.pub_key(), self_loc.pub_key());
        assert_eq!(accept.joiner.socket_addr(), Some(state.upstream_addr));
        assert!(
            state.accept_unreachable_joiner(&ctx, true).is_none(),
            "accepts at most once per transaction"
        );

        // #6735: accept_rejected_joiner passes FirstHopFallbackCause::RepeatedRejected.
        let mut rejected_state = first_hop_state("198.51.100.21:40000");
        assert!(
            rejected_state.accept_rejected_joiner(&ctx, true).is_some(),
            "accept_rejected_joiner accepts once at threshold"
        );
        assert_eq!(
            ctx.last_fallback_cause.get(),
            Some(FirstHopFallbackCause::RepeatedRejected),
            "accept_rejected_joiner must pass FirstHopFallbackCause::RepeatedRejected"
        );
    }

    /// #6247: a `ConnectFailed` this node relayed no acceptor answer for is
    /// not counted, since the joiner can send one at will.
    #[test]
    fn unbacked_connect_failed_is_not_counted() {
        let ctx = TestRelayContext::new(peer_at("203.0.113.10:31337"))
            .holds_transport(true)
            .unreachable_reports(UNREACHABLE_JOINER_MIN_REPORTS - 1);
        let mut state = first_hop_state("198.51.100.20:40000");
        for _ in 0..UNREACHABLE_JOINER_MIN_REPORTS {
            assert!(state.accept_unreachable_joiner(&ctx, false).is_none());
        }
        assert_eq!(
            ctx.unreachable_reports.get(),
            UNREACHABLE_JOINER_MIN_REPORTS - 1,
            "an unbacked report was recorded"
        );
        assert!(!state.accepted_locally);
    }

    /// #6247: a node further along the route never takes the joiner this way
    /// (it does not reach the joiner directly), and records nothing.
    #[test]
    fn non_first_hop_never_accepts_unreachable_joiner() {
        let ctx = TestRelayContext::new(peer_at("203.0.113.10:31337"))
            .holds_transport(true)
            .unreachable_reports(UNREACHABLE_JOINER_MIN_REPORTS);
        let mut state = relay_state_from("198.51.100.20:40000");
        state
            .request
            .joiner
            .set_addr("192.0.2.30:50000".parse().unwrap());
        assert!(state.accept_unreachable_joiner(&ctx, true).is_none());
        assert_eq!(
            ctx.unreachable_reports.get(),
            UNREACHABLE_JOINER_MIN_REPORTS
        );
        assert!(!state.accepted_locally);
    }

    /// #6247: no transport to the joiner, or the connection manager refuses
    /// (no room, source bound, rate, blocklist), means no accept.
    #[test]
    fn first_hop_unreachable_joiner_accept_respects_transport_and_admission() {
        let self_loc = peer_at("203.0.113.10:31337");
        let mut state = first_hop_state("198.51.100.20:40000");
        let no_transport = TestRelayContext::new(self_loc.clone())
            .unreachable_reports(UNREACHABLE_JOINER_MIN_REPORTS);
        assert!(
            state
                .accept_unreachable_joiner(&no_transport, true)
                .is_none()
        );
        assert_eq!(
            no_transport.unreachable_reports.get(),
            UNREACHABLE_JOINER_MIN_REPORTS,
            "a report was recorded for a joiner this node holds no transport to"
        );
        let refused = TestRelayContext::new(self_loc)
            .holds_transport(true)
            .unreachable_reports(UNREACHABLE_JOINER_MIN_REPORTS)
            .accept_unreachable(false);
        assert!(state.accept_unreachable_joiner(&refused, true).is_none());
        assert!(!state.accepted_locally);
    }

    /// #6247: a first hop that already accepted the joiner does not accept
    /// it again, by this path or by `handle_request` on a later re-route.
    #[test]
    fn first_hop_that_already_accepted_does_not_accept_again() {
        let ctx = TestRelayContext::new(peer_at("203.0.113.10:31337"))
            .holds_transport(true)
            .unreachable_reports(UNREACHABLE_JOINER_MIN_REPORTS);
        let mut state = first_hop_state("198.51.100.20:40000");
        state
            .accept_unreachable_joiner(&ctx, true)
            .expect("accepts at the threshold");
        assert!(state.accept_unreachable_joiner(&ctx, true).is_none());
        let actions = run_relay(&mut state, &ctx);
        assert!(
            actions.accept.is_none(),
            "handle_request accepted a joiner this node had already accepted"
        );
    }

    /// #6247: the relay-level gate refuses a blocked joiner and one with no
    /// transport at its own address.
    #[test]
    fn unreachable_joiner_gate_checks_blocklist_and_transport() {
        let addr: SocketAddr = "198.51.100.20:40000".parse().unwrap();
        let other: SocketAddr = "198.51.100.21:40000".parse().unwrap();
        let blocked: std::collections::HashSet<SocketAddr> = [addr].into_iter().collect();
        assert!(unreachable_joiner_gate(None, addr, true));
        assert!(!unreachable_joiner_gate(None, addr, false));
        assert!(!unreachable_joiner_gate(Some(&blocked), addr, true));
        assert!(unreachable_joiner_gate(Some(&blocked), other, true));
    }

    /// #6247: each relayed acceptor answer backs exactly one report naming
    /// that acceptor. An echo of the same report (a `ConnectFailed` sent back
    /// up from downstream) and a report naming an acceptor whose answer was
    /// never relayed are not backed.
    #[test]
    fn relayed_acceptors_back_one_report_each() {
        let a: SocketAddr = "198.51.100.30:5000".parse().unwrap();
        let b: SocketAddr = "198.51.100.31:5000".parse().unwrap();
        let never: SocketAddr = "198.51.100.32:5000".parse().unwrap();
        let mut relayed = RelayedAcceptors::default();
        assert!(!relayed.take_backing(a), "nothing relayed yet");
        relayed.relayed(Some(a));
        relayed.relayed(Some(a));
        relayed.relayed(None);
        relayed.relayed(Some(b));
        assert!(!relayed.take_backing(never));
        assert!(relayed.take_backing(a));
        assert!(
            !relayed.take_backing(a),
            "one answer must not back a second (echoed) report"
        );
        assert!(relayed.take_backing(b));
        assert!(!relayed.take_backing(b));
    }

    /// #6247: a downstream peer sending many answers cannot grow the record
    /// past its bound.
    #[test]
    fn relayed_acceptors_stay_bounded() {
        let mut relayed = RelayedAcceptors::default();
        for port in 0..(RelayedAcceptors::MAX as u16 + 10) {
            relayed.relayed(Some(SocketAddr::from(([198, 51, 100, 40], port))));
        }
        assert_eq!(relayed.addrs.len(), RelayedAcceptors::MAX);
    }

    fn run_relay(state: &mut RelayState, ctx: &TestRelayContext) -> RelayActions {
        let recency = HashMap::new();
        let mut forward_attempts = HashMap::new();
        let estimator = ConnectForwardEstimator::new();
        state.handle_request(
            ctx,
            &recency,
            &mut forward_attempts,
            &estimator,
            Instant::now(),
        )
    }

    // The addresses below stand in for the #6378 incident: a gateway with a
    // public address (TEST-NET-3), a joiner behind the same home router that
    // the gateway sees through hairpin NAT as the router's LAN address, and
    // peers elsewhere on the internet (TEST-NET-2).
    const PUBLIC_GATEWAY: &str = "203.0.113.28:31336";
    const HAIRPIN_JOINER: &str = "192.168.1.1:60454";
    const PUBLIC_JOINER: &str = "198.51.100.20:40000";
    const PUBLIC_PEER: &str = "198.51.100.7:50000";
    const LAN_PEER: &str = "192.168.1.1:51000";

    /// #6378: a gateway that sees a joiner only through hairpin NAT must not
    /// introduce it to a peer on the internet, which would be told to punch
    /// to the gateway's LAN address for it and never connect. With nowhere
    /// in scope to route and no room to accept, it rejects, which makes the
    /// joiner back off this gateway and route through another.
    #[test]
    fn hairpin_joiner_is_not_forwarded_to_a_public_peer() {
        let mut state = relay_state_from(HAIRPIN_JOINER);
        let ctx = TestRelayContext::new(peer_at(PUBLIC_GATEWAY))
            .accept(false)
            .next_hop_candidates(vec![peer_at(PUBLIC_PEER)])
            .uphill_candidates(vec![peer_at(PUBLIC_PEER)]);

        let actions = run_relay(&mut state, &ctx);

        assert!(
            actions.forward.is_none(),
            "a hairpin joiner must not be forwarded to a public peer, got {:?}",
            actions.forward.map(|(peer, _)| peer.socket_addr())
        );
        assert!(actions.accept.is_none());
        assert_eq!(
            actions.rejected,
            Some(RejectReason::JoinerOutOfScope),
            "a reject the scope rule caused carries its own reason"
        );
    }

    /// #6378: the gateway can still take a hairpin joiner itself, since it
    /// holds the joiner's transport at that address.
    #[test]
    fn hairpin_joiner_is_accepted_by_the_gateway_itself() {
        let mut state = relay_state_from(HAIRPIN_JOINER);
        let ctx = TestRelayContext::new(peer_at(PUBLIC_GATEWAY))
            .accept(true)
            .next_hop_candidates(vec![peer_at(PUBLIC_PEER)]);

        let actions = run_relay(&mut state, &ctx);

        assert!(actions.forward.is_none());
        let accept = actions
            .accept
            .expect("the gateway accepts the joiner itself");
        assert_eq!(
            accept.joiner.socket_addr(),
            Some(HAIRPIN_JOINER.parse().unwrap())
        );
    }

    /// #6378, the mirror case: a gateway must not make a neighbour it sees
    /// through hairpin NAT the acceptor for a joiner on the internet, since
    /// it would report that neighbour to the joiner at the LAN address. It
    /// passes over that neighbour to the next public one, and does not put
    /// the passed-over neighbour in the forwarded request's visited set,
    /// because it is still a good hop for joiners on its own LAN.
    #[test]
    fn public_joiner_skips_a_lan_neighbour_for_the_next_public_one() {
        let mut state = relay_state_from(PUBLIC_JOINER);
        let ctx = TestRelayContext::new(peer_at(PUBLIC_GATEWAY))
            .next_hop_candidates(vec![peer_at(LAN_PEER), peer_at(PUBLIC_PEER)]);

        let actions = run_relay(&mut state, &ctx);

        let (next, forwarded) = actions.forward.expect("forwards to the public peer");
        assert_eq!(next.socket_addr(), Some(PUBLIC_PEER.parse().unwrap()));
        assert!(
            !forwarded
                .visited
                .probably_visited(LAN_PEER.parse().unwrap()),
            "the passed-over neighbour must not leak into the forwarded visited set"
        );
        assert!(
            !state
                .request
                .visited
                .probably_visited(LAN_PEER.parse().unwrap()),
            "nor into this relay's own visited set"
        );
    }

    /// #6378: the uphill path, taken when the relay cannot accept at
    /// terminus, applies the same rule.
    #[test]
    fn uphill_routing_skips_a_neighbour_in_another_scope() {
        let mut state = relay_state_from(PUBLIC_JOINER);
        let ctx = TestRelayContext::new(peer_at(PUBLIC_GATEWAY))
            .accept(false)
            .uphill_candidates(vec![peer_at(LAN_PEER), peer_at(PUBLIC_PEER)]);

        let actions = run_relay(&mut state, &ctx);

        let (next, _) = actions.forward.expect("routes uphill to the public peer");
        assert_eq!(next.socket_addr(), Some(PUBLIC_PEER.parse().unwrap()));
    }

    /// Public ends are paired as before: a public joiner goes to a public
    /// neighbour.
    #[test]
    fn same_scope_public_ends_are_still_forwarded() {
        let mut public = relay_state_from(PUBLIC_JOINER);
        let ctx = TestRelayContext::new(peer_at(PUBLIC_GATEWAY))
            .next_hop_candidates(vec![peer_at(PUBLIC_PEER)]);
        let (next, _) = run_relay(&mut public, &ctx)
            .forward
            .expect("a public joiner goes to a public neighbour");
        assert_eq!(next.socket_addr(), Some(PUBLIC_PEER.parse().unwrap()));
    }

    /// The mirror side of #6378: a public joiner whose only neighbour is one
    /// this relay sees on a LAN address is not handed that neighbour. The
    /// relay accepts the joiner itself, or rejects with the scope reason.
    #[test]
    fn a_public_joiner_with_only_a_lan_neighbour_is_not_handed_it() {
        let mut state = relay_state_from(PUBLIC_JOINER);
        let ctx = TestRelayContext::new(peer_at(PUBLIC_GATEWAY))
            .accept(true)
            .next_hop_candidates(vec![peer_at(LAN_PEER)])
            .uphill_candidates(vec![peer_at(LAN_PEER)]);
        let actions = run_relay(&mut state, &ctx);
        assert!(
            actions.forward.is_none(),
            "must not forward to the LAN peer"
        );
        assert!(actions.accept.is_some(), "accepts the joiner itself");

        let mut state = relay_state_from(PUBLIC_JOINER);
        let ctx = TestRelayContext::new(peer_at(PUBLIC_GATEWAY))
            .accept(false)
            .next_hop_candidates(vec![peer_at(LAN_PEER)])
            .uphill_candidates(vec![peer_at(LAN_PEER)]);
        let actions = run_relay(&mut state, &ctx);
        assert!(
            actions.forward.is_none(),
            "must not route uphill to it either"
        );
        assert!(actions.accept.is_none());
        assert_eq!(
            actions.rejected,
            Some(RejectReason::NoUphillPeers),
            "a public joiner's reject keeps the topology reason"
        );
    }

    /// A relay without a public address (an all-LAN network, loopback, every
    /// simulation) applies no scope rule: mixed scopes there are how the
    /// network is built, not a sign of hairpin NAT.
    #[test]
    fn a_relay_without_a_public_address_applies_no_scope_rule() {
        for own in [
            "192.168.1.10:31337",
            "127.0.0.1:31337",
            "[fd00::1]:31337",
            "100.64.0.10:31337",
            "169.254.0.10:31337",
            "0.0.0.0:31337",
            "[::]:31337",
        ] {
            let mut state = relay_state_from(HAIRPIN_JOINER);
            let ctx =
                TestRelayContext::new(peer_at(own)).next_hop_candidates(vec![peer_at(PUBLIC_PEER)]);
            let (next, _) = run_relay(&mut state, &ctx)
                .forward
                .unwrap_or_else(|| panic!("relay at {own} forwards as before"));
            assert_eq!(next.socket_addr(), Some(PUBLIC_PEER.parse().unwrap()));

            // Nor does it refuse a private joiner another relay filled in.
            let mut state = relay_state_with_joiner(HAIRPIN_JOINER, "198.51.100.99:31337");
            let ctx = TestRelayContext::new(peer_at(own))
                .accept(true)
                .next_hop_candidates(vec![peer_at(PUBLIC_PEER)]);
            let actions = run_relay(&mut state, &ctx);
            assert_eq!(actions.rejected, None, "relay at {own} must not refuse");
            assert!(
                actions.forward.is_some() || actions.accept.is_some(),
                "relay at {own} forwards or accepts as before"
            );
        }
        // Nor does one that has not learned its own address yet.
        let mut state = relay_state_from(HAIRPIN_JOINER);
        let unknown = PeerKeyLocation::with_unknown_addr(TransportKeypair::new().public().clone());
        let ctx = TestRelayContext::new(unknown).next_hop_candidates(vec![peer_at(PUBLIC_PEER)]);
        let (next, _) = run_relay(&mut state, &ctx)
            .forward
            .expect("a relay with no known address forwards as before");
        assert_eq!(next.socket_addr(), Some(PUBLIC_PEER.parse().unwrap()));
        let mut state = relay_state_with_joiner(HAIRPIN_JOINER, "198.51.100.99:31337");
        let unknown = PeerKeyLocation::with_unknown_addr(TransportKeypair::new().public().clone());
        let ctx = TestRelayContext::new(unknown).next_hop_candidates(vec![peer_at(PUBLIC_PEER)]);
        assert_eq!(run_relay(&mut state, &ctx).rejected, None);
    }

    /// In both production selectors the scope filter runs on the candidate
    /// pool, before any scoring: an out-of-scope neighbour must never take
    /// part in ranking, `filter_low_score_peers` or the uphill reliability
    /// band, or it could push an in-scope peer out. Behavioural coverage of
    /// the scored path needs a trained estimator; this pins the ordering.
    #[test]
    fn relay_env_filters_scope_before_scoring() {
        const SOURCE: &str = include_str!("connect.rs");
        let impl_at = SOURCE
            .find("impl RelayContext for RelayEnv<'_> {")
            .expect("RelayEnv's RelayContext impl");
        let retain = "candidates.retain(|cand| !scope.excludes(cand));";
        for selector in ["fn select_next_hop(", "fn select_uphill_hop("] {
            let body = fn_body(&SOURCE[impl_at..], selector);
            let pool = body
                .find("routing_candidates(")
                .unwrap_or_else(|| panic!("{selector} builds its pool"));
            let filtered = body
                .match_indices(retain)
                .map(|(at, _)| at)
                .find(|at| {
                    let line_start = body[..*at].rfind('\n').map_or(0, |n| n + 1);
                    body[line_start..*at].trim().is_empty()
                })
                .unwrap_or_else(|| panic!("{selector} must filter at statement position"));
            let scoring = body
                .find("scored")
                .unwrap_or_else(|| panic!("{selector} scores candidates"));
            assert!(
                pool < filtered && filtered < scoring,
                "{selector}: the scope filter must run on the pool before scoring"
            );
        }
    }

    /// A relay state for a CONNECT whose joiner address an earlier relay
    /// already filled in, arriving from `upstream`.
    fn relay_state_with_joiner(joiner: &str, upstream: &str) -> RelayState {
        let mut state = relay_state_from(upstream);
        state.request.joiner = peer_at(joiner);
        state
    }

    /// #6378 at the second hop: a public relay receiving a request whose
    /// joiner address is private, filled in by ANOTHER relay, cannot reach
    /// that address and neither can any of its neighbours, its own LAN
    /// peers included (the address names a host on the other relay's LAN).
    /// It neither forwards nor accepts, and rejects.
    #[test]
    fn a_private_joiner_address_observed_elsewhere_is_rejected() {
        let mut state = relay_state_with_joiner(HAIRPIN_JOINER, "198.51.100.99:31337");
        let ctx = TestRelayContext::new(peer_at(PUBLIC_GATEWAY))
            .accept(true)
            .next_hop_candidates(vec![peer_at(LAN_PEER), peer_at(PUBLIC_PEER)])
            .uphill_candidates(vec![peer_at(LAN_PEER), peer_at(PUBLIC_PEER)]);

        let actions = run_relay(&mut state, &ctx);

        assert!(
            actions.forward.is_none(),
            "forwarded to {:?}",
            actions.forward.map(|(peer, _)| peer.socket_addr())
        );
        assert!(actions.accept.is_none(), "must not accept it either");
        assert_eq!(actions.rejected, Some(RejectReason::JoinerOutOfScope));
    }

    /// A private joiner the relay cannot accept is refused with the scope
    /// reason whatever its remaining TTL or uphill budget: those gates would
    /// otherwise report `TtlExhausted` or `UphillBudgetExhausted` for a
    /// joiner that had no hop anyway.
    #[test]
    fn a_private_joiner_reject_carries_the_scope_reason_at_any_ttl_or_budget() {
        for (ttl, budget) in [
            (5, DEFAULT_UPHILL_BUDGET),
            (1, DEFAULT_UPHILL_BUDGET),
            (0, DEFAULT_UPHILL_BUDGET),
            (5, 0),
        ] {
            let mut state = relay_state_from(HAIRPIN_JOINER);
            state.request.ttl = ttl;
            state.request.uphill_budget = budget;
            let ctx = TestRelayContext::new(peer_at(PUBLIC_GATEWAY)).accept(false);
            let actions = run_relay(&mut state, &ctx);
            assert!(actions.forward.is_none());
            assert_eq!(
                actions.rejected,
                Some(RejectReason::JoinerOutOfScope),
                "ttl {ttl}, uphill budget {budget}"
            );
        }
    }

    /// The scope reason marks private joiners only. A public joiner at a
    /// public relay whose only neighbour is on a LAN address is a topology
    /// reject, or every public relay with a LAN neighbour would report its
    /// routine rejects as scope refusals and hide the #6378 signal.
    #[test]
    fn a_public_joiner_reject_never_carries_the_scope_reason() {
        for uphill in [vec![], vec![peer_at(LAN_PEER)]] {
            let mut state = relay_state_from(PUBLIC_JOINER);
            let ctx = TestRelayContext::new(peer_at(PUBLIC_GATEWAY))
                .accept(false)
                .uphill_candidates(uphill.clone());
            let actions = run_relay(&mut state, &ctx);
            assert!(actions.forward.is_none());
            assert_eq!(
                actions.rejected,
                Some(RejectReason::NoUphillPeers),
                "{} uphill candidates",
                uphill.len()
            );
        }
    }

    /// A relay whose own address is public IPv6 (a dual-stack gateway)
    /// applies the rule as an IPv4 one does.
    #[test]
    fn a_relay_with_a_public_ipv6_address_applies_the_rule() {
        let mut state = relay_state_from(HAIRPIN_JOINER);
        let ctx = TestRelayContext::new(peer_at("[2001:db8::28]:31337"))
            .accept(false)
            .next_hop_candidates(vec![peer_at(PUBLIC_PEER)])
            .uphill_candidates(vec![peer_at(PUBLIC_PEER)]);
        let actions = run_relay(&mut state, &ctx);
        assert!(actions.forward.is_none());
        assert_eq!(actions.rejected, Some(RejectReason::JoinerOutOfScope));
    }

    /// `handle_request` never forwards a private joiner itself, even through
    /// a `RelayContext` whose selection ignores the scope filter.
    #[test]
    fn a_private_joiner_is_not_forwarded_even_if_selection_ignores_scope() {
        let mut state = relay_state_from(HAIRPIN_JOINER);
        let ctx = TestRelayContext::new(peer_at(PUBLIC_GATEWAY))
            .accept(true)
            .ignore_scope()
            .next_hop_candidates(vec![peer_at(PUBLIC_PEER)]);
        let actions = run_relay(&mut state, &ctx);
        assert!(
            actions.forward.is_none(),
            "forwarded to {:?}",
            actions.forward.map(|(peer, _)| peer.socket_addr())
        );
        assert!(actions.accept.is_some());

        // Nor uphill, when it cannot accept.
        let mut state = relay_state_from(HAIRPIN_JOINER);
        let ctx = TestRelayContext::new(peer_at(PUBLIC_GATEWAY))
            .accept(false)
            .ignore_scope()
            .uphill_candidates(vec![peer_at(PUBLIC_PEER)]);
        let actions = run_relay(&mut state, &ctx);
        assert!(
            actions.forward.is_none(),
            "routed uphill to {:?}",
            actions.forward.map(|(peer, _)| peer.socket_addr())
        );
        assert_eq!(actions.rejected, Some(RejectReason::JoinerOutOfScope));
    }

    /// INFO, the line release builds keep, only for a rejected private
    /// joiner that did not come from a public upstream: the foreign-joiner
    /// refusal can be triggered by anyone and a public joiner skipping a LAN
    /// neighbour is routine, so both must stay at debug (#5335).
    #[test]
    fn scope_logging_is_info_only_for_a_rejected_local_private_joiner() {
        const SOURCE: &str = include_str!("connect.rs");
        let body = fn_body(SOURCE, "fn log_scope_exclusions(");
        assert_eq!(
            body.matches("tracing::info!(").count(),
            1,
            "exactly one INFO line"
        );
        let info_at = body.find("tracing::info!(").expect("checked above");
        let condition_at = body[..info_at]
            .rfind("if ")
            .expect("the INFO line is conditional");
        let condition: String = body[condition_at..info_at]
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        assert_eq!(
            condition,
            "ifscope.joiner_private&&!scope.joiner_unreachable&&outcome.rejected.is_some(){",
            "the INFO condition changed"
        );
    }

    /// At the second hop a public joiner is handled as at the first: the
    /// joiner address the rule reads is the one in the request, not the
    /// upstream relay's.
    #[test]
    fn a_public_joiner_at_the_second_hop_skips_a_lan_neighbour() {
        let mut state = relay_state_with_joiner(PUBLIC_JOINER, "198.51.100.99:31337");
        let ctx = TestRelayContext::new(peer_at(PUBLIC_GATEWAY))
            .next_hop_candidates(vec![peer_at(LAN_PEER), peer_at(PUBLIC_PEER)]);

        let (next, _) = run_relay(&mut state, &ctx)
            .forward
            .expect("forwards to the public peer");
        assert_eq!(next.socket_addr(), Some(PUBLIC_PEER.parse().unwrap()));
    }

    /// A private joiner this relay observed itself is not forwarded, not
    /// even to a LAN neighbour: under hairpin NAT the address is the
    /// router's, with a port only this relay's own flow maps. The relay
    /// accepts it itself when it can.
    #[test]
    fn a_private_joiner_observed_here_is_accepted_not_forwarded() {
        let mut state = relay_state_with_joiner(HAIRPIN_JOINER, HAIRPIN_JOINER);
        let ctx = TestRelayContext::new(peer_at(PUBLIC_GATEWAY))
            .accept(true)
            .next_hop_candidates(vec![peer_at(PUBLIC_PEER), peer_at(LAN_PEER)]);

        let actions = run_relay(&mut state, &ctx);
        assert!(
            actions.forward.is_none(),
            "forwarded to {:?}",
            actions.forward.map(|(peer, _)| peer.socket_addr())
        );
        assert!(actions.accept.is_some(), "accepts it itself");
    }

    /// A relay that knows its own public address and gets a private joiner
    /// from an upstream it sees on a non-global address shares a network with
    /// that upstream (an all-LAN relay with no public address forwarding to
    /// it), so the joiner may be reachable here: it is not refused as foreign.
    /// It is still not forwarded, so this relay accepts it itself.
    #[test]
    fn a_private_joiner_from_a_lan_upstream_is_not_refused() {
        const LAN_JOINER: &str = "192.168.1.5:40000";
        for upstream in ["192.168.1.10:31337", "100.64.0.9:31337", "[fd00::9]:31337"] {
            let mut state = relay_state_with_joiner(LAN_JOINER, upstream);
            let ctx = TestRelayContext::new(peer_at(PUBLIC_GATEWAY))
                .accept(true)
                .next_hop_candidates(vec![peer_at(PUBLIC_PEER), peer_at(LAN_PEER)]);
            let actions = run_relay(&mut state, &ctx);
            assert!(actions.forward.is_none(), "upstream {upstream}: no forward");
            assert!(actions.accept.is_some(), "upstream {upstream}: accepts it");
            assert_eq!(actions.rejected, None, "upstream {upstream}");
        }
    }

    /// #6378 with LAN neighbours: a gateway that cannot accept a hairpin
    /// joiner rejects it at once with the scope reason, however many LAN
    /// neighbours it has. It does not walk them (each would see the gateway
    /// on its public address and refuse the joiner as foreign) and burn its
    /// retry budget into `RetryLimitReached`.
    #[test]
    fn a_hairpin_joiner_is_not_walked_through_lan_neighbours() {
        let mut state = relay_state_from(HAIRPIN_JOINER);
        let lan = |i: u8| peer_at(&format!("192.168.1.1:5100{i}"));
        let ctx = TestRelayContext::new(peer_at(PUBLIC_GATEWAY))
            .accept(false)
            .next_hop_candidates(vec![lan(1), lan(2), lan(3), peer_at(PUBLIC_PEER)])
            .uphill_candidates(vec![lan(1), lan(2), lan(3), peer_at(PUBLIC_PEER)]);
        let actions = run_relay(&mut state, &ctx);
        assert!(actions.forward.is_none());
        assert!(actions.accept.is_none());
        assert_eq!(actions.rejected, Some(RejectReason::JoinerOutOfScope));
    }

    /// The rule applies again when a downstream rejection re-runs the
    /// decision.
    #[test]
    fn a_retry_after_a_rejection_still_skips_out_of_scope_neighbours() {
        const PUBLIC_PEER_2: &str = "198.51.100.8:50000";
        let mut state = relay_state_from(PUBLIC_JOINER);
        let ctx = TestRelayContext::new(peer_at(PUBLIC_GATEWAY)).next_hop_candidates(vec![
            peer_at(PUBLIC_PEER),
            peer_at(LAN_PEER),
            peer_at(PUBLIC_PEER_2),
        ]);
        let (first, _) = run_relay(&mut state, &ctx).forward.expect("first forward");
        assert_eq!(first.socket_addr(), Some(PUBLIC_PEER.parse().unwrap()));

        state.forwarded_to = None;
        state.forwarded_at = None;
        state.record_downstream_rejected();
        let (second, _) = run_relay(&mut state, &ctx)
            .forward
            .expect("re-routes to the other public peer");
        assert_eq!(second.socket_addr(), Some(PUBLIC_PEER_2.parse().unwrap()));
    }

    /// A hairpin joiner whose gateway has LAN neighbours is accepted by the
    /// gateway at once, not forwarded to one of them first.
    #[test]
    fn a_hairpin_joiner_with_lan_neighbours_is_accepted_by_the_gateway() {
        let mut state = relay_state_from(HAIRPIN_JOINER);
        let ctx = TestRelayContext::new(peer_at(PUBLIC_GATEWAY))
            .accept(true)
            .next_hop_candidates(vec![peer_at(LAN_PEER), peer_at(PUBLIC_PEER)]);
        let actions = run_relay(&mut state, &ctx);
        assert!(actions.forward.is_none());
        assert!(actions.accept.is_some(), "the gateway accepts it itself");
        assert_eq!(actions.rejected, None);
    }

    /// The production selectors (`RelayEnv`) apply the filter to the real
    /// candidate pool: with a LAN neighbour closest to the target and a
    /// public one next, a public joiner gets the public one and a hairpin
    /// joiner no hop at all, on both the next-hop and the uphill paths.
    #[test]
    fn relay_env_selects_only_in_scope_neighbours() {
        with_network_status_lock(async {
            let op_manager =
                bootstrap_test_op_manager("scope-6378-relay-env", PUBLIC_GATEWAY).await;
            let env = RelayEnv::new(&op_manager);
            let own_loc = env
                .self_location()
                .location()
                .expect("own location from a public address");
            let cm = &op_manager.ring.connection_manager;
            let lan: SocketAddr = LAN_PEER.parse().unwrap();
            let public: SocketAddr = PUBLIC_PEER.parse().unwrap();
            // A peer's location is a hash of its address, so aim at the LAN
            // neighbour's own location: unfiltered ranking then prefers it,
            // which is what makes the public-joiner half of this test fail
            // if the filter is removed. Both must also be closer than this
            // relay, or neither would be a greedy hop.
            let lan_loc = Location::from_address(&lan);
            let public_loc = Location::from_address(&public);
            let target = lan_loc;
            assert!(
                lan_loc.distance(target) < public_loc.distance(target)
                    && public_loc.distance(target) < own_loc.distance(target),
                "premise: LAN neighbour closest, public next, this relay farther \
                 (own {own_loc:?}, lan {lan_loc:?}, public {public_loc:?})"
            );
            assert!(cm.add_connection(
                lan_loc,
                lan,
                TransportKeypair::new().public().clone(),
                false
            ));
            assert!(cm.add_connection(
                public_loc,
                public,
                TransportKeypair::new().public().clone(),
                false
            ));

            let visited = VisitedPeers::default();
            let recency = HashMap::new();
            let estimator = ConnectForwardEstimator::new();
            let own = env.self_location().socket_addr();
            // Unfiltered (no own address, so no rule), ranking prefers the LAN
            // neighbour on both paths: what the filter must override.
            let inert = ScopeFilter::new(None, Some(PUBLIC_JOINER.parse().unwrap()), lan);
            let pick = |scope: &ScopeFilter| {
                (
                    env.select_next_hop(target, &visited, scope, &recency, &estimator)
                        .and_then(|p| p.socket_addr()),
                    env.select_uphill_hop(target, &visited, scope, &recency)
                        .and_then(|p| p.socket_addr()),
                )
            };
            assert_eq!(
                pick(&inert),
                (Some(lan), Some(lan)),
                "premise: LAN ranks first"
            );

            // A public joiner gets the public neighbour on both paths.
            let joiner: SocketAddr = PUBLIC_JOINER.parse().unwrap();
            let scope = ScopeFilter::new(own, Some(joiner), joiner);
            assert_eq!(pick(&scope), (Some(public), Some(public)));

            // A hairpin joiner observed here gets no hop at all.
            let joiner: SocketAddr = HAIRPIN_JOINER.parse().unwrap();
            let scope = ScopeFilter::new(own, Some(joiner), joiner);
            assert_eq!(pick(&scope), (None, None));

            // A private joiner address another relay filled in: no hop.
            let foreign: SocketAddr = HAIRPIN_JOINER.parse().unwrap();
            let scope =
                ScopeFilter::new(own, Some(foreign), "198.51.100.99:31337".parse().unwrap());
            assert!(
                env.select_next_hop(target, &visited, &scope, &recency, &estimator)
                    .is_none()
            );
            assert!(
                env.select_uphill_hop(target, &visited, &scope, &recency)
                    .is_none()
            );
        });
    }

    #[test]
    fn crosses_address_scope_classifies_each_range() {
        let a = |s: &str| Some(s.parse::<SocketAddr>().unwrap());
        let own = a(PUBLIC_GATEWAY);
        let public = a(PUBLIC_PEER);
        for non_global in [
            "10.1.2.3:1",
            "172.16.0.1:1",
            "192.168.0.1:1",
            "127.0.0.1:1",
            "169.254.1.1:1",
            "100.64.0.1:1",
            "[fd00::1]:1",
            "[fe80::1]:1",
            "[::ffff:192.168.1.1]:1",
            "[::ffff:100.64.0.1]:1",
        ] {
            assert!(
                crosses_address_scope(own, a(non_global), public),
                "{non_global} joiner vs public candidate"
            );
            assert!(
                crosses_address_scope(own, public, a(non_global)),
                "public joiner vs {non_global} candidate"
            );
            assert!(
                !crosses_address_scope(own, a(non_global), a("10.9.9.9:2")),
                "{non_global} joiner vs non-global candidate"
            );
        }
        assert!(!crosses_address_scope(own, public, a("[2001:db8::5]:1")));
        // A dual-stack socket reports IPv4 peers in mapped form.
        assert!(!crosses_address_scope(
            own,
            public,
            a("[::ffff:198.51.100.9]:1")
        ));
        // Missing any address: no rule.
        assert!(!crosses_address_scope(None, a(HAIRPIN_JOINER), public));
        assert!(!crosses_address_scope(own, None, public));
        assert!(!crosses_address_scope(own, a(HAIRPIN_JOINER), None));
    }

    fn make_peer(port: u16) -> PeerKeyLocation {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
        let keypair = TransportKeypair::new();
        PeerKeyLocation::new(keypair.public().clone(), addr)
    }

    #[test]
    fn forward_estimator_handles_missing_location() {
        let mut estimator = ConnectForwardEstimator::new();
        let key = TransportKeypair::new();
        let peer = PeerKeyLocation::new(key.public().clone(), "127.0.0.1:1111".parse().unwrap());
        estimator.record(&peer, Location::new(0.25), true);
    }

    /// REGRESSION (#4811, gap 1): this estimator must get the batch-accuracy
    /// refit like every other isotonic estimator in the tree.
    ///
    /// It never did. The refit was driven by `Router::refit_stale_estimators`,
    /// reachable only from `Ring::refit_router_periodically`'s tick, and this
    /// estimator lives OUTSIDE `Router` — behind its own `Arc<RwLock<..>>` on
    /// **`OpManager`** (`node/op_state_manager.rs`, built once in `OpManager::new`),
    /// so the tick could not see it. Note the owner: `ConnectOp` below is only a
    /// `#[cfg(test)]` fixture. In production this estimator is **node-lifetime**,
    /// which is what turns the missing refit from a nuisance into a leak.
    ///
    /// Two consequences, both fixed by refitting on the write path:
    ///
    /// 1. **Drift, unrepaired forever.** The incremental pool-adjacent-violators
    ///    fit is an approximation of a batch PAV pass, so its curve drifted with
    ///    nothing to correct it, while `estimate()` kept biasing live CONNECT
    ///    forwarding off the drifted curve. Its Bernoulli 0/1 outcomes pool
    ///    heavily, making it plausibly the worst drift case in the tree.
    /// 2. **An unbounded, remote-peer-keyed map.** `peer_adjustments` only ever
    ///    INSERTS on the incremental path (`add_event`); the ONLY thing that
    ///    prunes it to the current window is a refit (see `IsotonicEstimator::refit`,
    ///    which rebuilds it with `anchor_peer_adjustments`).
    ///    `raw_events` is capped at `MAX_REGRESSION_POINTS`, but with no refit the
    ///    map was not capped by anything: it grew one entry per distinct peer ever
    ///    seen in CONNECT forwarding, for the node's whole life — the exact hazard
    ///    `.claude/rules/code-style.md` bans, driven by remote peers. It also made
    ///    the `connect_forward_estimator.read().clone()` calls on the CONNECT path
    ///    (`connect/op_ctx_task.rs`) monotonically more expensive with uptime,
    ///    since the clone copies that map.
    ///
    /// Moving the trigger into `IsotonicEstimator::add_event` fixes both with no
    /// wiring at all: `record` already funnels into `add_event`, so the estimator
    /// now refits itself regardless of who owns it, which bounds `peer_adjustments`
    /// to the window (plus at most one refit interval of new peers). That is the
    /// whole point of the #4811 direction, and this is its pin — it fails against
    /// `main`, where no amount of `record`ing ever refits this estimator.
    #[test]
    fn forward_estimator_refits_itself_despite_living_outside_router() {
        let mut estimator = ConnectForwardEstimator::new();

        // Well past the 10% turnover trigger. Distinct peers and desired
        // locations, mixed Bernoulli outcomes — i.e. what `record` actually sees.
        for i in 0..120u16 {
            let peer = make_peer(3000 + i);
            estimator.record(&peer, Location::new(f64::from(i % 50) / 100.0), i % 3 == 0);
        }

        assert!(
            !estimator.estimator.is_stale_for_test(),
            "ConnectForwardEstimator must not be left owing a refit: it is \
             unreachable from Router, so if add_event does not refit it inline, \
             nothing ever will and its curve drifts unrepaired forever (#4811)"
        );
    }

    /// REGRESSION (#4811, gap 1 — the consequence that actually bites): the
    /// refit is the ONLY thing that bounds this estimator's `peer_adjustments`.
    ///
    /// `IsotonicEstimator::add_event` only ever INSERTS into `peer_adjustments`;
    /// nothing evicts from it. `raw_events` is capped at `MAX_REGRESSION_POINTS`,
    /// but the map is pruned to the current window only by a refit
    /// (`IsotonicEstimator::refit` rebuilds it from `raw_events`, via
    /// `anchor_peer_adjustments`). Because nothing
    /// refit THIS estimator, and because it hangs off `OpManager` and so lives as
    /// long as the node, the map grew one entry per distinct peer ever seen in
    /// CONNECT forwarding, forever — an unbounded collection keyed by remote
    /// peers, which `.claude/rules/code-style.md` bans outright. It also made the
    /// `connect_forward_estimator.read().clone()` calls on the CONNECT path
    /// (`connect/op_ctx_task.rs`) grow more expensive with uptime.
    ///
    /// Feeding many more DISTINCT peers than the window can hold is the shape of
    /// the leak: a long-lived node forwards CONNECTs to far more peers than fit
    /// in 500 events. Against `main` this map would hold every one of them.
    #[test]
    fn forward_estimator_bounds_peer_adjustments_to_its_window() {
        let mut estimator = ConnectForwardEstimator::new();

        // Far more DISTINCT peers than the event window can hold, which is the
        // shape of the leak: a long-lived node forwards CONNECTs to far more
        // peers than fit in one window. Asserted as a RATIO rather than against
        // `MAX_REGRESSION_POINTS` — that constant is private to the estimator's
        // module, and a ratio does not rot if the window is ever resized.
        let distinct_peers: usize = 2000;
        for i in 0..distinct_peers {
            let peer = make_peer(10_000 + u16::try_from(i).expect("port fits u16"));
            estimator.record(&peer, Location::new((i % 50) as f64 / 100.0), i % 3 == 0);
        }

        let adjustments = estimator.estimator.peer_adjustments.len();
        assert!(
            adjustments < distinct_peers / 2,
            "peer_adjustments must stay bounded by the event window, not by how \
             many peers this node has ever forwarded to. The refit is the only \
             thing that prunes this map, and the estimator is node-lifetime, so \
             without an inline refit it retains every peer ever seen: got \
             {adjustments} entries after {distinct_peers} distinct peers — on \
             `main` this is {distinct_peers} (#4811)"
        );
        // Guard against passing for the wrong reason: an estimator that recorded
        // nothing, or one that pruned everything, would also be "bounded".
        assert!(
            adjustments > 100,
            "sanity: the estimator must still hold a full window's worth of peers \
             (got {adjustments}); a near-empty map would satisfy the bound above \
             while meaning the estimator had stopped tracking anything"
        );
    }

    #[test]
    fn expired_forward_attempts_are_cleared() {
        let mut op = ConnectOp::new_joiner(
            Transaction::new::<ConnectMsg>(),
            1,
            None,
            Arc::new(RwLock::new(ConnectForwardEstimator::new())),
        );
        let peer = make_peer(2000);
        op.forward_attempts.insert(
            peer.clone(),
            ForwardAttempt {
                peer: peer.clone(),
                desired: Location::new(0.2),
                sent_at: Instant::now() - FORWARD_ATTEMPT_TIMEOUT - Duration::from_secs(1),
            },
        );
        op.expire_forward_attempts(Instant::now());
        assert!(op.forward_attempts.is_empty());
    }

    #[test]
    fn expired_forward_attempts_record_failures_in_estimator() {
        let estimator = Arc::new(RwLock::new(ConnectForwardEstimator::new()));
        let mut op =
            ConnectOp::new_joiner(Transaction::new::<ConnectMsg>(), 1, None, estimator.clone());
        let peer = make_peer(2000);
        op.forward_attempts.insert(
            peer.clone(),
            ForwardAttempt {
                peer: peer.clone(),
                desired: Location::new(0.2),
                sent_at: Instant::now() - FORWARD_ATTEMPT_TIMEOUT - Duration::from_secs(1),
            },
        );

        let (_, _, events_before, _) = estimator.read().snapshot();
        op.expire_forward_attempts(Instant::now());
        let (_, _, events_after, _) = estimator.read().snapshot();

        assert!(op.forward_attempts.is_empty());
        assert!(
            events_after > events_before,
            "estimator should have recorded failure; before={events_before}, after={events_after}"
        );
    }

    #[test]
    fn relay_accepts_when_policy_allows() {
        let self_loc = make_peer(4000);
        let joiner = make_peer(5000);
        let mut state = RelayState {
            upstream_addr: joiner.socket_addr().expect("test peer must have address"),
            request: ConnectRequest {
                desired_location: Location::random(),
                joiner: joiner.clone(),
                ttl: 3,
                visited: VisitedPeers::default(),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        };

        let ctx = TestRelayContext::new(self_loc.clone());
        let recency = HashMap::new();
        let mut forward_attempts = HashMap::new();
        let estimator = ConnectForwardEstimator::new();
        let actions = state.handle_request(
            &ctx,
            &recency,
            &mut forward_attempts,
            &estimator,
            Instant::now(),
        );

        let accept = actions.accept.expect("expected acceptance");
        // Verify acceptor has correct identity
        assert_eq!(accept.response.acceptor.pub_key(), self_loc.pub_key());
        // Acceptor address should be Unknown - relay fills it in from packet source
        // This is critical for NAT traversal: acceptor doesn't know its external address
        assert!(
            accept.response.acceptor.peer_addr.is_unknown(),
            "ConnectResponse acceptor should have Unknown address for NAT traversal"
        );
        assert_eq!(accept.joiner.pub_key(), joiner.pub_key());
        assert!(actions.forward.is_none());
    }

    fn native_relay_state(
        joiner: &PeerKeyLocation,
        offer: Option<native::NativeOffer>,
    ) -> RelayState {
        RelayState {
            upstream_addr: joiner.socket_addr().expect("test peer must have address"),
            request: ConnectRequest {
                desired_location: Location::random(),
                joiner: joiner.clone(),
                ttl: 3,
                visited: VisitedPeers::default(),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: offer,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        }
    }

    fn accept_once(state: &mut RelayState, ctx: &TestRelayContext) -> AcceptOutcome {
        state
            .handle_request(
                ctx,
                &HashMap::new(),
                &mut HashMap::new(),
                &ConnectForwardEstimator::new(),
                Instant::now(),
            )
            .accept
            .expect("expected acceptance")
    }

    /// The acceptor answers a request that carried an offer with a decision
    /// (`Udp` here: the offer is at percent 0), and one without an offer with none.
    #[test]
    fn acceptor_decides_only_when_offered() {
        let self_loc = make_peer(4000);
        let joiner = make_peer(5000);
        let ctx = TestRelayContext::new(self_loc);
        let mut offered = native_relay_state(&joiner, Some(native::NativeOffer::capable(0)));
        assert_eq!(
            accept_once(&mut offered, &ctx).response.native_decision,
            Some(native::NativeDecision::Udp)
        );
        let mut plain = native_relay_state(&joiner, None);
        assert_eq!(accept_once(&mut plain, &ctx).response.native_decision, None);
    }

    /// With both sides at 100%, the acceptor decides `Native` unless it
    /// already holds a transport to the joiner, which is then reused.
    #[test]
    fn acceptor_decides_udp_when_it_holds_a_transport_to_the_joiner() {
        let self_loc = make_peer(4000);
        let joiner = make_peer(5000);
        let ready = native::NativeReadiness {
            ready: true,
            percent: 100,
        };
        let ctx = TestRelayContext::new(self_loc.clone()).native(ready);
        let offer = Some(native::NativeOffer::capable(100));
        let mut fresh = native_relay_state(&joiner, offer);
        assert_eq!(
            accept_once(&mut fresh, &ctx).response.native_decision,
            Some(native::NativeDecision::Native)
        );
        let held_ctx = TestRelayContext::new(self_loc)
            .native(ready)
            .holds_transport(true);
        let mut held = native_relay_state(&joiner, offer);
        assert_eq!(
            accept_once(&mut held, &held_ctx).response.native_decision,
            Some(native::NativeDecision::Udp)
        );
    }

    /// A pair the acceptor would decide `Native` for, but whose native setup
    /// it cannot admit (no room, or its source has too many pending), is
    /// decided `Udp` at once while UDP exists and counted in neither arm;
    /// admitted, it is `Native` and treated. Without UDP a `Full` or
    /// `SourceFull` refusal declines the joiner instead (#6615, the
    /// `without_udp_*` tests below).
    #[test]
    fn acceptor_decides_udp_when_it_cannot_admit_the_setup() {
        let self_loc = make_peer(4000);
        let joiner = make_peer(5000);
        let ready = native::NativeReadiness {
            ready: true,
            percent: 100,
        };
        let offer = Some(native::NativeOffer::capable(100));
        let admitted = TestRelayContext::new(self_loc.clone()).native(ready);
        let accept = accept_once(&mut native_relay_state(&joiner, offer), &admitted);
        assert_eq!(
            accept.response.native_decision,
            Some(native::NativeDecision::Native)
        );
        assert_eq!(
            accept.native_arm,
            Some(crate::transport::ConnectArm::Treated)
        );
        for refusal in [
            native::SetupAdmissionRefusal::Full,
            native::SetupAdmissionRefusal::SourceFull,
            native::SetupAdmissionRefusal::NoAddress,
        ] {
            let refused = TestRelayContext::new(self_loc.clone())
                .native(ready)
                .admission(Err(refusal));
            let accept = accept_once(&mut native_relay_state(&joiner, offer), &refused);
            assert_eq!(
                accept.response.native_decision,
                Some(native::NativeDecision::Udp),
                "{refusal:?}"
            );
            assert_eq!(accept.native_arm, None, "{refusal:?}");
            assert!(accept.native_admission.is_none(), "{refusal:?}");
        }
        // A control pair (this acceptor at percent 0) at an acceptor with no
        // room leaves the control arm too, so the two arms see the same load.
        let at_zero = native::NativeReadiness {
            ready: true,
            percent: 0,
        };
        let control = TestRelayContext::new(self_loc.clone()).native(at_zero);
        let accept = accept_once(&mut native_relay_state(&joiner, offer), &control);
        assert_eq!(
            accept.native_arm,
            Some(crate::transport::ConnectArm::Control)
        );
        let dropped_before =
            crate::transport::metrics::NATIVE_CONTROL_DROPPED_ON_THIS_THREAD.with(|c| c.get());
        let full = TestRelayContext::new(self_loc)
            .native(at_zero)
            .admission(Err(native::SetupAdmissionRefusal::Full));
        let accept = accept_once(&mut native_relay_state(&joiner, offer), &full);
        assert_eq!(
            accept.response.native_decision,
            Some(native::NativeDecision::Udp)
        );
        assert_eq!(accept.native_arm, None, "a control pair with no room");
        assert_eq!(
            crate::transport::metrics::NATIVE_CONTROL_DROPPED_ON_THIS_THREAD.with(|c| c.get()),
            dropped_before + 1,
            "the drop is counted"
        );
    }

    fn ready_at_100() -> native::NativeReadiness {
        native::NativeReadiness {
            ready: true,
            percent: 100,
        }
    }

    fn handle(state: &mut RelayState, ctx: &TestRelayContext) -> RelayActions {
        state.handle_request(
            ctx,
            &HashMap::new(),
            &mut HashMap::new(),
            &ConnectForwardEstimator::new(),
            Instant::now(),
        )
    }

    fn declines_on_this_thread() -> u64 {
        crate::transport::metrics::NATIVE_SETUPS_DECLINED_ON_THIS_THREAD.with(|c| c.get())
    }

    fn refused_decided_udp_on_this_thread() -> u64 {
        crate::transport::metrics::NATIVE_REFUSED_DECIDED_UDP_ON_THIS_THREAD.with(|c| c.get())
    }

    /// While UDP exists (`breaker::udp_fallback()`, production today), a
    /// terminus that cannot admit the native setup decides `Udp` for the
    /// joiner, even with an uphill peer it could send the
    /// CONNECT to: the joiner dials UDP at once to the acceptor nearest its
    /// target. Nothing is declined (#6615 declines only without UDP), and
    /// `should_accept` is asked before the native setup is admitted.
    #[test]
    fn while_udp_exists_a_terminus_without_room_still_decides_udp() {
        assert!(crate::transport::quic::breaker::udp_fallback());
        let self_loc = make_peer(4000);
        let joiner = make_peer(5000);
        let offer = Some(native::NativeOffer::capable(100));
        for refusal in [
            native::SetupAdmissionRefusal::Full,
            native::SetupAdmissionRefusal::SourceFull,
        ] {
            let declines = declines_on_this_thread();
            let decided_udp = refused_decided_udp_on_this_thread();
            let ctx = TestRelayContext::new(self_loc.clone())
                .native(ready_at_100())
                .admission(Err(refusal))
                .uphill_hop(Some(make_peer(6000)));
            let actions = handle(&mut native_relay_state(&joiner, offer), &ctx);
            assert!(actions.forward.is_none(), "{refusal:?}: not sent uphill");
            let accept = actions.accept.expect("accepted here");
            assert_eq!(
                accept.response.native_decision,
                Some(native::NativeDecision::Udp),
                "{refusal:?}"
            );
            assert_eq!(declines_on_this_thread(), declines, "{refusal:?}");
            assert_eq!(
                refused_decided_udp_on_this_thread(),
                decided_udp + 1,
                "{refusal:?}"
            );
        }
        // A terminus that will not accept the joiner never admits a native
        // setup for it: `should_accept` is asked first while UDP exists.
        let state = std::sync::Arc::new(native::NativeConnectState::new(None));
        let refuses = TestRelayContext::new(self_loc)
            .native(ready_at_100())
            .accept(false)
            .real_admission(state.clone())
            .uphill_hop(Some(make_peer(6000)));
        let actions = handle(&mut native_relay_state(&joiner, offer), &refuses);
        assert!(actions.forward.is_some());
        assert_eq!(state.pending_acceptor_setups(), 0);
    }

    /// #6615, without UDP: a terminus that would decide `Native` but cannot
    /// admit the setup for a reason another acceptor need not share (`Full`,
    /// `SourceFull`) declines the joiner, so the CONNECT goes uphill to an
    /// acceptor with room, instead of deciding a `Udp` no node could dial. It
    /// never asks `should_accept`, which would reserve a connection slot for
    /// a joiner it does not take. A joiner that is not decided `Native` here
    /// (held transport, outside the slice) is not declined. Runs in a child
    /// process (`run_with_no_udp_fallback`).
    #[test]
    fn without_udp_a_terminus_without_room_routes_the_joiner_uphill() {
        if !crate::transport::quic::breaker::run_with_no_udp_fallback(
            module_path!(),
            "without_udp_a_terminus_without_room_routes_the_joiner_uphill",
        ) {
            return;
        }
        assert!(!crate::transport::quic::breaker::udp_fallback());
        let self_loc = make_peer(4000);
        let joiner = make_peer(5000);
        let uphill = make_peer(6000);
        let offer = Some(native::NativeOffer::capable(100));
        for refusal in [
            native::SetupAdmissionRefusal::Full,
            native::SetupAdmissionRefusal::SourceFull,
        ] {
            let declines = declines_on_this_thread();
            let ctx = TestRelayContext::new(self_loc.clone())
                .native(ready_at_100())
                .admission(Err(refusal))
                .uphill_hop(Some(uphill.clone()));
            let mut state = native_relay_state(&joiner, offer);
            let actions = handle(&mut state, &ctx);
            assert!(actions.accept.is_none(), "{refusal:?}: not accepted here");
            assert!(actions.rejected.is_none(), "{refusal:?}");
            let (to, forwarded) = actions.forward.expect("routed uphill");
            assert_eq!(to.pub_key(), uphill.pub_key(), "{refusal:?}");
            assert_eq!(
                forwarded.uphill_budget,
                DEFAULT_UPHILL_BUDGET - 1,
                "{refusal:?}: an uphill hop, charged to the uphill budget"
            );
            assert_eq!(
                forwarded.native_offer, offer,
                "{refusal:?}: the next acceptor decides on the same offer"
            );
            assert!(!state.accepted_locally, "{refusal:?}");
            assert_eq!(
                ctx.should_accept_calls.get(),
                0,
                "{refusal:?}: no connection slot is reserved for a declined joiner"
            );
            assert_eq!(declines_on_this_thread(), declines + 1, "{refusal:?}");
        }
        // With room the same terminus accepts natively, uphill peer or not.
        let room = TestRelayContext::new(self_loc.clone())
            .native(ready_at_100())
            .uphill_hop(Some(uphill.clone()));
        let accept = accept_once(&mut native_relay_state(&joiner, offer), &room);
        assert_eq!(
            accept.response.native_decision,
            Some(native::NativeDecision::Native)
        );
        assert!(accept.native_admission.is_some());
        // Only a `Native` decision needs a setup slot: a pair this node holds
        // a transport to, or one outside the slice, is accepted at once.
        let full = |ctx: TestRelayContext| {
            ctx.admission(Err(native::SetupAdmissionRefusal::Full))
                .uphill_hop(Some(uphill.clone()))
        };
        let held = full(TestRelayContext::new(self_loc.clone()).native(ready_at_100()))
            .holds_transport(true);
        let accept = accept_once(&mut native_relay_state(&joiner, offer), &held);
        assert_eq!(
            accept.response.native_decision,
            Some(native::NativeDecision::Udp)
        );
        let offered_zero = full(TestRelayContext::new(self_loc).native(ready_at_100()));
        let accept = accept_once(
            &mut native_relay_state(&joiner, Some(native::NativeOffer::capable(0))),
            &offered_zero,
        );
        assert_eq!(
            accept.response.native_decision,
            Some(native::NativeDecision::Udp)
        );
    }

    /// Without UDP a declined terminus with no other acceptor rejects the
    /// joiner, which retries later, rather than deciding a `Udp` it could not
    /// dial; nothing is decided `Udp` and the decline is counted. The same
    /// with the uphill budget spent. Runs in a child process.
    #[test]
    fn without_udp_a_declined_terminus_with_no_other_acceptor_rejects() {
        if !crate::transport::quic::breaker::run_with_no_udp_fallback(
            module_path!(),
            "without_udp_a_declined_terminus_with_no_other_acceptor_rejects",
        ) {
            return;
        }
        assert!(!crate::transport::quic::breaker::udp_fallback());
        let self_loc = make_peer(4000);
        let joiner = make_peer(5000);
        let offer = Some(native::NativeOffer::capable(100));
        let full = || {
            TestRelayContext::new(self_loc.clone())
                .native(ready_at_100())
                .admission(Err(native::SetupAdmissionRefusal::Full))
        };
        let declines = declines_on_this_thread();
        let decided_udp = refused_decided_udp_on_this_thread();
        let alone = full();
        let actions = handle(&mut native_relay_state(&joiner, offer), &alone);
        assert!(actions.accept.is_none(), "no UDP decision without UDP");
        assert!(actions.forward.is_none());
        assert_eq!(actions.rejected, Some(RejectReason::NoUphillPeers));
        assert_eq!(alone.should_accept_calls.get(), 0);

        let spent = full().uphill_hop(Some(make_peer(6000)));
        let mut state = native_relay_state(&joiner, offer);
        state.request.uphill_budget = 0;
        let actions = handle(&mut state, &spent);
        assert!(actions.accept.is_none());
        assert_eq!(actions.rejected, Some(RejectReason::UphillBudgetExhausted));

        assert_eq!(declines_on_this_thread(), declines + 2);
        assert_eq!(refused_decided_udp_on_this_thread(), decided_udp);
    }

    /// Without UDP the native setup is admitted before `should_accept`, so a
    /// slot taken for a joiner this node then refuses must be given back at
    /// once, and one taken for a joiner it accepts is held by the accept
    /// until that is dropped. Against the real admission state. Runs in a
    /// child process.
    #[test]
    fn without_udp_a_setup_admitted_for_a_refused_joiner_is_released() {
        if !crate::transport::quic::breaker::run_with_no_udp_fallback(
            module_path!(),
            "without_udp_a_setup_admitted_for_a_refused_joiner_is_released",
        ) {
            return;
        }
        let self_loc = make_peer(4000);
        let joiner = make_peer(5000);
        let offer = Some(native::NativeOffer::capable(100));
        let state = std::sync::Arc::new(native::NativeConnectState::new(None));
        let refuses = TestRelayContext::new(self_loc.clone())
            .native(ready_at_100())
            .accept(false)
            .real_admission(state.clone())
            .uphill_hop(Some(make_peer(6000)));
        let actions = handle(&mut native_relay_state(&joiner, offer), &refuses);
        assert!(actions.forward.is_some(), "refused here, so routed uphill");
        assert_eq!(refuses.should_accept_calls.get(), 1);
        assert_eq!(state.pending_acceptor_setups(), 0, "the slot was released");

        let accepts = TestRelayContext::new(self_loc)
            .native(ready_at_100())
            .real_admission(state.clone());
        let accept = accept_once(&mut native_relay_state(&joiner, offer), &accepts);
        assert_eq!(
            accept.response.native_decision,
            Some(native::NativeDecision::Native)
        );
        assert_eq!(state.pending_acceptor_setups(), 1, "held by the accept");
        drop(accept);
        assert_eq!(state.pending_acceptor_setups(), 0);
    }

    /// Without UDP, refusals from the real admission state decline the
    /// joiner (#6615): a node at its pending-setup cap (`Full`) and a source
    /// holding its share (`SourceFull`) both send the CONNECT uphill, and the
    /// refused try leaves the pending setups as they were. Runs in a child
    /// process.
    #[test]
    fn without_udp_real_admission_refusals_route_the_joiner_uphill() {
        if !crate::transport::quic::breaker::run_with_no_udp_fallback(
            module_path!(),
            "without_udp_real_admission_refusals_route_the_joiner_uphill",
        ) {
            return;
        }
        let offer = Some(native::NativeOffer::capable(100));
        let terminus = |state: &std::sync::Arc<native::NativeConnectState>| {
            TestRelayContext::new(peer_at(PUBLIC_GATEWAY))
                .native(ready_at_100())
                .real_admission(state.clone())
                .uphill_hop(Some(peer_at(PUBLIC_PEER)))
        };
        let addr = |s: &str| Some(s.parse::<SocketAddr>().expect("address"));

        // Full: a cap of one pending setup, held for another address.
        let full =
            std::sync::Arc::new(native::NativeConnectState::new(None).with_acceptor_setup_limit(2));
        let _held = full
            .admit_acceptor_setup(addr("198.51.100.30:1000"))
            .expect("first setup admitted");
        let declines = declines_on_this_thread();
        let ctx = terminus(&full);
        let actions = handle(
            &mut native_relay_state(&peer_at("198.51.100.31:1000"), offer),
            &ctx,
        );
        assert!(actions.accept.is_none(), "no UDP decision without UDP");
        assert!(actions.forward.is_some(), "routed uphill");
        assert_eq!(ctx.should_accept_calls.get(), 0);
        assert_eq!(
            full.pending_acceptor_setups(),
            1,
            "nothing taken for the decline"
        );
        assert_eq!(declines_on_this_thread(), declines + 1);

        // SourceFull: the joiner's IPv4 address already holds its share.
        let crowded = std::sync::Arc::new(native::NativeConnectState::new(None));
        let _held: Vec<_> = (0..native::ACCEPTOR_PENDING_SETUPS_PER_SOURCE as u16)
            .map(|i| {
                crowded
                    .admit_acceptor_setup(addr(&format!("198.51.100.40:{}", 1000 + i)))
                    .expect("within the source's share")
            })
            .collect();
        assert!(
            matches!(
                crowded.admit_acceptor_setup(addr("198.51.100.40:2000")),
                Err(native::SetupAdmissionRefusal::SourceFull)
            ),
            "premise: the joiner's source is at its share, not the node cap"
        );
        let ctx = terminus(&crowded);
        let actions = handle(
            &mut native_relay_state(&peer_at("198.51.100.40:2000"), offer),
            &ctx,
        );
        assert!(actions.accept.is_none());
        assert!(actions.forward.is_some(), "routed uphill");
        assert_eq!(ctx.should_accept_calls.get(), 0);
        assert_eq!(
            crowded.pending_acceptor_setups(),
            native::ACCEPTOR_PENDING_SETUPS_PER_SOURCE
        );
        assert_eq!(declines_on_this_thread(), declines + 2);
    }

    /// Without UDP a private joiner this relay cannot admit a native setup
    /// for is rejected (no other hop may take it), and the decline is what
    /// is counted: the rejection's scope reason is not the cause (#6615).
    /// Runs in a child process.
    #[test]
    fn without_udp_a_declined_private_joiner_is_rejected_and_counted() {
        if !crate::transport::quic::breaker::run_with_no_udp_fallback(
            module_path!(),
            "without_udp_a_declined_private_joiner_is_rejected_and_counted",
        ) {
            return;
        }
        // A private joiner filled in by a relay on this node's LAN: one
        // observed here directly would be held (this node has a transport to
        // it), so no setup would be admitted or declined.
        let mut state = relay_state_with_joiner("192.168.1.5:40000", "192.168.1.10:31337");
        state.request.native_offer = Some(native::NativeOffer::capable(100));
        let ctx = TestRelayContext::new(peer_at(PUBLIC_GATEWAY))
            .native(ready_at_100())
            .admission(Err(native::SetupAdmissionRefusal::Full))
            .next_hop_candidates(vec![peer_at(PUBLIC_PEER), peer_at(LAN_PEER)]);
        let declines = declines_on_this_thread();
        let actions = run_relay(&mut state, &ctx);
        assert!(
            actions.forward.is_none(),
            "a private joiner is never forwarded"
        );
        assert!(actions.accept.is_none(), "no UDP decision without UDP");
        assert_eq!(actions.rejected, Some(RejectReason::JoinerOutOfScope));
        assert_eq!(declines_on_this_thread(), declines + 1);
    }

    /// Without UDP a relay near the target that may accept while it forwards
    /// only forwards when it has no room for the native setup (#6615): the
    /// forward carries the CONNECT to another acceptor, and nothing is decided
    /// `Udp` here. With room some of the same tries accept, so the loop is
    /// not vacuous. Runs in a child process.
    #[test]
    fn without_udp_a_near_terminus_relay_without_room_only_forwards() {
        if !crate::transport::quic::breaker::run_with_no_udp_fallback(
            module_path!(),
            "without_udp_a_near_terminus_relay_without_room_only_forwards",
        ) {
            return;
        }
        let self_loc = make_peer(4000);
        let joiner = make_peer(5000);
        let closer = make_peer(7000);
        let target = self_loc.location().expect("located");
        let offer = Some(native::NativeOffer::capable(100));
        let run = |ctx: &TestRelayContext| {
            let mut accepted = 0;
            for _ in 0..200 {
                let mut state = native_relay_state(&joiner, offer);
                state.request.desired_location = target;
                let actions = handle(&mut state, ctx);
                assert!(
                    actions.forward.is_some(),
                    "always forwards to the closer peer"
                );
                if let Some(accept) = actions.accept {
                    assert_eq!(
                        accept.response.native_decision,
                        Some(native::NativeDecision::Native)
                    );
                    accepted += 1;
                }
            }
            accepted
        };
        for refusal in [
            native::SetupAdmissionRefusal::Full,
            native::SetupAdmissionRefusal::SourceFull,
        ] {
            let declines = declines_on_this_thread();
            let no_room = TestRelayContext::new(self_loc.clone())
                .native(ready_at_100())
                .admission(Err(refusal))
                .next_hop(Some(closer.clone()));
            assert_eq!(run(&no_room), 0, "{refusal:?}: no near-terminus accept");
            assert_eq!(no_room.should_accept_calls.get(), 0, "{refusal:?}");
            assert!(declines_on_this_thread() > declines, "{refusal:?}");
        }
        let room = TestRelayContext::new(self_loc)
            .native(ready_at_100())
            .next_hop(Some(closer));
        assert!(run(&room) > 0, "premise: near-terminus accepts happen");
    }

    /// The "already connected" input is read when this node accepts, not
    /// when the request first arrived: the joiner connects while the request
    /// is forwarded, the forward is rejected, and the local accept that
    /// follows reuses the new transport.
    #[test]
    fn a_transport_made_during_a_reroute_is_reused() {
        let self_loc = make_peer(4000);
        let joiner = make_peer(5000);
        let peer_a = make_peer(6000);
        let ready = native::NativeReadiness {
            ready: true,
            percent: 100,
        };
        let mut state = native_relay_state(&joiner, Some(native::NativeOffer::capable(100)));
        let first = state.handle_request(
            &TestRelayContext::new(self_loc.clone())
                .native(ready)
                .accept(false)
                .uphill_hop(Some(peer_a)),
            &HashMap::new(),
            &mut HashMap::new(),
            &ConnectForwardEstimator::new(),
            Instant::now(),
        );
        assert!(first.forward.is_some(), "forwards while not connected");
        state.forwarded_to = None;
        state.forwarded_at = None;
        let now_connected = TestRelayContext::new(self_loc)
            .native(ready)
            .holds_transport(true);
        assert_eq!(
            accept_once(&mut state, &now_connected)
                .response
                .native_decision,
            Some(native::NativeDecision::Udp)
        );
    }

    /// The offer rides in the stored request: the forwarded copy carries it,
    /// and an accept after a rejected forward still decides on it.
    #[test]
    fn the_offer_survives_a_forward_and_a_retry() {
        let self_loc = make_peer(4000);
        let joiner = make_peer(5000);
        let peer_a = make_peer(6000);
        let offer = Some(native::NativeOffer::capable(0));
        let mut state = native_relay_state(&joiner, offer);
        let ctx_a = TestRelayContext::new(self_loc.clone())
            .accept(false)
            .uphill_hop(Some(peer_a));
        let first = state.handle_request(
            &ctx_a,
            &HashMap::new(),
            &mut HashMap::new(),
            &ConnectForwardEstimator::new(),
            Instant::now(),
        );
        let (_, forwarded) = first.forward.expect("forwards uphill");
        assert_eq!(forwarded.native_offer, offer);
        state.forwarded_to = None;
        state.forwarded_at = None;
        let retry = accept_once(&mut state, &TestRelayContext::new(self_loc));
        assert_eq!(
            retry.response.native_decision,
            Some(native::NativeDecision::Udp)
        );
    }

    /// The `ConnectFailed` branches of the relay driver re-run
    /// `handle_request` on the stored request after marking the failed
    /// acceptor visited. Driven the same way here, with both sides ready at
    /// 100% so a lost or zeroed offer would change the decision: the
    /// re-routed request still carries the offer, and a local accept after
    /// the re-routed attempt fails too decides `Native` on it.
    #[test]
    fn the_offer_survives_connect_failed_reroute_and_local_accept() {
        let self_loc = make_peer(4000);
        let joiner = make_peer(5000);
        let peer_a = make_peer(6000);
        let peer_b = make_peer(7000);
        let offer = Some(native::NativeOffer::capable(100));
        let ready = native::NativeReadiness {
            ready: true,
            percent: 100,
        };
        let mut state = native_relay_state(&joiner, offer);
        let forward = |state: &mut RelayState, hop: &PeerKeyLocation| {
            let ctx = TestRelayContext::new(self_loc.clone())
                .native(ready)
                .accept(false)
                .uphill_hop(Some(hop.clone()));
            let actions = state.handle_request(
                &ctx,
                &HashMap::new(),
                &mut HashMap::new(),
                &ConnectForwardEstimator::new(),
                Instant::now(),
            );
            let (to, forwarded) = actions.forward.expect("forwards uphill");
            assert_eq!(to, *hop);
            forwarded
        };
        // What the driver does on a ConnectFailed it re-routes itself.
        let connect_failed = |state: &mut RelayState, acceptor: &PeerKeyLocation| {
            state
                .request
                .visited
                .mark_visited(acceptor.socket_addr().expect("test peer has an address"));
            state.forwarded_to = None;
            state.forwarded_at = None;
            state.response_forwarded = false;
        };

        assert_eq!(forward(&mut state, &peer_a).native_offer, offer);
        state.response_forwarded = true;
        connect_failed(&mut state, &peer_a);
        assert_eq!(
            forward(&mut state, &peer_b).native_offer,
            offer,
            "the re-routed request carries the offer"
        );
        connect_failed(&mut state, &peer_b);
        let local = accept_once(&mut state, &TestRelayContext::new(self_loc).native(ready));
        assert_eq!(
            local.response.native_decision,
            Some(native::NativeDecision::Native),
            "a local accept after ConnectFailed decides on the stored offer"
        );
    }

    /// Every join request, including a bootstrap join through a gateway, is
    /// built by `prepare_join_request` and carries an offer, at percent 0 in
    /// a bare test (no endpoint up), and each offer is counted.
    #[test]
    fn every_join_request_carries_an_offer() {
        let offers =
            || crate::transport::metrics::NATIVE_OFFERS_ON_THIS_THREAD.with(std::cell::Cell::get);
        let before = offers();
        let own = make_peer(4000);
        let gateway = make_peer(5000);
        let msg = prepare_join_request(
            Transaction::new::<ConnectMsg>(),
            &own,
            &gateway,
            Location::random(),
            3,
            &[],
            native::NativeReadiness::current(),
        );
        let ConnectMsg::Request { payload, .. } = msg else {
            panic!("expected a request, got {msg:?}");
        };
        assert_eq!(payload.native_offer, Some(native::NativeOffer::capable(0)));
        assert_eq!(offers(), before + 1, "the offer is counted");
    }

    #[test]
    fn connect_response_acceptor_starts_with_unknown_address() {
        // Updated from #2207: ConnectResponse.acceptor now starts with Unknown address.
        // The first relay that receives the response fills in the address from the
        // packet source. This is critical for NAT traversal - the acceptor (behind NAT)
        // doesn't know its own external address.
        let self_loc = make_peer(4001);
        let joiner = make_peer(5001);
        let mut state = RelayState {
            upstream_addr: joiner.socket_addr().expect("test peer must have address"),
            request: ConnectRequest {
                desired_location: Location::random(),
                joiner: joiner.clone(),
                ttl: 3,
                visited: VisitedPeers::default(),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        };

        let ctx = TestRelayContext::new(self_loc.clone());
        let recency = HashMap::new();
        let mut forward_attempts = HashMap::new();
        let estimator = ConnectForwardEstimator::new();
        let actions = state.handle_request(
            &ctx,
            &recency,
            &mut forward_attempts,
            &estimator,
            Instant::now(),
        );

        let accept = actions.accept.expect("expected acceptance");

        // Critical invariant: acceptor address must be Unknown initially
        // Relay will fill it in from the packet source address
        assert!(
            accept.response.acceptor.peer_addr.is_unknown(),
            "ConnectResponse.acceptor must have Unknown address for NAT traversal"
        );
        // pub_key should still match
        assert_eq!(
            accept.response.acceptor.pub_key(),
            self_loc.pub_key(),
            "acceptor pub_key should come from self_location"
        );
    }

    #[test]
    fn relay_forwards_when_not_accepting() {
        let self_loc = make_peer(4100);
        let joiner = make_peer(5100);
        let next_hop = make_peer(6100);
        let mut state = RelayState {
            upstream_addr: joiner.socket_addr().expect("test peer must have address"),
            request: ConnectRequest {
                desired_location: Location::random(),
                joiner: joiner.clone(),
                ttl: 2,
                visited: VisitedPeers::default(),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        };

        let ctx = TestRelayContext::new(self_loc)
            .accept(false)
            .next_hop(Some(next_hop.clone()));
        let recency = HashMap::new();
        let mut forward_attempts = HashMap::new();
        let estimator = ConnectForwardEstimator::new();
        let actions = state.handle_request(
            &ctx,
            &recency,
            &mut forward_attempts,
            &estimator,
            Instant::now(),
        );

        assert!(actions.accept.is_none());
        let (forward_to, request) = actions.forward.expect("expected forward");
        assert_eq!(forward_to.pub_key(), next_hop.pub_key());
        assert_eq!(request.ttl, 1);
        // visited now contains SocketAddr (bloom filter check)
        assert!(
            request
                .visited
                .probably_visited(joiner.socket_addr().expect("test peer must have address"))
        );
    }

    /// Test the terminus-only acceptance behavior: relays should NOT accept when they can
    /// forward to a closer peer, even if should_accept() returns true.
    #[test]
    fn relay_does_not_accept_when_not_at_terminus() {
        let self_loc = make_peer(4150);
        let joiner = make_peer(5150);
        let next_hop = make_peer(6150);
        let mut state = RelayState {
            upstream_addr: joiner.socket_addr().expect("test peer must have address"),
            request: ConnectRequest {
                // Use next_hop's location so it's guaranteed closer to the target
                // than self_loc, ensuring the relay is NOT at terminus.
                // Location::random() was flaky — could land near self_loc,
                // triggering near-terminus acceptance. See #3657.
                desired_location: next_hop.location().expect("test peer has location"),
                joiner: joiner.clone(),
                ttl: 3,
                visited: VisitedPeers::default(),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        };

        // should_accept() returns true, but we have a next_hop - so we're NOT at terminus
        let ctx = TestRelayContext::new(self_loc)
            .accept(true) // Relay WANTS to accept
            .next_hop(Some(next_hop.clone())); // But there's a closer peer
        let recency = HashMap::new();
        let mut forward_attempts = HashMap::new();
        let estimator = ConnectForwardEstimator::new();
        let actions = state.handle_request(
            &ctx,
            &recency,
            &mut forward_attempts,
            &estimator,
            Instant::now(),
        );

        // Should NOT accept (not at terminus)
        assert!(
            actions.accept.is_none(),
            "relay should NOT accept when not at terminus, even if should_accept() is true"
        );

        // Should forward to next hop
        let (forward_to, _) = actions
            .forward
            .expect("relay should forward when not at terminus");
        assert_eq!(forward_to.pub_key(), next_hop.pub_key());
    }

    #[test]
    fn relay_emits_observed_address_when_discovering_joiner_addr() {
        // Test the gateway/relay discovering the joiner's external address.
        // The joiner sends ConnectRequest with Unknown address (doesn't know their NAT address).
        // The gateway/relay observes the actual packet source address and sends ObservedAddress back.
        let self_loc = make_peer(4050);
        let joiner_base = make_peer(5050);

        // The joiner's EXTERNAL address as seen by the gateway (from the UDP packet source)
        // This is what the gateway will discover and send back via ObservedAddress
        let external_nat_addr = SocketAddr::new(
            IpAddr::V4(Ipv4Addr::new(203, 0, 113, 10)),
            joiner_base
                .socket_addr()
                .expect("test peer must have address")
                .port(),
        );

        // Create joiner with UNKNOWN address - the joiner doesn't know their external NAT address
        let joiner_with_unknown_addr =
            PeerKeyLocation::with_unknown_addr(joiner_base.pub_key().clone());

        let mut state = RelayState {
            // upstream_addr is the ACTUAL source address from the transport layer
            // This is the joiner's external NAT address as seen by the gateway
            upstream_addr: external_nat_addr,
            request: ConnectRequest {
                desired_location: Location::random(),
                // Joiner has Unknown address in the request
                joiner: joiner_with_unknown_addr.clone(),
                ttl: 3,
                visited: VisitedPeers::default(),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        };

        let ctx = TestRelayContext::new(self_loc);
        let recency = HashMap::new();
        let mut forward_attempts = HashMap::new();
        let estimator = ConnectForwardEstimator::new();
        let actions = state.handle_request(
            &ctx,
            &recency,
            &mut forward_attempts,
            &estimator,
            Instant::now(),
        );

        // Gateway should emit ObservedAddress since it discovered the joiner's external address
        let (target, addr) = actions.observed_address.expect(
            "gateway should emit ObservedAddress when discovering joiner's external address",
        );

        // The address in ObservedAddress should be the external NAT address
        assert_eq!(addr, external_nat_addr);

        // The target should have the discovered address
        assert_eq!(
            target.socket_addr().expect("target must have address"),
            external_nat_addr
        );

        // The request's joiner should be updated with the discovered address
        assert_eq!(
            state
                .request
                .joiner
                .socket_addr()
                .expect("joiner must have address after discovery"),
            external_nat_addr
        );
    }

    #[test]
    fn relay_does_not_emit_observed_address_when_joiner_addr_already_known() {
        // Test that ObservedAddress is NOT emitted when the joiner already has a known address.
        // This happens for non-first hops in the routing path.
        let self_loc = make_peer(4051);
        let joiner_base = make_peer(5051);
        let known_addr = SocketAddr::new(
            IpAddr::V4(Ipv4Addr::new(203, 0, 113, 11)),
            joiner_base
                .socket_addr()
                .expect("test peer must have address")
                .port(),
        );

        // Joiner already has a Known address (filled in by the gateway/first hop)
        let joiner_with_known_addr =
            PeerKeyLocation::new(joiner_base.pub_key().clone(), known_addr);

        let mut state = RelayState {
            upstream_addr: known_addr,
            request: ConnectRequest {
                desired_location: Location::random(),
                joiner: joiner_with_known_addr.clone(),
                ttl: 3,
                visited: VisitedPeers::default(),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        };

        let ctx = TestRelayContext::new(self_loc);
        let recency = HashMap::new();
        let mut forward_attempts = HashMap::new();
        let estimator = ConnectForwardEstimator::new();
        let actions = state.handle_request(
            &ctx,
            &recency,
            &mut forward_attempts,
            &estimator,
            Instant::now(),
        );

        // Should NOT emit ObservedAddress since the address was already known
        assert!(
            actions.observed_address.is_none(),
            "non-first hop should NOT emit ObservedAddress when joiner addr already known"
        );
    }

    #[test]
    fn joiner_tracks_acceptance() {
        let acceptor = make_peer(7000);
        let mut state = JoinerState {
            target_connections: 1,
            observed_address: None,
            accepted: HashSet::new(),
            last_progress: Instant::now(),
            started_without_address: true,
        };

        let response = ConnectResponse {
            acceptor: acceptor.clone(),
            native_decision: None,
        };
        let result = state.register_acceptance(&response, Instant::now());
        assert!(result.satisfied);
        let new = result.new_acceptor.expect("expected new acceptor");
        assert_eq!(new.peer.pub_key(), acceptor.pub_key());
    }

    #[test]
    fn init_join_request_initializes_state() {
        let target = make_peer(7200);
        let desired = Location::random();
        let ttl = 5;
        let own = make_peer(7300);
        let (tx, op, msg) = ConnectOp::initiate_join_request(
            own.clone(),
            target.clone(),
            desired,
            ttl,
            2,
            Arc::new(RwLock::new(ConnectForwardEstimator::new())),
            &[],
        );

        match msg {
            ConnectMsg::Request { payload, .. } => {
                assert_eq!(payload.desired_location, desired);
                assert_eq!(payload.ttl, ttl);
                // visited is now a bloom filter, not PeerKeyLocation
                // Restore hash keys to check (simulating what relay does)
                let visited = payload.visited.with_transaction(&tx);
                if let Some(own_addr) = own.socket_addr() {
                    assert!(visited.probably_visited(own_addr));
                }
                if let Some(target_addr) = target.socket_addr() {
                    assert!(visited.probably_visited(target_addr));
                }
            }
            other @ ConnectMsg::Response { .. }
            | other @ ConnectMsg::ObservedAddress { .. }
            | other @ ConnectMsg::Rejected { .. }
            | other @ ConnectMsg::ConnectFailed { .. } => panic!("unexpected message: {other:?}"),
        }

        assert!(matches!(
            op.state,
            Some(ConnectState::WaitingForResponses(_))
        ));
    }

    #[test]
    fn multi_hop_forward_path_tracks_ttl_and_visited_peers() {
        let joiner = make_peer(8100);
        let relay_a = make_peer(8200);
        let relay_b = make_peer(8300);

        let joiner_addr = joiner.socket_addr().expect("test peer must have address");
        let tx = Transaction::new::<ConnectMsg>();

        // Create bloom filter with joiner's address marked
        let mut visited = VisitedPeers::new(&tx);
        visited.mark_visited(joiner_addr);

        let request = ConnectRequest {
            desired_location: Location::random(),
            joiner: joiner.clone(),
            ttl: 3,
            visited,
            uphill_budget: DEFAULT_UPHILL_BUDGET,
            native_offer: None,
        };

        let mut relay_op = ConnectOp::new_relay(
            tx,
            joiner_addr,
            request.clone(),
            Arc::new(RwLock::new(ConnectForwardEstimator::new())),
        );
        let ctx = TestRelayContext::new(relay_a.clone())
            .accept(false)
            .next_hop(Some(relay_b.clone()));
        let estimator = ConnectForwardEstimator::new();
        let actions = relay_op.handle_request(
            &ctx,
            joiner_addr,
            request.clone(),
            &estimator,
            Instant::now(),
        );

        let (forward_target, forward_request) = actions
            .forward
            .expect("relay should forward when it declines to accept");
        assert_eq!(forward_target.pub_key(), relay_b.pub_key());
        assert_eq!(forward_request.ttl, 2);
        let relay_a_addr = relay_a.socket_addr().expect("test peer must have address");
        assert!(
            forward_request.visited.probably_visited(relay_a_addr),
            "forwarded request should record intermediate relay's address"
        );

        // Second hop should accept and notify the joiner.
        let mut accepting_relay = ConnectOp::new_relay(
            tx,
            relay_a_addr,
            forward_request.clone(),
            Arc::new(RwLock::new(ConnectForwardEstimator::new())),
        );
        let ctx_accept = TestRelayContext::new(relay_b.clone());
        let estimator = ConnectForwardEstimator::new();
        let accept_actions = accepting_relay.handle_request(
            &ctx_accept,
            relay_a_addr,
            forward_request,
            &estimator,
            Instant::now(),
        );

        let accept = accept_actions
            .accept
            .expect("second relay should accept when policy allows");
        // Compare pub_key since acceptor's address is intentionally Unknown (NAT scenario)
        assert_eq!(accept.response.acceptor.pub_key(), relay_b.pub_key());
        assert_eq!(accept.joiner.pub_key(), joiner.pub_key());
    }

    /// Regression test for issue #2141: expect_connection_from must have the joiner's
    /// observed external address for NAT hole-punching to work.
    #[test]
    fn connect_expect_connection_uses_observed_address() {
        // Joiner behind NAT: original creation used private address, but the network bridge
        // fills in the observed public address from the packet source.
        let private_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 100)), 9000);
        let keypair = TransportKeypair::new();
        let joiner_original = PeerKeyLocation::new(keypair.public().clone(), private_addr);

        // Gateway observes joiner's public/external address and fills it into joiner.peer_addr
        let observed_public_addr =
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 50)), 9000);
        let joiner_with_observed_addr =
            PeerKeyLocation::new(keypair.public().clone(), observed_public_addr);

        let relay = make_peer(5000);

        let mut state = RelayState {
            upstream_addr: private_addr, // The address we received the request from
            request: ConnectRequest {
                desired_location: Location::random(),
                joiner: joiner_with_observed_addr.clone(),
                ttl: 3,
                visited: VisitedPeers::default(),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        };

        let ctx = TestRelayContext::new(relay.clone());
        let recency = HashMap::new();
        let mut forward_attempts = HashMap::new();
        let estimator = ConnectForwardEstimator::new();
        let actions = state.handle_request(
            &ctx,
            &recency,
            &mut forward_attempts,
            &estimator,
            Instant::now(),
        );

        // Verify acceptance was issued and joiner carries the observed public
        // address (so the acceptor can hole-punch to the correct address).
        let accept = actions
            .accept
            .expect("expect_connection_from should be set when accepting");
        assert_eq!(
            accept
                .joiner
                .socket_addr()
                .expect("expect_connection_from must have address"),
            observed_public_addr,
            "expect_connection_from must use observed external address ({}) not private address ({})",
            observed_public_addr,
            private_addr
        );

        // Double-check: the original joiner had the private address
        assert_eq!(
            joiner_original
                .socket_addr()
                .expect("original joiner must have address"),
            private_addr,
            "original joiner should have private address"
        );
    }

    // Note: The SkipListWithSelf test has been removed as it now requires a ConnectionManager
    // to look up peers by address. The skip list behavior is tested via integration tests
    // and the self-exclusion logic is straightforward.

    /// Regression test: ConnectResponse acceptor must have Unknown address initially.
    /// The relay that first receives the response fills in the acceptor's address from
    /// the packet source. This is critical for NAT traversal - the acceptor (behind NAT)
    /// doesn't know its own external address.
    ///
    /// Bug scenario this prevents:
    /// 1. Peer1 (behind NAT at 192.168.1.x) accepts joiner and creates ConnectResponse
    /// 2. If acceptor uses self_location(), it has 127.0.0.1 or private IP
    /// 3. Joiner receives response with wrong address, can't connect back
    /// 4. NAT hole-punching fails - joiner sends to wrong address
    ///
    /// Correct behavior:
    /// 1. Peer1 creates ConnectResponse with acceptor.peer_addr = Unknown
    /// 2. First relay receives response, fills in acceptor address from UDP source
    /// 3. Joiner receives response with correct external address
    /// 4. NAT hole-punching works - both peers have each other's external addresses
    #[test]
    fn connect_response_acceptor_has_unknown_address() {
        let joiner = make_peer(9100);
        let acceptor_peer = make_peer(9200);

        let joiner_addr = joiner.socket_addr().expect("test peer must have address");
        let tx = Transaction::new::<ConnectMsg>();

        // Create bloom filter with joiner's address marked
        let mut visited = VisitedPeers::new(&tx);
        visited.mark_visited(joiner_addr);

        let request = ConnectRequest {
            desired_location: Location::random(),
            joiner: joiner.clone(),
            ttl: 3,
            visited,
            uphill_budget: DEFAULT_UPHILL_BUDGET,
            native_offer: None,
        };

        let mut relay_op = ConnectOp::new_relay(
            tx,
            joiner_addr,
            request.clone(),
            Arc::new(RwLock::new(ConnectForwardEstimator::new())),
        );

        // Acceptor context - this peer will accept the joiner
        let ctx = TestRelayContext::new(acceptor_peer.clone());
        let estimator = ConnectForwardEstimator::new();
        let actions = relay_op.handle_request(
            &ctx,
            joiner_addr,
            request.clone(),
            &estimator,
            Instant::now(),
        );

        // Verify acceptance was issued
        let accept = actions
            .accept
            .expect("acceptor should issue ConnectResponse");

        // CRITICAL: acceptor's address must be Unknown, not the acceptor's local address
        assert!(
            accept.response.acceptor.peer_addr.is_unknown(),
            "acceptor address should be Unknown for NAT traversal. Got: {:?}",
            accept.response.acceptor.peer_addr
        );

        // The pub_key should be set correctly
        assert_eq!(
            accept.response.acceptor.pub_key(),
            acceptor_peer.pub_key(),
            "acceptor pub_key should match"
        );
    }

    /// Test that a relay does NOT accept after it has already forwarded, even on retry.
    ///
    /// This tests the "double-accept vulnerability" fix: once we commit to forwarding,
    /// we should NOT accept on subsequent handle_request() calls, even if is_terminus
    /// becomes true (because we already forwarded, so select_next_hop returns None).
    ///
    /// Bug scenario this prevents:
    /// 1. First handle_request(): We forward to next_hop, set forwarded_to = Some(...)
    /// 2. Second handle_request(): can_forward = false (already forwarded), so next_hop = None
    /// 3. is_terminus = true (because next_hop.is_none())
    /// 4. BUG: Without the fix, we would accept (is_terminus && !accepted_locally && should_accept)
    /// 5. This violates the "accept OR forward, not both" invariant
    #[test]
    fn relay_does_not_accept_after_forwarding_on_retry() {
        let self_loc = make_peer(4200);
        let joiner = make_peer(5200);
        let next_hop = make_peer(6200);

        // Pin the invariant the fix relies on: `desired_location` must be
        // far enough from `self_loc` that the near-terminus probabilistic
        // accept branch (line ~624: `d < NEAR_TERMINUS_DISTANCE`) is
        // statically unreachable. Using `next_hop`'s location makes this
        // deterministic — but only because `make_peer` derives location
        // from the loopback port. If port choices, `Location::from_address`,
        // or `NEAR_TERMINUS_DISTANCE` ever change such that the gap shrinks,
        // fail loudly here rather than silently re-flake. See #3944.
        let target_loc = next_hop.location().expect("test peer has location");
        let self_to_target = self_loc
            .location()
            .expect("test peer has location")
            .distance(target_loc)
            .as_f64();
        assert!(
            self_to_target > NEAR_TERMINUS_DISTANCE,
            "test invariant: self_loc must be > NEAR_TERMINUS_DISTANCE ({NEAR_TERMINUS_DISTANCE}) from desired_location, got {self_to_target}"
        );

        let mut state = RelayState {
            upstream_addr: joiner.socket_addr().expect("test peer must have address"),
            request: ConnectRequest {
                desired_location: target_loc,
                joiner: joiner.clone(),
                ttl: 3,
                visited: VisitedPeers::default(),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        };

        // First call: should forward (next_hop available)
        let ctx = TestRelayContext::new(self_loc.clone())
            .accept(true) // would accept if at terminus
            .next_hop(Some(next_hop.clone()));
        let recency = HashMap::new();
        let mut forward_attempts = HashMap::new();
        let estimator = ConnectForwardEstimator::new();

        let actions1 = state.handle_request(
            &ctx,
            &recency,
            &mut forward_attempts,
            &estimator,
            Instant::now(),
        );

        // Verify we forwarded, not accepted
        assert!(
            actions1.accept.is_none(),
            "first call should forward, not accept"
        );
        assert!(
            actions1.forward.is_some(),
            "first call should produce a forward action"
        );
        assert!(
            state.forwarded_to.is_some(),
            "forwarded_to should be set after forwarding"
        );

        // Second call: simulate retry after forwarding
        // Now select_next_hop returns None (no next hop), so is_terminus = true
        // But we've already forwarded, so we should NOT accept
        let ctx_retry = TestRelayContext::new(self_loc)
            .accept(true) // would accept if allowed
            .next_hop(None); // no next hop available anymore

        let actions2 = state.handle_request(
            &ctx_retry,
            &recency,
            &mut forward_attempts,
            &estimator,
            Instant::now(),
        );

        // CRITICAL: Should NOT accept (we already forwarded)
        assert!(
            actions2.accept.is_none(),
            "second call should NOT accept even though is_terminus=true (already forwarded)"
        );

        // Should NOT forward again either (already forwarded)
        assert!(
            actions2.forward.is_none(),
            "second call should not forward again"
        );
    }

    /// Regression for #3944: directly exercises the "already forwarded → don't
    /// accept" guard at the terminus-acceptance check without going through the
    /// forwarding path first. The companion test
    /// `relay_does_not_accept_after_forwarding_on_retry` was previously flaky
    /// because its first call exercised near-terminus probabilistic acceptance
    /// (driven by `GlobalRng`) before `forwarded_to` was set, sometimes
    /// triggering acceptance regardless of the post-forward guard.
    ///
    /// This test sets `forwarded_to` and `forwarded_at` in the initial
    /// `RelayState` so the only path under test is the terminus-acceptance
    /// gate, which is fully deterministic. It would have failed before the
    /// fix at `is_terminus && !self.accepted_locally && self.forwarded_to.is_none()`
    /// was introduced, and is unaffected by RNG state.
    #[test]
    fn relay_with_forwarded_state_rejects_acceptance_at_terminus() {
        let self_loc = make_peer(4250);
        let joiner = make_peer(5250);
        let prior_next_hop = make_peer(6250);

        let mut state = RelayState {
            upstream_addr: joiner.socket_addr().expect("test peer must have address"),
            request: ConnectRequest {
                desired_location: prior_next_hop.location().expect("test peer has location"),
                joiner: joiner.clone(),
                ttl: 3,
                visited: VisitedPeers::default(),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            // Simulate a prior forward that completed: the operation has
            // already committed to a path and must not also accept locally.
            forwarded_to: Some(prior_next_hop),
            forwarded_at: Some(Instant::now()),
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        };

        // Terminus (next_hop=None) with should_accept=true — every condition
        // that would normally green-light acceptance is in place EXCEPT the
        // forwarded_to guard.
        let ctx = TestRelayContext::new(self_loc).accept(true).next_hop(None);
        let recency = HashMap::new();
        let mut forward_attempts = HashMap::new();
        let estimator = ConnectForwardEstimator::new();

        let actions = state.handle_request(
            &ctx,
            &recency,
            &mut forward_attempts,
            &estimator,
            Instant::now(),
        );

        assert!(
            actions.accept.is_none(),
            "relay must not accept once forwarded_to is set, even at terminus"
        );
        assert!(
            actions.forward.is_none(),
            "relay must not forward again when forwarded_to is already set"
        );
    }

    /// Regression: when a relay op is re-entered for the same transaction with a
    /// freshly deserialized `ConnectRequest`, `ConnectOp::handle_request` must restore
    /// the `VisitedPeers` bloom filter's transaction-derived hash keys before using
    /// the new request as relay state. `VisitedPeers::hash_keys` is `#[serde(skip)]`,
    /// so an incoming request has zeroed hash keys. `ConnectOp::new_relay` re-keys
    /// correctly, but the `handle_request` re-entry path at connect.rs used to assign
    /// the incoming request directly to `state.request` without re-keying. Subsequent
    /// `mark_visited`/`probably_visited` calls then ran against zero hash keys and
    /// silently corrupted the bloom, producing a CONNECT forwarding loop at scale
    /// (observed in 50-node CI simulations as non-monotonic visited set-bit
    /// oscillation on a single transaction).
    #[test]
    fn regression_visited_hash_keys_preserved_across_reentry() {
        let self_loc = make_peer(4800);
        let upstream = make_peer(4801);
        let joiner = make_peer(4802);
        let marked_peer = make_peer(4803);

        let tx = Transaction::new::<ConnectMsg>();

        // Build an initial ConnectRequest as it would look when first arriving over
        // the wire: bloom has been keyed (with_transaction) and a peer has been marked.
        let mut visited = VisitedPeers::new(&tx);
        let marked_addr = marked_peer
            .socket_addr()
            .expect("test peer must have address");
        visited.mark_visited(marked_addr);
        assert!(
            visited.probably_visited(marked_addr),
            "precondition: marked peer must be detectable before the wire round-trip"
        );

        let request = ConnectRequest {
            desired_location: Location::random(),
            joiner: joiner.clone(),
            ttl: 3,
            visited,
            uphill_budget: DEFAULT_UPHILL_BUDGET,
            native_offer: None,
        };

        // Create the relay op as `new_relay` would on first receipt.
        let estimator_arc = Arc::new(RwLock::new(ConnectForwardEstimator::new()));
        let mut op = ConnectOp::new_relay(
            tx,
            upstream.socket_addr().expect("test peer must have address"),
            request.clone(),
            estimator_arc,
        );

        // Simulate the request making another hop and re-entering this relay: it
        // crosses the wire, so serde round-trips through `bincode`, which zeros out
        // `VisitedPeers::hash_keys` (marked `#[serde(skip)]`).
        let wire_bytes = bincode::serialize(&request).expect("serialize ConnectRequest");
        let reentered: ConnectRequest =
            bincode::deserialize(&wire_bytes).expect("deserialize ConnectRequest");

        // Sanity: the freshly deserialized bloom has zeroed hash keys, so the
        // previously-marked peer is NOT detectable through it directly.
        assert!(
            !reentered.visited.probably_visited(marked_addr),
            "sanity: deserialized bloom must fail to detect marked peer without re-keying (hash_keys are #[serde(skip)])"
        );

        // Re-enter `ConnectOp::handle_request` with the deserialized request. We do
        // NOT want the relay to take any meaningful action (forward/accept); all we
        // care about is that `state.request.visited` ends up with the correct hash
        // keys restored so subsequent visited-set operations behave correctly.
        let ctx = TestRelayContext::new(self_loc.clone())
            .accept(false)
            .next_hop(None);
        let estimator = ConnectForwardEstimator::new();
        let _actions = op.handle_request(
            &ctx,
            upstream.socket_addr().expect("test peer must have address"),
            reentered,
            &estimator,
            Instant::now(),
        );

        // After the re-entry, the relay state's bloom must still correctly detect the
        // originally-marked peer. Without the fix, hash_keys are (0, 0) and the bits
        // set during the initial mark hash to entirely different indices, so this
        // check fails — evidencing bloom corruption.
        match op.state.as_ref() {
            Some(ConnectState::Relaying(state)) => {
                assert!(
                    state.request.visited.probably_visited(marked_addr),
                    "bloom corruption after re-entry: previously-marked peer no longer detected. \
                     VisitedPeers::hash_keys were not restored via with_transaction() when \
                     assigning the deserialized request to state.request."
                );
            }
            other => panic!("expected Relaying state after handle_request, got {other:?}"),
        }
    }

    /// Test that greedy routing excludes peers farther from target than ourselves.
    /// This is tested indirectly through the terminus behavior - if we have no closer
    /// peers, we should be at terminus.
    #[test]
    fn terminus_reached_when_no_closer_peers() {
        let self_loc = make_peer(4300);
        let joiner = make_peer(5300);

        let mut state = RelayState {
            upstream_addr: joiner.socket_addr().expect("test peer must have address"),
            request: ConnectRequest {
                desired_location: Location::random(),
                joiner: joiner.clone(),
                ttl: 3,
                visited: VisitedPeers::default(),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        };

        // No next hop available (we're at terminus)
        let ctx = TestRelayContext::new(self_loc).accept(true).next_hop(None); // No closer peers

        let recency = HashMap::new();
        let mut forward_attempts = HashMap::new();
        let estimator = ConnectForwardEstimator::new();

        let actions = state.handle_request(
            &ctx,
            &recency,
            &mut forward_attempts,
            &estimator,
            Instant::now(),
        );

        // Should accept because we're at terminus
        assert!(
            actions.accept.is_some(),
            "should accept at terminus (no closer peers)"
        );

        // Should not forward
        assert!(actions.forward.is_none(), "should not forward at terminus");
    }

    /// Test TTL exhaustion: when TTL reaches 0, we can't forward even if next_hop exists.
    /// This should result in terminus behavior.
    #[test]
    fn ttl_zero_prevents_forwarding() {
        let self_loc = make_peer(4400);
        let joiner = make_peer(5400);
        let next_hop = make_peer(6400);

        let mut state = RelayState {
            upstream_addr: joiner.socket_addr().expect("test peer must have address"),
            request: ConnectRequest {
                desired_location: Location::random(),
                joiner: joiner.clone(),
                ttl: 0, // TTL exhausted
                visited: VisitedPeers::default(),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        };

        // Next hop exists, but TTL is 0
        let ctx = TestRelayContext::new(self_loc)
            .accept(true)
            .next_hop(Some(next_hop)); // Would forward if TTL > 0

        let recency = HashMap::new();
        let mut forward_attempts = HashMap::new();
        let estimator = ConnectForwardEstimator::new();

        let actions = state.handle_request(
            &ctx,
            &recency,
            &mut forward_attempts,
            &estimator,
            Instant::now(),
        );

        // Should NOT forward (TTL = 0)
        assert!(
            actions.forward.is_none(),
            "should not forward when TTL is 0"
        );

        // Should accept (at terminus due to TTL exhaustion)
        assert!(
            actions.accept.is_some(),
            "should accept at terminus (TTL exhausted)"
        );
    }

    /// Regression test for issue #2420: When at terminus but should_accept() returns false,
    /// the request should route uphill (away from target) instead of being silently dropped.
    ///
    /// Bug scenario this prevents:
    /// 1. Peer 20 sends ConnectRequest targeting location 0.226
    /// 2. Gateway is at terminus (closest to target)
    /// 3. Gateway at capacity, should_accept() returns false
    /// 4. BUG: Request dropped silently, Peer 20 remains isolated for ~10 minutes
    ///
    /// Correct behavior:
    /// 1-3. Same as above
    /// 4. Gateway routes uphill (farther from target) to give other peers a chance to accept
    #[test]
    fn uphill_routing_when_at_terminus_but_cannot_accept() {
        let self_loc = make_peer(4500);
        let joiner = make_peer(5500);
        let uphill_peer = make_peer(6500);

        let mut state = RelayState {
            upstream_addr: joiner.socket_addr().expect("test peer must have address"),
            request: ConnectRequest {
                desired_location: Location::random(),
                joiner: joiner.clone(),
                ttl: 3,
                visited: VisitedPeers::default(),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        };

        // At terminus (no next_hop), cannot accept, but uphill_hop available
        let ctx = TestRelayContext::new(self_loc)
            .accept(false) // Cannot accept (at capacity)
            .next_hop(None) // At terminus - no closer peer
            .uphill_hop(Some(uphill_peer.clone())); // But there's an uphill peer

        let recency = HashMap::new();
        let mut forward_attempts = HashMap::new();
        let estimator = ConnectForwardEstimator::new();

        let actions = state.handle_request(
            &ctx,
            &recency,
            &mut forward_attempts,
            &estimator,
            Instant::now(),
        );

        // Should NOT accept (should_accept returned false)
        assert!(
            actions.accept.is_none(),
            "should not accept when should_accept() returns false"
        );

        // CRITICAL: Should forward uphill instead of dropping
        let (forward_to, request) = actions
            .forward
            .expect("should route uphill when at terminus but cannot accept");
        assert_eq!(forward_to.pub_key(), uphill_peer.pub_key());
        assert_eq!(
            request.ttl, 2,
            "TTL should be decremented by 1 only (no extra burn): 3 - 1 = 2"
        );
        assert_eq!(
            request.uphill_budget,
            DEFAULT_UPHILL_BUDGET - 1,
            "uphill_budget should be decremented by 1 on uphill forward"
        );

        // forwarded_to should be set
        assert!(
            state.forwarded_to.is_some(),
            "forwarded_to should be set after uphill routing"
        );
    }

    /// Test that no forwarding happens when at terminus, cannot accept, and no uphill peers available.
    #[test]
    fn no_forward_when_at_terminus_cannot_accept_and_no_uphill_peers() {
        let self_loc = make_peer(4600);
        let joiner = make_peer(5600);

        let mut state = RelayState {
            upstream_addr: joiner.socket_addr().expect("test peer must have address"),
            request: ConnectRequest {
                desired_location: Location::random(),
                joiner: joiner.clone(),
                ttl: 3,
                visited: VisitedPeers::default(),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        };

        // At terminus, cannot accept, no uphill peers
        let ctx = TestRelayContext::new(self_loc)
            .accept(false) // Cannot accept
            .next_hop(None) // At terminus
            .uphill_hop(None); // No uphill peers either

        let recency = HashMap::new();
        let mut forward_attempts = HashMap::new();
        let estimator = ConnectForwardEstimator::new();

        let actions = state.handle_request(
            &ctx,
            &recency,
            &mut forward_attempts,
            &estimator,
            Instant::now(),
        );

        // Should NOT accept
        assert!(
            actions.accept.is_none(),
            "should not accept when should_accept() returns false"
        );

        // Should NOT forward (no uphill peers available)
        assert!(
            actions.forward.is_none(),
            "should not forward when no uphill peers available"
        );
    }

    /// Test that uphill routing doesn't happen when TTL is exhausted.
    #[test]
    fn no_uphill_routing_when_ttl_exhausted() {
        let self_loc = make_peer(4700);
        let joiner = make_peer(5700);
        let uphill_peer = make_peer(6700);

        let mut state = RelayState {
            upstream_addr: joiner.socket_addr().expect("test peer must have address"),
            request: ConnectRequest {
                desired_location: Location::random(),
                joiner: joiner.clone(),
                ttl: 0, // TTL exhausted
                visited: VisitedPeers::default(),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        };

        // At terminus, cannot accept, uphill peer exists but TTL is 0
        let ctx = TestRelayContext::new(self_loc)
            .accept(false) // Cannot accept
            .next_hop(None) // At terminus
            .uphill_hop(Some(uphill_peer)); // Uphill peer exists

        let recency = HashMap::new();
        let mut forward_attempts = HashMap::new();
        let estimator = ConnectForwardEstimator::new();

        let actions = state.handle_request(
            &ctx,
            &recency,
            &mut forward_attempts,
            &estimator,
            Instant::now(),
        );

        // Should NOT accept
        assert!(
            actions.accept.is_none(),
            "should not accept when should_accept() returns false"
        );

        // Should NOT forward (TTL exhausted)
        assert!(
            actions.forward.is_none(),
            "should not forward uphill when TTL is exhausted"
        );
    }

    #[test]
    fn no_uphill_routing_when_budget_exhausted() {
        let self_loc = make_peer(4750);
        let joiner = make_peer(5750);
        let uphill_peer = make_peer(6750);

        let mut state = RelayState {
            upstream_addr: joiner.socket_addr().expect("test peer must have address"),
            request: ConnectRequest {
                desired_location: Location::random(),
                joiner: joiner.clone(),
                ttl: 5, // TTL is fine
                visited: VisitedPeers::default(),
                uphill_budget: 0, // Budget exhausted
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        };

        let ctx = TestRelayContext::new(self_loc)
            .accept(false)
            .next_hop(None)
            .uphill_hop(Some(uphill_peer));

        let recency = HashMap::new();
        let mut forward_attempts = HashMap::new();
        let estimator = ConnectForwardEstimator::new();

        let actions = state.handle_request(
            &ctx,
            &recency,
            &mut forward_attempts,
            &estimator,
            Instant::now(),
        );

        assert!(
            actions.accept.is_none(),
            "should not accept when should_accept() returns false"
        );
        assert!(
            actions.forward.is_none(),
            "should not forward uphill when budget is exhausted"
        );
        assert_eq!(
            actions.rejected,
            Some(RejectReason::UphillBudgetExhausted),
            "should reject with the budget-exhausted cause when budget is exhausted"
        );
    }

    // NOTE: A test for joiner_known = None was considered, but this edge case cannot
    // actually occur in normal operation. The handle_request function automatically fills
    // in the joiner's address from upstream_addr if it's unknown (lines 385-390):
    //
    //   if self.request.joiner.peer_addr.is_unknown() {
    //       self.request.joiner.set_addr(self.upstream_addr);
    //   }
    //
    // The joiner_known = None check (line 462-475) is purely defensive - it handles the
    // theoretical case where the address somehow doesn't get filled in, but this cannot
    // be triggered in practice since the first relay always fills it in.

    // =============================================================================
    // Bloom Filter (VisitedPeers) Regression Tests
    // These tests ensure the bloom filter implementation correctly tracks visited
    // peers during the connect operation, preventing routing loops.
    // =============================================================================

    /// Test that VisitedPeers correctly tracks visited addresses.
    /// Regression test for issue #2421: Connect operation should use bloom filter.
    #[test]
    fn test_visited_peers_tracks_addresses() {
        let tx = Transaction::new::<ConnectMsg>();
        let mut visited = VisitedPeers::new(&tx);

        let addr1: SocketAddr = "127.0.0.1:8001".parse().unwrap();
        let addr2: SocketAddr = "127.0.0.1:8002".parse().unwrap();
        let addr3: SocketAddr = "127.0.0.1:8003".parse().unwrap();

        // Initially no addresses are visited
        assert!(!visited.probably_visited(addr1));
        assert!(!visited.probably_visited(addr2));
        assert!(!visited.probably_visited(addr3));

        // Mark addresses as visited
        visited.mark_visited(addr1);
        visited.mark_visited(addr2);

        // Visited addresses should be detected
        assert!(visited.probably_visited(addr1));
        assert!(visited.probably_visited(addr2));
        // Unvisited address should not be detected (with high probability)
        assert!(!visited.probably_visited(addr3));
    }

    /// Test that VisitedPeers hash keys are correctly restored after deserialization.
    /// Regression test for issue #2421: Hash keys must be restored using with_transaction().
    #[test]
    fn test_visited_peers_hash_key_restoration() {
        let tx = Transaction::new::<ConnectMsg>();
        let mut original = VisitedPeers::new(&tx);

        let addr: SocketAddr = "192.168.1.1:9000".parse().unwrap();
        original.mark_visited(addr);

        // Simulate serialization/deserialization using bincode (same as network)
        let serialized = bincode::serialize(&original).unwrap();
        let mut restored: VisitedPeers = bincode::deserialize(&serialized).unwrap();

        // Before restoring hash keys, the check may fail due to zeroed hash keys
        // (This is implementation-specific - hash_keys are skipped during serialization)

        // After restoration with transaction, the address should be detected
        restored = restored.with_transaction(&tx);
        assert!(
            restored.probably_visited(addr),
            "visited address should be detected after hash key restoration"
        );
    }

    /// Test that bloom filter is properly initialized in initiate_join_request.
    /// Regression test for issue #2421: Joiner should initialize bloom filter with tx.
    #[test]
    fn test_initiate_join_request_uses_bloom_filter() {
        let own = make_peer(8001);
        let target = make_peer(8002);
        let desired_location = Location::try_from(0.5).unwrap();
        let estimator = Arc::new(RwLock::new(ConnectForwardEstimator::new()));

        let (tx, _op, msg) = ConnectOp::initiate_join_request(
            own.clone(),
            target.clone(),
            desired_location,
            10,
            3,
            estimator,
            &[],
        );

        // Extract the request from the message
        let request = match msg {
            ConnectMsg::Request { payload, .. } => payload,
            ConnectMsg::Response { .. }
            | ConnectMsg::ObservedAddress { .. }
            | ConnectMsg::Rejected { .. }
            | ConnectMsg::ConnectFailed { .. } => panic!("Expected ConnectMsg::Request"),
        };

        // Restore hash keys to check (simulating what relay does)
        let visited = request.visited.with_transaction(&tx);

        // Own address and target address should be marked as visited
        if let Some(own_addr) = own.socket_addr() {
            assert!(
                visited.probably_visited(own_addr),
                "own address should be marked visited in initial request"
            );
        }
        if let Some(target_addr) = target.socket_addr() {
            assert!(
                visited.probably_visited(target_addr),
                "target address should be marked visited in initial request"
            );
        }
    }

    /// Test that SkipListWithSelf correctly uses bloom filter for visited detection.
    /// Regression test for issue #2421: Skip list should use probably_visited.
    #[test]
    fn test_skip_list_with_bloom_filter() {
        let tx = Transaction::new::<ConnectMsg>();
        let mut visited = VisitedPeers::new(&tx);

        let visited_addr: SocketAddr = "10.0.0.1:5000".parse().unwrap();
        let self_addr: SocketAddr = "10.0.0.2:5000".parse().unwrap();
        let other_addr: SocketAddr = "10.0.0.3:5000".parse().unwrap();

        visited.mark_visited(visited_addr);

        let skip = SkipListWithSelf {
            visited: &visited,
            self_addr: Some(self_addr),
        };

        // Should skip visited addresses
        assert!(
            skip.has_element(visited_addr),
            "visited address should be in skip list"
        );
        // Should skip self address
        assert!(
            skip.has_element(self_addr),
            "self address should be in skip list"
        );
        // Should not skip other addresses
        assert!(
            !skip.has_element(other_addr),
            "unvisited address should not be in skip list"
        );
    }

    // ============ Rejection flag tests ============

    #[test]
    fn relay_rejects_when_no_uphill_peers_available() {
        // At terminus, cannot accept, no uphill peers → rejected = true
        let self_loc = make_peer(4000);
        let joiner = make_peer(5000);
        let mut state = RelayState {
            upstream_addr: joiner.socket_addr().expect("test peer must have address"),
            request: ConnectRequest {
                desired_location: Location::random(),
                joiner: joiner.clone(),
                ttl: 3,
                visited: VisitedPeers::default(),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        };

        let ctx = TestRelayContext::new(self_loc)
            .accept(false)
            .uphill_hop(None);
        let recency = HashMap::new();
        let mut forward_attempts = HashMap::new();
        let estimator = ConnectForwardEstimator::new();
        let actions = state.handle_request(
            &ctx,
            &recency,
            &mut forward_attempts,
            &estimator,
            Instant::now(),
        );

        assert_eq!(
            actions.rejected,
            Some(RejectReason::NoUphillPeers),
            "should reject with the no-uphill-peers cause"
        );
        assert!(actions.accept.is_none());
        assert!(actions.forward.is_none());
    }

    #[test]
    fn relay_rejects_when_ttl_exhausted() {
        // At terminus, cannot accept, TTL exhausted → rejected = true
        let self_loc = make_peer(4000);
        let joiner = make_peer(5000);
        let mut state = RelayState {
            upstream_addr: joiner.socket_addr().expect("test peer must have address"),
            request: ConnectRequest {
                desired_location: Location::random(),
                joiner: joiner.clone(),
                ttl: 0, // TTL exhausted
                visited: VisitedPeers::default(),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        };

        let ctx = TestRelayContext::new(self_loc).accept(false);
        let recency = HashMap::new();
        let mut forward_attempts = HashMap::new();
        let estimator = ConnectForwardEstimator::new();
        let actions = state.handle_request(
            &ctx,
            &recency,
            &mut forward_attempts,
            &estimator,
            Instant::now(),
        );

        assert_eq!(
            actions.rejected,
            Some(RejectReason::TtlExhausted),
            "should reject with the TTL-exhausted cause when TTL is exhausted"
        );
        assert!(actions.accept.is_none());
        assert!(actions.forward.is_none());
    }

    #[test]
    fn relay_routes_uphill_when_available() {
        // At terminus, cannot accept, uphill peer available → rejected = false, forward.is_some()
        let self_loc = make_peer(4000);
        let joiner = make_peer(5000);
        let uphill = make_peer(6000);
        let mut state = RelayState {
            upstream_addr: joiner.socket_addr().expect("test peer must have address"),
            request: ConnectRequest {
                desired_location: Location::random(),
                joiner: joiner.clone(),
                ttl: 3,
                visited: VisitedPeers::default(),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        };

        let ctx = TestRelayContext::new(self_loc)
            .accept(false)
            .uphill_hop(Some(uphill));
        let recency = HashMap::new();
        let mut forward_attempts = HashMap::new();
        let estimator = ConnectForwardEstimator::new();
        let actions = state.handle_request(
            &ctx,
            &recency,
            &mut forward_attempts,
            &estimator,
            Instant::now(),
        );

        assert!(
            actions.rejected.is_none(),
            "should not reject when uphill available"
        );
        assert!(actions.forward.is_some(), "should forward uphill");
        assert!(actions.accept.is_none());
        assert!(
            state.forwarded_at.is_some(),
            "forwarded_at should be set after forwarding"
        );
    }

    #[test]
    fn relay_retries_different_uphill_peer_after_rejection() {
        // Simulate the retry sequence that process_message performs on Rejected:
        // 1. Forward to peer_a (uphill)
        // 2. Rejection arrives → reset forwarded_to, call handle_request again
        // 3. Context provides peer_b → should forward to peer_b
        let self_loc = make_peer(4000);
        let joiner = make_peer(5000);
        let peer_a = make_peer(6000);
        let peer_b = make_peer(7000);
        let mut state = RelayState {
            upstream_addr: joiner.socket_addr().expect("test peer must have address"),
            request: ConnectRequest {
                desired_location: Location::random(),
                joiner: joiner.clone(),
                ttl: 3,
                visited: VisitedPeers::default(),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        };

        // Step 1: Initial forward to peer_a
        let ctx_a = TestRelayContext::new(self_loc.clone())
            .accept(false)
            .uphill_hop(Some(peer_a.clone()));
        let mut forward_attempts = HashMap::new();
        let estimator = ConnectForwardEstimator::new();
        let recency = HashMap::new();
        let actions = state.handle_request(
            &ctx_a,
            &recency,
            &mut forward_attempts,
            &estimator,
            Instant::now(),
        );
        assert!(actions.forward.is_some(), "should forward to peer_a");
        assert_eq!(
            state.forwarded_to.as_ref().unwrap().pub_key(),
            peer_a.pub_key()
        );

        // Step 2: Simulate rejection — reset forwarded_to (as process_message does)
        state.forwarded_to = None;
        state.forwarded_at = None;

        // Step 3: Retry with peer_b available
        let ctx_b = TestRelayContext::new(self_loc)
            .accept(false)
            .uphill_hop(Some(peer_b.clone()));
        let retry_actions = state.handle_request(
            &ctx_b,
            &recency,
            &mut forward_attempts,
            &estimator,
            Instant::now(),
        );
        assert!(
            retry_actions.forward.is_some(),
            "should forward to peer_b on retry"
        );
        let (fwd_peer, _) = retry_actions.forward.unwrap();
        assert_eq!(fwd_peer.pub_key(), peer_b.pub_key());
    }

    #[test]
    fn relay_rejects_when_no_uphill_peers_on_retry() {
        // After rejection from uphill peer, if no more uphill peers available → rejected
        let self_loc = make_peer(4000);
        let joiner = make_peer(5000);
        let peer_a = make_peer(6000);
        let mut state = RelayState {
            upstream_addr: joiner.socket_addr().expect("test peer must have address"),
            request: ConnectRequest {
                desired_location: Location::random(),
                joiner: joiner.clone(),
                ttl: 3,
                visited: VisitedPeers::default(),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        };

        // Step 1: Initial forward to peer_a
        let ctx_a = TestRelayContext::new(self_loc.clone())
            .accept(false)
            .uphill_hop(Some(peer_a));
        let mut forward_attempts = HashMap::new();
        let estimator = ConnectForwardEstimator::new();
        let recency = HashMap::new();
        let actions = state.handle_request(
            &ctx_a,
            &recency,
            &mut forward_attempts,
            &estimator,
            Instant::now(),
        );
        assert!(actions.forward.is_some());

        // Step 2: Reset forwarded_to (simulating rejection receipt)
        state.forwarded_to = None;
        state.forwarded_at = None;

        // Step 3: No uphill peers available on retry → should reject
        let ctx_none = TestRelayContext::new(self_loc).accept(false);
        let retry_actions = state.handle_request(
            &ctx_none,
            &recency,
            &mut forward_attempts,
            &estimator,
            Instant::now(),
        );
        assert_eq!(
            retry_actions.rejected,
            Some(RejectReason::NoUphillPeers),
            "should reject with the no-uphill-peers cause on retry"
        );
        assert!(retry_actions.forward.is_none());
        assert!(retry_actions.accept.is_none());
    }

    /// Regression test for #3838: when the `Rejected` handler in
    /// `process_message` invokes `handle_request` again after an uphill
    /// rejection and the retry decides to accept locally, the returned
    /// `AcceptOutcome` MUST carry the joiner alongside the response so that
    /// the caller cannot forget to promote the transient connection into a
    /// ring connection. Prior to this fix the two fields (`accept_response`,
    /// `expect_connection_from`) were separate, and the retry path silently
    /// dropped `expect_connection_from` — leaving the joiner stuck as a
    /// transient on the acceptor's side. `get_peer_by_addr` (used by
    /// subscribe interest registration and broadcast fan-out) only finds
    /// ring connections, so downstream UPDATE broadcasts never reached the
    /// joiner. The fields are now bundled in `AcceptOutcome`, making this
    /// bug structurally unrepresentable.
    #[test]
    fn relay_retry_acceptance_bundles_joiner_with_response() {
        let self_loc = make_peer(4000);
        let joiner = make_peer(5000);
        let peer_a = make_peer(6000);
        let mut state = RelayState {
            upstream_addr: joiner.socket_addr().expect("test peer must have address"),
            request: ConnectRequest {
                desired_location: Location::random(),
                joiner: joiner.clone(),
                ttl: 3,
                visited: VisitedPeers::default(),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        };

        // Step 1: Initial forward to peer_a (matches what process_message does
        // on receipt of the original ConnectMsg::Request).
        let ctx_a = TestRelayContext::new(self_loc.clone())
            .accept(false)
            .uphill_hop(Some(peer_a));
        let mut forward_attempts = HashMap::new();
        let estimator = ConnectForwardEstimator::new();
        let recency = HashMap::new();
        let first = state.handle_request(
            &ctx_a,
            &recency,
            &mut forward_attempts,
            &estimator,
            Instant::now(),
        );
        assert!(
            first.forward.is_some(),
            "initial pass should forward uphill"
        );
        assert!(
            first.accept.is_none(),
            "initial pass should not accept (forwarding upstream)"
        );

        // Step 2: Simulate peer_a's Rejected message arriving. This mirrors
        // the mutation `process_message::Rejected` applies before re-calling
        // handle_request (see connect.rs Rejected handler).
        state.forwarded_to = None;
        state.forwarded_at = None;

        // Step 3: Retry with no more uphill peers available AND the relay
        // willing to accept — this is the exact path that produced the
        // #3838 regression (accept_response set, expect_connection_from
        // silently dropped by the caller).
        let ctx_retry = TestRelayContext::new(self_loc).accept(true);
        let retry = state.handle_request(
            &ctx_retry,
            &recency,
            &mut forward_attempts,
            &estimator,
            Instant::now(),
        );

        let accept = retry
            .accept
            .expect("retry must accept locally when no uphill peers remain");
        assert_eq!(
            accept.joiner.pub_key(),
            joiner.pub_key(),
            "AcceptOutcome must carry the joiner alongside the response so the caller \
             cannot forget ring promotion (#3838)"
        );
        assert!(
            accept.joiner.socket_addr().is_some(),
            "joiner address must be known so the acceptor can emit ConnectPeer / \
             ExpectPeerConnection against the observed address"
        );
    }

    // ============ filter_low_score_peers tests ============

    #[test]
    fn test_filter_low_score_peers_removes_bad_when_alternatives_exist() {
        let mut scored: Vec<(f64, &str)> = vec![(0.05, "bad"), (0.8, "good")];
        super::filter_low_score_peers(&mut scored, 0);
        assert_eq!(scored.len(), 1);
        assert_eq!(scored[0].1, "good");
    }

    #[test]
    fn test_filter_low_score_peers_keeps_sole_option() {
        let mut scored: Vec<(f64, &str)> = vec![(0.05, "only")];
        super::filter_low_score_peers(&mut scored, 0);
        assert_eq!(
            scored.len(),
            1,
            "Single peer must be kept even with low score"
        );
    }

    #[test]
    fn test_filter_low_score_peers_removes_when_unscored_fallback_exists() {
        let mut scored: Vec<(f64, &str)> = vec![(0.05, "low")];
        super::filter_low_score_peers(&mut scored, 1);
        assert!(
            scored.is_empty(),
            "Low-score peer should be filtered when unscored fallback exists"
        );
    }

    #[test]
    fn test_filter_low_score_peers_keeps_all_bad_when_no_alternatives() {
        // All scored peers below threshold AND no eligible fallback → keep them all.
        let mut scored: Vec<(f64, &str)> = vec![(0.05, "bad1"), (0.10, "bad2")];
        super::filter_low_score_peers(&mut scored, 0);
        assert_eq!(
            scored.len(),
            2,
            "Must keep all low-score peers when no alternatives exist"
        );
    }

    #[test]
    fn test_filter_low_score_preserves_all_when_no_alternatives() {
        // When all scored candidates are below MIN_FORWARD_SCORE and there are
        // no fallback candidates, filter_low_score_peers must keep them all
        // to prevent a routing dead-end.
        let mut scored = vec![
            (0.08, make_peer(7001)), // below MIN_FORWARD_SCORE
            (0.10, make_peer(7002)), // below MIN_FORWARD_SCORE
            (0.12, make_peer(7003)), // below MIN_FORWARD_SCORE
        ];
        let fallback_count = 0; // no fallbacks available
        filter_low_score_peers(&mut scored, fallback_count);
        assert_eq!(
            scored.len(),
            3,
            "all peers should be preserved when no alternatives exist"
        );
    }

    #[test]
    fn test_filter_low_score_removes_bad_when_alternatives_exist() {
        let good_peer = make_peer(7002);
        let good_key = good_peer.pub_key().clone();
        let mut scored = vec![
            (0.08, make_peer(7001)), // below MIN_FORWARD_SCORE
            (0.30, good_peer),       // above MIN_FORWARD_SCORE
        ];
        let fallback_count = 1; // fallbacks available
        filter_low_score_peers(&mut scored, fallback_count);
        assert_eq!(
            scored.len(),
            1,
            "low-score peer should be filtered when alternatives exist"
        );
        assert_eq!(scored[0].1.pub_key(), &good_key);
    }

    // ==================== ConnectFailed + Jitter + Exclusion Tests ====================

    #[test]
    fn test_connect_failed_serialization_roundtrip() {
        use bincode::{deserialize, serialize};
        let tx = Transaction::new::<ConnectMsg>();
        let addr: SocketAddr = "10.0.0.5:9000".parse().unwrap();
        let msg = ConnectMsg::ConnectFailed {
            id: tx,
            failed_acceptor_addr: addr,
        };

        let encoded = serialize(&msg).expect("serialize ConnectFailed");
        let decoded: ConnectMsg = deserialize(&encoded).expect("deserialize ConnectFailed");

        match decoded {
            ConnectMsg::ConnectFailed {
                id,
                failed_acceptor_addr,
            } => {
                assert_eq!(id, tx);
                assert_eq!(failed_acceptor_addr, addr);
            }
            ConnectMsg::Request { .. }
            | ConnectMsg::Response { .. }
            | ConnectMsg::ObservedAddress { .. }
            | ConnectMsg::Rejected { .. } => {
                panic!("expected ConnectFailed, got: {decoded}")
            }
        }
    }

    #[test]
    fn test_connect_failed_inner_message_traits() {
        let tx = Transaction::new::<ConnectMsg>();
        let addr: SocketAddr = "10.0.0.5:9000".parse().unwrap();
        let msg = ConnectMsg::ConnectFailed {
            id: tx,
            failed_acceptor_addr: addr,
        };

        assert_eq!(
            *msg.id(),
            tx,
            "ConnectFailed should return its transaction id"
        );
        assert_eq!(
            msg.requested_location(),
            None,
            "ConnectFailed should return None for requested_location"
        );
        let display = format!("{msg}");
        assert!(
            display.contains("ConnectFailed"),
            "Display should mention ConnectFailed: {display}"
        );
    }

    #[test]
    fn test_jitter_magnitude_at_various_failure_counts() {
        // Verify jitter magnitude formula: 0.05 * 2^(failures-2), capped at 0.25
        let cases = vec![
            (1u32, 0.0), // failures=1 → no jitter
            (2, 0.05),   // 0.05 * 2^0 = 0.05
            (3, 0.10),   // 0.05 * 2^1 = 0.10
            (4, 0.20),   // 0.05 * 2^2 = 0.20
            (5, 0.25),   // 0.05 * 2^3 = 0.40 → capped at 0.25
            (10, 0.25),  // Still capped at 0.25
        ];

        for (failures, expected_magnitude) in cases {
            let magnitude = if failures > 1 {
                (0.05 * (1u32 << (failures - 2).min(3)) as f64).min(0.25)
            } else {
                0.0
            };
            assert!(
                (magnitude - expected_magnitude).abs() < 1e-10,
                "failures={failures}: expected magnitude {expected_magnitude}, got {magnitude}"
            );
        }
    }

    #[test]
    fn test_connect_jitter_counter() {
        let cm = crate::ring::ConnectionManager::test_default();
        let now = Instant::now();

        assert_eq!(cm.connect_jitter_failure_count(), 0);

        let count = cm.increment_connect_jitter_failures(now);
        assert_eq!(count, 1);
        assert_eq!(cm.connect_jitter_failure_count(), 1);

        let count = cm.increment_connect_jitter_failures(now);
        assert_eq!(count, 2);

        cm.reset_connect_jitter_failures();
        assert_eq!(cm.connect_jitter_failure_count(), 0);
    }

    #[test]
    fn test_connect_jitter_decay() {
        let cm = crate::ring::ConnectionManager::test_default();
        let now = Instant::now();

        // Accumulate 6 failures
        for _ in 0..6 {
            cm.increment_connect_jitter_failures(now);
        }
        assert_eq!(cm.connect_jitter_failure_count(), 6);

        // Simulate 15 minutes of idle time (3 decay intervals of 5 minutes each)
        let later = now + Duration::from_secs(15 * 60);
        let count = cm.increment_connect_jitter_failures(later);
        // 6 - 3 decay steps = 3, then +1 = 4
        assert_eq!(count, 4, "jitter should decay proportionally to idle time");

        // Simulate enough idle time to decay to zero
        let much_later = later + Duration::from_secs(60 * 60);
        let count = cm.increment_connect_jitter_failures(much_later);
        // 4 - 12 decay steps = 0 (saturating), then +1 = 1
        assert_eq!(
            count, 1,
            "jitter should decay to zero after long idle period"
        );
    }

    #[test]
    fn test_acceptor_reliability_tracking() {
        let cm = crate::ring::ConnectionManager::test_default();
        let addr: SocketAddr = "10.0.0.5:9000".parse().unwrap();
        let now = Instant::now();

        // Unknown peer starts at 0.5 prior
        let score = cm.peer_acceptor_reliability(addr, now);
        assert!(
            (score - 0.5).abs() < f64::EPSILON,
            "unknown peer should have 0.5 reliability"
        );

        // Record failures — reliability should decrease
        cm.record_acceptor_outcome(addr, false, now);
        cm.record_acceptor_outcome(addr, false, now);
        cm.record_acceptor_outcome(addr, false, now);
        let score = cm.peer_acceptor_reliability(addr, now);
        // (0+1)/(3+2) = 0.2
        assert!(
            (score - 0.2).abs() < 0.01,
            "3 failures should give ~0.2 reliability, got {}",
            score
        );

        // Record a success — reliability should increase
        cm.record_acceptor_outcome(addr, true, now);
        let score = cm.peer_acceptor_reliability(addr, now);
        // (1+1)/(4+2) ≈ 0.333
        assert!(
            score > 0.2,
            "success should increase reliability from 0.2, got {}",
            score
        );
    }

    #[test]
    fn test_skip_list_skips_self_and_visited() {
        let tx = Transaction::new::<ConnectMsg>();
        let mut visited = VisitedPeers::new(&tx);
        let self_addr: SocketAddr = "10.0.0.1:5000".parse().unwrap();
        let visited_addr: SocketAddr = "10.0.0.2:5000".parse().unwrap();
        let normal_addr: SocketAddr = "10.0.0.3:5000".parse().unwrap();

        visited.mark_visited(visited_addr);

        let skip = SkipListWithSelf {
            visited: &visited,
            self_addr: Some(self_addr),
        };

        assert!(skip.has_element(self_addr), "self should be skipped");
        assert!(
            skip.has_element(visited_addr),
            "visited peer should be skipped"
        );
        assert!(
            !skip.has_element(normal_addr),
            "normal peer should not be skipped"
        );
    }

    #[test]
    fn test_bloom_filter_excludes_failed_acceptor() {
        // After receiving ConnectFailed, the relay marks the failed acceptor
        // in the bloom filter so routing avoids it.
        let tx = Transaction::new::<ConnectMsg>();
        let mut visited = VisitedPeers::new(&tx);
        let failed_addr: SocketAddr = "10.0.0.99:9000".parse().unwrap();

        assert!(
            !visited.probably_visited(failed_addr),
            "addr should not be visited initially"
        );

        visited.mark_visited(failed_addr);

        assert!(
            visited.probably_visited(failed_addr),
            "failed addr should be marked as visited after ConnectFailed processing"
        );
    }

    #[test]
    fn test_response_forwarded_prevents_false_timeout() {
        // Verify that response_forwarded=true prevents the GC from logging
        // a false "uphill route timed out" warning.
        let relay_peer = make_peer(5001);
        let state = RelayState {
            upstream_addr: "10.0.0.1:5000".parse().unwrap(),
            request: ConnectRequest {
                desired_location: Location::new(0.3),
                joiner: make_peer(5002),
                ttl: 5,
                visited: VisitedPeers::new(&Transaction::new::<ConnectMsg>()),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            forwarded_to: Some(relay_peer),
            forwarded_at: Some(Instant::now()),
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: true,
            reject_retries: 0,
            connect_failed_retries: 0,
        };

        // With response_forwarded=true, even though forwarded_to is Some,
        // this should NOT be considered a timeout.
        assert!(state.response_forwarded, "response_forwarded should be set");
        assert!(
            state.forwarded_to.is_some(),
            "forwarded_to should still be preserved for ConnectFailed propagation"
        );
    }

    /// Regression test for #3303: already-connected peers must be excluded from the visited
    /// filter so routing doesn't forward connect requests back to them as acceptors.
    ///
    /// Before the fix, only recently-failed NAT addresses were excluded. This caused nodes to
    /// get permanently stuck: every ConnectResponse resolved to the same already-connected peer,
    /// `connect_peer` logged "reusing existing transport", and ring_connections never grew.
    #[test]
    fn test_initiate_join_request_excludes_connected_peers() {
        let own = make_peer(8001);
        let target = make_peer(8002);
        let desired_location = Location::try_from(0.5).unwrap();
        let estimator = Arc::new(RwLock::new(ConnectForwardEstimator::new()));

        let connected_peer1: SocketAddr = "10.0.0.10:9000".parse().unwrap();
        let connected_peer2: SocketAddr = "10.0.0.11:9001".parse().unwrap();
        let unconnected_peer: SocketAddr = "10.0.0.99:9999".parse().unwrap();

        let exclude_addrs = vec![connected_peer1, connected_peer2];

        let (tx, _op, msg) = ConnectOp::initiate_join_request(
            own.clone(),
            target.clone(),
            desired_location,
            10,
            3,
            estimator,
            &exclude_addrs,
        );

        let request = match msg {
            ConnectMsg::Request { payload, .. } => payload,
            ConnectMsg::Response { .. }
            | ConnectMsg::ObservedAddress { .. }
            | ConnectMsg::Rejected { .. }
            | ConnectMsg::ConnectFailed { .. } => panic!("Expected ConnectMsg::Request"),
        };

        let visited = request.visited.with_transaction(&tx);

        // Already-connected peers must be in the visited filter so routing skips them.
        assert!(
            visited.probably_visited(connected_peer1),
            "connected peer 1 should be marked visited to prevent routing back to it"
        );
        assert!(
            visited.probably_visited(connected_peer2),
            "connected peer 2 should be marked visited to prevent routing back to it"
        );
        // An unrelated peer should not be in the filter.
        assert!(
            !visited.probably_visited(unconnected_peer),
            "unconnected peer should not be in the visited filter"
        );
    }

    /// Verify that gap_target produces shorter connections than own-location+jitter.
    ///
    /// This is a regression test for the bootstrap topology bug: before the fix,
    /// join_ring_request always targeted the joiner's own location with up to ±0.25
    /// jitter, producing median connection distance ~0.12 instead of the Kleinberg-
    /// optimal ~0.02. Now, with ≥3 existing connections, gap_target is used.
    #[test]
    fn test_gap_target_produces_shorter_connections_than_jitter() {
        use crate::topology::small_world_rand::gap_target;

        let _guard = GlobalRng::seed_guard(42);

        let my_location = Location::new(0.5);

        // Simulate a peer with 5 existing connections at various distances
        let existing_connections = [
            Location::new(0.501), // very close CW
            Location::new(0.51),  // close CW
            Location::new(0.55),  // nearby CW
            Location::new(0.7),   // medium CW
            Location::new(0.9),   // far CW
        ];

        let distances: Vec<f64> = existing_connections
            .iter()
            .map(|loc| my_location.distance(*loc).as_f64())
            .collect();

        // Generate 100 gap_target samples and 100 jitter samples
        let mut gap_target_distances = Vec::new();
        let mut jitter_distances = Vec::new();

        for _ in 0..100 {
            let target = gap_target(my_location, distances.iter().copied());
            gap_target_distances.push(my_location.distance(target).as_f64());

            // Simulate jitter with failures=3 (magnitude=0.10)
            let magnitude = 0.10;
            let uniform_01 = (GlobalRng::random_u64() as f64) / (u64::MAX as f64);
            let offset = magnitude * (2.0 * uniform_01 - 1.0);
            let jittered = (my_location.as_f64() + offset).rem_euclid(1.0);
            jitter_distances.push(my_location.distance(Location::new(jittered)).as_f64());
        }

        gap_target_distances.sort_by(|a, b| a.partial_cmp(b).unwrap());
        jitter_distances.sort_by(|a, b| a.partial_cmp(b).unwrap());

        let gap_median = gap_target_distances[50];
        let jitter_median = jitter_distances[50];

        // gap_target should produce significantly shorter median distances
        // because it targets gaps in the 1/d distribution (Kleinberg-optimal),
        // while jitter produces roughly uniform distances around the peer.
        assert!(
            gap_median < jitter_median,
            "gap_target median ({gap_median:.4}) should be shorter than jitter median ({jitter_median:.4})"
        );

        // gap_target median should be well under 0.05 (typically ~0.001-0.01)
        assert!(
            gap_median < 0.05,
            "gap_target median ({gap_median:.4}) should be < 0.05 (Kleinberg-optimal produces short connections)"
        );
    }

    /// Return just the body of the item whose signature starts with
    /// `signature_prefix`, bounded by brace depth.
    ///
    /// A bare `SOURCE[start..].find(needle)` does not stop at the function's
    /// closing brace: it matches a *later* occurrence, very often this test
    /// module's own assertion literal, and the pin then passes vacuously
    /// under a name saying the case is covered. See AGENTS.md, "WHEN writing
    /// a source-scrape pin test".
    ///
    /// Brace counting rather than the `\n}\n` end anchor used by
    /// `commands::auto_update`'s helper, because `handle_request` is a method
    /// inside an `impl` — its closing brace is indented, so that anchor would
    /// find the enclosing `impl RelayState` brace and silently widen the
    /// region across every sibling method.
    ///
    /// Two properties callers rely on, both worth knowing before reusing it:
    ///
    /// - The `handle_request` anchor matches the TRAIT method signature as
    ///   well as the inherent one, so it resolves by file order rather than
    ///   uniquely. That is safe here only because a mis-slice fails LOUDLY —
    ///   the wrong region lacks the asserted literals — rather than passing
    ///   vacuously. Do not assume a new anchor has that property.
    /// - It slices from the first `{` AFTER the anchor, which is right for a
    ///   signature and wrong for a STATEMENT: the first brace then belongs to
    ///   whatever follows, so the statement's own text is excluded and an
    ///   assertion about it can never see it. Match statements
    ///   whitespace-stripped against the file instead.
    fn fn_body<'a>(source: &'a str, signature_prefix: &str) -> &'a str {
        let start = source
            .find(signature_prefix)
            .unwrap_or_else(|| panic!("anchor not found in scraped source: {signature_prefix}"));
        // Refuse an anchor that landed inside this test module: from there the
        // scraped region could only contain the pin's own literals, so every
        // assertion below would pass without reading production code.
        let tests_at = source
            .find("\n#[cfg(test)]\nmod ")
            .map(|i| i + 1)
            .expect("test module not located — this guard cannot verify anything");
        assert!(
            start < tests_at,
            "`{signature_prefix}` matched inside the test module — this pin \
             would be scraping its own source and pass vacuously"
        );
        let brace = source[start..]
            .find('{')
            .unwrap_or_else(|| panic!("{signature_prefix} must have a body"));
        let body_start = start + brace + 1;
        let bytes = source.as_bytes();
        let mut depth: i32 = 1;
        let mut i = body_start;
        while i < bytes.len() {
            match bytes[i] {
                b'{' => depth += 1,
                b'}' => {
                    depth -= 1;
                    if depth == 0 {
                        return &source[body_start..i];
                    }
                }
                _ => {}
            }
            i += 1;
        }
        panic!("unbalanced braces while scanning {signature_prefix}");
    }

    /// Drive `handle_request` into the "no unvisited uphill candidate"
    /// rejection and return the resulting actions.
    fn reject_actions_no_uphill_peers() -> RelayActions {
        let self_loc = make_peer(4000);
        let joiner = make_peer(5000);
        let mut state = RelayState {
            upstream_addr: joiner.socket_addr().expect("test peer must have address"),
            request: ConnectRequest {
                desired_location: Location::random(),
                joiner,
                ttl: 3,
                visited: VisitedPeers::default(),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        };
        let ctx = TestRelayContext::new(self_loc)
            .accept(false)
            .uphill_hop(None);
        state.handle_request(
            &ctx,
            &HashMap::new(),
            &mut HashMap::new(),
            &ConnectForwardEstimator::new(),
            Instant::now(),
        )
    }

    /// Drive `handle_request` into the "TTL spent" rejection and return the
    /// resulting actions.
    fn reject_actions_ttl_exhausted() -> RelayActions {
        let self_loc = make_peer(4000);
        let joiner = make_peer(5000);
        let mut state = RelayState {
            upstream_addr: joiner.socket_addr().expect("test peer must have address"),
            request: ConnectRequest {
                desired_location: Location::random(),
                joiner,
                ttl: 0, // TTL exhausted
                visited: VisitedPeers::default(),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        };
        let ctx = TestRelayContext::new(self_loc).accept(false);
        state.handle_request(
            &ctx,
            &HashMap::new(),
            &mut HashMap::new(),
            &ConnectForwardEstimator::new(),
            Instant::now(),
        )
    }

    /// Drive `handle_request` into the "uphill budget spent" rejection.
    fn reject_actions_budget_exhausted() -> RelayActions {
        let self_loc = make_peer(4000);
        let joiner = make_peer(5000);
        let uphill = make_peer(6000);
        let mut state = RelayState {
            upstream_addr: joiner.socket_addr().expect("test peer must have address"),
            request: ConnectRequest {
                desired_location: Location::random(),
                joiner,
                ttl: 5,           // TTL is fine
                uphill_budget: 0, // budget spent
                visited: VisitedPeers::default(),
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        };
        let ctx = TestRelayContext::new(self_loc)
            .accept(false)
            .next_hop(None)
            .uphill_hop(Some(uphill));
        state.handle_request(
            &ctx,
            &HashMap::new(),
            &mut HashMap::new(),
            &ConnectForwardEstimator::new(),
            Instant::now(),
        )
    }

    /// Drive `handle_request` into the case where the uphill budget AND the
    /// TTL are BOTH spent — the overlap the else-if precedence decides.
    fn reject_actions_budget_and_ttl_both_exhausted() -> RelayActions {
        let self_loc = make_peer(4000);
        let joiner = make_peer(5000);
        let uphill = make_peer(6000);
        let mut state = RelayState {
            upstream_addr: joiner.socket_addr().expect("test peer must have address"),
            request: ConnectRequest {
                desired_location: Location::random(),
                joiner,
                ttl: 0,           // reach spent
                uphill_budget: 0, // budget spent
                visited: VisitedPeers::default(),
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        };
        let ctx = TestRelayContext::new(self_loc)
            .accept(false)
            .next_hop(None)
            .uphill_hop(Some(uphill));
        state.handle_request(
            &ctx,
            &HashMap::new(),
            &mut HashMap::new(),
            &ConnectForwardEstimator::new(),
            Instant::now(),
        )
    }

    /// #5335: when the uphill budget AND the TTL are both spent, the reported
    /// cause is BUDGET.
    ///
    /// The two single-condition fixtures each isolate one half of the
    /// `uphill_budget > 0 && ttl >= 2` gate, so neither exercises the overlap
    /// — swapping the else-if to test TTL first leaves both of them green.
    /// This pins the documented precedence itself, which is a real decision:
    /// budget is decremented once per uphill retry while TTL also falls on
    /// ordinary forwards, so budget is the tighter and more actionable bound
    /// on this path.
    #[test]
    fn budget_is_reported_when_budget_and_ttl_are_both_exhausted() {
        let both_spent = reject_actions_budget_and_ttl_both_exhausted()
            .rejected
            .expect("budget+TTL-exhausted scenario must reject");

        assert_eq!(
            both_spent,
            RejectReason::UphillBudgetExhausted,
            "with BOTH spent the budget is reported, not the TTL — the \
             else-if checks `uphill_budget == 0` first, deliberately (#5335)"
        );
        assert_eq!(both_spent.as_event_reason(), "uphill budget exhausted");
    }

    fn reject_actions_retry_limit_reached() -> RelayActions {
        let self_loc = make_peer(4099);
        let joiner = make_peer(5099);
        let candidate = make_peer(6099);
        let tx = Transaction::new::<ConnectMsg>();
        let mut state = RelayState {
            upstream_addr: joiner.socket_addr().expect("test peer must have address"),
            request: ConnectRequest {
                desired_location: candidate.location().expect("candidate has location"),
                joiner,
                ttl: 5,
                visited: VisitedPeers::new(&tx),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: MAX_RELAY_REJECT_RETRIES + 1,
            connect_failed_retries: 0,
        };
        let ctx = TestRelayContext::new(self_loc)
            .accept(false)
            .next_hop(Some(candidate));
        state.handle_request(
            &ctx,
            &HashMap::new(),
            &mut HashMap::new(),
            &ConnectForwardEstimator::new(),
            Instant::now(),
        )
    }

    /// #5335 / #6512: each rejection cause must reach the structured
    /// `connect_rejected` event under its OWN distinct reason string.
    ///
    /// Five causes are diagnostically distinct: no uphill candidate is a
    /// topology/connectivity condition, a spent budget is the uphill
    /// amplification bound working as designed, a spent TTL is exhausted
    /// reach, retry limit reached is the per-relay backtracking cap, and a
    /// joiner out of scope is a private joiner the address-scope rule
    /// refused (#6378; not only at terminus, see `ScopeFilter`).
    #[test]
    fn each_terminus_rejection_cause_reaches_the_event_with_its_own_reason() {
        let no_uphill = reject_actions_no_uphill_peers()
            .rejected
            .expect("no-uphill-candidate scenario must reject");
        let budget_spent = reject_actions_budget_exhausted()
            .rejected
            .expect("budget-exhausted scenario must reject");
        let ttl_spent = reject_actions_ttl_exhausted()
            .rejected
            .expect("TTL-exhausted scenario must reject");
        let retry_limit = reject_actions_retry_limit_reached()
            .rejected
            .expect("retry-limit scenario must reject via handle_request");
        let out_of_scope = {
            let mut state = relay_state_with_joiner(HAIRPIN_JOINER, "198.51.100.99:31337");
            let ctx = TestRelayContext::new(peer_at(PUBLIC_GATEWAY));
            run_relay(&mut state, &ctx)
                .rejected
                .expect("a foreign private joiner must be refused")
        };

        assert_eq!(no_uphill, RejectReason::NoUphillPeers);
        assert_eq!(budget_spent, RejectReason::UphillBudgetExhausted);
        assert_eq!(ttl_spent, RejectReason::TtlExhausted);
        assert_eq!(retry_limit, RejectReason::RetryLimitReached);
        assert_eq!(out_of_scope, RejectReason::JoinerOutOfScope);

        assert_eq!(
            no_uphill.as_event_reason(),
            "no uphill peers available",
            "the no-uphill-candidate cause must carry its own event reason"
        );
        assert_eq!(
            budget_spent.as_event_reason(),
            "uphill budget exhausted",
            "the budget cause must carry its own event reason"
        );
        assert_eq!(
            ttl_spent.as_event_reason(),
            "TTL exhausted",
            "the TTL cause must carry its own event reason: budget and TTL \
             have DIFFERENT remedies and must not be merged (#5335 F2)"
        );
        assert_eq!(
            retry_limit.as_event_reason(),
            "relay retry limit reached",
            "the retry-limit cause must carry its own event reason (#6512)"
        );

        assert_eq!(
            out_of_scope.as_event_reason(),
            "joiner address out of relay scope",
            "the address-scope refusal must carry its own event reason (#6378)"
        );

        // All distinct: a merge would make one indistinguishable from
        // another in production, which is the whole failure mode here.
        let reasons = [
            no_uphill.as_event_reason(),
            budget_spent.as_event_reason(),
            ttl_spent.as_event_reason(),
            retry_limit.as_event_reason(),
            out_of_scope.as_event_reason(),
        ];
        let unique: std::collections::HashSet<_> = reasons.iter().collect();
        assert_eq!(
            unique.len(),
            reasons.len(),
            "every cause must remain distinguishable in telemetry, got {reasons:?}"
        );
    }

    /// #5335: within each rejection branch, the `debug!` message must match
    /// the `RejectReason` that branch assigns.
    ///
    /// The log line and the telemetry event describe the SAME rejection, so
    /// if their wording drifts apart an operator correlating a debug-build
    /// log against a production event gets two different stories. Nothing
    /// else pins this: asserting each message merely appears SOMEWHERE in
    /// `handle_request` passes vacuously when two messages are swapped
    /// between arms, since both are still present.
    ///
    /// Anchors on the assignment (`actions.rejected = Some(..)`) and looks
    /// BACKWARD to the nearest `tracing::debug!(`, so it reads the message
    /// belonging to that specific branch.
    #[test]
    fn each_reject_branch_logs_the_message_matching_its_reason() {
        const SOURCE: &str = include_str!("connect.rs");
        let body = fn_body(SOURCE, "pub(crate) fn handle_request<C: RelayContext>(");

        // Exact site counts: a cause may be assigned at more than one site
        // (the address-scope refusal is, #6378), but a duplicated or stray
        // assignment of any cause must still fail here.
        for (variant, expected_message, expected_sites) in [
            (
                "RejectReason::NoUphillPeers",
                "no uphill peers available",
                1,
            ),
            (
                "RejectReason::UphillBudgetExhausted",
                "uphill budget exhausted",
                1,
            ),
            ("RejectReason::TtlExhausted", "TTL exhausted", 1),
            (
                "RejectReason::RetryLimitReached",
                "relay retry limit reached",
                1,
            ),
            (
                "RejectReason::JoinerOutOfScope",
                "joiner address out of relay scope",
                2,
            ),
            (
                "RejectReason::JoinerIpv6Only",
                "cannot serve IPv6-only joiner",
                1,
            ),
        ] {
            let assignment = format!("actions.rejected = Some({variant});");
            let sites: Vec<usize> = body
                .match_indices(assignment.as_str())
                .map(|(at, _)| at)
                .collect();
            assert_eq!(
                sites.len(),
                expected_sites,
                "expected {expected_sites} `{assignment}` in handle_request"
            );
            for at in sites {
                let macro_start = body[..at]
                    .rfind("tracing::debug!(")
                    .expect("each rejection branch must log before assigning its cause");
                let branch = &body[macro_start..at];
                assert!(
                    branch.contains(expected_message),
                    "the branch assigning `{variant}` must log the matching \
                     message `{expected_message}` (#5335) — a log and an event \
                     describing one rejection must not disagree. Branch was: \
                     {branch}"
                );
            }
        }
    }

    /// #5335: EVERY `connect_rejected` emit reachable from a
    /// `handle_request` result must pass that result's carried cause, never
    /// a constant.
    ///
    /// The behavioural tests above prove `handle_request` produces the right
    /// `RejectReason`; this proves the driver actually forwards it into the
    /// event, the step that would silently undo the whole point. Reaching
    /// the real emit needs a live `OpManager` and ring, so it is a source
    /// scrape — but a CROSS-FILE one (lives in `connect.rs`, reads
    /// `connect/op_ctx_task.rs`), so it structurally cannot be satisfied by
    /// its own assertion literals.
    ///
    /// It enumerates ALL THREE `handle_request` call sites rather than the
    /// first one. The original version of this pin scraped only the
    /// `initial_actions` branch, and so was blind to the retry-on-`Rejected`
    /// path — which re-runs the same `handle_request` and emitted a single
    /// constant covering every cause, i.e. exactly the conflation this issue
    /// is about, on roughly half of live rejections. Deriving the site list
    /// from the calls (not from the emits) is what makes a NEW call site
    /// fail this test rather than slip past it.
    #[test]
    fn every_reject_emit_from_handle_request_passes_the_carried_cause() {
        const DRIVER_SOURCE: &str = include_str!("connect/op_ctx_task.rs");

        // Anchor on the CALLS, so a fourth one cannot be added without
        // either binding its result here or failing the count below.
        let call_sites = DRIVER_SOURCE.matches("state.handle_request(").count();
        assert_eq!(
            call_sites, 3,
            "handle_request has {call_sites} call sites in the driver, not the \
             3 this pin enumerates. A new call site must decide what its \
             rejection reason is before this pin can pass (#5335)."
        );

        // Every binding of a handle_request result, and how that branch must
        // reach `connect_rejected` — or why it legitimately does not.
        let initial = fn_body(
            DRIVER_SOURCE,
            "if let Some(reject_reason) = initial_actions.rejected",
        );
        assert!(
            initial.contains("NetEventLog::connect_rejected("),
            "the initial-actions branch must still emit the structured event"
        );
        assert!(
            initial.contains("reject_reason.as_event_reason()"),
            "the initial-actions branch must pass the CARRIED cause (#5335)"
        );

        // Retry after a downstream `Rejected`: same handle_request, so the
        // same causes — a constant here is the F1 regression.
        //
        // Matched whitespace-stripped so a rustfmt reflow cannot disarm it,
        // and NOT via `fn_body`: that helper slices from the first `{` AFTER
        // its anchor, which is correct for a signature but silently excludes
        // a STATEMENT anchor's own text (the first `{` here belongs to the
        // following `if let`). Anchoring a pin on a statement and then
        // asserting about that statement is a way to test nothing.
        let squashed: String = DRIVER_SOURCE
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        assert!(
            squashed.contains("retry.rejected.map(RejectReason::as_event_reason)"),
            "the retry-on-Rejected path must map the carried cause into the \
             event reason (#5335 F1) — it re-runs the SAME handle_request, so \
             a constant string there reintroduces exactly the multi-cause \
             conflation this issue removed, on about half of live rejections"
        );
        assert!(
            squashed.contains("connect_rejected(&incoming_tx,&op_manager.ring,dl,reason)"),
            "the retry-on-Rejected emit must pass the mapped `reason` binding, \
             not a literal (#5335 F1)"
        );

        // The generic string survives ONLY as the no-cause fallback, never
        // as the sole reason argument.
        assert!(
            squashed.contains(".unwrap_or(\"relaynoretrypeersavailable\")"),
            "the generic reason must remain reachable only as the \
             `unwrap_or` fallback for a handle_request result that carried no \
             cause at all"
        );
        assert!(
            !DRIVER_SOURCE.contains("\"rejected by handle_request\""),
            "the constant reason string must not come back (#5335)"
        );

        // Third call site (retry after ConnectFailed) deliberately emits no
        // connect_rejected — see the KNOWN GAP comment at that branch. Pin
        // the deliberateness so a future reader does not "fix" it silently,
        // and so deleting the rationale fails here.
        assert!(
            DRIVER_SOURCE.contains("KNOWN GAP (#5335)"),
            "the ConnectFailed-propagation branch must keep its explicit \
             KNOWN GAP rationale for emitting no connect_rejected event; if \
             that branch starts emitting one, update this pin deliberately"
        );
    }

    /// #5335: the two terminus-rejection arms of `RelayState::handle_request`
    /// must log at `debug!`, never `info!`.
    ///
    /// All describe a routine, expected outcome of CONNECT routing — no
    /// unvisited uphill candidate, or the uphill budget / TTL bound doing its
    /// job. On a moderately busy peer they fired 25-65 times a minute as
    /// standing baseline, ~22% of all log lines, drowning genuinely rare
    /// connect failures at the level meant for things an operator should
    /// notice by default.
    ///
    /// What replaces them: the rejection is emitted as a structured
    /// `NetEventLog::connect_rejected` event by the caller in
    /// `connect/op_ctx_task.rs`, carrying the specific cause, and aggregated
    /// into the `connect_rejects_emitted` snapshot counter.
    ///
    /// That is a REPLACEMENT, not a guarantee of preservation, and the limits
    /// are worth stating rather than claiming "nothing is lost":
    ///
    /// - the local `_EVENT_LOG` register is opt-in and off by default on
    ///   network nodes;
    /// - telemetry upload is user-disableable;
    /// - the enqueue is a `try_send`, so events are dropped on a full channel;
    /// - **the event is coarser than the line it replaces.** The `debug!`
    ///   carries `ttl`, `uphill_budget` and `visited`; `connect_rejected`
    ///   carries only `desired_location` and a reason string. Splitting
    ///   budget from TTL in [`RejectReason`] recovers WHICH bound bound, but
    ///   not the values — and `visited`, the actual dead-end evidence, has no
    ///   replacement on any path.
    ///
    /// On a node with telemetry disabled, a release build records terminus
    /// rejections nowhere at all. That is judged an acceptable trade for a
    /// line at ~22% of log volume whose per-occurrence value is nil, but it
    /// is a trade.
    ///
    /// Note `crates/core/Cargo.toml` enables tracing's
    /// `release_max_level_info`, so `debug!` is compiled out of release
    /// builds entirely rather than merely filtered — which is the point here,
    /// but means a future marker anyone greps for must NOT live at this level.
    ///
    /// See also the retirement TODO at `tracing/telemetry.rs` on the
    /// per-event `connect_rejected` firehose: retiring it in favour of
    /// snapshot counters, which have no reason dimension, would remove this
    /// PR's entire output while these lines stay compiled out.
    #[test]
    fn terminus_rejection_log_sites_use_debug_not_info() {
        const SOURCE: &str = include_str!("connect.rs");
        let body = fn_body(SOURCE, "pub(crate) fn handle_request<C: RelayContext>(");

        // Bracket the scraped region so a mis-slice fails loudly instead of
        // asserting against the wrong text: the sibling already-forwarded arm
        // is inside `handle_request`, `impl RelayContext for RelayEnv` is the
        // next item after it.
        assert!(
            body.contains("connect: at terminus but already forwarded"),
            "scraped the wrong region — handle_request's body must contain the \
             sibling already-forwarded arm"
        );
        assert!(
            !body.contains("impl RelayContext for RelayEnv"),
            "scraped region overran handle_request's closing brace"
        );

        for marker in [
            "\"connect: at terminus, cannot accept, no uphill peers available",
            "\"connect: at terminus, cannot accept, uphill budget exhausted",
            "\"connect: at terminus, cannot accept, TTL exhausted",
            "\"connect: relay retry limit reached, cannot forward",
        ] {
            let occurrences = body.matches(marker).count();
            assert_eq!(
                occurrences, 1,
                "expected exactly one `{marker}...` log site in handle_request, \
                 found {occurrences}. If the message was deliberately reworded, \
                 update this pin — do not delete it (#5335)."
            );
            let at = body.find(marker).expect("checked by the count above");
            let macro_start = body[..at]
                .rfind("tracing::")
                .expect("the log site must be a `tracing::` macro invocation");
            let invocation = &body[macro_start..];
            let found: String = invocation.chars().take(16).collect();
            assert!(
                invocation.starts_with("tracing::debug!("),
                "`{marker}...` must be logged at debug!, not info! (#5335) — it \
                 is a routine terminus outcome, not an anomaly, and the \
                 rejection is already carried by NetEventLog::connect_rejected. \
                 Found `{found}`."
            );
        }
    }

    #[test]
    fn relay_caps_retries_and_marks_forwarded_peer_visited() {
        // #6512: a relay must mark each forwarded peer visited on its own state
        // after cloning `forward_snapshot` (so the target peer does not receive
        // itself pre-marked while subsequent retries carry earlier failed peers)
        // and stop backtracking after MAX_RELAY_REJECT_RETRIES (1 initial + 2
        // retries = 3 forwards total).
        let self_loc = make_peer(4000);
        let joiner = make_peer(5000);
        let candidates: Vec<PeerKeyLocation> = (0..8).map(|i| make_peer(6100 + i)).collect();
        let tx = Transaction::new::<ConnectMsg>();
        let mut state = RelayState {
            upstream_addr: joiner.socket_addr().expect("test peer must have address"),
            request: ConnectRequest {
                desired_location: candidates[0].location().expect("candidate has location"),
                joiner: joiner.clone(),
                ttl: 10,
                visited: VisitedPeers::new(&tx),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        };

        let mut forward_attempts = HashMap::new();
        let estimator = ConnectForwardEstimator::new();
        let recency = HashMap::new();
        let mut forwarded_addrs: Vec<SocketAddr> = Vec::new();

        for candidate in &candidates {
            let ctx = TestRelayContext::new(self_loc.clone())
                .accept(false)
                .next_hop(Some(candidate.clone()));
            let actions = state.handle_request(
                &ctx,
                &recency,
                &mut forward_attempts,
                &estimator,
                Instant::now(),
            );
            if let Some((fwd_peer, fwd_snapshot)) = actions.forward {
                let fwd_addr = fwd_peer.socket_addr().expect("candidate has addr");
                // The outbound snapshot to `fwd_peer` must NOT pre-mark `fwd_peer`
                // itself, while carrying all previously tried peers.
                assert!(
                    !fwd_snapshot.visited.probably_visited(fwd_addr),
                    "forward_snapshot sent to peer must not pre-mark that peer"
                );
                for prev in &forwarded_addrs {
                    assert!(
                        fwd_snapshot.visited.probably_visited(*prev),
                        "retry forward_snapshot must include previously rejected peer {prev}"
                    );
                }
                assert!(
                    state.request.visited.probably_visited(fwd_addr),
                    "forwarded peer must be marked visited in relay state so retries never re-pick it"
                );
                forwarded_addrs.push(fwd_addr);
                // Simulate downstream Rejected arriving and resetting forwarded_to.
                state.forwarded_to = None;
                state.forwarded_at = None;
                state.record_downstream_rejected();
            } else {
                assert_eq!(
                    actions.rejected,
                    Some(RejectReason::RetryLimitReached),
                    "relay must reject with RetryLimitReached once reject retry cap is reached"
                );
                break;
            }
        }

        assert_eq!(
            forwarded_addrs.len(),
            MAX_RELAY_REJECT_RETRIES + 1,
            "relay must cap total forwards per tx on Rejected (1 initial + {} retries)",
            MAX_RELAY_REJECT_RETRIES
        );
    }

    #[test]
    fn non_terminus_relay_rejects_instead_of_accepting_locally_at_retry_limit() {
        // #6512: an early/non-terminus relay (ttl > 0) that exhausts its retry
        // cap must reject upstream rather than pretending to be at terminus and
        // accepting a joiner far from `desired_location`.
        let self_loc = make_peer(4001);
        let joiner = make_peer(5001);
        let candidate = make_peer(6200);
        let tx = Transaction::new::<ConnectMsg>();
        let mut state = RelayState {
            upstream_addr: joiner.socket_addr().expect("test peer must have address"),
            request: ConnectRequest {
                desired_location: candidate.location().expect("candidate has location"),
                joiner: joiner.clone(),
                ttl: 7,
                visited: VisitedPeers::new(&tx),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: MAX_RELAY_REJECT_RETRIES + 1,
            connect_failed_retries: 0,
        };

        let ctx = TestRelayContext::new(self_loc)
            .accept(true)
            .next_hop(Some(candidate));
        let actions = state.handle_request(
            &ctx,
            &HashMap::new(),
            &mut HashMap::new(),
            &ConnectForwardEstimator::new(),
            Instant::now(),
        );
        assert!(
            actions.forward.is_none(),
            "relay past retry cap must not forward again"
        );
        assert!(
            actions.accept.is_none(),
            "non-terminus relay past retry cap must not accept locally far from target"
        );
        assert_eq!(actions.rejected, Some(RejectReason::RetryLimitReached));
    }

    #[test]
    fn ttl_zero_takes_precedence_over_retry_limit_and_allows_terminus_accept() {
        // #6512: when TTL has hit 0, the request genuinely reached terminus, so
        // strict-terminus acceptance and TtlExhausted take precedence over
        // RetryLimitReached.
        let self_loc = make_peer(4003);
        let joiner = make_peer(5003);
        let tx = Transaction::new::<ConnectMsg>();
        let mut state = RelayState {
            upstream_addr: joiner.socket_addr().expect("test peer must have address"),
            request: ConnectRequest {
                desired_location: Location::new(0.4),
                joiner: joiner.clone(),
                ttl: 0,
                visited: VisitedPeers::new(&tx),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: MAX_RELAY_REJECT_RETRIES + 1,
            connect_failed_retries: 0,
        };

        let ctx_decline = TestRelayContext::new(self_loc.clone()).accept(false);
        let actions_decline = state.handle_request(
            &ctx_decline,
            &HashMap::new(),
            &mut HashMap::new(),
            &ConnectForwardEstimator::new(),
            Instant::now(),
        );
        assert_eq!(
            actions_decline.rejected,
            Some(RejectReason::TtlExhausted),
            "TTL=0 must report TtlExhausted rather than RetryLimitReached"
        );

        let ctx_accept = TestRelayContext::new(self_loc).accept(true);
        let actions_accept = state.handle_request(
            &ctx_accept,
            &HashMap::new(),
            &mut HashMap::new(),
            &ConnectForwardEstimator::new(),
            Instant::now(),
        );
        assert!(
            actions_accept.accept.is_some(),
            "TTL=0 terminus must still be eligible to accept locally"
        );
    }

    #[test]
    fn connect_failed_retries_are_not_starved_by_rejected_retries() {
        // #6512: synchronous Rejected retries (capped at 2) must not starve
        // NAT hole-punch recovery via ConnectFailed (capped separately at
        // MAX_RELAY_CONNECT_FAILED_RETRIES).
        let self_loc = make_peer(4004);
        let joiner = make_peer(5004);
        let candidates: Vec<PeerKeyLocation> = (0..12).map(|i| make_peer(6400 + i)).collect();
        let tx = Transaction::new::<ConnectMsg>();
        let mut state = RelayState {
            upstream_addr: joiner.socket_addr().expect("test peer must have address"),
            request: ConnectRequest {
                desired_location: Location::new(0.5),
                joiner: joiner.clone(),
                ttl: 12,
                visited: VisitedPeers::new(&tx),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        };
        let mut forward_attempts = HashMap::new();
        let estimator = ConnectForwardEstimator::new();
        let recency = HashMap::new();

        // Initial forward + 2 Rejected retries -> 3rd candidate accepts.
        for candidate in &candidates[..3] {
            let ctx = TestRelayContext::new(self_loc.clone())
                .accept(false)
                .next_hop(Some(candidate.clone()));
            let actions = state.handle_request(
                &ctx,
                &recency,
                &mut forward_attempts,
                &estimator,
                Instant::now(),
            );
            assert!(actions.forward.is_some());
            state.forwarded_to = None;
            state.forwarded_at = None;
            if state.reject_retries < MAX_RELAY_REJECT_RETRIES {
                state.record_downstream_rejected();
            }
        }
        assert_eq!(state.reject_retries, MAX_RELAY_REJECT_RETRIES);

        // Now hole-punch fails on that 3rd candidate: ConnectFailed re-routes
        // must still succeed up to MAX_RELAY_CONNECT_FAILED_RETRIES.
        let mut cf_forwards = 0usize;
        for candidate in &candidates[3..] {
            state.record_connect_failed();
            let ctx = TestRelayContext::new(self_loc.clone())
                .accept(false)
                .next_hop(Some(candidate.clone()));
            let actions = state.handle_request(
                &ctx,
                &recency,
                &mut forward_attempts,
                &estimator,
                Instant::now(),
            );
            if actions.forward.is_some() {
                cf_forwards += 1;
                state.forwarded_to = None;
                state.forwarded_at = None;
            } else {
                assert_eq!(actions.rejected, Some(RejectReason::RetryLimitReached));
                break;
            }
        }
        assert_eq!(
            cf_forwards, MAX_RELAY_CONNECT_FAILED_RETRIES,
            "ConnectFailed must get its own full retry budget even after {} Rejected retries",
            MAX_RELAY_REJECT_RETRIES
        );
    }

    #[test]
    fn relay_caps_uphill_retries_at_reject_limit() {
        // #6512: uphill retries share MAX_RELAY_REJECT_RETRIES so a relay
        // cannot walk all uphill neighbors on synchronous Rejected cascades.
        let self_loc = make_peer(4002);
        let joiner = make_peer(5002);
        let uphill_peers: Vec<PeerKeyLocation> = (0..6).map(|i| make_peer(6300 + i)).collect();
        let tx = Transaction::new::<ConnectMsg>();
        let mut state = RelayState {
            upstream_addr: joiner.socket_addr().expect("test peer must have address"),
            request: ConnectRequest {
                desired_location: Location::new(0.25),
                joiner: joiner.clone(),
                ttl: 10,
                visited: VisitedPeers::new(&tx),
                uphill_budget: DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            },
            forwarded_to: None,
            forwarded_at: None,
            observed_sent: false,
            accepted_locally: false,
            response_forwarded: false,
            reject_retries: 0,
            connect_failed_retries: 0,
        };

        let mut forward_attempts = HashMap::new();
        let estimator = ConnectForwardEstimator::new();
        let recency = HashMap::new();
        let mut forwarded = 0usize;

        for uphill in &uphill_peers {
            let ctx = TestRelayContext::new(self_loc.clone())
                .accept(false)
                .next_hop(None)
                .uphill_hop(Some(uphill.clone()));
            let actions = state.handle_request(
                &ctx,
                &recency,
                &mut forward_attempts,
                &estimator,
                Instant::now(),
            );
            if let Some((fwd_peer, _)) = actions.forward {
                forwarded += 1;
                let fwd_addr = fwd_peer.socket_addr().expect("uphill has addr");
                assert!(
                    state.request.visited.probably_visited(fwd_addr),
                    "uphill forwarded peer must be marked visited in relay state"
                );
                state.forwarded_to = None;
                state.forwarded_at = None;
                state.record_downstream_rejected();
            } else {
                assert_eq!(actions.rejected, Some(RejectReason::RetryLimitReached));
                break;
            }
        }

        assert_eq!(forwarded, MAX_RELAY_REJECT_RETRIES + 1);
    }
}
